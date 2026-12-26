"""重复执行安全：委托等价键去重、内容未变则跳过重写、记账键去重。

来由
----
外部审查（2026-12-26）附录 D-1 与台账 TODO-0079：同一笔委托被重复触发时，
入口脚本会重复写行 / 重复记账。本模块只提供去重原语，不改任何撮合、费用与
判决口径。

判定口径
--------
1. 委托等价键 = ``signal_date|ts_code|side|shares``（规范化为小写去空白，
   整数值浮点还原为整数）；同键即同一笔委托，重复提交不再产生第二条。
2. 文件写入先按内容算 ``sha256``，与目标文件一致即跳过：不改 mtime、
   不重复记账；不一致才原子替换（临时文件 + ``os.replace``）。
3. 记账流水为 append-only JSONL，键已存在返回 ``False``，由调用方判定
   「已经做过」。

已知边界
--------
本模块假设单进程串行写（与现有 ``tools`` 入口一致）；跨进程并发写同一
流水需要外部文件锁，不在本模块范围。原子替换保证进程中途被杀不留半行。
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

#: 委托等价键字段（顺序固定，改动即改变去重口径）
ORDER_KEY_FIELDS: tuple[str, ...] = ('signal_date', 'ts_code', 'side', 'shares')


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec='seconds')


def _norm(value: Any) -> str:
    if isinstance(value, bool):
        return 'true' if value else 'false'
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return str(value if value is not None else '').strip().lower()


def order_key(row: Mapping[str, Any],
              fields: Sequence[str] = ORDER_KEY_FIELDS) -> str:
    """委托等价键：同键视为同一笔委托。"""
    return '|'.join(_norm(row.get(field, '')) for field in fields)


def dedupe_rows(rows: Iterable[Mapping[str, Any]],
                key_fn: Callable[[Mapping[str, Any]], str]
                ) -> tuple[list[dict[str, Any]], int]:
    """按键去重，保留首次出现的行；返回 (保留行, 被丢弃条数)。"""
    kept: list[dict[str, Any]] = []
    seen: set[str] = set()
    dropped = 0
    for row in rows:
        key = key_fn(row)
        if key in seen:
            dropped += 1
            continue
        seen.add(key)
        kept.append(dict(row))
    return kept, dropped


def dedupe_orders(rows: Iterable[Mapping[str, Any]]
                  ) -> tuple[list[dict[str, Any]], int]:
    """订单行按委托等价键去重。"""
    return dedupe_rows(rows, order_key)


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def sha256_file(path: str | Path) -> str | None:
    target = Path(path)
    if not target.is_file():
        return None
    digest = hashlib.sha256()
    with target.open('rb') as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b''):
            digest.update(chunk)
    return digest.hexdigest()


def render_csv(rows: Iterable[Mapping[str, Any]], columns: Sequence[str]) -> bytes:
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=list(columns), lineterminator='\n')
    writer.writeheader()
    for row in rows:
        writer.writerow({col: row.get(col, '') for col in columns})
    return buffer.getvalue().encode('utf-8')


def write_csv_if_changed(path: str | Path, rows: Iterable[Mapping[str, Any]],
                         columns: Sequence[str],
                         *, key_fn: Callable[[Mapping[str, Any]], str] | None = None
                         ) -> bool:
    """整行去重后写 CSV；内容与目标文件一致则跳过。返回是否真正写入。"""
    rows = list(rows)
    if key_fn is None:
        key_fn = lambda row: '|'.join(  # noqa: E731 - 整行键，短到不值得单独成函数
            _norm(row.get(col, '')) for col in columns)
    kept, _ = dedupe_rows(rows, key_fn)
    payload = render_csv(kept, columns)
    target = Path(path)
    if target.is_file() and sha256_file(target) == sha256_bytes(payload):
        return False
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(dir=target.parent,
                                         prefix=target.name + '.',
                                         suffix='.tmp', delete=False) as handle:
            tmp_path = Path(handle.name)
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target)
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise
    return True


class IdempotencyLedger:
    """append-only 记账流水：同一 ``scope::key`` 只登记一次。"""

    def __init__(self, path: str | Path, *, scope: str = 'default') -> None:
        self.path = Path(path)
        self.scope = scope
        self._keys: set[str] | None = None
        self._mtime: int | None = None

    def _load_keys(self) -> set[str]:
        mtime = self.path.stat().st_mtime_ns if self.path.is_file() else None
        if self._keys is not None and mtime == self._mtime:
            return self._keys
        keys: set[str] = set()
        if mtime is not None:
            for index, line in enumerate(
                    self.path.read_text(encoding='utf-8').splitlines(), start=1):
                line = line.strip()
                if not line:
                    continue
                try:
                    payload = json.loads(line)
                except json.JSONDecodeError as exc:
                    # fail-closed：流水损坏不得当成「没记过」，否则会重复记账
                    raise ValueError(
                        f'幂等流水损坏（{self.path}:{index}）：{exc}') from exc
                keys.add(f"{payload.get('scope')}::{payload.get('key')}")
        self._keys = keys
        self._mtime = mtime
        return keys

    def seen(self, key: str) -> bool:
        return f'{self.scope}::{_norm(key)}' in self._load_keys()

    def record(self, key: str, payload: Mapping[str, Any] | None = None) -> bool:
        """登记一次；已登记返回 ``False``（调用方据此跳过重复动作）。"""
        full = f'{self.scope}::{_norm(key)}'
        if full in self._load_keys():
            return False
        entry = {'scope': self.scope, 'key': _norm(key), 'at': _now(),
                 'payload': dict(payload or {})}
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open('a', encoding='utf-8', newline='\n') as handle:
            handle.write(json.dumps(entry, ensure_ascii=False, sort_keys=True) + '\n')
            handle.flush()
            os.fsync(handle.fileno())
        self._keys = self._load_keys() | {full}
        self._mtime = self.path.stat().st_mtime_ns
        return True


__all__ = [
    'ORDER_KEY_FIELDS',
    'IdempotencyLedger',
    'dedupe_orders',
    'dedupe_rows',
    'order_key',
    'render_csv',
    'sha256_bytes',
    'sha256_file',
    'write_csv_if_changed',
]
