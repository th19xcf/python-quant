"""关键运行状态落盘：步骤进度、pending 队列、锁持有者（TODO-0080）。

来由
----
外部审查（2026-12-26）附录 D-2：现仅 ``live/orders/*.csv`` 快照，进程被杀后
无法判断跑到哪一步、剩哪些未完成委托。本模块把状态写成唯一事实来源，内存态
只作缓存，禁止用内存态冒充持久化。

判定口径
--------
1. 每次变更立即原子落盘：同目录临时文件 → ``fsync`` → ``os.replace``；进程中途
   被杀不会留下半截 JSON，也不会丢掉已完成的步骤。
2. ``load`` 对不存在的文件返回空状态；文件损坏抛 :class:`StateCorruptError`
   （fail-closed，不得当成「全新开始」把已做步骤重跑一遍）。
3. 锁持有者带 pid、``acquired_at`` 与 ``heartbeat``；恢复时按心跳时间判断
   上次是否异常中断（超时即 ``stale_owner=True``）。
"""

from __future__ import annotations

import json
import os
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Iterable, Mapping

SCHEMA_VERSION = 1
#: 心跳超过该秒数即视为上次异常中断（默认 15 分钟）
DEFAULT_STALE_SECONDS = 900


class StateCorruptError(RuntimeError):
    """状态文件损坏或 schema 不符；调用方必须停下，不得静默重建。"""


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec='seconds')


def _age_seconds(stamp: str | None, *, now: datetime | None = None) -> float:
    if not stamp:
        return float('inf')
    try:
        moment = datetime.fromisoformat(stamp)
    except ValueError:
        return float('inf')
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return ((now or datetime.now(UTC)) - moment).total_seconds()


class RunState:
    """单个运行主体的持久化状态（步骤进度 / pending 队列 / 锁持有者）。"""

    def __init__(self, path: str | Path, *, subject: str = 'run') -> None:
        self.path = Path(path)
        self.subject = subject
        self._data: dict[str, Any] = {
            'schema_version': SCHEMA_VERSION,
            'subject': subject,
            'steps': {},
            'pending': [],
            'lock_owner': None,
            'updated_at': _now(),
        }

    # ---------- 读写 ----------
    @classmethod
    def load(cls, path: str | Path, *, subject: str = 'run') -> RunState:
        state = cls(path, subject=subject)
        if not state.path.is_file():
            return state
        try:
            payload = json.loads(state.path.read_text(encoding='utf-8'))
        except json.JSONDecodeError as exc:
            raise StateCorruptError(f'状态文件损坏：{state.path}（{exc}）') from exc
        if not isinstance(payload, dict):
            raise StateCorruptError(f'状态文件顶层必须是对象：{state.path}')
        if payload.get('schema_version') != SCHEMA_VERSION:
            raise StateCorruptError(
                f'状态文件 schema 不符：{state.path}（'
                f'{payload.get("schema_version")!r} != {SCHEMA_VERSION}）')
        state._data.update({
            'steps': dict(payload.get('steps') or {}),
            'pending': list(payload.get('pending') or []),
            'lock_owner': payload.get('lock_owner'),
            'updated_at': payload.get('updated_at') or _now(),
        })
        return state

    def save(self) -> Path:
        self._data['updated_at'] = _now()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                    mode='w', encoding='utf-8', newline='\n',
                    dir=self.path.parent, prefix=self.path.name + '.',
                    suffix='.tmp', delete=False) as handle:
                tmp_path = Path(handle.name)
                json.dump(self._data, handle, ensure_ascii=False, indent=2,
                          sort_keys=True)
                handle.write('\n')
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, self.path)
        except BaseException:
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)
            raise
        return self.path

    def as_dict(self) -> dict[str, Any]:
        return json.loads(json.dumps(self._data, ensure_ascii=False))

    # ---------- 步骤进度 ----------
    def mark_step(self, name: str, status: str = 'done',
                  detail: Mapping[str, Any] | None = None) -> dict[str, Any]:
        record = {'status': status, 'at': _now(), 'detail': dict(detail or {})}
        self._data['steps'][name] = record
        self.save()
        return record

    def step_status(self, name: str, default: str = 'pending') -> str:
        return str((self._data['steps'].get(name) or {}).get('status') or default)

    def is_done(self, name: str) -> bool:
        return self.step_status(name) == 'done'

    # ---------- pending 队列 ----------
    def set_pending(self, rows: Iterable[Mapping[str, Any]]) -> None:
        self._data['pending'] = [dict(row) for row in rows]
        self.save()

    def pending_rows(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self._data.get('pending') or []]

    # ---------- 锁持有者 ----------
    def acquire_owner(self, owner: str) -> dict[str, Any]:
        stamp = _now()
        self._data['lock_owner'] = {'owner': owner, 'pid': os.getpid(),
                                    'acquired_at': stamp, 'heartbeat': stamp}
        self.save()
        return dict(self._data['lock_owner'])

    def heartbeat(self) -> dict[str, Any] | None:
        owner = self._data.get('lock_owner')
        if owner:
            owner['heartbeat'] = _now()
            self.save()
        return dict(owner) if owner else None

    def release_owner(self) -> None:
        self._data['lock_owner'] = None
        self.save()

    # ---------- 中断恢复 ----------
    def recover(self, *, stale_after_seconds: int = DEFAULT_STALE_SECONDS,
                now: datetime | None = None) -> dict[str, Any]:
        """返回恢复视图：已完成 / 被中断 / 未开始的步骤与过期锁持有者。"""
        steps = self._data.get('steps') or {}
        completed = sorted(k for k, v in steps.items()
                           if str((v or {}).get('status')) == 'done')
        interrupted = sorted(k for k, v in steps.items()
                             if str((v or {}).get('status')) == 'running')
        pending = self._data.get('pending') or []
        owner = self._data.get('lock_owner')
        stale = bool(owner) and _age_seconds(
            (owner or {}).get('heartbeat'), now=now) > stale_after_seconds
        return {
            'subject': self.subject,
            'completed_steps': completed,
            'interrupted_steps': interrupted,
            'not_started_steps': sorted(set(steps) - set(completed) - set(interrupted)),
            'pending_orders': len(pending),
            'lock_owner': dict(owner) if owner else None,
            'stale_owner': stale,
        }


__all__ = [
    'DEFAULT_STALE_SECONDS',
    'SCHEMA_VERSION',
    'RunState',
    'StateCorruptError',
]
