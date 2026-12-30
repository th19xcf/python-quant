#!/usr/bin/env python3

"""kind 级台账 bootstrap：从现有逐件侧车 + 磁盘实测生成 ``quotes/<kind>/ledger.json``。

一次性入口（``python -m src.data.local_store bootstrap-kind-ledger``）：

- 台账载荷完全复用 :meth:`LocalQuoteStore.build_kind_ledger` / ``write_kind_ledger``，
  本模块只负责「发现 kind → 核对逐件侧车与磁盘 → 落盘 → 出变更清单」。
- 只在台账不存在时生成；已存在即报错退出（``--overwrite`` 才覆盖）。
- 逐件核对 ``rows`` / ``bytes`` / ``sha256`` / ``path`` 与磁盘实测一致、且侧车
  mtime 晚于 parquet（证明侧车写于本次写盘之后）；不一致的标的不入台账，
  单独列出并以非零退出码结束。
- 变更清单（写了哪些 kind、各多少标的、跳过哪些及原因）落 ``work/_scratch``
  或 ``--report-dir`` 指定目录，越界写由 :func:`assert_scratch_output` 拦截。
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Mapping

from loguru import logger
from polars.exceptions import PolarsError

from src.data.atomic_write import write_text_atomic
from src.data.local_store.paths import (
    assert_scratch_output,
    project_root,
    quotes_kind_dir,
)
from src.data.local_store.store import (
    LocalQuoteStore,
    _parquet_date_stats,
    _sha256_file,
)

#: 逐件侧车后缀：``<ts_code>.manifest.json``（与 atomic_write 同一命名）。
SIDECAR_SUFFIX = '.manifest.json'

#: 变更清单默认落点（相对项目根）。
DEFAULT_REPORT_DIR = Path('work') / '_scratch'

#: 台账条目的五项事实（与 ``build_kind_ledger`` 的字段同源）。
FACT_KEYS: tuple[str, ...] = ('rows', 'last_date', 'bytes', 'sha256', 'mtime_ns')


def _kind_names(root: Path) -> list[str]:
    """``quotes/<kind>`` 下至少有一件 parquet 的 kind 列表（升序）。"""
    base = root / 'quotes'
    if not base.is_dir():
        return []
    return sorted(
        entry.name for entry in base.iterdir()
        if entry.is_dir() and any(entry.glob('*/*.parquet')))


def _disk_facts(parquet: Path) -> dict[str, Any]:
    """磁盘实测事实：行数 / 末日 / 字节 / sha256 / mtime（与台账字段同口径）。"""
    stat = parquet.stat()
    try:
        rows, _start, end = _parquet_date_stats(parquet)
    except PolarsError:
        # 期货行情没有 ``date`` 列，日期落在 ``trade_date`` 上。
        rows, _start, end = _parquet_date_stats(parquet, column='trade_date')
    return {
        'rows': rows,
        'last_date': None if end is None else end.isoformat(),
        'bytes': stat.st_size,
        'sha256': _sha256_file(parquet),
        'mtime_ns': stat.st_mtime_ns,
    }


def _sidecar_conflict(
    parquet: Path, root: Path, facts: Mapping[str, Any],
) -> str | None:
    """逐件侧车与磁盘实测不一致的原因码；一致返回 ``None``。"""
    sidecar = parquet.with_name(parquet.stem + SIDECAR_SUFFIX)
    try:
        side_stat = sidecar.stat()
    except OSError:
        return 'sidecar_missing'
    try:
        payload = json.loads(sidecar.read_text(encoding='utf-8'))
    except (OSError, ValueError, TypeError):
        return 'sidecar_unreadable'
    if not isinstance(payload, dict):
        return 'sidecar_unreadable'
    declared = str(payload.get('path') or '').replace('\\', '/')
    if not declared:
        return 'path_missing'
    if declared != parquet.relative_to(root).as_posix():
        return 'path_mismatch'
    if payload.get('bytes') != facts['bytes']:
        return 'bytes_mismatch'
    if payload.get('rows') != facts['rows']:
        return 'rows_mismatch'
    sha = str(payload.get('sha256') or '').lower()
    if not sha:
        return 'sha256_missing'
    if sha != str(facts['sha256']).lower():
        return 'sha256_mismatch'
    if side_stat.st_mtime_ns <= facts['mtime_ns']:
        return 'sidecar_older_than_parquet'
    return None


def _report_path(report_dir: Path | str | None) -> tuple[Path, Path]:
    """解析并校验变更清单落点，返回 ``(目录, 文件路径)``；越界抛 PermissionError。"""
    if report_dir:
        target = Path(report_dir)
        if not target.is_absolute():
            target = project_root() / target
    else:
        target = project_root() / DEFAULT_REPORT_DIR
    stamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    path = target / f'kind_ledger_bootstrap_{stamp}.json'
    assert_scratch_output(path, root=target)
    return target, path


def bootstrap_kind_ledgers(
    store: LocalQuoteStore,
    *,
    kinds: Iterable[str] | None = None,
    overwrite: bool = False,
    dry_run: bool = False,
    report_dir: Path | str | None = None,
) -> tuple[int, dict[str, Any]]:
    """生成各 kind 的 ``ledger.json``；返回 ``(退出码, 变更清单)``。

    退出码：``0`` 全部核对通过；``1`` 有标的不一致被跳过；``2`` 台账已存在
    且未加 ``--overwrite``（不写任何文件）。
    """
    root = store.root
    available = _kind_names(root)
    if not available:
        raise ValueError(f'未发现任何 kind：{root / "quotes"} 下没有行情 parquet')
    names = sorted(set(kinds)) if kinds else available
    unknown = [name for name in names if name not in available]
    if unknown:
        raise ValueError(f'未知 kind：{unknown}；可用：{available}')

    existing = [name for name in names if store.kind_ledger_path(name).is_file()]
    if existing and not overwrite:
        logger.error(
            f'[local-store] kind 台账已存在，拒绝 bootstrap：{existing}；'
            '确需重建请显式加 --overwrite')
        return 2, {'status': 'refused', 'reason': 'ledger_exists',
                   'kinds': existing, 'dry_run': dry_run}

    # 先校验清单落点，越界在写任何台账前失败（不产生半成品）。
    try:
        report_dir_path, report_path = _report_path(report_dir)
    except PermissionError as exc:
        logger.error(f'[local-store] 变更清单路径越界：{exc}')
        raise

    report: dict[str, Any] = {
        'schema': 'kind_ledger_bootstrap_report_v1',
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'dry_run': dry_run,
        'overwrite': overwrite,
        'store_root': str(root),
        'kinds': {},
        'skipped': [],
    }
    skipped_total = 0
    for kind in names:
        codes = sorted(
            p.stem for p in quotes_kind_dir(root, kind).glob('*/*.parquet'))
        updates: dict[str, dict[str, Any]] = {}
        skipped: list[dict[str, str]] = []
        for code in codes:
            parquet = store.quote_path(kind, code)
            try:
                facts = _disk_facts(parquet)
            except (OSError, ValueError, RuntimeError, PolarsError) as exc:
                skipped.append({'kind': kind, 'ts_code': code,
                                'reason': f'parquet_unreadable: {exc}'})
                continue
            reason = _sidecar_conflict(parquet, root, facts)
            if reason is not None:
                skipped.append({'kind': kind, 'ts_code': code, 'reason': reason})
                continue
            updates[code] = {key: facts[key] for key in FACT_KEYS}
        skipped_total += len(skipped)
        report['skipped'].extend(skipped)

        entry: dict[str, Any] = {
            'symbols': len(updates),
            'rows': sum(int(item['rows'] or 0) for item in updates.values()),
            'skipped': len(skipped),
        }
        if not updates:
            entry.update({'write': False, 'reason': 'no_verified_symbols'})
        elif dry_run:
            payload = store.build_kind_ledger(
                kind, updates, codes=sorted(updates))
            entry.update({'write': False, 'reason': 'dry_run',
                          'symbols': len(payload['symbols'])})
        else:
            result = store.write_kind_ledger(
                kind, updates, codes=sorted(updates))
            entry.update({'write': bool(result.get('changed')),
                          'changed': bool(result.get('changed'))})
        report['kinds'][kind] = entry
        if skipped:
            logger.warning(
                f'[local-store] {kind} 有 {len(skipped)} 只标的不一致，未写入台账')

    report['skipped_total'] = skipped_total
    report['report_path'] = str(report_path)
    write_text_atomic(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + '\n',
        report_path)
    logger.info(
        f'[local-store] kind 台账 bootstrap'
        f'{"（dry-run）" if dry_run else ""}完成：'
        f'{len(names)} 个 kind / 跳过 {skipped_total} 只；清单 {report_path}')
    return (1 if skipped_total else 0), report
