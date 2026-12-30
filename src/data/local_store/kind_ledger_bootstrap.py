#!/usr/bin/env python3

"""kind 级台账 bootstrap：以磁盘实测为真值生成 ``quotes/<kind>/ledger.json``。

一次性入口（``python -m src.data.local_store bootstrap-kind-ledger``）：

- 台账载荷完全复用 :meth:`LocalQuoteStore.build_kind_ledger` / ``write_kind_ledger``，
  本模块只负责「发现 kind → 磁盘实测 → 侧车交叉校验 → 落盘 → 出清单」。
- **行数 / 末日取 parquet 列统计，sha256 直接算文件 bytes**：台账是磁盘快照，
  不依赖任何旁路记账文件。
- 逐件侧车（``<ts_code>.manifest.json``）降级为**交叉校验**：``rows`` / ``bytes`` /
  ``sha256`` / ``path`` / mtime 对不上只告警并计入清单，**不跳过、不阻断写入**
  （2026-12-30：侧车 mtime 会因「内容未变不重写」落后于行情件，不能作为准入判据）。
- 三类计数逐只落清单：``rows_match``（条数一致）/ ``sidecar_stale``（侧车陈旧）/
  ``sidecar_missing_fields``（侧车缺字段）。只有 parquet 本身读不出元数据的件才
  跳过，且单列在 ``unreadable`` 中给出原因。
- 只在台账不存在时生成；已存在即报错退出（``--overwrite`` 才覆盖）。
- 清单落 ``work/_scratch`` 或 ``--report-dir`` 指定目录，越界写由
  :func:`assert_scratch_output` 拦截。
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

#: 侧车交叉校验的三类结论（互斥，逐只归一类）。
CLASS_ROWS_MATCH = 'rows_match'
CLASS_SIDECAR_STALE = 'sidecar_stale'
CLASS_SIDECAR_MISSING_FIELDS = 'sidecar_missing_fields'

#: 侧车必须自带的字段；缺任一即归「侧车缺字段」类。
REQUIRED_SIDECAR_KEYS: tuple[str, ...] = ('path', 'rows', 'bytes', 'sha256')


def _kind_names(root: Path) -> list[str]:
    """``quotes/<kind>`` 下至少有一件 parquet 的 kind 列表（升序）。"""
    base = root / 'quotes'
    if not base.is_dir():
        return []
    return sorted(
        entry.name for entry in base.iterdir()
        if entry.is_dir() and any(entry.glob('*/*.parquet')))


def _disk_facts(parquet: Path) -> dict[str, Any]:
    """磁盘实测事实：行数 / 末日 / 字节 / sha256 / mtime（台账真值来源）。"""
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


def _sidecar_crosscheck(
    parquet: Path, root: Path, facts: Mapping[str, Any],
) -> tuple[str, str]:
    """侧车与磁盘实测交叉校验，返回 ``(类别, 原因码)``；只用于告警与清单。

    类别三选一：``rows_match``（条数一致且各字段自洽）/ ``sidecar_stale``
    （内容或 mtime 落后于行情件）/ ``sidecar_missing_fields``（缺失、不可读或
    缺必需字段）。**任何结论都不影响台账写入**。
    """
    sidecar = parquet.with_name(parquet.stem + SIDECAR_SUFFIX)
    try:
        side_stat = sidecar.stat()
    except OSError:
        return CLASS_SIDECAR_MISSING_FIELDS, 'sidecar_missing'
    try:
        payload = json.loads(sidecar.read_text(encoding='utf-8'))
    except (OSError, ValueError, TypeError):
        return CLASS_SIDECAR_MISSING_FIELDS, 'sidecar_unreadable'
    if not isinstance(payload, dict):
        return CLASS_SIDECAR_MISSING_FIELDS, 'sidecar_unreadable'
    missing = [key for key in REQUIRED_SIDECAR_KEYS if payload.get(key) in (None, '')]
    if missing:
        return CLASS_SIDECAR_MISSING_FIELDS, f'field_missing:{"+".join(missing)}'
    if str(payload['path']).replace('\\', '/') != parquet.relative_to(root).as_posix():
        return CLASS_SIDECAR_STALE, 'path_mismatch'
    if payload['bytes'] != facts['bytes']:
        return CLASS_SIDECAR_STALE, 'bytes_mismatch'
    if payload['rows'] != facts['rows']:
        return CLASS_SIDECAR_STALE, 'rows_mismatch'
    if str(payload['sha256']).lower() != str(facts['sha256']).lower():
        return CLASS_SIDECAR_STALE, 'sha256_mismatch'
    if side_stat.st_mtime_ns <= facts['mtime_ns']:
        # 内容一致但侧车写于行情件之前（内容未变时侧车按幂等跳过重写）。
        return CLASS_SIDECAR_STALE, 'sidecar_older_than_parquet'
    return CLASS_ROWS_MATCH, 'match'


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
    """按磁盘实测生成各 kind 的 ``ledger.json``；返回 ``(退出码, 变更清单)``。

    退出码：``0`` 全部写入（侧车不一致只告警）；``1`` 有 parquet 读不出元数据被
    跳过；``2`` 台账已存在且未加 ``--overwrite``（不写任何文件）。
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
        'schema': 'kind_ledger_bootstrap_report_v2',
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'dry_run': dry_run,
        'overwrite': overwrite,
        'store_root': str(root),
        'kinds': {},
        'cross_check_total': {CLASS_ROWS_MATCH: 0, CLASS_SIDECAR_STALE: 0,
                              CLASS_SIDECAR_MISSING_FIELDS: 0},
        'details': [],
        'unreadable': [],
    }
    for kind in names:
        codes = sorted(
            p.stem for p in quotes_kind_dir(root, kind).glob('*/*.parquet'))
        updates: dict[str, dict[str, Any]] = {}
        counts = {CLASS_ROWS_MATCH: 0, CLASS_SIDECAR_STALE: 0,
                  CLASS_SIDECAR_MISSING_FIELDS: 0}
        for code in codes:
            parquet = store.quote_path(kind, code)
            try:
                facts = _disk_facts(parquet)
            except (OSError, ValueError, RuntimeError, PolarsError) as exc:
                report['unreadable'].append(
                    {'kind': kind, 'ts_code': code, 'reason': str(exc)})
                continue
            updates[code] = {key: facts[key] for key in FACT_KEYS}
            cls, reason = _sidecar_crosscheck(parquet, root, facts)
            counts[cls] += 1
            report['details'].append(
                {'kind': kind, 'ts_code': code, 'class': cls, 'reason': reason})
        for cls, value in counts.items():
            report['cross_check_total'][cls] += value

        entry: dict[str, Any] = {
            'symbols': len(updates),
            'rows': sum(int(item['rows'] or 0) for item in updates.values()),
            'cross_check': dict(counts),
            'unreadable': len(codes) - len(updates),
        }
        if not updates:
            entry.update({'write': False, 'reason': 'no_readable_symbols'})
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
        if counts[CLASS_SIDECAR_STALE] or counts[CLASS_SIDECAR_MISSING_FIELDS]:
            logger.warning(
                f'[local-store] {kind} 侧车交叉校验不一致：'
                f'陈旧 {counts[CLASS_SIDECAR_STALE]} / '
                f'缺字段 {counts[CLASS_SIDECAR_MISSING_FIELDS]}；'
                '仅告警，不影响台账写入')

    unreadable_total = len(report['unreadable'])
    report['unreadable_total'] = unreadable_total
    report['report_path'] = str(report_path)
    write_text_atomic(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + '\n',
        report_path)
    totals = report['cross_check_total']
    logger.info(
        f'[local-store] kind 台账 bootstrap'
        f'{"（dry-run）" if dry_run else ""}完成：'
        f'{len(names)} 个 kind / 写入 {sum(e["symbols"] for e in report["kinds"].values())} 只；'
        f'侧车交叉校验 条数一致 {totals[CLASS_ROWS_MATCH]} / '
        f'陈旧 {totals[CLASS_SIDECAR_STALE]} / '
        f'缺字段 {totals[CLASS_SIDECAR_MISSING_FIELDS]}；'
        f'不可读 {unreadable_total}；清单 {report_path}')
    return (1 if unreadable_total else 0), report
