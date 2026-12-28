"""北交所/沪市B股号段与交易所后缀一致性只读校验。

2026-12-07 修复 ``st_history._code_to_ts`` 把 92 开头北交所代码映射成 ``.SH``
的幽灵码后，补一条只读体检项：生产数据中若再出现「北交所号段 + 非 BJ 后缀」
（或 900xxx 沪市 B 股 + 非 SH 后缀），应能被自动发现，而不是等取数静默为空。

口径：
- 92xxxx 只允许 ``.BJ``；
- 43/83/87 开头允许 ``.BJ`` 或 ``.NQ``（新三板原始数据用 .NQ，不属于错误）；
- 900/901/902 开头（沪市 B 股）只允许 ``.SH``；
- 无后缀的裸代码不判错（由 ``src.utils.code_converter`` 统一补全）。
"""
from __future__ import annotations

import csv
from pathlib import Path
from typing import Any, Iterable

import polars as pl

#: 生产库中带 ``ts_code`` 后缀的轻量索引/事实表（不做全库 parquet 扫描）。
_CODE_COLUMNS = ('ts_code', 'code', 'sec_code', 'secucode', 'symbol',
                 'old_ts_code', 'new_ts_code')
_STATIC_FILES = (
    'meta/daily_index.parquet',
    'meta/name_history.parquet',
    'meta/stock_basic.parquet',
    'meta/factors/stock_shares.parquet',
    'meta/dividend_status/no_dividend_ledger.parquet',
    'meta/st/st_intervals.parquet',
    'meta/st/st_coverage.parquet',
    'meta/st/st_price_inferred.parquet',
    'meta/st/st_tushare_intervals_20261121.parquet',
    'meta/st/daily/st_daily_intervals.parquet',
    'meta/st/raw/reviewed_coverage.parquet',
    'meta/st/raw/reviewed_conflicts.parquet',
    'meta/st/raw/reviewed_pending.parquet',
    'meta/st/raw/tushare_namechange_intervals.parquet',
    'meta/st/raw/closure_evidence.parquet',
    'meta/st/raw/sz_change_name.parquet',
    'meta/st/raw/cninfo_notices.parquet',
)
_GLOB_FILES = ('meta/limit/daily/limit_daily_*.parquet',)


def wrong_suffix_codes(values: Iterable[Any]) -> list[str]:
    """返回后缀与号段不匹配的代码（去重升序）。裸代码不判错。"""
    bad: set[str] = set()
    for raw in values:
        text = str(raw or '').strip().upper()
        if '.' not in text:
            continue
        digits, suffix = text.rsplit('.', 1)
        if len(digits) != 6 or not digits.isdigit():
            continue
        if digits.startswith('92'):
            if suffix != 'BJ':
                bad.add(text)
        elif digits.startswith(('43', '83', '87')):
            if suffix not in ('BJ', 'NQ'):
                bad.add(text)
        elif digits.startswith(('900', '901', '902')):
            if suffix != 'SH':
                bad.add(text)
    return sorted(bad)


def _scan_parquet(path: Path, rel: str) -> list[dict[str, Any]]:
    try:
        schema = pl.read_parquet_schema(path)
    except (OSError, pl.exceptions.PolarsError):  # 坏文件交给体检主流程报
        return []
    columns = [col for col in schema if col in _CODE_COLUMNS]
    if not columns:
        return []
    frame = pl.read_parquet(path, columns=columns)
    findings: list[dict[str, Any]] = []
    for column in columns:
        values = frame.get_column(column).drop_nulls().unique().to_list()
        codes = wrong_suffix_codes(values)
        if codes:
            findings.append({'path': rel, 'column': column,
                             'count': len(codes), 'codes': codes[:50]})
    return findings


def _scan_csv(path: Path, rel: str) -> list[dict[str, Any]]:
    try:
        with path.open('r', encoding='utf-8', newline='') as handle:
            reader = csv.DictReader(handle)
            field = 'ts_code' if reader.fieldnames and 'ts_code' in reader.fieldnames else None
            if field is None:
                return []
            codes = wrong_suffix_codes(row.get(field) for row in reader)
    except OSError:
        return []
    if not codes:
        return []
    return [{'path': rel, 'column': field, 'count': len(codes), 'codes': codes[:50]}]


def scan_store(root: Path | str) -> dict[str, Any]:
    """只读扫描固定表清单，返回违规文件/列与代码清单。

    同一文件集合（签名含大小与 mtime）在同一轮进程内只扫一次：
    ``dataset_health`` 的号段体检项与数值自洽 R5 共用同一份结果。
    """
    from src.data.quality.scan_cache import current as _scan_cache  # noqa: PLC0415

    base = Path(root)
    targets: list[tuple[Path, str]] = []
    for rel in _STATIC_FILES:
        path = base / rel
        if path.is_file():
            targets.append((path, rel))
    for pattern in _GLOB_FILES:
        for path in sorted(base.glob(pattern)):
            targets.append((path, path.relative_to(base).as_posix()))
    pending = base / 'meta' / 'st' / 'open_intervals_pending.csv'
    if pending.is_file():
        targets.append((pending, 'meta/st/open_intervals_pending.csv'))

    def factory() -> dict[str, Any]:
        findings: list[dict[str, Any]] = []
        for path, rel in targets:
            if path.suffix == '.csv':
                findings.extend(_scan_csv(path, rel))
            else:
                findings.extend(_scan_parquet(path, rel))
        return {
            'checked_files': len(targets),
            'violations': findings,
            'violation_count': sum(item['count'] for item in findings),
        }

    cache = _scan_cache()
    return cache.compute('code_suffix', cache.signature([p for p, _ in targets]), factory)
