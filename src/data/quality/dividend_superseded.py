"""分红取消/否决行「已被替代」终态标注的自动识别与保真。

R3（``self_consistency.dividend_status_conflict``）的判定口径在这里只实现一次，
写回路径与只读体检共用，避免两套规则漂移：

- 取消/否决行：``progress`` 含「取消分配 / 股东大会否决」且未标「已被替代」；
- 替代行：同标的、``progress`` 为已实施、``report_period`` 不早于取消行，
  日期锚点（除权日 → 计划公告日 → 报告期）相距不超过 366 自然日，
  现金与送转比例完全相同（容差 1e-6）；
- 命中即把取消行 ``progress`` 写成「已被替代」，只改这一列，不动比例、
  除权日与 ``source`` 原文。

持久化沿用项目既有约定：终态落在 ``progress`` 字段值；``source`` 里既有的
``superseded_by=<计划日>@<除权日>`` 是凭据，整表重写（源端回填 progress）后
由 :func:`apply_superseded` 先按凭据补回，再按 R3 规则识别新行。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Any

import polars as pl

#: 终态标注值（R3 / R7 均把它视为已处理）
SUPERSEDED = '已被替代'
#: 取消/否决行关键字（progress 子串匹配）
CANCEL_KEYWORDS: tuple[str, ...] = ('取消分配', '股东大会否决')
#: 已实施行的 progress 取值
IMPLEMENTED_PROGRESS: tuple[str, ...] = ('实施分配', '实施', '已实施')
#: 取消/否决与实施行的相近时间窗（自然日）；已知案例最大 333 天
WINDOW_DAYS = 366
#: 比例相同的判定容差（现金分红元/股、送转股/股）
RATIO_TOLERANCE = 1e-6
#: ``source`` 中的持久化凭据前缀
MARKER = 'superseded_by='

_SCAN_COLUMNS = ('ts_code', 'ex_date', 'cash_div', 'share_div', 'progress',
                 'report_period', 'plan_notice_date')


@dataclass
class SupersededScan:
    """一次识别结果：取消行总数 / 无日期锚点数 / 命中明细。"""

    cancels: int = 0
    unresolved: int = 0
    hits: list[dict[str, Any]] = field(default_factory=list)
    missing: str = ''


def _as_date(value: Any) -> date | None:
    if isinstance(value, date):
        return value
    if value is None:
        return None
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def scan_superseded(
    frame: pl.DataFrame,
    *,
    window_days: int = WINDOW_DAYS,
    ratio_tolerance: float = RATIO_TOLERANCE,
) -> SupersededScan:
    """按 R3 判据识别应标「已被替代」的取消/否决行。

    返回的 ``hits`` 中 ``row`` 为帧内位置（调用方按位置回写），其余键与
    ``self_consistency`` 的 R3 抽样字段保持一致。
    """
    missing = [c for c in _SCAN_COLUMNS if c not in frame.columns]
    if missing:
        return SupersededScan(missing='缺列 ' + ','.join(missing))
    indexed = frame if '_row' in frame.columns else frame.with_row_index('_row')
    progress = pl.col('progress').fill_null('')
    cancels = indexed.filter(
        pl.any_horizontal([progress.str.contains(k) for k in CANCEL_KEYWORDS])
        & (progress != SUPERSEDED))
    impls = indexed.filter(progress.is_in(list(IMPLEMENTED_PROGRESS))
                           & pl.col('ex_date').is_not_null())
    impl_by_code: dict[str, list[dict[str, Any]]] = {}
    for impl in impls.iter_rows(named=True):
        impl_by_code.setdefault(impl['ts_code'], []).append(impl)

    hits: list[dict[str, Any]] = []
    unresolved = 0
    for row in cancels.iter_rows(named=True):
        anchor = (_as_date(row['ex_date'])
                  or _as_date(row['plan_notice_date'])
                  or _as_date(row['report_period']))
        if anchor is None:
            unresolved += 1
            continue
        cancel_period = _as_date(row['report_period'])
        for impl in impl_by_code.get(row['ts_code'], ()):
            gap = abs((impl['ex_date'] - anchor).days)
            impl_period = _as_date(impl['report_period'])
            # 前一报告期的实施行与本年取消只是比例巧合，不算被替代
            if cancel_period is None or impl_period is None \
                    or impl_period < cancel_period:
                continue
            cash_ok = abs(float(row['cash_div'] or 0)
                          - float(impl['cash_div'] or 0)) <= ratio_tolerance
            share_ok = abs(float(row['share_div'] or 0)
                           - float(impl['share_div'] or 0)) <= ratio_tolerance
            if gap <= window_days and cash_ok and share_ok:
                hits.append({
                    'row': int(row['_row']),
                    'ts_code': row['ts_code'],
                    'cancel_ex_date': str(row['ex_date']) if row['ex_date'] else None,
                    'cancel_report_period': (str(row['report_period'])
                                             if row['report_period'] else None),
                    'progress': row['progress'],
                    'superseded_by_ex_date': str(impl['ex_date']),
                    'days': gap,
                })
                break
    return SupersededScan(cancels=cancels.height, unresolved=unresolved,
                          hits=hits)


def apply_superseded(
    frame: pl.DataFrame,
    *,
    window_days: int = WINDOW_DAYS,
    ratio_tolerance: float = RATIO_TOLERANCE,
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """把「已被替代」终态写回帧：先按 source 凭据补回，再按 R3 识别新行。

    只改 ``progress`` 一列；比例、除权日、``source`` 原文均不动。重写路径
    （``merge_frames`` / 远程整表覆盖）调用本函数即可在每次重建后自动恢复标注。
    """
    stats: dict[str, Any] = {'reapplied': 0, 'marked': 0, 'cancels': 0,
                             'unresolved': 0}
    if frame is None or frame.height == 0:
        return frame, stats
    if 'progress' not in frame.columns:
        stats['skipped'] = '缺 progress 列'
        return frame, stats
    had_row = '_row' in frame.columns
    out = frame if had_row else frame.with_row_index('_row')
    if 'source' in out.columns:
        mask = (pl.col('source').fill_null('').str.contains(MARKER)
                & (pl.col('progress').fill_null('') != SUPERSEDED))
        reapplied = int(out.select(mask.sum()).item())
        if reapplied:
            out = out.with_columns(
                pl.when(mask).then(pl.lit(SUPERSEDED))
                .otherwise(pl.col('progress')).alias('progress'))
            stats['reapplied'] = reapplied

    scanned = scan_superseded(out, window_days=window_days,
                              ratio_tolerance=ratio_tolerance)
    stats['cancels'] = scanned.cancels
    stats['unresolved'] = scanned.unresolved
    if scanned.missing:
        stats['skipped'] = scanned.missing
    elif scanned.hits:
        rows = [hit['row'] for hit in scanned.hits]
        out = out.with_columns(
            pl.when(pl.col('_row').is_in(rows)).then(pl.lit(SUPERSEDED))
            .otherwise(pl.col('progress')).alias('progress'))
        stats['marked'] = len(rows)
    return (out if had_row else out.drop('_row')), stats
