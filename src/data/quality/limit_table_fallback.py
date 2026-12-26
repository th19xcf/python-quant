"""涨跌停表（``meta/limit/daily``）回退量体检（只读，非致命）。

执行层默认按表判涨跌停（``src/backtest/engine/limit_table_rules.py``）：表里没有
``(trade_date, ts_code)`` 行时回退到按板块/ST 自适应估算，笔数记进回测结果
``limit_table_stats.fallback_no_row`` / ``fallback_no_file``。这些统计只在跑回测时
存在，日更看不到，因此本模块用同一判据做等价回放——逐交易日比较「表内行数」与
「``meta/stock_basic.parquet`` 计的在市股票数」，差额即该日会被回退的笔数。

阈值依据（2026-12-26 实测近 30 个交易日 2026-11-12~12-25）：缺行 3~14 笔/日，
占比 0.054%~0.25%。故告警线取 **占比 >5%**（约 20 倍于最高值）或 **缺行 >200 笔**
（约 14 倍于最高值）；命中只产出告警文本，不拦日更、不改涨跌停判定本身。

只读 ``data/``，不写任何文件。
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Any

import polars as pl

#: 回放窗口（交易日数）。
DEFAULT_LOOKBACK = 30
#: 告警线：单日缺行占比（缺行 / 在市股票数）。
WARN_RATIO = 0.05
#: 告警线：单日缺行绝对笔数。
WARN_COUNT = 200


def _day_counts(limit_dir: Path, lookback: int) -> dict[str, int]:
    """按由新到旧读月份文件，收集最近 ``lookback`` 个交易日的表内行数。"""
    counts: dict[str, int] = {}
    for path in sorted(limit_dir.glob('limit_daily_*.parquet'), reverse=True):
        frame = pl.read_parquet(path, columns=['trade_date'])
        for day, rows in frame.group_by('trade_date').len().iter_rows():
            counts[str(day)[:10]] = int(rows)
        if len(counts) >= lookback:
            break
    return counts


def _active_by_day(basic: pl.DataFrame, days: list[str]) -> dict[str, int]:
    """各交易日在市股票数（``list_date <= day < delist_date``，退市日空为在市）。"""
    active: dict[str, int] = {}
    for day in days:
        target = pl.lit(dt.date.fromisoformat(day))
        active[day] = basic.filter(
            pl.col('list_date').is_not_null()
            & (pl.col('list_date') <= target)
            & (pl.col('delist_date').is_null() | (pl.col('delist_date') > target))
        ).height
    return active


def audit_limit_table_fallback(
    store_root: str | Path,
    lookback: int = DEFAULT_LOOKBACK,
    warn_ratio: float = WARN_RATIO,
    warn_count: int = WARN_COUNT,
) -> dict[str, Any]:
    """回放近 ``lookback`` 个交易日的回退量，返回``days`` / ``violations`` / ``message``。"""
    root = Path(store_root)
    counts = _day_counts(root / 'meta' / 'limit' / 'daily', lookback)
    days = sorted(counts)[-lookback:]
    basic = pl.read_parquet(root / 'meta' / 'stock_basic.parquet',
                            columns=['list_date', 'delist_date'])
    active = _active_by_day(basic, days)
    rows: list[dict[str, Any]] = []
    for day in days:
        total = active[day]
        missing = max(total - counts[day], 0)
        rows.append({
            'date': day,
            'table_rows': counts[day],
            'active_codes': total,
            'missing': missing,
            'ratio': (missing / total) if total else 0.0,
        })
    violations = [row for row in rows
                  if row['missing'] > warn_count or row['ratio'] > warn_ratio]
    message = None
    if violations:
        worst = max(violations, key=lambda row: (row['ratio'], row['missing']))
        detail = '；'.join(
            f"{row['date']} 缺 {row['missing']} 笔（{row['ratio']:.1%}）"
            for row in violations[:3])
        more = f'；另 {len(violations) - 3} 日' if len(violations) > 3 else ''
        message = (
            f'涨跌停表回退超阈值：{len(violations)} 个交易日命中（最差 '
            f"{worst['date']} 表内 {worst['table_rows']} 行 / 在市 "
            f"{worst['active_codes']} 只，缺 {worst['missing']} 笔、"
            f"{worst['ratio']:.1%}）：{detail}{more}；"
            f'告警线 占比 >{warn_ratio:.0%} 或 缺行 >{warn_count} 笔。'
            '这些日子的涨跌停判定会回退按板块/ST 估算，收益可能被高估或低估；'
            '请查 meta/limit/daily 当日缺行原因（停牌表 / ST 面板 / 行情缺口）'
            '并复跑 limit_daily。')
    return {
        'lookback': len(days),
        'thresholds': {'ratio': warn_ratio, 'count': warn_count},
        'days': rows,
        'violations': violations,
        'message': message,
    }
