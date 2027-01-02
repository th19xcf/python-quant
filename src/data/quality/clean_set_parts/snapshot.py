#!/usr/bin/env python3

"""快照纯计算段：``build_snapshot`` 的准入明细组装与时间序列汇总块。

从 ``src.data.quality.clean_set``（门面）拆出的第三步：两个函数体逐字搬移，
门面按名再导出，``build_snapshot`` 的调用顺序与产物落盘顺序不变。本模块不做
IO、不碰缓存、不持有模块级可变状态：宿主（``EligibilityEngine``）由调用方传入，
这里只读它的 ``codes`` / ``layer_at`` / ``eligible`` 接口。
"""

from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING, Any

import polars as pl

from src.data.quality.clean_set_parts.eligibility import VIEWS

if TYPE_CHECKING:
    from src.data.quality.clean_set import EligibilityEngine

#: 横截面打分的可用下限：10 分组每组约 30 只；低于 300 只时分组内样本过少，
#: 因子 IC / 分层收益的置信区间会显著变宽。该值可按研究口径调整。
MIN_CROSS_SECTION = 300

#: 月末采样中连续满足下限的月数
MIN_STREAK_MONTHS = 12


def snapshot_frame(engine: EligibilityEngine, as_of_date: date) -> pl.DataFrame:
    """逐只逐视图组装某日准入明细（纯计算，不落盘）。"""
    rows = []
    for code, info in engine.codes.items():
        layer = engine.layer_at(code, as_of_date)
        for view in VIEWS:
            ok, reasons = engine.eligible(code, as_of_date, view)
            rows.append({
                'as_of': as_of_date,
                'view': view,
                'data_type': info.data_type,
                'ts_code': code,
                'eligible': ok,
                'reasons': reasons,
                'layer': layer,
                'rows': info.rows,
                'start': info.start,
                'end': info.end,
            })
    snapshot = pl.DataFrame(rows)
    return snapshot


def timeline_block(timeline_rows: list[dict[str, Any]]) -> dict[str, Any]:
    """月末时间序列的汇总块：月份数、首末日与横截面下限的首达月份。"""
    stock_series = [(r['date'], r['strict_stock']) for r in timeline_rows]
    adequate = None
    for idx, (d, count) in enumerate(stock_series):
        if count < MIN_CROSS_SECTION:
            continue
        window = stock_series[idx:idx + MIN_STREAK_MONTHS]
        if len(window) < MIN_STREAK_MONTHS:
            break
        if all(c >= MIN_CROSS_SECTION for _, c in window):
            adequate = d
            break
    block = {
        'empty': False,
        'months': len(timeline_rows),
        'first_date': timeline_rows[0]['date'] if timeline_rows else None,
        'last_date': timeline_rows[-1]['date'] if timeline_rows else None,
        'min_cross_section': MIN_CROSS_SECTION,
        'min_streak_months': MIN_STREAK_MONTHS,
        'strict_stock_adequate_from': adequate,
        'strict_stock_first_300': next(
            (d for d, c in stock_series if c >= MIN_CROSS_SECTION), None
        ),
        'standard_stock_first_300': next(
            (r['date'] for r in timeline_rows if r['standard_stock'] >= MIN_CROSS_SECTION),
            None
        ),
    }
    return block
