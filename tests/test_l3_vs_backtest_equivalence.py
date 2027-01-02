"""L3 流水线与既有回测引擎的等价性回归（定向、短样本）。

对应交叉验证工具 ``tools/l3_vs_backtest_equivalence.py``：同一份 OHLCV、
同一条 MA20 择时规则，既有 ``PortfolioBacktestEngine`` 与 ``l3_execution``
必须产出逐笔一致的成交、逐窗一致的净收益、可加总一致的累计收益。
"""
from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import polars as pl
import pytest

from tools.l3_vs_backtest_equivalence import run_case


def _synthetic_frame(days: int = 160) -> tuple[pl.DataFrame, list[date]]:
    index = np.arange(days, dtype=float)
    close = 100.0 + 8.0 * np.sin(index / 9.0) + 0.05 * index
    dates: list[date] = []
    current = date(2023, 1, 2)
    while len(dates) < days:
        if current.weekday() < 5:
            dates.append(current)
        current += timedelta(days=1)
    frame = pl.DataFrame({
        'date': dates,
        'open': close * 0.999,
        'high': close * 1.004,
        'low': close * 0.996,
        'close': close,
        'volume': np.full(days, 1_000_000.0),
    })
    return frame, dates


def test_l3_matches_existing_engine_on_same_strategy():
    frame, dates = _synthetic_frame()
    report = run_case(frame, '510050.SH', dates[0].isoformat(),
                      dates[30].isoformat(), dates[-1].isoformat())

    assert report['status'] == 'ok', report['failed_sections']
    trades = report['comparison']['trades']
    assert trades['ok'] is True
    assert trades['l3_count'] == trades['engine_count']
    assert trades['l3_count'] > 0, '样本未触发成交，等价性断言无意义'
    assert trades['price_max_abs_diff'] == 0.0
    assert trades['shares_max_abs_diff'] == 0.0
    assert trades['cost_max_abs_diff'] == 0.0

    returns = report['comparison']['returns']
    assert returns['ok'] is True
    assert returns['windows'] > 0
    assert returns['below_minus_100pct'] == []
    # eb692043 收口唯一口径：净值逐点对拍已在 execute 内不变量断言（<1e-9），
    # compare 不再重复实现，这里对拍链式复利与引擎净值的口径残差
    aggregate = report['comparison']['aggregate']
    assert abs(aggregate['cumulative']['chain_vs_engine_pp']) <= 1e-9
    assert abs(aggregate['turnover']['diff']) <= 1e-12

    drawdown = aggregate['max_drawdown']
    # 收盘盯市后 L3 与引擎回撤应在浮点噪声内一致（目标 ≤0.05pp）
    assert abs(drawdown['diff_pp']) <= 0.05
    assert drawdown['diff_pp'] == pytest.approx(0.0, abs=1e-9)
    # 旧开→开口径仍保留对照，且确实与收盘盯市不同，证明改动不是空操作
    assert abs(drawdown['additive_diff_pp_legacy']) > 1e-3
    assert abs(drawdown['diff_pp']) < abs(drawdown['additive_diff_pp_legacy']) / 10
    assert abs(drawdown['l3_close_mark'] - drawdown['engine_close_mark']) <= 0.05
    assert drawdown['l3_close_mark_final_equity'] == pytest.approx(
        aggregate['cumulative']['engine_final_equity'], abs=1e-12)
