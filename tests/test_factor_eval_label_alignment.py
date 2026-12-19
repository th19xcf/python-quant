"""标签口径与重叠样本显著性的回归用例。

覆盖两类历史缺陷：
1. 旧标签用 close→close，把入场时点放在 t 日收盘，比回测撮合（t+1 开盘）多拿
   一天信息；现口径必须 ``open[t+1+h]/open[t+1]-1``。
2. 旧 t 值按独立样本算，重叠 h 日标签下 IC 序列自相关，t 被系统性放大；
   现口径用 Newey-West（Bartlett 核，lag=h-1）HAC 标准误。
"""

from __future__ import annotations

import numpy as np
import polars as pl
import pytest

from src.advice.factor_eval import (
    _ic_stats,
    add_forward_returns,
    evaluate_factor,
)


def _price_frame(codes: int = 2, days: int = 8) -> pl.DataFrame:
    rows: list[dict] = []
    for index in range(codes):
        base = 10.0 * (index + 1)
        for day in range(days):
            rows.append({
                'date': day,
                'ts_code': f'{index:03d}.SZ',
                'open': base + day,
                # 收盘价刻意远离开盘价：若标签回退到 close→close，断言会失败
                'close': base * 10.0 + day,
            })
    return pl.DataFrame(rows)


def test_label_enters_next_open_and_exits_h_days_later_open() -> None:
    """t 日标签 = open[t+1+h] / open[t+1] - 1（T+1 开盘入场）。"""
    out = add_forward_returns(_price_frame(), [1, 2]).sort(['ts_code', 'date'])
    one = out.filter(pl.col('ts_code') == '000.SZ')

    opens = one['open'].to_list()
    for horizon in (1, 2):
        labels = one[f'fwd_{horizon}'].to_list()
        for day in range(len(labels)):
            entry = day + 1
            exit_ = day + 1 + horizon
            if exit_ >= len(opens):
                assert labels[day] is None
                continue
            expected = opens[exit_] / opens[entry] - 1.0
            assert labels[day] == pytest.approx(expected), (horizon, day)

    # 与旧 close→close 口径必须不同（close≠open 且入场日不同）
    closes = one['close'].to_list()
    old_style = closes[1] / closes[0] - 1.0
    assert one['fwd_1'][0] != pytest.approx(old_style)


def test_label_requires_open_column() -> None:
    """缺开盘价必须显式报错，禁止静默回退到 close 口径。"""
    frame = _price_frame().drop('open')
    with pytest.raises(ValueError, match='开盘价'):
        add_forward_returns(frame, [1])


def _autocorrelated_ic(values: int = 120, phi: float = 0.8,
                       seed: int = 20261219) -> pl.DataFrame:
    """构造自相关 IC 序列：等价于重叠 h 日标签下相邻交易日共享 h-1 天收益。"""
    rng = np.random.default_rng(seed)
    shocks = rng.normal(0.0, 0.02, values)
    series = np.zeros(values)
    for index in range(1, values):
        series[index] = phi * series[index - 1] + shocks[index]
    series += 0.05  # 正 IC，保证均值不为 0
    return pl.DataFrame({'date': list(range(values)), 'ic': series})


def test_overlap_adjusted_t_stat_is_smaller() -> None:
    """正自相关 IC 序列：HAC t 必须小于朴素 t，p 相应变大。"""
    ic = _autocorrelated_ic()
    _, _, _, _, t_naive, p_naive = _ic_stats(ic, hac_lag=0)
    _, _, _, _, t_hac, p_hac = _ic_stats(ic, hac_lag=4)

    assert t_naive > 0
    assert t_hac < t_naive
    assert p_hac > p_naive


def test_evaluate_factor_wires_hac_lag_from_horizon() -> None:
    """评估入口的 HAC 滞后阶 = horizon-1，且确有调整（非朴素 t 复用）。"""
    rng = np.random.default_rng(7)
    codes, days = 40, 120
    drift = np.linspace(-0.002, 0.002, codes)
    state = np.zeros(codes)
    price = np.full(codes, 20.0)
    rows: list[dict] = []
    for day in range(days):
        state = 0.9 * state + rng.normal(0.0, 0.002, codes)
        opened = price
        price = price * (1.0 + drift + state)
        for index in range(codes):
            rows.append({
                'date': day, 'ts_code': f'{index:03d}',
                'open': float(opened[index]), 'close': float(price[index]),
                'signal': float(drift[index]),
            })
    frame = add_forward_returns(pl.DataFrame(rows), [5, 1])
    dates = sorted(frame['date'].unique().to_list())

    metrics = evaluate_factor(frame, 'signal', 'other', 1.0, 5, dates)
    assert metrics.hac_lag == 4
    assert metrics.t_stat != pytest.approx(metrics.t_stat_naive)

    # h=1 无重叠：不调整，HAC 与朴素一致
    single = evaluate_factor(frame, 'signal', 'other', 1.0, 1, dates)
    assert single.hac_lag == 0
    assert single.t_stat == pytest.approx(single.t_stat_naive)
