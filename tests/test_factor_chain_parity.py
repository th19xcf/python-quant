"""两条因子评估链的同参数对拍守护用例。

判决链路 A = ``src/alpha/evaluation/factor_analysis.py``；探索链路 B =
``src/quant/factor_ic/``。默认口径必须一致：21 日网格、hfq 开盘 T+1 买 →
T+22 卖、min_obs=5、排序域「因子非空全域」、分桶 ``ceil(rank·q/n)``。
任一侧算法或默认参数漂移，下面的对拍即红。

样本为固定随机种子合成的短面板（36 期 × 1,200 只），不读 ``data/``，
整条用例秒级完成；1e-12 容差是守卫本身，不得放宽。
"""

from __future__ import annotations

import inspect

import numpy as np
import pandas as pd
import pytest

from src.alpha.evaluation.factor_analysis import (
    FactorAnalysisConfig,
    compute_information_coefficient,
    compute_quantile_returns,
    long_short_spread,
)
from src.quant.factor_ic import FactorICConfig, analyze_factor_ic
from src.quant.factor_ic.layers import RANK_DOMAINS, build_layer_portfolios

SEED = 20261227
PERIODS = 36
HORIZON = 21
N_CODES = 1200
QUANTILES = 5
TOLERANCE = 1e-12


def _synthetic_grid() -> tuple[pd.DataFrame, pd.DataFrame, pd.DatetimeIndex]:
    """固定种子合成 21 日网格：因子宽表、开盘→开盘前向收益、网格日期。"""
    rng = np.random.default_rng(SEED)
    n_days = HORIZON * (PERIODS - 1) + HORIZON + 2
    calendar = pd.bdate_range('2021-01-04', periods=n_days)
    codes = [f'{index + 1:06d}.SZ' for index in range(N_CODES)]
    open_wide = pd.DataFrame(
        np.exp(np.cumsum(rng.normal(0.0, 0.02, size=(n_days, N_CODES)), axis=0)),
        index=calendar, columns=codes) * 10.0
    grid = pd.DatetimeIndex(calendar[::HORIZON][:PERIODS])
    # 判决口径：信号日 t 的 T+1 开盘买、持有 21 个交易日后 T+22 开盘卖
    forward = open_wide.shift(-(HORIZON + 1)) / open_wide.shift(-1) - 1.0
    forward = forward.reindex(grid)
    forward.index.name = 'date'
    forward.columns.name = 'code'
    factor = pd.DataFrame(
        rng.normal(size=(PERIODS, N_CODES)), index=grid, columns=codes)
    # 2% 缺失：验证排序域是「因子非空全域」而非「因子∩收益」
    factor = factor.mask(rng.random(size=factor.shape) < 0.02)
    factor.index.name = 'date'
    factor.columns.name = 'code'
    return factor, forward, grid


def _to_long(frame: pd.DataFrame, name: str) -> pd.DataFrame:
    """宽表 → date / code / name 长表（NaN 不入表，等价于缺失）。"""
    long = frame.rename_axis(index='date', columns='code').stack()
    return long.rename(name).reset_index()


def _compare(left: pd.Series, right: pd.Series,
             index: pd.DatetimeIndex) -> tuple[float, int]:
    """对齐到同一网格后返回（最大绝对差，NaN 位置不一致的期数）。"""
    lhs = left.reindex(index)
    rhs = right.reindex(index)
    mismatched = int((lhs.isna() != rhs.isna()).sum())
    both = lhs.notna() & rhs.notna()
    if not both.any():
        return 0.0, mismatched
    diff = float(np.max(np.abs(lhs[both].to_numpy(dtype=float)
                               - rhs[both].to_numpy(dtype=float))))
    return diff, mismatched


def test_two_chains_agree_on_same_grid() -> None:
    """同因子、同窗口、同参数下两链 IC / 分层 / 多空逐期一致（≤1e-12）。"""
    factor_wide, forward_wide, grid = _synthetic_grid()
    config = FactorICConfig(quantiles=QUANTILES, return_mode='given')

    result = analyze_factor_ic(
        _to_long(factor_wide, 'factor'), _to_long(forward_wide, 'ret'),
        config=config)

    a_ic = compute_information_coefficient(factor_wide, forward_wide, 'pearson')
    a_rank_ic = compute_information_coefficient(
        factor_wide, forward_wide, 'spearman')
    a_daily, _assigned = compute_quantile_returns(
        factor_wide, forward_wide, QUANTILES)
    a_long_short = long_short_spread(a_daily, QUANTILES)

    for column, a_series in (('ic', a_ic), ('rank_ic', a_rank_ic)):
        diff, mismatched = _compare(a_series, result.ic_daily[column], grid)
        assert mismatched == 0, f'{column} NaN 位置不一致：{mismatched} 期'
        assert diff <= TOLERANCE, f'{column} 最大绝对差 {diff:.3e} 超过 1e-12'

    for quantile in range(1, QUANTILES + 1):
        diff, mismatched = _compare(
            a_daily[quantile], result.layer_daily[f'layer_{quantile}'], grid)
        assert mismatched == 0, f'Q{quantile} NaN 位置不一致：{mismatched} 期'
        assert diff <= TOLERANCE, f'Q{quantile} 最大绝对差 {diff:.3e} 超过 1e-12'

    diff, mismatched = _compare(
        a_long_short, result.layer_daily['long_short'], grid)
    assert mismatched == 0, f'多空 NaN 位置不一致：{mismatched} 期'
    assert diff <= TOLERANCE, f'多空最大绝对差 {diff:.3e} 超过 1e-12'


def test_default_config_matches_decision_chain() -> None:
    """B 的默认参数等于 A：5 分层、min_obs=5、因子非空全域、252/period_days。"""
    b_config = FactorICConfig()
    a_config = FactorAnalysisConfig(factor_column='factor')

    assert b_config.quantiles == a_config.quantiles == 5
    assert b_config.min_obs == 5
    assert b_config.legacy is False
    assert b_config.annualization == 252
    assert b_config.period_days == 1
    # 排序域默认「因子非空全域」：非 legacy + 分层入口默认 rank_domain='factor'
    default_rank_domain = inspect.signature(
        build_layer_portfolios).parameters['rank_domain'].default
    assert default_rank_domain == 'factor'
    assert RANK_DOMAINS == ('factor', 'valid')
    # 年化按 252/period_days 折算：21 日网格 periods_per_year = 12
    assert b_config.annualization / b_config.period_days == 252.0
    grid_config = FactorICConfig(period_days=HORIZON)
    assert grid_config.annualization / grid_config.period_days == 12.0


def test_legacy_branch_still_annualizes_one_day_per_period() -> None:
    """``--legacy`` 分支仍按「每期 = 1 交易日 × 252」折算，不受 period_days 影响。"""
    dates = pd.bdate_range('2024-01-02', periods=4)
    codes = [f'{index:06d}' for index in range(12)]
    rng = np.random.default_rng(SEED)
    factor = pd.DataFrame(
        np.arange(len(codes), dtype=float)[None, :]
        + rng.normal(0.0, 0.05, size=(len(dates), len(codes))),
        index=dates, columns=codes)
    ret = pd.DataFrame(
        rng.normal(0.002, 0.01, size=(len(dates), len(codes))),
        index=dates, columns=codes)

    result = analyze_factor_ic(
        _to_long(factor, 'factor'), _to_long(ret, 'ret'),
        config=FactorICConfig(legacy=True, period_days=HORIZON))

    series = result.layer_daily['long_short'].dropna()
    assert len(series) >= 2
    expected = float((1.0 + series).prod()) ** (252.0 / len(series)) - 1.0
    assert result.long_short['ann_return'] == pytest.approx(
        expected, rel=0.0, abs=1e-12)
