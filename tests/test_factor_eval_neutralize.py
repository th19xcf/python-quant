"""因子评估中性化接线：none 口径不变、三种模式数值性质、缺件显式失败。"""

from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import polars as pl
import pytest

from src.quant.factor_lib import evaluate
from src.quant.factor_lib.registry import FactorSpec

STYLES = evaluate.NEUTRALIZE_STYLE_COLUMNS
STYLE_LOADINGS = np.array([0.8, -0.5, 0.3, 0.2, 0.6, -0.4, 0.25, 0.15, -0.3, 0.45])


def _exposed_frame(rows_per_group: int = 25, n_ind: int = 8,
                   days: int = 40) -> pl.DataFrame:
    """行业均值 + lnMV + 十风格都带真实载荷的合成截面（用于验证残差性质）。"""
    rng = np.random.default_rng(20261223)
    records = []
    for day in range(days):
        for industry in range(n_ind):
            for stock in range(rows_per_group):
                ln_mv = float(rng.normal())
                styles = rng.normal(size=len(STYLES))
                signal = (industry * 2.5 + 1.5 * ln_mv
                          + float(styles @ STYLE_LOADINGS) + float(rng.normal(0, 0.3)))
                record = {
                    'date': date(2024, 1, 1) + timedelta(days=day),
                    'ts_code': f'{industry:02d}{stock:03d}.SZ',
                    'ind_code': f'IND{industry:02d}',
                    'ln_mv': ln_mv,
                    'sig': signal,
                }
                for name, value in zip(STYLES, styles, strict=True):
                    record[name] = float(value)
                records.append(record)
    return pl.DataFrame(records)


def _within_corr(frame: pl.DataFrame, column: str) -> float:
    """因子残差与控制变量在「当日 × 行业」内的相关（先组内去均值再合并计算）。"""
    keys = ['date', 'ind_code']
    corr = frame.select(
        pl.corr(pl.col('sig') - pl.col('sig').mean().over(keys),
                pl.col(column) - pl.col(column).mean().over(keys))).item()
    return float(corr)


def _max_abs_daily_corr(frame: pl.DataFrame, columns: list[str]) -> float:
    """逐日截面相关 ``max_d max_c |corr(sig, c)|``（逐日 OLS 的残差正交判据）。"""
    daily = frame.group_by('date').agg(
        [pl.corr('sig', column).alias(column) for column in columns])
    worst = 0.0
    for column in columns:
        worst = max(worst, float(daily[column].abs().max()))
    return worst


def _panel(stocks: int = 8, rows: int = 240) -> pl.DataFrame:
    """满足评估列契约的合成面板（用于 evaluate_all 的既有口径快照）。"""
    dates = [date(2021, 1, 4) + timedelta(days=i) for i in range(rows)]
    rng = np.random.default_rng(20261103)
    frames = []
    for code in range(stocks):
        drift = 0.001 * (code + 1)
        close = 10.0 * np.cumprod(1.0 + drift + rng.normal(0.0, 0.01, rows))
        frames.append(pl.DataFrame({
            'date': dates,
            'ts_code': [f'{code:06d}.SZ'] * rows,
            'open': close.tolist(),
            'next_tradable': [True] * rows,
        }))
    return pl.concat(frames).sort(['ts_code', 'date'])


def _eval_inputs() -> tuple[pl.DataFrame, pl.DataFrame, FactorSpec, evaluate.EvalConfig]:
    panel = _panel()
    values = panel.select(['date', 'ts_code', 'next_tradable', 'open']).rename(
        {'open': 'sig'})
    spec = FactorSpec(name='sig', category='test', expression='open',
                      dependencies='open', direction='+', source='test',
                      status='verified', lookback=1,
                      builder=lambda frame: frame['open'])
    config = evaluate.EvalConfig(horizon=2, n_groups=3, min_names=6, min_periods=6)
    return panel, values, spec, config


def test_default_none_keeps_legacy_metrics_bitwise():
    """默认 none：与不传参数、与直接调 evaluate_factor 的既有口径逐位一致。"""
    panel, values, spec, config = _eval_inputs()
    legacy = evaluate.evaluate_all(values, panel, config, [spec])
    out, manifest = evaluate.evaluate_all(values, panel, config, [spec],
                                          neutralize='none', return_manifest=True)
    # excess_dsr 内部含随机零分布抽样，不作比对；其余主指标与既有路径一致到 1e-12
    assert legacy['n_periods'][0] == out['n_periods'][0]
    for column in ('mean_ic', 'ic_std', 'icir', 'icir_annual', 't_stat',
                   'q1_mean', 'q5_mean', 'q5_minus_q1', 'monotonicity', 'turnover',
                   'ls_gross_cum', 'ls_net_cum', 'ls_net_sharpe'):
        assert abs(legacy[column][0] - out[column][0]) <= 1e-12, column
    assert legacy.columns == out.columns
    fwd = evaluate.forward_returns(panel, config.horizon)
    dates = evaluate.rebalance_dates(panel, config.horizon)
    direct = evaluate.evaluate_factor(values, fwd, spec, config, dates,
                                      evaluate.cost_rates())
    # group_by 聚合顺序在不同调用间不保证一致，nanmean 求和顺序会带来末位差异，
    # 因此与上面对 evaluate_all 的比对同样用 1e-12 容差
    assert abs(direct['mean_ic'] - out['mean_ic'][0]) <= 1e-12
    untouched, _ = evaluate.apply_neutralization(values, neutralize='none')
    assert untouched.equals(values)
    assert manifest['mode'] == 'none'
    assert manifest['controls'] == []
    assert manifest['universe']['n_codes'] == values['ts_code'].n_unique()
    assert manifest['universe']['n_rows'] == values.height
    assert manifest['factors'] == 1


def test_industry_mv_zeroes_industry_means_and_mv_leak():
    """industry_mv：行业组内均值≈0，且残差与 lnMV 的行业内相关≈0。"""
    frame = _exposed_frame()
    out, manifest = evaluate.apply_neutralization(
        frame, neutralize='industry_mv', columns=['sig'])
    group_mean = out.select(
        pl.col('sig').mean().over(['date', 'ind_code']).abs().max()).item()
    assert group_mean < 1e-10
    assert abs(_within_corr(out, 'ln_mv')) < 1e-10
    assert manifest['controls'] == ['ind_code', 'ln_mv']
    assert manifest['universe']['n_rows'] == frame.height


def test_style_mode_rejects_missing_exposure_panel():
    """缺风格列 / 整列全空 / 整日缺列 / 模式非法：一律显式报错，不静默退回 none。"""
    frame = _exposed_frame()
    with pytest.raises(ValueError, match=STYLES[0]):
        evaluate.apply_neutralization(frame.drop(STYLES[0]),
                                      neutralize='industry_mv_style', columns=['sig'])
    blank = frame.with_columns(pl.lit(None, dtype=pl.Float64).alias(STYLES[-1]))
    with pytest.raises(ValueError, match='全为空'):
        evaluate.apply_neutralization(blank, neutralize='industry_mv_style',
                                      columns=['sig'])
    last_day = frame['date'].max()
    one_blank_day = frame.with_columns(
        pl.when(pl.col('date') == last_day).then(None).otherwise(pl.col(STYLES[2]))
        .alias(STYLES[2]))
    with pytest.raises(ValueError, match='整日为空'):
        evaluate.apply_neutralization(one_blank_day, neutralize='industry_mv_style',
                                      columns=['sig'])
    with pytest.raises(ValueError, match='未知中性化模式'):
        evaluate.apply_neutralization(frame, neutralize='industry_style',  # type: ignore[arg-type]
                                      columns=['sig'])


def test_style_mode_residual_orthogonal_to_controls():
    """industry_mv_style：逐日截面 OLS 后残差对 lnMV 与十风格逐日相关 < 1e-8。

    当日行数不足 ``min_obs`` 的整日保留原值并记入 manifest 的 ``skipped_rows``。
    """
    frame = _exposed_frame()
    thin_day = date(2024, 1, 1) + timedelta(days=40)
    thin = frame.filter(pl.col('date') == frame['date'].min()).head(5).with_columns(
        pl.lit(thin_day).alias('date'))
    frame = pl.concat([frame, thin], how='vertical')
    out, manifest = evaluate.apply_neutralization(
        frame, neutralize='industry_mv_style', columns=['sig'])
    assert manifest['style_method'] == 'cross_section_ols'
    assert manifest['skipped_rows'] == thin.height == 5
    assert manifest['dropped_columns'] == {}
    assert manifest['design_columns'][0] == 'intercept'
    assert manifest['design_columns'][1] == 'ind_code#dummies(excl. baseline)'
    assert len(manifest['style_columns']) == len(STYLES) == 10
    assert manifest['controls'] == ['ind_code', 'ln_mv', *STYLES]
    full_days = out.filter(pl.col('date') != thin_day)
    group_mean = full_days.select(
        pl.col('sig').mean().over(['date', 'ind_code']).abs().max()).item()
    assert group_mean < 1e-10  # 行业哑变量被吸收，组内均值归零
    assert _max_abs_daily_corr(full_days, ['ln_mv', *STYLES]) < 1e-8
    kept = out.filter(pl.col('date') == thin_day)['sig'].to_list()
    assert kept == thin['sig'].to_list()  # 样本不足的当日保留原值


def test_style_mode_solves_with_near_collinear_styles():
    """两列风格近乎完全相关时仍走 lstsq 出解，不抛错且残差仍与控制列正交。"""
    frame = _exposed_frame()
    frame = frame.with_columns(
        (pl.col(STYLES[0]) + 1e-6 * pl.col(STYLES[3])).alias(STYLES[1]))
    out, manifest = evaluate.apply_neutralization(
        frame, neutralize='industry_mv_style', columns=['sig'])
    assert manifest['style_method'] == 'cross_section_ols'
    assert out['sig'].is_not_null().all()
    assert _max_abs_daily_corr(out, ['ln_mv', *STYLES]) < 1e-8
