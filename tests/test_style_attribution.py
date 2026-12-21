"""类 Barra 自建风格模型归因的单测（纯合成数据，不读 data/）。

覆盖三件事：
1. 因子收益估计是 √市值加权而非等权（符号与数值双重判定）；
2. 组合分解逐日闭合，累计差额有显式字段；
3. ``unavailable`` 风格不进回归与贡献合计（不填 0）。
"""
from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from src.risk.style_attribution import (
    MIN_NAMES,
    STYLE_FACTOR_PREFIX,
    attribute_portfolio,
    estimate_factor_returns,
    prepare_universe,
)
from src.risk.style_exposure import STYLE_COLUMNS, StyleExposureResult

DAY_ONE = date(2024, 1, 2)
DAY_TWO = date(2024, 1, 3)
DAY_THREE = date(2024, 1, 4)


def _panel(rows: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema={
        'date': pl.Date, 'ts_code': pl.Utf8, 'ret': pl.Float64,
        'industry_l1': pl.Utf8, 'circ_mv': pl.Float64,
    })


def _exposure_frame(panel: pl.DataFrame, values: dict[str, float],
                    day: date | None = None) -> pl.DataFrame:
    """把某些风格列填成常数，其余列整列 null（模拟 unavailable）。"""
    frame = panel.select('date', 'ts_code').unique()
    if day is not None:
        frame = frame.filter(pl.col('date') == day)
    exprs = []
    for column in STYLE_COLUMNS.values():
        if column in values:
            exprs.append(pl.lit(values[column], dtype=pl.Float64).alias(column))
        else:
            exprs.append(pl.lit(None, dtype=pl.Float64).alias(column))
    return frame.with_columns(exprs)


def _weighted_panel() -> pl.DataFrame:
    """行业 A 内 20 只重仓（√市值 10，收益 +1%）+ 20 只轻仓（√市值 1，收益 -1%）。"""
    rows = [
        {'date': DAY_ONE, 'ts_code': f'A{i:02d}', 'ret': 0.01,
         'industry_l1': 'A', 'circ_mv': 100.0} for i in range(20)
    ]
    rows += [
        {'date': DAY_ONE, 'ts_code': f'A{i:02d}', 'ret': -0.01,
         'industry_l1': 'A', 'circ_mv': 1.0} for i in range(20, 40)
    ]
    rows += [
        {'date': DAY_ONE, 'ts_code': f'B{i:02d}', 'ret': 0.0,
         'industry_l1': 'B', 'circ_mv': 1.0} for i in range(10)
    ]
    return _panel(rows)


def test_factor_return_is_sqrt_mv_weighted():
    panel, stats = prepare_universe(_weighted_panel(), min_list_trading_days=0)
    assert stats['in_universe'] == 50
    exposures = _exposure_frame(panel, {'local_style_value': 0.0}, DAY_ONE)
    result = estimate_factor_returns(panel, exposures)

    daily = result.daily.filter(pl.col('date') == DAY_ONE)
    beta = {row['factor']: row['return'] for row in daily.iter_rows(named=True)}
    weighted_mean = (20 * 10.0 * 0.01 + 20 * 1.0 * -0.01) / (20 * 10.0 + 20 * 1.0)
    assert beta['industry:A'] == pytest.approx(weighted_mean, rel=1e-10)
    assert beta['industry:A'] > 0.0  # 等权口径会得到 0，符号可区分
    assert beta['industry:B'] == pytest.approx(0.0, abs=1e-12)
    assert result.used_styles == ('local_style_value',)
    assert set(result.excluded_styles) == set(STYLE_COLUMNS.values()) - {
        'local_style_value'}
    assert daily['n_obs'].unique().to_list() == [50]


def test_unavailable_style_excluded_not_zero_filled():
    panel, _ = prepare_universe(_weighted_panel(), min_list_trading_days=0)
    frame = _exposure_frame(panel, {'local_style_value': 0.0}, DAY_ONE)
    status = {column: ('ok' if column == 'local_style_value' else 'unavailable')
              for column in STYLE_COLUMNS.values()}
    result = estimate_factor_returns(
        panel, StyleExposureResult(frame=frame, status=status, coverage=pl.DataFrame()))

    factors = set(result.daily['factor'].to_list())
    assert f'{STYLE_FACTOR_PREFIX}local_style_growth' not in factors
    assert 'local_style_growth' in result.excluded_styles
    assert result.used_styles == ('local_style_value',)
    # 未填 0：设计矩阵里没有该列，日度因子表也就不会出现该因子
    assert not any(name.endswith('local_style_growth') for name in factors)


def test_factor_returns_require_universe_marker():
    panel = _weighted_panel()
    exposures = _exposure_frame(panel, {'local_style_value': 0.0})
    with pytest.raises(ValueError, match='in_universe'):
        estimate_factor_returns(panel, exposures)


def _multi_day_panel() -> pl.DataFrame:
    rows = []
    for day, shift in ((DAY_ONE, 0.0), (DAY_TWO, 0.001), (DAY_THREE, -0.002)):
        for index in range(40):
            industry = 'A' if index < 20 else 'B'
            rows.append({
                'date': day,
                'ts_code': f'{industry}{index:02d}',
                'ret': (0.002 if industry == 'A' else -0.001) + shift,
                'industry_l1': industry,
                'circ_mv': 50.0 + index,
            })
    return _panel(rows)


def test_attribution_closes_daily_and_records_compounding_gap():
    panel, _ = prepare_universe(_multi_day_panel(), min_list_trading_days=0)
    # 风格暴露在行业内逐票不同，避免与行业哑变量完全共线
    exposures = (panel.select('date', 'ts_code').unique()
                 .with_columns(
                     (pl.col('ts_code').str.slice(1).cast(pl.Int64) % 7 / 7.0)
                     .alias('local_style_value'),
                     *[pl.lit(None, dtype=pl.Float64).alias(column)
                       for column in STYLE_COLUMNS.values()
                       if column != 'local_style_value']))
    factors = estimate_factor_returns(panel, exposures)
    assert factors.daily.height > 0

    codes = panel['ts_code'].unique().to_list()
    weight = 1.0 / len(codes)
    weights = pl.DataFrame(
        {'date': [DAY_ONE] * len(codes), 'ts_code': codes,
         'weight': [weight] * len(codes)},
        schema={'date': pl.Date, 'ts_code': pl.Utf8, 'weight': pl.Float64})
    result = attribute_portfolio(weights, panel, exposures, factors)

    assert result.closure_error <= 1e-12
    residual = (result.daily['industry_contrib'] + result.daily['style_contrib']
                + result.daily['specific'] - result.daily['portfolio_return']).abs()
    assert residual.max() <= 1e-12
    assert result.daily.height == 3
    last = result.cumulative.row(-1, named=True)
    assert last['compounding_gap'] == pytest.approx(
        last['cum_attributed'] + last['cum_specific']
        - last['cum_portfolio_return'], abs=1e-12)
    growth_row = result.styles.filter(
        pl.col('factor').str.contains('local_style_growth'))
    assert growth_row.is_empty()
    assert 'local_style_growth' in result.excluded_styles
    assert any('不填 0' in note for note in result.notes)


def test_min_names_days_are_skipped_and_recorded():
    panel, _ = prepare_universe(_weighted_panel(), min_list_trading_days=0)
    exposures = _exposure_frame(panel, {'local_style_value': 0.0}, DAY_ONE)
    result = estimate_factor_returns(panel, exposures, min_names=MIN_NAMES + 21)
    assert result.daily.is_empty()
    assert result.skipped_days == (DAY_ONE,)


def test_constant_and_collinear_styles_dropped_not_crash():
    """全常量和强共线的风格列当日剔除：不抛 LinAlgError，也不产出该因子。"""
    panel, _ = prepare_universe(_weighted_panel(), min_list_trading_days=0)
    exposures = (panel.select('date', 'ts_code').unique()
                 .with_columns(
                     (pl.col('ts_code').str.slice(1).cast(pl.Int64) / 40.0)
                     .alias('local_style_value'),
                     pl.lit(5.0, dtype=pl.Float64).alias('local_style_size'),
                     *[pl.lit(None, dtype=pl.Float64).alias(column)
                       for column in STYLE_COLUMNS.values()
                       if column not in ('local_style_value', 'local_style_size')]))
    exposures = exposures.with_columns(
        pl.col('local_style_value').alias('local_style_momentum'))
    result = estimate_factor_returns(panel, exposures)

    factors = set(result.daily['factor'].to_list())
    assert f'{STYLE_FACTOR_PREFIX}local_style_value' in factors
    assert f'{STYLE_FACTOR_PREFIX}local_style_size' not in factors
    assert {'local_style_size', 'local_style_momentum'} <= set(result.degraded_styles)


def test_string_dates_in_positions_are_normalized():
    panel, _ = prepare_universe(_multi_day_panel(), min_list_trading_days=0)
    exposures = _exposure_frame(panel, {'local_style_value': 0.25})
    factors = estimate_factor_returns(panel, exposures)
    codes = panel['ts_code'].unique().to_list()
    weight = 1.0 / len(codes)
    weights = pl.DataFrame({
        'date': [DAY_ONE.isoformat()] * len(codes),
        'code': codes,
        'weight': [weight] * len(codes),
    })
    assert weights.schema['date'] == pl.Utf8
    result = attribute_portfolio(weights, panel, exposures, factors)
    assert result.daily.height == 3
    assert result.closure_error <= 1e-12
