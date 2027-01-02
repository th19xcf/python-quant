#!/usr/bin/env python3

"""自学习第一阶段：切分、标签、权重学习器与评估器测试。"""

from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import polars as pl
import pytest

from src.quant.learning.config import (
    ADV_COL,
    TOTAL_MV_YI_COL,
    CarryConfig,
    WalkForwardConfig,
)
from src.quant.learning.evaluator import (
    ic_stats,
    quantile_analysis,
    selection_sets,
    simulate_long_only,
    turnover_from_sets,
)
from src.quant.learning.labels import (
    LABEL_COL,
    add_adjusted_prices,
    attach_forward_labels,
)
from src.quant.learning.splits import make_walk_forward_windows
from src.quant.learning.walk_forward import build_learning_report, prepare_panel
from src.quant.learning.weights import ICWeightLearner, RidgeWeightLearner


def _regime_panel(close_a: list[float | None],
                  close_b: list[float | None]) -> pl.DataFrame:
    days = [date(2026, 1, index) for index in range(1, len(close_a) + 1)]
    return pl.concat([
        pl.DataFrame({'ts_code': ['A'] * len(days), 'date': days,
                      'close_hfq': [None if v is None else float(v) for v in close_a]},
                     schema={'ts_code': pl.Utf8, 'date': pl.Date, 'close_hfq': pl.Float64}),
        pl.DataFrame({'ts_code': ['B'] * len(days), 'date': days,
                      'close_hfq': [None if v is None else float(v) for v in close_b]},
                     schema={'ts_code': pl.Utf8, 'date': pl.Date, 'close_hfq': pl.Float64}),
    ])


def test_classify_regimes_fills_only_start_null():
    """合法无值：每只票首个交易日无前值，按 0 收益处理，全样本仍可出标签。"""
    from src.quant.learning.regimes import classify_regimes

    panel = _regime_panel([10.0, 10.5, 10.2, 10.8, 11.0],
                          [20.0, 19.5, 19.8, 20.4, 20.9])
    out = classify_regimes(panel)
    assert out.height == 5
    assert out.columns == ['date', 'vol_pct', 'trend_strength',
                           'regime_vol', 'regime_trend', 'regime']


def test_classify_regimes_raises_on_interior_return_gap():
    """解析失败：首个有效值之后再出现缺失收益，按 0 填充会算错波动，必须抛错。"""
    from src.quant.learning.regimes import classify_regimes

    panel = _regime_panel([10.0, 10.5, None, 10.8, 11.0],
                          [20.0, 19.5, None, 20.4, 20.9])
    with pytest.raises(ValueError, match='缺失'):
        classify_regimes(panel)



def _dates(count: int, start: date = date(2023, 1, 2)) -> list[date]:
    return [start + timedelta(days=index) for index in range(count)]


def _synthetic_panel(n_codes: int = 25, n_days: int = 240,
                     seed: int = 42) -> pl.DataFrame:
    """构造含未来收益可预测关系的合成面板。"""
    rng = np.random.default_rng(seed)
    days = _dates(n_days)
    rows: list[dict[str, object]] = []
    for code_index in range(n_codes):
        code = f'{600000 + code_index:06d}.SH'
        price = 10.0 + code_index
        latent = rng.normal(0, 1, size=n_days)
        lagged = np.roll(latent, 1)
        lagged[0] = 0.0
        for day_index, day in enumerate(days):
            price = max(1.0, price * (1 + 0.0005 * rng.normal()))
            rows.append({
                'ts_code': code,
                'date': day,
                'open': price * 0.999,
                'high': price * 1.01,
                'low': price * 0.99,
                'close': price,
                'pre_close': price * 0.999,
                'volume': 1000.0 + rng.integers(0, 500),
                'amount': 1_000_000.0 + rng.normal(0, 10_000),
                'hfq_factor': 1.0,
                'qfq_factor': 1.0,
                'momentum_1m': float(lagged[day_index]),
                'momentum_3m': float(lagged[day_index] * 0.5),
                'momentum_6m': float(lagged[day_index] * 0.3),
                'momentum_12m': float(lagged[day_index] * 0.2),
            })
    return pl.DataFrame(rows)


def test_walk_forward_embargo_and_purge() -> None:
    config = WalkForwardConfig(horizon=3, train_size=60, test_size=20,
                               embargo=5, min_train_dates=20,
                               min_test_dates=10)
    windows = make_walk_forward_windows(300, config)
    assert windows
    first = windows[0]
    assert first.test_start == first.train_end + 5
    # 训练标签窗口 [t+1, t+1+3] 不得跨入测试窗
    assert first.purged_train_end == min(
        first.test_start - config.horizon - 1, first.train_end)
    assert first.purged_train_end + 1 + config.horizon <= first.test_start + 1
    for previous, current in zip(windows[:-1], windows[1:], strict=True):
        assert current.test_start == previous.test_end


def test_embargo_must_cover_holding_period() -> None:
    with pytest.raises(ValueError):
        WalkForwardConfig(horizon=10, embargo=5)


def test_forward_label_uses_t_plus_one_open() -> None:
    opens = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]
    frame = pl.DataFrame({
        'ts_code': ['000001.SZ'] * len(opens),
        'date': _dates(len(opens)),
        'open_hfq': opens,
    })
    result = attach_forward_labels(frame, horizon=2)
    # t=0: 在 t+1 开盘价 2.0 建仓，t+3 开盘价 4.0 退出 → 4/2 - 1 = 1.0
    assert result['fwd_ret'][0] == pytest.approx(1.0)
    assert result['fwd_ret'][-1] is None


def test_ic_weight_learner_picks_predictive_factor() -> None:
    rng = np.random.default_rng(7)
    rows: list[dict[str, object]] = []
    for day_index in range(120):
        day = _dates(1, start=date(2023, 1, 2))[0] + timedelta(days=day_index)
        signal = rng.normal(size=30)
        noise = rng.normal(size=30)
        for code_index in range(30):
            rows.append({
                'date': day,
                'ts_code': f'{600000 + code_index:06d}.SH',
                'predictive__z': float(signal[code_index]),
                'noise__z': float(noise[code_index]),
                LABEL_COL: float(signal[code_index] * 0.01),
            })
    frame = pl.DataFrame(rows)
    model = ICWeightLearner(half_life=60).fit(
        frame, ['predictive__z', 'noise__z'])
    assert model.coefficients['predictive__z'] > 0
    assert abs(model.coefficients['predictive__z']) > abs(
        model.coefficients.get('noise__z', 0.0))


def test_ridge_learner_recovers_positive_loading() -> None:
    rng = np.random.default_rng(11)
    rows: list[dict[str, object]] = []
    for day_index in range(150):
        day = _dates(1, start=date(2023, 1, 2))[0] + timedelta(days=day_index)
        signal = rng.normal(size=40)
        for code_index in range(40):
            rows.append({
                'date': day,
                'ts_code': f'{600000 + code_index:06d}.SH',
                'signal__z': float(signal[code_index]),
                'noise__z': float(rng.normal()),
                LABEL_COL: float(signal[code_index] * 0.02),
            })
    frame = pl.DataFrame(rows)
    model = RidgeWeightLearner(ridge_lambda=1.0).fit(
        frame, ['signal__z', 'noise__z'])
    assert model.coefficients['signal__z'] > 0


def test_quantile_monotonicity_and_turnover() -> None:
    panel = _synthetic_panel(n_codes=20, n_days=12)
    frame = panel.select(['date', 'ts_code', 'momentum_1m']).rename(
        {'momentum_1m': 'score'})
    frame = frame.with_columns(
        (pl.col('score') * 0.01).alias(LABEL_COL))
    quantiles, monotonicity, long_short = quantile_analysis(
        frame, 'score', n_quantiles=5)
    assert len(quantiles) == 5
    assert monotonicity > 0.9
    assert long_short > 0
    sets = selection_sets(frame, 'score', top_fraction=0.2, rebalance=5)
    assert len(sets) >= 2
    assert 0.0 <= turnover_from_sets(sets) <= 1.0
    assert ic_stats(frame, 'score')['ic_mean'] > 0.9


def test_portfolio_simulation_executes_next_open() -> None:
    config = WalkForwardConfig(horizon=3, train_size=40, test_size=10,
                               embargo=3, min_train_dates=10, min_test_dates=5,
                               top_fraction=0.3)
    panel = add_adjusted_prices(_synthetic_panel(n_codes=12, n_days=60))
    frame = panel.select(['date', 'ts_code', 'momentum_1m']).rename(
        {'momentum_1m': 'score'})
    result = simulate_long_only(panel, frame, config)
    assert result['trades'] >= 1
    assert len(result['equity_curve']) > 0
    assert result['performance']['annual_return'] != 0 or result['total_return']


def test_cost_uses_tiered_market_cap() -> None:
    """接线后按总市值档位计滑点，缺列才退回小盘 30bp 兜底档。"""
    config = WalkForwardConfig(horizon=3, train_size=40, test_size=10,
                               embargo=3, min_train_dates=10, min_test_dates=5,
                               top_fraction=0.3)
    base = add_adjusted_prices(_synthetic_panel(n_codes=12, n_days=60))
    frame = base.select(['date', 'ts_code', 'momentum_1m']).rename(
        {'momentum_1m': 'score'})
    fallback = simulate_long_only(base, frame, config, carry=None)
    assert fallback['trades'] >= 1
    assert fallback['slippage_bp_counts'] == {30: fallback['trades']}

    tiered_panel = base.with_columns([
        pl.lit(800.0).alias(TOTAL_MV_YI_COL),   # 大盘档：15bp
        pl.lit(5.0e8).alias(ADV_COL),
    ])
    tiered = simulate_long_only(tiered_panel, frame, config, carry=None)
    assert tiered['trades'] == fallback['trades']
    assert set(tiered['slippage_bp_counts']) == {15}
    assert tiered['total_cost'] < fallback['total_cost']
    assert tiered['slippage_bp_counts'][15] == tiered['trades']


def test_prepare_panel_adds_regime_and_labels() -> None:
    config = WalkForwardConfig(horizon=5, train_size=80, test_size=30,
                               embargo=5, min_train_dates=20,
                               min_test_dates=10)
    panel = _synthetic_panel(n_codes=20, n_days=200)
    prepared, regimes = prepare_panel(
        panel, ['momentum_1m', 'momentum_3m'], config)
    assert LABEL_COL in prepared.columns
    assert 'regime' in prepared.columns
    assert 'momentum_1m__z' in prepared.columns
    assert regimes.height == prepared['date'].n_unique()
    assert prepared['close_hfq'].is_finite().all()


def test_learning_report_smoke() -> None:
    config = WalkForwardConfig(horizon=3, train_size=60, test_size=20,
                               embargo=4, min_train_dates=20,
                               min_test_dates=8, top_fraction=0.3)
    panel = _synthetic_panel(n_codes=20, n_days=220)
    adds = panel.with_columns([
        (pl.col('momentum_1m') * 0.4 + pl.col('momentum_3m')).alias(
            'momentum_1m'),
    ])
    report = build_learning_report(
        adds, ['momentum_1m', 'momentum_3m', 'momentum_6m', 'momentum_12m'],
        config, title='smoke')
    assert report.windows > 0
    assert report.weight_schemes
    assert report.param_schemes
    assert report.factor_metrics
    assert all(item.n_periods > 0 for item in report.weight_schemes)


def _carry_inputs(n_codes: int = 16, n_days: int = 90
                  ) -> tuple[pl.DataFrame, pl.DataFrame, WalkForwardConfig]:
    """固定排名的合成面板：名单不换手，只考察承接与差额交易机制。"""
    config = WalkForwardConfig(horizon=3, train_size=40, test_size=10,
                               embargo=3, min_train_dates=10, min_test_dates=5,
                               top_fraction=0.25)
    panel = add_adjusted_prices(_synthetic_panel(n_codes=n_codes, n_days=n_days))
    codes = panel['ts_code'].unique().sort().to_list()
    scores = pl.DataFrame({'ts_code': codes,
                           'score': [float(-index) for index in range(len(codes))]})
    panel = panel.join(scores, on='ts_code')
    frame = panel.select(['date', 'ts_code', 'score'])
    return panel, frame, config


def _mean_cash_ratio(result: dict) -> float:
    periods = result['carry_periods']
    ratios = [row['cash_after'] / row['equity_open']
              for row in periods if row['equity_open'] > 0]
    return float(np.mean(ratios)) if ratios else 0.0


def test_carry_default_on_and_legacy_escape_hatch() -> None:
    panel, frame, config = _carry_inputs()
    default = simulate_long_only(panel, frame, config)
    legacy = simulate_long_only(panel, frame, config, carry=None)
    assert default['carry_periods']
    assert 'carry_periods' not in legacy
    assert default['trades'] < legacy['trades']
    assert default['total_cost'] < legacy['total_cost']


def test_carry_reduces_turnover_and_cost() -> None:
    panel, frame, config = _carry_inputs()
    base = simulate_long_only(panel, frame, config, carry=None)
    carry = simulate_long_only(panel, frame, config, carry=CarryConfig())
    assert carry['trades'] < base['trades']
    assert carry['total_cost'] < base['total_cost']
    assert 0 < carry['b2_turnover'] < 1
    assert carry['holdings_mean'] > 0
    periods = carry['carry_periods']
    assert periods[0]['retained'] == 0
    assert periods[1]['retained'] == periods[1]['targets']
    assert periods[1]['exited'] == 0
    assert _mean_cash_ratio(carry) < 0.05


def test_carry_target_weights_are_balanced() -> None:
    panel, frame, config = _carry_inputs()
    carry = simulate_long_only(panel, frame, config, carry=CarryConfig())
    first = carry['carry_periods'][0]
    values = list(first['holdings_value'].values())
    assert len(values) == first['targets']
    assert max(values) / min(values) < 1.1


def test_carry_keep_mode_trades_less_than_target_mode() -> None:
    panel, frame, config = _carry_inputs()
    keep = simulate_long_only(
        panel, frame, config, carry=CarryConfig(weight_mode='keep'))
    target = simulate_long_only(panel, frame, config, carry=CarryConfig())
    assert keep['trades'] <= target['trades']


def test_carry_buffer_lowers_name_turnover() -> None:
    panel, frame, config = _carry_inputs()
    plain = simulate_long_only(panel, frame, config, carry=CarryConfig())
    buffered = simulate_long_only(
        panel, frame, config, carry=CarryConfig(buffer_fraction=0.5))
    assert buffered['turnover'] <= plain['turnover']


def test_carry_full_investment_has_no_more_cash_drag() -> None:
    panel, frame, config = _carry_inputs()
    normal = simulate_long_only(panel, frame, config, carry=CarryConfig())
    forced = simulate_long_only(
        panel, frame, config, carry=CarryConfig(invest_residual=True))
    assert _mean_cash_ratio(forced) <= _mean_cash_ratio(normal)


@pytest.mark.parametrize('kwargs', [
    {'weight_mode': 'unknown'},
    {'convergence': 0.0},
    {'convergence': 1.5},
    {'buffer_fraction': -0.1},
    {'tolerance': 1.0},
    {'lot_size': 0},
])
def test_carry_config_validation(kwargs: dict) -> None:
    with pytest.raises(ValueError):
        CarryConfig(**kwargs)


def _flat_panel(n_codes: int = 1, n_days: int = 6, price: float = 10.0,
                is_st: bool | None = None) -> pl.DataFrame:
    """构造价格恒定的面板，用于整手 / ST / 复权口径的定点回归。"""
    rows: list[dict[str, object]] = []
    for code_index in range(n_codes):
        code = f'{600000 + code_index:06d}.SH'
        for day in _dates(n_days):
            rows.append({
                'ts_code': code,
                'date': day,
                'open': price,
                'high': price * 1.001,
                'low': price * 0.999,
                'close': price,
                'pre_close': price,
                'volume': 10_000.0,
                'hfq_factor': 1.0,
            })
    panel = pl.DataFrame(rows)
    if is_st is not None:
        panel = panel.with_columns(pl.lit(is_st).alias('is_st'))
    return panel


def test_default_carry_trades_whole_lots() -> None:
    """默认承接路径按 100 股整手成交：预算不足一手时不建仓。"""
    from src.quant.learning.config import DEFAULT_CARRY

    assert DEFAULT_CARRY.lot_size == 100
    config = WalkForwardConfig(horizon=1, train_size=4, test_size=4,
                               embargo=1, min_train_dates=1, min_test_dates=1,
                               top_fraction=1.0)
    panel = add_adjusted_prices(_flat_panel(n_codes=2, n_days=6, price=10.0))
    frame = panel.select(['date', 'ts_code']).with_columns(
        pl.lit(1.0).alias('score'))

    # 1000 元分给 2 只 → 每只 500 元，10 元股只够 50 股（不足一手）
    default = simulate_long_only(panel, frame, config, initial_capital=1_000.0)
    legacy = simulate_long_only(panel, frame, config, initial_capital=1_000.0,
                                carry=None)
    assert default['trades'] == 0
    assert legacy['trades'] >= 1


def test_carry_propagates_st_flag_to_risk_rules() -> None:
    """ST 标记必须透传给 ExecutionRules：主板 ST 开盘 +6% 属涨停不可买。"""
    config = WalkForwardConfig(horizon=1, train_size=4, test_size=4,
                               embargo=1, min_train_dates=1, min_test_dates=1,
                               top_fraction=1.0)
    base = _flat_panel(n_codes=1, n_days=6, price=10.0).with_columns([
        pl.lit(10.6).alias('open'),
        pl.lit(10.6).alias('close'),
        pl.lit(10.6).alias('high'),
        pl.lit(10.6).alias('low'),
        pl.lit(10.0).alias('pre_close'),
    ])
    panel_st = add_adjusted_prices(base.with_columns(pl.lit(True).alias('is_st')))
    panel_normal = add_adjusted_prices(
        base.with_columns(pl.lit(False).alias('is_st')))
    frame = panel_st.select(['date', 'ts_code']).with_columns(
        pl.lit(1.0).alias('score'))

    blocked = simulate_long_only(panel_st, frame, config, initial_capital=1e6)
    allowed = simulate_long_only(panel_normal, frame, config,
                                 initial_capital=1e6)
    assert blocked['trades'] == 0
    assert allowed['trades'] >= 1


def test_carry_prices_are_dividend_adjusted() -> None:
    """成交与盯市都走后复权价：除权日原始价下跌不应造成权益跳变。"""
    config = WalkForwardConfig(horizon=5, train_size=10, test_size=10,
                               embargo=5, min_train_dates=1, min_test_dates=1,
                               top_fraction=1.0)
    rows: list[dict[str, object]] = []
    days = _dates(6)
    for day_index, day in enumerate(days):
        # 第 3 天除权：原始价 10 → 9（-10%），复权因子同步 1 → 1/0.9
        ex_date = day_index >= 3
        raw = 9.0 if ex_date else 10.0
        factor = 1.0 / 0.9 if ex_date else 1.0
        rows.append({
            'ts_code': '600000.SH', 'date': day, 'open': raw, 'high': raw,
            'low': raw, 'close': raw, 'pre_close': raw, 'volume': 10_000.0,
            'hfq_factor': factor,
        })
    panel = add_adjusted_prices(pl.DataFrame(rows))
    frame = panel.select(['date', 'ts_code']).with_columns(
        pl.lit(1.0).alias('score'))

    result = simulate_long_only(panel, frame, config, initial_capital=1e6)
    assert result['trades'] >= 1
    equities = [row['equity'] for row in result['equity_curve']]
    # 除权前后后复权价恒定 → 建仓后权益不因分红/除权出现台阶
    assert max(equities[3:]) - min(equities[3:]) < 1e-6
