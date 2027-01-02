"""``src/risk/rules.py`` 与 ``src/risk/tradability.py`` 的分支补测（CI 定向子集未触达部分）。

每条用例都断言具体返回值、异常文案或状态位；只构造内存对象与 ``tmp_path``
下的 parquet 小样，不读写 ``data/``。
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import polars as pl
import pytest

from src.risk.rules import (
    DrawdownTracker,
    EquityCurveInvalid,
    GateResult,
    MaxAdvParticipation,
    MaxGrossExposure,
    MaxIndustryHHI,
    MaxIndustryWeight,
    MaxOrderVolumeRatio,
    MaxPortfolioVolatility,
    MaxPositionWeight,
    NoSuspendedTrade,
    Order,
    Portfolio,
    PriceLimitTradable,
    RiskEngine,
)
from src.risk.tradability import (
    ItemStatus,
    TradabilityConfig,
    TradabilityFilter,
    TradabilityResult,
    latest_mean_amount,
)


def _buy(**kwargs) -> Order:
    payload = {'ts_code': '000001.SZ', 'side': 'buy', 'qty': 100, 'price': 10.0}
    payload.update(kwargs)
    return Order(**payload)


# ----------------------------------------------------------------------
# Order 输入域校验（TypeError 分支）
# ----------------------------------------------------------------------

@pytest.mark.parametrize('field,value', [
    ('price', '10.0'),
    ('prev_close', '9.5'),
    ('bar_volume', '1000'),
    ('adv_volume', '1000'),
])
def test_order_rejects_non_numeric_fields(field, value):
    with pytest.raises(TypeError, match=f'Order.{field} 必须为实数'):
        _buy(**{field: value})


def test_order_rejects_negative_adv_volume():
    with pytest.raises(ValueError, match='Order.adv_volume 必须为有限非负数'):
        _buy(adv_volume=-1.0)


# ----------------------------------------------------------------------
# DrawdownTracker / Portfolio 边界
# ----------------------------------------------------------------------

def test_drawdown_tracker_returns_none_for_invalid_window_or_empty_curve():
    """合法无值：曲线为空、window 非法 → None。"""
    tracker = DrawdownTracker()
    assert tracker.current_drawdown(20) is None
    tracker.sync([{'date': '2026-01-01', 'equity': 100.0}])
    assert tracker.current_drawdown(0) is None


@pytest.mark.parametrize('bad', [None, 'abc', 0.0, -1.0, float('nan')])
def test_drawdown_tracker_raises_on_unparsable_equity(bad):
    """解析失败：bar 上的 equity 不可解析 → EquityCurveInvalid（不返回 None）。"""
    tracker = DrawdownTracker()
    with pytest.raises(EquityCurveInvalid):
        tracker.sync([{'date': '2026-01-01', 'equity': 100.0},
                      {'date': '2026-01-02', 'equity': bad}])


def test_portfolio_drawdown_distinguishes_no_value_from_bad_value():
    """Portfolio 切片路径：空曲线 → None（合法无值）；坏权益 → 异常（解析失败）。"""
    assert Portfolio(equity_curve=[]).current_drawdown(20) is None
    assert Portfolio(equity_curve=[{'date': '2026-01-01', 'equity': 100.0},
                                   {'date': '2026-01-02', 'equity': 80.0}]
                     ).current_drawdown(20) == pytest.approx(-0.2)
    with pytest.raises(EquityCurveInvalid):
        Portfolio(equity_curve=[{'date': '2026-01-01', 'equity': 100.0},
                                {'date': '2026-01-02', 'equity': None}]
                  ).current_drawdown(20)


def test_drawdown_tracker_sync_is_incremental_and_idempotent():
    tracker = DrawdownTracker()
    curve = [{'date': '2026-01-01', 'equity': 100.0},
             {'date': '2026-01-02', 'equity': 80.0}]
    tracker.sync(curve)
    first = tracker.current_drawdown(20)
    tracker.sync(curve)
    assert first == pytest.approx(-0.2)
    assert tracker.current_drawdown(20) == pytest.approx(-0.2)


def test_portfolio_skips_non_positive_positions_and_zero_value():
    portfolio = Portfolio(positions={'000001.SZ': 0, '600000.SH': 100},
                          last_prices={'000001.SZ': 10.0, '600000.SH': 10.0},
                          cash=0.0, industry_map={'600000.SH': '银行'})
    assert portfolio.industry_value('银行') == pytest.approx(1_000.0)
    assert portfolio.industry_weight('银行') == pytest.approx(1.0)
    assert portfolio.unmapped_value() == 0.0


def test_portfolio_industry_weight_zero_when_total_value_zero():
    portfolio = Portfolio(positions={'000001.SZ': 100},
                          last_prices={'000001.SZ': 0.0}, cash=0.0,
                          industry_map={'000001.SZ': '银行'})
    assert portfolio.industry_weight('银行') == 0.0
    assert portfolio.unmapped_value() == pytest.approx(0.0)


# ----------------------------------------------------------------------
# 单条规则：总资产为 0 / 缺输入 / 上限触发
# ----------------------------------------------------------------------

def test_position_weight_rejects_when_total_value_zero():
    result = MaxPositionWeight(0.1).check(_buy(), Portfolio(cash=0.0))
    assert result.passed is False
    assert result.reason == '组合总资产为 0，无法买入'


def test_gross_exposure_defaults_to_one_and_blocks_full_allocation():
    rule = MaxGrossExposure()
    assert rule.limit == 1.0
    assert rule.check(Order('000001.SZ', 'sell', 100, 10.0),
                      Portfolio(cash=1_000.0)).passed is True
    assert rule.check(_buy(), Portfolio(cash=0.0)).passed is False
    passed = rule.check(_buy(), Portfolio(cash=10_000.0))
    assert passed.passed is True
    blocked = rule.check(_buy(qty=100, price=10.0),
                         Portfolio(positions={'600000.SH': 100},
                                   last_prices={'600000.SH': 100.0},
                                   cash=0.0))
    assert blocked.passed is False
    assert '总仓位' in blocked.reason


def test_industry_weight_rejects_zero_value_and_passes_normal_case():
    rule = MaxIndustryWeight(0.5)
    assert rule.check(_buy(industry='银行'),
                      Portfolio(cash=0.0)).passed is False
    portfolio = Portfolio(positions={'600000.SH': 100},
                          last_prices={'600000.SH': 10.0}, cash=10_000.0,
                          industry_map={'600000.SH': '银行'})
    assert rule.check(_buy(industry='银行'), portfolio).passed is True


def test_industry_hhi_rejects_zero_value_portfolio():
    result = MaxIndustryHHI(0.5).check(_buy(industry='银行'), Portfolio(cash=0.0))
    assert result.passed is False
    assert result.reason == '组合总资产为 0，无法买入'


def test_adv_participation_fails_closed_and_blocks_over_limit():
    rule = MaxAdvParticipation(0.1)
    missing = rule.check(_buy(), Portfolio(cash=10_000.0))
    assert missing.passed is False
    assert '无法评估 ADV 参与率' in missing.reason
    over = rule.check(_buy(qty=100_000, adv_volume=1_000.0),
                      Portfolio(cash=10_000.0))
    assert over.passed is False
    assert 'ADV 参与率' in over.reason


def test_order_volume_ratio_passes_within_limit():
    rule = MaxOrderVolumeRatio(0.1)
    assert rule.check(_buy(qty=100, bar_volume=100.0),
                      Portfolio(cash=10_000.0)).passed is True


# ----------------------------------------------------------------------
# MaxPortfolioVolatility
# ----------------------------------------------------------------------

@pytest.mark.parametrize('kwargs', [
    {'limit': 0},
    {'limit': -0.1},
    {'limit': 0.2, 'window': 1},
    {'limit': 0.2, 'window': True},
    {'limit': 0.2, 'window': 2.5},
])
def test_volatility_rule_rejects_invalid_parameters(kwargs):
    with pytest.raises(ValueError, match='波动率'):
        MaxPortfolioVolatility(**kwargs)


def test_volatility_rule_sell_passthrough_and_warmup_pass():
    rule = MaxPortfolioVolatility(0.2, window=2)
    assert rule.check(Order('000001.SZ', 'sell', 100, 10.0),
                      Portfolio(cash=1_000.0)).passed is True
    warmup = Portfolio(cash=1_000.0,
                       equity_curve=[{'date': '2026-01-01', 'equity': 100.0}])
    assert rule.check(_buy(), warmup).passed is True


def test_volatility_rule_sorts_unsorted_curve_and_blocks_high_vol():
    rule = MaxPortfolioVolatility(0.01, window=3)
    curve = [{'date': '2026-01-03', 'equity': 120.0},
             {'date': '2026-01-01', 'equity': 100.0},
             {'date': '2026-01-02', 'equity': 80.0},
             {'date': '2026-01-04', 'equity': 140.0}]
    result = rule.check(_buy(), Portfolio(cash=1_000.0, equity_curve=curve))
    assert result.passed is False
    assert '组合年化波动率' in result.reason


def test_volatility_rule_warmup_is_no_value_but_bad_equity_fails_closed():
    """样本不足 → 放行（合法无值）；权益不可解析 → 明确拒单（解析失败）。"""
    rule = MaxPortfolioVolatility(0.2, window=2)
    warmup = Portfolio(cash=1_000.0,
                       equity_curve=[{'date': '2026-01-01', 'equity': 100.0}])
    assert rule.check(_buy(), warmup).passed is True

    bad = [{'date': '2026-01-01', 'equity': 100.0},
           {'date': '2026-01-02', 'equity': None},
           {'date': '2026-01-03', 'equity': 100.0}]
    rejected = rule.check(_buy(), Portfolio(cash=1_000.0,
                                            equity_curve=bad))
    assert rejected.passed is False
    assert '数据错误' in rejected.reason
    non_positive = [{'date': '2026-01-01', 'equity': 0.0},
                    {'date': '2026-01-02', 'equity': 100.0},
                    {'date': '2026-01-03', 'equity': 100.0}]
    assert rule.check(_buy(), Portfolio(cash=1_000.0,
                                        equity_curve=non_positive)).passed is False


def test_volatility_rule_treats_non_dict_entries_as_error():
    rule = MaxPortfolioVolatility(0.2, window=2)
    curve = [{'date': '2026-01-01', 'equity': 100.0},
             {'date': '2026-01-02', 'equity': 100.0},
             'not-a-dict']
    rejected = rule.check(_buy(), Portfolio(cash=1_000.0, equity_curve=curve))
    assert rejected.passed is False
    assert '数据错误' in rejected.reason


# ----------------------------------------------------------------------
# PriceLimitTradable 档位
# ----------------------------------------------------------------------

def test_price_limits_returns_none_for_unknown_sector():
    rule = PriceLimitTradable()
    assert rule.price_limits(10.0, '不存在的板块') is None


def test_price_limit_rule_rejects_unknown_explicit_sector():
    rule = PriceLimitTradable()
    order = _buy(sector='不存在的板块', prev_close=10.0)
    result = rule.check(order, Portfolio(cash=1_000.0))
    assert result.passed is False
    assert '无法确定涨跌幅限制' in result.reason


def test_price_limit_rule_derives_tier_from_board_and_code():
    rule = PriceLimitTradable()
    by_board = _buy(board='创业板', prev_close=10.0, price=11.9)
    assert rule.check(by_board, Portfolio(cash=1_000.0)).passed is True
    by_code = _buy(ts_code='300750.SZ', board='', prev_close=10.0, price=11.9)
    assert rule.check(by_code, Portfolio(cash=1_000.0)).passed is True
    limit_up = _buy(board='创业板', prev_close=10.0, price=12.0)
    blocked = rule.check(limit_up, Portfolio(cash=1_000.0))
    assert blocked.passed is False
    assert '触及涨停价 12.00' in blocked.reason


def test_price_limit_rule_rounds_to_tick_with_half_up():
    rule = PriceLimitTradable({'主板': 0.1})
    limit_up, limit_down = rule.price_limits(3.33, '主板')
    assert (limit_up, limit_down) == (3.66, 3.0)
    assert PriceLimitTradable._round_to_tick(Decimal('1.005')) == 1.01


# ----------------------------------------------------------------------
# GateResult / RiskEngine 管理接口与影子分支
# ----------------------------------------------------------------------

def test_gate_result_properties_and_reject_rate():
    order = _buy()
    result = GateResult(approved=[(order, 'rule_a')],
                        rejected=[(_buy(), 'rule_b', 'reason')],
                        shadow=[(_buy(), 'rule_c', 'soft')])
    assert result.approved_orders == [order]
    assert result.rejected_orders == result.rejected
    assert result.shadow_count == 1
    assert result.reject_count == 1
    assert result.reject_rate == pytest.approx(0.5)
    assert GateResult(approved=[], rejected=[]).reject_rate == 0.0


def test_risk_engine_add_and_clear_rules():
    engine = RiskEngine()
    engine.add_rule(MaxPositionWeight(0.5))
    assert [rule.name for rule in engine.rules] == ['max_position_weight']
    engine.clear_rules()
    assert engine.rules == []
    with pytest.raises(RuntimeError, match='未配置任何规则'):
        engine.gate([_buy()], Portfolio(cash=1_000.0))


def test_risk_engine_shadow_records_soft_but_keeps_hard_rejection():
    engine = RiskEngine([MaxPositionWeight(0.01), NoSuspendedTrade()], shadow=True)
    soft_only = engine.gate([_buy()], Portfolio(cash=10_000.0))
    assert soft_only.reject_count == 0
    assert soft_only.shadow_count == 1
    assert soft_only.shadow[0][1] == 'max_position_weight'

    portfolio = Portfolio(cash=10_000.0, suspended={'000001.SZ'})
    hard_and_soft = engine.gate([_buy()], portfolio)
    assert hard_and_soft.reject_count == 1
    assert hard_and_soft.rejected[0][1] == 'no_suspended_trade'
    assert hard_and_soft.shadow == []


# ----------------------------------------------------------------------
# tradability：配置校验 / 状态文案 / 缺表降级
# ----------------------------------------------------------------------

@pytest.mark.parametrize('kwargs,match', [
    ({'new_listing_days': -1}, 'new_listing_days'),
    ({'min_amount': -1.0}, 'min_amount'),
    ({'min_turnover': 1.5}, 'min_turnover'),
    ({'amount_window': 0}, 'amount_window'),
    ({'min_universe': 0}, 'min_universe'),
])
def test_tradability_config_validate_rejects_illegal_values(kwargs, match):
    with pytest.raises(ValueError, match=match):
        TradabilityConfig(**kwargs).validate()


def test_item_status_label_and_note_branches():
    applied = ItemStatus('limit_up', True, universe=100, excluded=3)
    skipped = ItemStatus('min_turnover', False, reason='换手表缺失')
    assert applied.label == '涨停封板'
    assert applied.note() == '涨停封板剔除 3/100 只'
    assert skipped.note() == '换手下限跳过（换手表缺失）'
    assert ItemStatus('unknown_item', True).label == 'unknown_item'


def test_tradability_result_notes_and_summary():
    result = TradabilityResult(
        day=date(2026, 1, 5),
        codes=frozenset({'000001.SZ'}),
        by_item={'limit_up': frozenset({'000001.SZ'})},
        statuses=(ItemStatus('limit_up', True, universe=10, excluded=1),
                  ItemStatus('min_turnover', False, reason='换手表缺失')))
    assert result.notes() == ['换手下限跳过（换手表缺失）']
    assert result.summary() == {'limit_up': 1}


def test_tradability_filter_skips_when_disabled_or_universe_too_small(tmp_path):
    disabled = TradabilityFilter(TradabilityConfig(enabled=False), store_root=tmp_path)
    assert disabled.filter_day(date(2026, 1, 5), ['000001.SZ']).codes == frozenset()

    small = TradabilityFilter(TradabilityConfig(enabled=True, min_universe=3),
                              store_root=tmp_path)
    assert small.filter_day(date(2026, 1, 5), ['000001.SZ']).codes == frozenset()


def test_tradability_filter_degrades_when_tables_missing(tmp_path):
    config = TradabilityConfig(enabled=True, min_universe=2, limit_up=True,
                               delisting=True, min_amount=1e6, min_turnover=0.001)
    flt = TradabilityFilter(config, store_root=tmp_path)
    result = flt.filter_day(date(2026, 1, 5), ['000001.SZ', '600000.SH'],
                            amount=None)
    reasons = {status.item: status.reason for status in result.statuses}
    assert result.codes == frozenset()
    assert reasons['limit_up'] == '涨跌停/停牌表缺失'
    assert reasons['delisting'] == '名称历史缺失'
    assert reasons['min_amount'] == '调用方未提供成交额'
    assert reasons['min_turnover'] == '换手表缺失'


def test_tradability_filter_skips_amount_when_valid_rows_too_few(tmp_path):
    config = TradabilityConfig(enabled=True, min_universe=2, min_amount=1e6)
    flt = TradabilityFilter(config, store_root=tmp_path)
    result = flt.filter_day(date(2026, 1, 5), ['000001.SZ', '600000.SH'],
                            amount={'000001.SZ': 5e5})
    status = next(s for s in result.statuses if s.item == 'min_amount')
    assert status.applied is False
    assert status.reason == '有效成交额仅 1 只'


def test_tradability_filter_skips_turnover_when_valid_rows_too_few(tmp_path):
    config = TradabilityConfig(enabled=True, min_universe=2, min_turnover=0.001)
    flt = TradabilityFilter(config, store_root=tmp_path)
    result = flt.filter_day(date(2026, 1, 5), ['000001.SZ', '600000.SH'],
                            turnover={'000001.SZ': 0.0001})
    status = next(s for s in result.statuses if s.item == 'min_turnover')
    assert status.applied is False
    assert status.reason == '有效换手仅 1 只'


def test_tradability_filter_reads_limit_and_turnover_tables(tmp_path):
    meta = tmp_path / 'meta' / 'limit' / 'daily'
    meta.mkdir(parents=True)
    pl.DataFrame({
        'trade_date': ['2026-01-05', '2026-01-05'],
        'ts_code': ['000001.SZ', '600000.SH'],
        'one_word_up': [True, False],
        'st_status': ['NON_ST', 'NON_ST'],
    }).write_parquet(meta / 'limit_daily_202601.parquet')
    factors = tmp_path / 'factors'
    factors.mkdir(parents=True)
    pl.DataFrame({
        'trade_date': [date(2026, 1, 5), date(2026, 1, 5)],
        'ts_code': ['000001.SZ', '600000.SH'],
        'turn': [0.0001, 0.02],
    }).write_parquet(factors / 'stock_turnover.parquet')

    config = TradabilityConfig(enabled=True, min_universe=2, st=False,
                               delisting=False, new_listing=False,
                               limit_down=False, min_turnover=0.001)
    flt = TradabilityFilter(config, store_root=tmp_path)
    result = flt.filter_day(date(2026, 1, 5), ['000001.SZ', '600000.SH'])
    statuses = {status.item: status for status in result.statuses}
    assert statuses['limit_up'].applied is True
    assert statuses['limit_up'].universe == 2
    assert statuses['min_turnover'].applied is True
    assert result.codes == frozenset({'000001.SZ'})


def test_latest_mean_amount_requires_full_window():
    import numpy as np

    dates = np.array(['2026-01-01', '2026-01-02', '2026-01-05'], dtype='datetime64[D]')
    values = np.array([1.0, 2.0, np.nan])
    assert latest_mean_amount(dates, values, date(2026, 1, 5), 2) is None
    assert latest_mean_amount(dates, values, date(2026, 1, 2), 2) == pytest.approx(1.5)
    assert latest_mean_amount(dates, values, date(2026, 1, 1), 2) is None
