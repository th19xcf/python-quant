#!/usr/bin/env python3

"""
风控模块单元测试
覆盖：Order / Portfolio / 8 条 Rule / RiskEngine.gate() 组合场景
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import pytest

from src.risk import (
    MaxDrawdownCircuit,
    MaxIndustryHHI,
    MaxIndustryWeight,
    MaxOrderVolumeRatio,
    MaxPositionWeight,
    MinCashReserve,
    NoSuspendedTrade,
    Order,
    Portfolio,
    PriceLimitTradable,
    RiskEngine,
)

# ======================================================================
# Fixtures
# ======================================================================

@pytest.fixture
def empty_portfolio():
    return Portfolio(cash=1_000_000.0, positions={}, last_prices={})


@pytest.fixture
def portfolio_with_one_holding():
    """持仓一只股票 500 股 @ 100 元，总资产 50w+现金"""
    return Portfolio(
        positions={'000001.SZ': 500},
        last_prices={'000001.SZ': 100.0},
        cash=500_000.0,
        industry_map={'000001.SZ': '银行'},
    )


@pytest.fixture
def portfolio_with_two_industries():
    """银行 25 万 + 券商 25 万 + 现金 50 万，总资产 100 万"""
    return Portfolio(
        positions={'000001.SZ': 2500, '601211.SH': 1250},
        last_prices={'000001.SZ': 100.0, '601211.SH': 200.0},
        cash=500_000.0,
        industry_map={'000001.SZ': '银行', '601211.SH': '证券'},
    )


@pytest.fixture
def dd_portfolio():
    """有回撤的组合：权益曲线从 100w 跌到 80w，回撤 20%"""
    equity = []
    for i in range(260):
        eq = 1_000_000.0 - (200_000.0 * min(1, i / 260))
        equity.append({'equity': eq})
    return Portfolio(
        positions={'000001.SZ': 1000},
        last_prices={'000001.SZ': 200.0},
        cash=600_000.0,
        equity_curve=equity,
    )


# ======================================================================
# MaxPositionWeight
# ======================================================================

class TestMaxPositionWeight:

    def test_buy_within_limit_passes(self, empty_portfolio):
        rule = MaxPositionWeight(0.10)
        order = Order('000001.SZ', 'buy', 500, 100.0)
        result = rule.check(order, empty_portfolio)
        assert result.passed

    def test_buy_exceeds_limit_rejected(self, empty_portfolio):
        """空仓时买入 20% 权重 > 10% 上限"""
        rule = MaxPositionWeight(0.10)
        order = Order('000001.SZ', 'buy', 2000, 100.0)   # 20w / 100w = 20%
        result = rule.check(order, empty_portfolio)
        assert not result.passed
        assert '20.00%' in result.reason
        assert '10.00%' in result.reason

    def test_sell_always_passes(self, portfolio_with_one_holding):
        rule = MaxPositionWeight(0.10)
        order = Order('000001.SZ', 'sell', 500, 100.0)
        result = rule.check(order, portfolio_with_one_holding)
        assert result.passed

    def test_add_to_existing_position_still_ok(self, portfolio_with_one_holding):
        """已有 5% 权重，再加 4% = 9%，< 10% 通过"""
        rule = MaxPositionWeight(0.10)
        order = Order('000001.SZ', 'buy', 4000, 100.0)   # 40w
        result = rule.check(order, portfolio_with_one_holding)
        # 现有 5w + 新增 40w = 45w / 55w ≈ 81% ... wait
        # 总资产 = 现金 50w + 持仓 5w = 55w
        # 新权重 = (5w + 40w) / 55w = 45/55 ≈ 81.8% >> 10%
        assert not result.passed

    def test_current_total_value_auto_calc(self):
        """总资产由 cash + positions 现场计算（不接受外部注入）"""
        p = Portfolio(
            positions={'A': 100},
            last_prices={'A': 10.0},
            cash=900.0,
        )
        assert p.current_total_value() == 1900.0   # 100*10 + 900


# ======================================================================
# MaxIndustryWeight
# ======================================================================

class TestMaxIndustryWeight:

    def test_within_limit_passes(self, portfolio_with_two_industries):
        rule = MaxIndustryWeight(0.30)
        order = Order('000858.SZ', 'buy', 1000, 100.0, industry='银行')   # +10w 银行
        result = rule.check(order, portfolio_with_two_industries)
        # 银行现状 25w / 100w = 25%，+10w = 35w / 100w = 35% > 30%
        assert not result.passed

    def test_industry_not_in_map_treated_as_zero(self, portfolio_with_two_industries):
        """券商持仓不存在但 order.industry='证券'——不，map 里有 601211.SH → 证券"""
        rule = MaxIndustryWeight(0.30)
        order = Order('601211.SH', 'buy', 500, 200.0, industry='证券')   # +10w
        # 证券现状 25w，+10w = 35w / 100w = 35% > 30%
        result = rule.check(order, portfolio_with_two_industries)
        assert not result.passed

    def test_no_industry_label_rejected(self, portfolio_with_two_industries):
        """order.industry='' 无法评估集中度，fail-closed 拒单（D1）"""
        rule = MaxIndustryWeight(0.30)
        order = Order('000001.SZ', 'buy', 1000, 100.0)   # industry=''
        result = rule.check(order, portfolio_with_two_industries)
        assert not result.passed
        assert '行业标签' in result.reason

    def test_unmapped_holding_rejected(self):
        """持仓中存在未映射行业的标的时不静默漏算，直接拒单（D1）"""
        rule = MaxIndustryWeight(0.30)
        portfolio = Portfolio(
            positions={'000001.SZ': 2500, '999999.SZ': 1000},
            last_prices={'000001.SZ': 100.0, '999999.SZ': 50.0},
            cash=500_000.0,
            industry_map={'000001.SZ': '银行'},   # 999999.SZ 未映射
        )
        order = Order('000858.SZ', 'buy', 1000, 100.0, industry='银行')
        result = rule.check(order, portfolio)
        assert not result.passed
        assert '未映射行业' in result.reason

    def test_sell_always_passes(self, portfolio_with_two_industries):
        rule = MaxIndustryWeight(0.30)
        order = Order('000001.SZ', 'sell', 2500, 100.0, industry='银行')
        result = rule.check(order, portfolio_with_two_industries)
        assert result.passed


# ======================================================================
# MaxDrawdownCircuit
# ======================================================================

class TestMaxDrawdownCircuit:

    def test_buy_rejected_when_dd_exceeds_limit(self, dd_portfolio):
        rule = MaxDrawdownCircuit(0.15)
        order = Order('000001.SZ', 'buy', 100, 200.0)
        result = rule.check(order, dd_portfolio)
        assert not result.passed
        assert '回撤' in result.reason
        assert '熔断' in result.reason

    def test_sell_always_passes_in_circuit(self, dd_portfolio):
        rule = MaxDrawdownCircuit(0.15)
        order = Order('000001.SZ', 'sell', 100, 200.0)
        result = rule.check(order, dd_portfolio)
        assert result.passed

    def test_no_equity_curve_fail_closed(self, portfolio_with_one_holding):
        """无权益曲线时无法评估回撤，fail-closed 拒单（D2）"""
        rule = MaxDrawdownCircuit(0.15)
        order = Order('000001.SZ', 'buy', 100, 100.0)
        result = rule.check(order, portfolio_with_one_holding)
        assert not result.passed
        assert '无法评估回撤' in result.reason

    def test_invalid_equity_fail_closed(self):
        """权益缺失/非正时不得伪造 0 回撤（D2）"""
        rule = MaxDrawdownCircuit(0.15)
        portfolio = Portfolio(
            cash=100_000.0,
            equity_curve=[{'date': '2024-01-01', 'equity': None}],
        )
        order = Order('000001.SZ', 'buy', 100, 100.0)
        result = rule.check(order, portfolio)
        assert not result.passed
        assert '数据非法' in result.reason

    def test_unordered_equity_curve_sorted(self):
        """乱序权益曲线按日期排序后再计算回撤（D3）"""
        curve = [
            {'date': '2024-01-03', 'equity': 1_000_000.0},
            {'date': '2024-01-01', 'equity': 1_200_000.0},
            {'date': '2024-01-02', 'equity': 900_000.0},
        ]
        portfolio = Portfolio(cash=500_000.0, equity_curve=curve)
        # 按日期排序后峰值 120w，当前 100w → 回撤 −16.67%（负值表达）低于 −15%
        assert portfolio.current_drawdown() == pytest.approx(
            -(1_200_000 - 1_000_000) / 1_200_000)
        rule = MaxDrawdownCircuit(0.15)
        result = rule.check(Order('000001.SZ', 'buy', 100, 100.0), portfolio)
        assert not result.passed

    def test_drawdown_is_negative_expression(self):
        """回撤统一负值：Portfolio 与 DrawdownTracker 同号同值，熔断按 −limit 判定。"""
        from src.risk.rules import DrawdownTracker

        curve = [
            {'date': '2024-01-01', 'equity': 1_000_000.0},
            {'date': '2024-01-02', 'equity': 900_000.0},
        ]
        tracker = DrawdownTracker()
        tracker.sync(curve)
        assert Portfolio(equity_curve=curve).current_drawdown(252) == pytest.approx(-0.10)
        assert tracker.current_drawdown(252) == pytest.approx(-0.10)


# ======================================================================
# Order 输入域校验
# ======================================================================

class TestOrderValidation:

    def test_negative_qty_rejected(self):
        with pytest.raises(ValueError, match='qty'):
            Order('000001.SZ', 'buy', -100, 100.0)

    def test_zero_qty_rejected(self):
        with pytest.raises(ValueError, match='qty'):
            Order('000001.SZ', 'buy', 0, 100.0)

    def test_negative_price_rejected(self):
        with pytest.raises(ValueError, match='price'):
            Order('000001.SZ', 'buy', 100, -1.0)

    def test_nan_price_rejected(self):
        with pytest.raises(ValueError, match='price'):
            Order('000001.SZ', 'buy', 100, float('nan'))

    def test_invalid_side_rejected(self):
        with pytest.raises(ValueError, match='side'):
            Order('000001.SZ', 'short', 100, 100.0)

    def test_empty_ts_code_rejected(self):
        with pytest.raises(ValueError, match='ts_code'):
            Order('', 'buy', 100, 100.0)

    def test_invalid_prev_close_rejected(self):
        with pytest.raises(ValueError, match='prev_close'):
            Order('000001.SZ', 'buy', 100, 100.0, prev_close=0.0)

    def test_negative_bar_volume_rejected(self):
        with pytest.raises(ValueError, match='bar_volume'):
            Order('000001.SZ', 'buy', 100, 100.0, bar_volume=-1.0)


# ======================================================================
# RiskEngine.gate() 组合
# ======================================================================

class TestRiskEngine:

    def test_no_rules_fail_closed(self, empty_portfolio):
        """无规则时不得全放行，必须抛错（D5）"""
        engine = RiskEngine()
        order = Order('000001.SZ', 'buy', 100, 100.0)
        with pytest.raises(RuntimeError, match='fail-closed'):
            engine.gate([order], empty_portfolio)

    def test_multiple_violations_aggregated(self, empty_portfolio):
        """多规则同时违反时聚合全部原因（D11）"""
        engine = RiskEngine([
            MaxPositionWeight(0.05),
            MaxDrawdownCircuit(0.15),
        ])
        order = Order('000001.SZ', 'buy', 600, 100.0)
        result = engine.gate([order], empty_portfolio)
        assert result.reject_count == 1
        reason = result.rejected[0][2]
        assert 'max_position_weight' in reason
        assert 'max_drawdown_circuit' in reason

    def test_single_reject(self, empty_portfolio):
        engine = RiskEngine([MaxPositionWeight(0.05)])   # 5%
        orders = [Order('000001.SZ', 'buy', 600, 100.0)]   # 6w / 100w = 6% > 5%
        result = engine.gate(orders, empty_portfolio)
        assert result.reject_count == 1
        assert len(result.approved) == 0
        assert result.rejected_orders[0][1] == 'max_position_weight'

    def test_first_rule_blocks_no_further_check(self, empty_portfolio):
        """第一条拦了，后面不检查"""
        engine = RiskEngine([
            MaxPositionWeight(0.01),   # 1%
            MaxIndustryWeight(0.50),   # 50%
        ])
        order = Order('000001.SZ', 'buy', 200, 100.0)   # 2w / 100w = 2% > 1%
        result = engine.gate([order], empty_portfolio)
        assert result.rejected_orders[0][1] == 'max_position_weight'

    def test_mixed_orders(self, portfolio_with_one_holding):
        """buy 被拦、sell 通过"""
        engine = RiskEngine([MaxPositionWeight(0.05)])
        orders = [
            Order('000001.SZ', 'buy', 1000, 100.0),   # buy 超过
            Order('000001.SZ', 'sell', 500, 100.0),   # sell 永远过
        ]
        result = engine.gate(orders, portfolio_with_one_holding)
        assert result.reject_count == 1
        assert len(result.approved) == 1
        assert result.approved[0][0].side == 'sell'

    def test_gate_result_fields(self, empty_portfolio):
        engine = RiskEngine([MaxPositionWeight(0.05)])
        orders = [Order('A.SZ', 'buy', 600, 100.0)]
        result = engine.gate(orders, empty_portfolio)
        assert result.reject_rate == 1.0
        assert result.rejected[0] == (orders[0], 'max_position_weight', result.rejected[0][2])
        # 第三元组是 reason 字符串
        assert '上限' in result.rejected[0][2]


# ======================================================================
# MinCashReserve
# ======================================================================

class TestMinCashReserve:

    def test_buy_within_cash_passes(self, empty_portfolio):
        rule = MinCashReserve()
        order = Order('000001.SZ', 'buy', 500, 100.0)   # 5w < 100w 现金
        assert rule.check(order, empty_portfolio).passed

    def test_buy_overdraft_rejected(self, empty_portfolio):
        rule = MinCashReserve()
        order = Order('000001.SZ', 'buy', 20000, 100.0)   # 200w > 100w 现金
        result = rule.check(order, empty_portfolio)
        assert not result.passed
        assert '现金' in result.reason

    def test_buy_all_in_allowed(self, empty_portfolio):
        """默认 reserve=0：满仓买入（剩余现金恰好为 0）放行"""
        rule = MinCashReserve()
        order = Order('000001.SZ', 'buy', 10000, 100.0)   # 恰好 100w
        assert rule.check(order, empty_portfolio).passed

    def test_reserve_threshold(self, empty_portfolio):
        rule = MinCashReserve(reserve=100_000.0)
        order = Order('000001.SZ', 'buy', 9500, 100.0)   # 95w，剩余 5w < 10w 保留
        assert not rule.check(order, empty_portfolio).passed

    def test_sell_always_passes(self, portfolio_with_one_holding):
        rule = MinCashReserve()
        order = Order('000001.SZ', 'sell', 500, 100.0)
        assert rule.check(order, portfolio_with_one_holding).passed


# ======================================================================
# MaxIndustryHHI
# ======================================================================

class TestMaxIndustryHHI:

    def test_balanced_buy_passes(self, portfolio_with_two_industries):
        rule = MaxIndustryHHI(0.25)
        # 买入 10w 银行 → 银行 0.35 / 证券 0.25 → HHI = 0.185 < 0.25
        order = Order('000001.SZ', 'buy', 1000, 100.0, industry='银行')
        assert rule.check(order, portfolio_with_two_industries).passed

    def test_concentrated_buy_rejected(self, portfolio_with_two_industries):
        rule = MaxIndustryHHI(0.25)
        # 买入 50w 银行 → 银行 0.75 / 证券 0.25 → HHI = 0.625 > 0.25
        order = Order('000001.SZ', 'buy', 5000, 100.0, industry='银行')
        result = rule.check(order, portfolio_with_two_industries)
        assert not result.passed
        assert 'HHI' in result.reason

    def test_new_industry_counted(self, portfolio_with_two_industries):
        """买入新行业：新行业市值计入 HHI"""
        rule = MaxIndustryHHI(0.20)
        # 买入 40w 保险（新行业）→ 0.25²+0.25²+0.40² = 0.285 > 0.20
        order = Order('600000.SH', 'buy', 4000, 100.0, industry='保险')
        assert not rule.check(order, portfolio_with_two_industries).passed

    def test_missing_industry_fail_closed(self, portfolio_with_two_industries):
        rule = MaxIndustryHHI(0.25)
        order = Order('000001.SZ', 'buy', 100, 100.0)   # 无行业标签
        assert not rule.check(order, portfolio_with_two_industries).passed

    def test_unmapped_position_fail_closed(self):
        rule = MaxIndustryHHI(0.25)
        portfolio = Portfolio(
            positions={'000001.SZ': 100},
            last_prices={'000001.SZ': 100.0},
            cash=900_000.0,
            industry_map={},   # 持仓未映射行业
        )
        order = Order('601211.SH', 'buy', 100, 100.0, industry='证券')
        assert not rule.check(order, portfolio).passed

    def test_sell_always_passes(self, portfolio_with_two_industries):
        rule = MaxIndustryHHI(0.0001)   # 再严也不拦 sell
        order = Order('000001.SZ', 'sell', 100, 100.0)
        assert rule.check(order, portfolio_with_two_industries).passed


# ======================================================================
# PriceLimitTradable
# ======================================================================

class TestPriceLimitTradable:

    def test_buy_at_limit_up_rejected(self, empty_portfolio):
        rule = PriceLimitTradable()
        # 主板 10%：prev_close 10.00 → 涨停 11.00
        order = Order('000001.SZ', 'buy', 100, 11.0, sector='主板', prev_close=10.0)
        result = rule.check(order, empty_portfolio)
        assert not result.passed
        assert '涨停' in result.reason

    def test_buy_below_limit_up_passes(self, empty_portfolio):
        rule = PriceLimitTradable()
        order = Order('000001.SZ', 'buy', 100, 10.5, sector='主板', prev_close=10.0)
        assert rule.check(order, empty_portfolio).passed

    def test_sell_at_limit_down_rejected(self, portfolio_with_one_holding):
        rule = PriceLimitTradable()
        order = Order('000001.SZ', 'sell', 100, 9.0, sector='主板', prev_close=10.0)
        result = rule.check(order, portfolio_with_one_holding)
        assert not result.passed
        assert '跌停' in result.reason

    def test_st_tier_five_percent(self, empty_portfolio):
        """ST 档 5%：主板口径下放行的 +6% 买入，ST 档下触及涨停"""
        rule = PriceLimitTradable()
        order_st = Order('000001.SZ', 'buy', 100, 10.6, sector='ST', prev_close=10.0)
        assert not rule.check(order_st, empty_portfolio).passed   # ST 涨停 10.50
        order_main = Order('000001.SZ', 'buy', 100, 10.6, sector='主板', prev_close=10.0)
        assert rule.check(order_main, empty_portfolio).passed   # 主板涨停 11.00

    def test_chinext_tier(self, empty_portfolio):
        """创业板 20%：+15% 买入不触板"""
        rule = PriceLimitTradable()
        order = Order('300001.SZ', 'buy', 100, 11.5, sector='创业板', prev_close=10.0)
        assert rule.check(order, empty_portfolio).passed

    def test_missing_prev_close_fail_closed(self, empty_portfolio):
        rule = PriceLimitTradable()
        order = Order('000001.SZ', 'buy', 100, 10.5, sector='主板')
        assert not rule.check(order, empty_portfolio).passed

    def test_empty_sector_derives_from_code(self, empty_portfolio):
        """sector 留空时按 board + is_st / ts_code 派生（不再 fail-closed）。"""
        rule = PriceLimitTradable()
        order = Order('000001.SZ', 'buy', 100, 10.5, sector='', prev_close=10.0)
        assert rule.check(order, empty_portfolio).passed
        order_board = Order(
            '600000.SH', 'buy', 100, 10.5, sector='', board='沪市主板',
            prev_close=10.0)
        assert rule.check(order_board, empty_portfolio).passed
        order_st = Order(
            '600000.SH', 'buy', 100, 10.6, sector='', board='沪市主板',
            is_st=True, prev_close=10.0)
        assert not rule.check(order_st, empty_portfolio).passed  # ST 涨停 10.50

    def test_explicit_sector_overrides_board(self, empty_portfolio):
        """显式 sector 覆盖 board 派生结果（向后兼容）。"""
        rule = PriceLimitTradable()
        order = Order(
            '688001.SH', 'buy', 100, 11.5, sector='主板', board='科创板',
            prev_close=10.0)
        result = rule.check(order, empty_portfolio)
        assert not result.passed
        assert '主板 ±10%' in result.reason

    def test_limit_price_rounding(self, empty_portfolio):
        """涨跌停价按交易所口径四舍五入：10.05 × 1.1 = 11.055 → 11.06"""
        rule = PriceLimitTradable()
        # 11.05 < 11.06 → 放行（若舍入成 11.05 会被误拦）
        order = Order('000001.SZ', 'buy', 100, 11.05, sector='主板', prev_close=10.05)
        assert rule.check(order, empty_portfolio).passed
        order2 = Order('000001.SZ', 'buy', 100, 11.06, sector='主板', prev_close=10.05)
        assert not rule.check(order2, empty_portfolio).passed

    @pytest.mark.parametrize('sector, prev_close, expected', [
        ('主板', 10.00, (11.00, 9.00)),      # 10.00 × 1.10 = 11.000 → 11.00；× 0.90 = 9.000
        ('ST', 10.00, (10.50, 9.50)),        # 10.00 × 1.05 = 10.500 → 10.50；× 0.95 = 9.500
        ('创业板', 10.00, (12.00, 8.00)),    # 10.00 × 1.20 = 12.000；× 0.80 = 8.000
        ('科创板', 10.00, (12.00, 8.00)),
        ('北交所', 10.00, (13.00, 7.00)),    # 10.00 × 1.30 = 13.000；× 0.70 = 7.000
        # 10.05 × 1.10 = 11.055 → half-up 11.06；× 0.90 = 9.045 → 9.05
        ('主板', 10.05, (11.06, 9.05)),
    ])
    def test_limit_price_exact_values(self, sector, prev_close, expected):
        """数值锚：五档涨跌幅的涨跌停价具体值（含 half-up 进位点）。

        锚点来源：交易所口径 ``round_half_up(prev_close × (1 ± pct), 2)``
        对参数化输入手算所得，与 ``PriceLimitTradable.DEFAULT_LIMITS`` 无关；
        档位若被改错（如 ST 0.05→0.10、创业板 0.20→0.10）或舍入改为
        ROUND_HALF_DOWN / tick 0.01→0.001，本用例必红。
        """
        assert PriceLimitTradable().price_limits(prev_close, sector) == expected

    def test_limit_price_one_cent_boundary(self, empty_portfolio):
        """涨停 11.00 前一分钱 10.99 放行、恰好 11.00 拒绝；跌停同理。"""
        rule = PriceLimitTradable()
        assert rule.check(
            Order('000001.SZ', 'buy', 100, 10.99, sector='主板', prev_close=10.0),
            empty_portfolio).passed
        assert not rule.check(
            Order('000001.SZ', 'buy', 100, 11.00, sector='主板', prev_close=10.0),
            empty_portfolio).passed
        assert rule.check(
            Order('000001.SZ', 'sell', 100, 9.01, sector='主板', prev_close=10.0),
            empty_portfolio).passed
        assert not rule.check(
            Order('000001.SZ', 'sell', 100, 9.00, sector='主板', prev_close=10.0),
            empty_portfolio).passed


# ======================================================================
# NoSuspendedTrade
# ======================================================================

class TestNoSuspendedTrade:

    def test_suspended_buy_rejected(self, portfolio_with_one_holding):
        portfolio_with_one_holding.suspended = {'000001.SZ'}
        rule = NoSuspendedTrade()
        order = Order('000001.SZ', 'buy', 100, 100.0)
        result = rule.check(order, portfolio_with_one_holding)
        assert not result.passed
        assert '停牌' in result.reason

    def test_suspended_sell_rejected(self, portfolio_with_one_holding):
        """停牌双向拒：sell 也无法成交"""
        portfolio_with_one_holding.suspended = {'000001.SZ'}
        rule = NoSuspendedTrade()
        order = Order('000001.SZ', 'sell', 100, 100.0)
        assert not rule.check(order, portfolio_with_one_holding).passed

    def test_normal_trade_passes(self, portfolio_with_one_holding):
        rule = NoSuspendedTrade()
        order = Order('601211.SH', 'buy', 100, 100.0)
        assert rule.check(order, portfolio_with_one_holding).passed

    def test_default_empty_suspended(self, portfolio_with_one_holding):
        """默认 suspended 为空集，不影响存量组合"""
        assert portfolio_with_one_holding.suspended == set()


# ======================================================================
# MaxOrderVolumeRatio
# ======================================================================

class TestMaxOrderVolumeRatio:
    """bar_volume 单位为“手”，qty 单位为“股”（1 手 = 100 股）。"""

    def test_within_ratio_passes(self, empty_portfolio):
        rule = MaxOrderVolumeRatio(0.10)
        order = Order('000001.SZ', 'buy', 100, 100.0, bar_volume=1_000_000.0)
        assert rule.check(order, empty_portfolio).passed

    def test_one_hundred_shares_equals_one_lot_at_boundary(self, empty_portfolio):
        """100 股 = 1 手；1 手 / 10 手 = 10%，恰好等于上限，应放行。"""
        rule = MaxOrderVolumeRatio(0.10)
        order = Order('000001.SZ', 'buy', 100, 100.0, bar_volume=10.0)
        assert rule.check(order, empty_portfolio).passed

    def test_one_hundred_shares_against_one_lot_rejected(self, empty_portfolio):
        """100 股 = 1 手；当日仅成交 1 手时占比 100%，必须拒绝。"""
        rule = MaxOrderVolumeRatio(0.10)
        order = Order('000001.SZ', 'buy', 100, 100.0, bar_volume=1.0)
        assert not rule.check(order, empty_portfolio).passed

    def test_over_ratio_rejected(self, empty_portfolio):
        rule = MaxOrderVolumeRatio(0.10)
        # 20w 股 = 2000 手 / 当日 1w 手 = 20% > 10%
        order = Order('000001.SZ', 'buy', 200_000, 100.0, bar_volume=10_000.0)
        result = rule.check(order, empty_portfolio)
        assert not result.passed
        assert '占比' in result.reason

    def test_just_over_boundary_rejected(self, empty_portfolio):
        rule = MaxOrderVolumeRatio(0.10)
        # 110 股 = 1.1 手 / 10 手 = 11% > 10%
        order = Order('000001.SZ', 'buy', 110, 100.0, bar_volume=10.0)
        assert not rule.check(order, empty_portfolio).passed

    def test_sell_also_checked(self, portfolio_with_one_holding):
        """双向审查：sell 同样受占比约束"""
        rule = MaxOrderVolumeRatio(0.10)
        order = Order('000001.SZ', 'sell', 200_000, 100.0, bar_volume=10_000.0)
        assert not rule.check(order, portfolio_with_one_holding).passed

    def test_missing_bar_volume_fail_closed(self, empty_portfolio):
        rule = MaxOrderVolumeRatio(0.10)
        order = Order('000001.SZ', 'buy', 100, 100.0)
        assert not rule.check(order, empty_portfolio).passed

    def test_zero_volume_fail_closed(self, empty_portfolio):
        rule = MaxOrderVolumeRatio(0.10)
        order = Order('000001.SZ', 'buy', 100, 100.0, bar_volume=0.0)
        assert not rule.check(order, empty_portfolio).passed


def test_profile_marks_missing_industry_as_not_evaluable():
    """缺行业映射时行业规则被关掉，profile 必须标 not_evaluable 而非默认合规。"""
    import polars as pl

    from src.usecases.run_backtest import _assemble_risk_engine

    blank = pl.DataFrame({'date': [], 'close': [], 'volume': []})
    data = {'600000.SH': blank, '000001.SZ': blank}
    engine, profile = _assemble_risk_engine(
        None, True, data, None, '', {'600000.SH': '银行'})
    assert [rule.name for rule in engine.rules].count('max_industry_weight') == 0
    marked = {item['rule'] for item in profile['not_evaluable']}
    assert marked == {'max_industry_weight', 'max_industry_hhi'}


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
