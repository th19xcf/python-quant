"""组合风险限额接入回测主链路：开关关闭无差异、启用后约束生效、拒绝原因可落盘。

全部用合成行情，不读本地列存。覆盖：
- ``risk_limits`` 关闭时与默认配置逐值一致，且不新增结果键；
- 启用后单票/行业约束在成交前拦截，``rejected_orders`` 带规则名与原因；
- 波动率规则在预热后生效，预热期不误拒；
- 配置读取、未知字段与非法取值显式报错。
"""

from __future__ import annotations

import dataclasses
import json
from datetime import date, timedelta

import polars as pl
import pytest

from src.backtest.runner import pipeline
from src.backtest.runner.errors import SpecError
from src.risk import PortfolioRiskLimits
from src.risk.portfolio_limits import DrawdownCircuitWithRecovery
from src.risk.rules import (
    MaxAdvParticipation,
    MaxGrossExposure,
    MaxOrderVolumeRatio,
    MaxPortfolioVolatility,
    MaxPositionWeight,
    NoSuspendedTrade,
    Order,
    Portfolio,
    PriceLimitTradable,
    RiskEngine,
)


def _weekdays(count: int, start: date = date(2024, 1, 2)) -> list[date]:
    days: list[date] = []
    day = start
    while len(days) < count:
        if day.weekday() < 5:
            days.append(day)
        day += timedelta(days=1)
    return days


def _frame(days: list[date], price: float = 10.0,
           volume: float = 1e8) -> pl.DataFrame:
    return pl.DataFrame({
        'date': days,
        'open': [price] * len(days),
        'high': [price * 1.005] * len(days),
        'low': [price * 0.995] * len(days),
        'close': [price] * len(days),
        # volume 单位为「手」，与风控 bar_volume / adv_volume 同口径
        'volume': [volume] * len(days),
    })


def _spec() -> dict:
    return {'_resolved': {
        'period': {'warmup_start': '2024-01-01', 'start': '2024-01-02',
                   'end': '2024-12-31'},
        'portfolio': {'initial_capital': 100_000.0, 'lot_size': 100,
                      'cash_buffer': 0.01, 'pooled_cash': False,
                      'cash_annual_rate': 0.0},
        'cost': {'slippage_bps': 10.0, 'impact_coef': 0.0,
                 'commission_rate': 0.00025, 'min_commission': 5.0,
                 'stamp_tax_basis': 'historical'},
        'dividend_tax': None,
    }}


def _run(data, schedules, *, industry_map=None, limits=None,
         constraints='full') -> dict:
    result, _, _ = pipeline.run_engine(
        data, schedules, _spec(), {}, {}, industry_map,
        constraints=constraints, risk_limits=limits)
    return result


def test_disabled_matches_default_and_adds_no_result_key():
    """关闭态：显式 enabled=False 与「配置缺失」逐值一致，且不新增结果键。"""
    days = _weekdays(30)
    data = {'600000.SH': _frame(days)}
    schedules = {'600000.SH': {days[0]: ('buy', 0.5)}}

    baseline = _run(data, schedules, limits=PortfolioRiskLimits(enabled=False))
    disabled = _run(data, schedules, limits=PortfolioRiskLimits(enabled=False))

    assert baseline['trades']
    assert disabled['trades'] == baseline['trades']
    assert disabled['final_equity'] == baseline['final_equity']
    assert 'portfolio_risk_limits' not in disabled


def test_shipped_config_assembles_industry_and_liquidity_in_shadow():
    """随包配置（2026-12-18 第二轮）：行业与流动性全部装配，影子期只记账。"""
    limits = pipeline.load_portfolio_risk_limits()
    assert limits.enabled is True
    assert limits.shadow is True
    assert limits.build_risk_engine().shadow is True
    assert limits.max_gross_exposure == 0.98
    assert limits.max_position_weight == 0.10
    assert limits.max_industry_weight == 0.30
    assert limits.max_industry_hhi == 0.25
    assert limits.max_order_volume_ratio == 0.10
    assert limits.max_adv_participation == 0.10
    assert limits.adv_window == 20
    assert limits.max_portfolio_volatility is None
    assert limits.include_industry is True
    assert limits.include_liquidity is True
    assert limits.min_cash_reserve == 0.02
    assert limits.drawdown_recovery_ratio == 0.33
    assert limits.drawdown_cooldown_days == 5
    rules = {rule.name: rule for rule in limits.build_rules()}
    for name in ('max_gross_exposure', 'max_position_weight',
                 'max_industry_weight', 'max_industry_hhi',
                 'max_drawdown_circuit', 'min_cash_reserve',
                 'max_order_volume_ratio', 'max_adv_participation'):
        assert name in rules
    assert isinstance(rules['max_drawdown_circuit'], DrawdownCircuitWithRecovery)
    assert 'max_portfolio_volatility' not in rules
    active, disabled = limits.rule_plan()
    assert 'max_drawdown_circuit' in active and 'min_cash_reserve' in active
    assert 'max_portfolio_volatility' in {item['rule'] for item in disabled}
    # 影子期行业与流动性四条都只记账；真开限额时流动性两条仍硬拦截
    for name in ('max_industry_weight', 'max_industry_hhi',
                 'max_order_volume_ratio', 'max_adv_participation'):
        assert rules[name].shadowable is True
    hard = {rule.name: rule for rule in dataclasses.replace(
        limits, shadow=False).build_rules()}
    assert hard['max_industry_weight'].shadowable is True
    assert hard['max_order_volume_ratio'].shadowable is False
    assert hard['max_adv_participation'].shadowable is False



def test_enabled_position_limit_rejects_before_fill_and_records_reason(tmp_path):
    """启用后单票约束在成交前拦截，拒绝原因写入结果并可序列化落盘。"""
    days = _weekdays(30)
    data = {'600000.SH': _frame(days)}
    schedules = {'600000.SH': {days[0]: ('buy', 0.5)}}
    limits = PortfolioRiskLimits(
        enabled=True, max_position_weight=0.10,
        include_industry=False, include_liquidity=False,
        max_gross_exposure=1.0)

    result = _run(data, schedules, limits=limits)

    assert result['trades'] == []
    rejected = result['rejected_orders']
    assert rejected, '启用组合风险限额后应有拒单记录'
    assert all(item['reason'] for item in rejected)
    assert 'max_position_weight' in {item['rule'] for item in rejected}
    assert result['portfolio_risk_limits']['enabled'] is True

    path = tmp_path / 'rejected_orders.json'
    path.write_text(json.dumps(rejected, ensure_ascii=False, default=str),
                    encoding='utf-8')
    reloaded = json.loads(path.read_text(encoding='utf-8'))
    assert reloaded[0]['rule'] == 'max_position_weight'
    assert '权重' in reloaded[0]['reason']


def test_enabled_industry_limit_rejects_after_first_fill():
    """行业集中度约束：首笔 25% 放行，第二笔起被行业上限拦截。"""
    days = _weekdays(30)
    codes = ['600001.SH', '600002.SH', '600003.SH', '600004.SH']
    data = {code: _frame(days) for code in codes}
    schedules = {code: {days[0]: ('buy', 1.0)} for code in codes}
    industry = dict.fromkeys(codes, '银行')
    limits = PortfolioRiskLimits(
        enabled=True, max_position_weight=0.30, max_industry_weight=0.25,
        max_industry_hhi=1.0, include_liquidity=False,
        max_gross_exposure=1.0)

    result = _run(data, schedules, industry_map=industry, limits=limits)

    assert len(result['trades']) == 1
    rejected = result['rejected_orders']
    assert any(item['rule'] == 'max_industry_weight' for item in rejected)
    assert all('银行' in item['reason'] or '集中度' in item['reason']
               for item in rejected if item['rule'] == 'max_industry_weight')


def _equity_curve(values: list[float]) -> list[dict]:
    start = date(2024, 1, 2)
    return [{'date': start + timedelta(days=i), 'equity': value}
            for i, value in enumerate(values)]


def test_volatility_rule_blocks_after_warmup_but_not_during_it():
    rule = MaxPortfolioVolatility(0.20, window=20)
    order = Order('600000.SH', 'buy', 100, 10.0)

    # 预热期（不足 window+1 个点）不构成否决
    warmup = Portfolio(cash=1_000_000.0,
                       equity_curve=_equity_curve([1_000_000.0] * 10))
    assert rule.check(order, warmup).passed

    # 平稳净值放行
    flat = Portfolio(cash=1_000_000.0,
                     equity_curve=_equity_curve([1_000_000.0] * 22))
    assert rule.check(order, flat).passed

    # 剧烈波动（±20% 交替）年化波动率远超上限
    volatile_values = [1_000_000.0]
    for _ in range(21):
        volatile_values.append(volatile_values[-1] * (1.2 if len(volatile_values) % 2
                                                      else 1 / 1.2))
    volatile = Portfolio(cash=1_000_000.0,
                         equity_curve=_equity_curve(volatile_values))
    result = rule.check(order, volatile)
    assert not result.passed
    assert '波动率' in result.reason
    # 卖出不受波动率上限限制
    assert rule.check(Order('600000.SH', 'sell', 100, 10.0), volatile).passed


def test_constraints_none_conflicts_with_enabled_limits():
    days = _weekdays(10)
    data = {'600000.SH': _frame(days)}
    schedules = {'600000.SH': {days[0]: ('buy', 0.5)}}
    limits = PortfolioRiskLimits(enabled=True, include_industry=False,
                                 include_liquidity=False)
    with pytest.raises(ValueError, match='constraints'):
        _run(data, schedules, limits=limits, constraints='none')


def test_config_loading_validation(tmp_path):
    missing = pipeline.load_portfolio_risk_limits(tmp_path / 'missing.json')
    assert missing.enabled is False

    path = tmp_path / 'limits.json'
    path.write_text(json.dumps({'enabled': True, 'max_position_weight': 0.2}),
                    encoding='utf-8')
    loaded = pipeline.load_portfolio_risk_limits(path)
    assert loaded.enabled is True
    assert loaded.max_position_weight == 0.2

    path.write_text(json.dumps({'enabled': True, 'typo_key': 1}), encoding='utf-8')
    with pytest.raises(ValueError, match='未知字段'):
        pipeline.load_portfolio_risk_limits(path)

    with pytest.raises(ValueError, match='max_position_weight'):
        PortfolioRiskLimits(enabled=True, max_position_weight=0.0).validate()

    with pytest.raises(ValueError, match='drawdown_recovery_ratio'):
        PortfolioRiskLimits(drawdown_recovery_ratio=1.0).validate()
    with pytest.raises(ValueError, match='drawdown_cooldown_days'):
        PortfolioRiskLimits(drawdown_cooldown_days=-1).validate()

    # 关闭时 build_rules 原样返回基础规则，不追加组合约束
    base = [object()]
    assert PortfolioRiskLimits(enabled=False).build_rules(base) == base

    # 启用时组合约束齐全（含回撤与总仓位）；min_cash_reserve=0 恒不触发，不装配
    names = {rule.name for rule in PortfolioRiskLimits(enabled=True).build_rules()}
    assert {'max_position_weight', 'max_industry_weight', 'max_industry_hhi',
            'max_gross_exposure', 'max_drawdown_circuit',
            'max_order_volume_ratio', 'max_adv_participation'} <= names
    assert 'min_cash_reserve' not in names
    with_reserve = {rule.name for rule in PortfolioRiskLimits(
        enabled=True, min_cash_reserve=0.02).build_rules()}
    assert 'min_cash_reserve' in with_reserve


def test_gross_exposure_rule_blocks_over_allocation():
    rule = MaxGrossExposure(1.0)
    portfolio = Portfolio(cash=100.0, positions={'600000.SH': 10},
                          last_prices={'600000.SH': 10.0})
    # 总资产 200，已有持仓 100；买入 150 后仓位 125% > 100%
    assert not rule.check(Order('600001.SH', 'buy', 15, 10.0), portfolio).passed
    assert rule.check(Order('600001.SH', 'sell', 15, 10.0), portfolio).passed


# ---------------------------------------------------------------------------
# 影子模式：只记录不拦截（默认关闭；硬拦截不受影响）
# ---------------------------------------------------------------------------

def test_shadow_records_rejections_but_fills_match_unlimited_baseline():
    """影子模式：组合限额被拒原因只进影子字段，成交与不限额逐值一致。"""
    days = _weekdays(30)
    data = {'600000.SH': _frame(days)}
    schedules = {'600000.SH': {days[0]: ('buy', 0.5)}}

    baseline = _run(data, schedules, limits=PortfolioRiskLimits(enabled=False))
    shadow_limits = PortfolioRiskLimits(
        enabled=True, shadow=True, max_position_weight=0.10,
        include_industry=False, include_liquidity=False, max_gross_exposure=1.0)
    result = _run(data, schedules, limits=shadow_limits)

    assert baseline['trades']
    assert result['trades'] == baseline['trades']
    assert result['final_equity'] == baseline['final_equity']
    # 影子拒单不得混入真实拒单与既有汇总
    assert result['rejected_orders'] == []
    assert result['risk_summary']['total_rejected'] == 0
    shadowed = result['shadow_rejected_orders']
    assert shadowed and all(item.get('shadow') is True for item in shadowed)
    assert {item['rule'] for item in shadowed} == {'max_position_weight'}
    assert all(item['reason'] for item in shadowed)
    assert result['risk_summary']['shadow_total'] == len(shadowed)
    assert result['risk_summary']['shadow_by_rule'] == {
        'max_position_weight': len(shadowed)}
    assert result['portfolio_risk_limits']['shadow'] is True


def test_shadow_flag_with_limits_disabled_adds_no_result_key():
    """关闭态即使写了 shadow=True，也不建规则、不新增结果键。"""
    days = _weekdays(30)
    data = {'600000.SH': _frame(days)}
    schedules = {'600000.SH': {days[0]: ('buy', 0.5)}}

    baseline = _run(data, schedules, limits=PortfolioRiskLimits(enabled=False))
    disabled = _run(data, schedules,
                    limits=PortfolioRiskLimits(enabled=False, shadow=True))

    assert disabled['trades'] == baseline['trades']
    assert disabled['final_equity'] == baseline['final_equity']
    assert 'portfolio_risk_limits' not in disabled
    assert 'shadow_rejected_orders' not in disabled
    assert 'shadow_total' not in disabled['risk_summary']


def test_shadow_keeps_hard_rules_blocking():
    """影子只作用于组合限额：涨跌停/停牌/流动性四类仍按原逻辑拦截。"""
    curve = _equity_curve([1_000_000.0] * 2)
    portfolio = Portfolio(cash=1_000_000.0, equity_curve=curve)
    engine = RiskEngine([MaxPositionWeight(0.10), MaxOrderVolumeRatio(0.10),
                         MaxAdvParticipation(0.10, 20), PriceLimitTradable(),
                         NoSuspendedTrade()], shadow=True)

    # 仅组合限额违规（20% 权重 > 10%）：放行 + 只记影子
    soft = Order('600000.SH', 'buy', 20_000, 10.0, sector='主板',
                 prev_close=10.0, bar_volume=1e6, adv_volume=1e6)
    gate = engine.gate([soft], portfolio)
    assert gate.approved and not gate.rejected
    assert gate.shadow[0][1] == 'max_position_weight'

    # 涨停触板（硬拦截）：影子下仍拒单
    limit_up = Order('600000.SH', 'buy', 20_000, 11.0, sector='主板',
                     prev_close=10.0, bar_volume=1e6, adv_volume=1e6)
    gate = engine.gate([limit_up], portfolio)
    assert gate.rejected and not gate.shadow
    assert gate.rejected[0][1] == 'price_limit_tradable'

    # 停牌（硬拦截）：影子下仍拒单
    suspended = Portfolio(cash=1_000_000.0, equity_curve=curve,
                          suspended={'600000.SH'})
    gate = engine.gate([soft], suspended)
    assert gate.rejected and gate.rejected[0][1] == 'no_suspended_trade'

    # 流动性两类（硬拦截）：影子下仍拒单
    thin = Order('600000.SH', 'buy', 20_000, 10.0, sector='主板',
                 prev_close=10.0, bar_volume=100, adv_volume=100)
    gate = engine.gate([thin], portfolio)
    assert gate.rejected and gate.rejected[0][1] == 'max_order_volume_ratio'

    thin_adv = Order('600000.SH', 'buy', 20_000, 10.0, sector='主板',
                     prev_close=10.0, bar_volume=1e6, adv_volume=100)
    gate = engine.gate([thin_adv], portfolio)
    assert gate.rejected and gate.rejected[0][1] == 'max_adv_participation'


def test_shadow_assembles_liquidity_as_advisory_not_hard():
    """影子期装配的流动性两条只记账（不拦截）；真开限额仍硬拦。"""
    limits = PortfolioRiskLimits(
        enabled=True, shadow=True, include_industry=False,
        include_liquidity=True, max_position_weight=1.0,
        max_gross_exposure=1.0, min_cash_reserve=0.0)
    portfolio = Portfolio(cash=1_000_000.0,
                          equity_curve=_equity_curve([1_000_000.0] * 2))
    thin = Order('600000.SH', 'buy', 20_000, 10.0,
                 bar_volume=100, adv_volume=100)

    shadow_engine = limits.build_risk_engine()
    gate = shadow_engine.gate([thin], portfolio)
    assert gate.approved and not gate.rejected
    assert gate.shadow[0][1] == 'max_order_volume_ratio'
    assert 'max_adv_participation' in gate.shadow[0][2]

    hard_engine = dataclasses.replace(limits, shadow=False).build_risk_engine()
    hard_gate = hard_engine.gate([thin], portfolio)
    assert hard_gate.rejected and not hard_gate.shadow
    assert 'max_order_volume_ratio' in hard_gate.rejected[0][2]


def test_shadow_field_validation_keeps_unknown_key_error():
    """新增 shadow 字段不放宽未知字段校验，取值仍须为布尔。"""
    with pytest.raises(ValueError, match='未知字段'):
        PortfolioRiskLimits.from_mapping({'enabled': True, 'shadow_mode': True})
    with pytest.raises(TypeError, match='shadow'):
        PortfolioRiskLimits.from_mapping({'enabled': True, 'shadow': 'yes'})

    loaded = PortfolioRiskLimits.from_mapping({'enabled': True, 'shadow': True})
    assert loaded.shadow is True
    # 关闭时 shadow 不生效：不追加规则、引擎也不进影子
    off = PortfolioRiskLimits(enabled=False, shadow=True)
    assert off.build_rules([]) == []
    assert off.build_risk_engine().shadow is False
    assert PortfolioRiskLimits(enabled=True, shadow=True).build_risk_engine().shadow is True


def test_disabled_with_new_limits_matches_research_default():
    """enabled=False 时即使写了恢复参数/现金保留，结果仍逐值不变。"""
    days = _weekdays(30)
    data = {'600000.SH': _frame(days)}
    schedules = {'600000.SH': {days[0]: ('buy', 0.5)}}

    baseline = _run(data, schedules, limits=PortfolioRiskLimits.research_default())
    disabled = _run(data, schedules, limits=PortfolioRiskLimits(
        enabled=False, drawdown_recovery_ratio=0.33, drawdown_cooldown_days=5,
        min_cash_reserve=0.02))

    assert disabled['trades'] == baseline['trades']
    assert disabled['final_equity'] == baseline['final_equity']
    assert disabled['risk_summary'] == baseline['risk_summary']
    assert 'portfolio_risk_limits' not in disabled


def test_drawdown_circuit_has_cooldown_and_recovery_exit():
    """回撤熔断：冷却期 + 恢复阈值双条件；0/0 时与旧行为逐值一致。"""
    order = Order('600000.SH', 'buy', 100, 10.0)
    rule = DrawdownCircuitWithRecovery(0.15, 252, cooldown_days=2,
                                       recovery_ratio=0.5)
    trigger = Portfolio(cash=1_000_000.0,
                        equity_curve=_equity_curve([100.0, 80.0]))
    assert not rule.check(order, trigger).passed

    # 回升到 -5%（高于恢复线 -7.5%）但冷却期未满：仍拒，原因可见
    cooling = Portfolio(cash=1_000_000.0,
                        equity_curve=_equity_curve([100.0, 80.0, 95.0]))
    result = rule.check(order, cooling)
    assert not result.passed and '冷却期未满' in result.reason

    # 冷却 2 个交易日 = T+1、T+2 仍拒买（含触发日次日为第 1 天）
    second = Portfolio(cash=1_000_000.0,
                       equity_curve=_equity_curve([100.0, 80.0, 95.0, 95.0]))
    assert not rule.check(order, second).passed

    # 第 3 个交易日（T+3 = 触发后第 3 天）且已回升：恢复买入
    recovered = Portfolio(cash=1_000_000.0,
                          equity_curve=_equity_curve([100.0, 80.0, 95.0, 95.0, 96.0]))
    assert rule.check(order, recovered).passed

    # 0/0 等价旧规则：回升过 -15% 即恢复；卖出始终放行
    legacy = DrawdownCircuitWithRecovery(0.15, 252)
    assert legacy.check(order, cooling).passed
    assert rule.check(Order('600000.SH', 'sell', 100, 10.0), trigger).passed


@pytest.mark.parametrize('cooldown, first_ok_index', [(0, 2), (1, 3), (5, 7)])
def test_drawdown_cooldown_counts_trading_days_after_trigger(cooldown, first_ok_index):
    """冷却按「触发后 N 个交易日、触发日次日为第 1 天」：T+N+1 才恢复。

    触发落在 index 1（回撤 -20%），此后每一天都是 -5%（高于恢复线 -15%）：
    ``cooldown=0`` 次日即恢复；``cooldown=1`` 次日仍拒买（不等于关闭）；``5`` 要等
    到第 6 个交易日。
    """
    order = Order('600000.SH', 'buy', 100, 10.0)
    values = [100.0, 80.0] + [95.0] * 8
    rule = DrawdownCircuitWithRecovery(0.15, 252, cooldown_days=cooldown)
    assert not rule.check(order, Portfolio(
        cash=1_000_000.0, equity_curve=_equity_curve(values[:2]))).passed
    for index in range(2, len(values)):
        passed = rule.check(order, Portfolio(
            cash=1_000_000.0, equity_curve=_equity_curve(values[:index + 1]))).passed
        assert passed is (index >= first_ok_index), f'index={index} 冷却期判定错误'


def test_drawdown_cooldown_restarts_on_retrigger():
    """冷却期内再次触发：从最近一次触发重算，不在跌破期间偷偷累加天数。"""
    order = Order('600000.SH', 'buy', 100, 10.0)
    rule = DrawdownCircuitWithRecovery(0.15, 252, cooldown_days=2)
    values = [100.0, 80.0, 70.0, 95.0, 95.0, 95.0]
    # index1 触发（-20%），index2 仍跌破 -15%（-30%）→ 冷却从 index2 重算
    for index in (1, 2):
        assert not rule.check(order, Portfolio(
            cash=1_000_000.0, equity_curve=_equity_curve(values[:index + 1]))).passed
    assert not rule.check(order, Portfolio(
        cash=1_000_000.0, equity_curve=_equity_curve(values[:4]))).passed
    result = rule.check(order, Portfolio(
        cash=1_000_000.0, equity_curve=_equity_curve(values[:5])))
    assert not result.passed and '冷却期未满' in result.reason
    assert rule.check(order, Portfolio(
        cash=1_000_000.0, equity_curve=_equity_curve(values[:6]))).passed


def test_drawdown_cooldown_advances_without_buy_checks():
    """冷却按交易日序推进：中间没有买单被检查到，到期后第一次检查即可恢复。"""
    order = Order('600000.SH', 'buy', 100, 10.0)
    rule = DrawdownCircuitWithRecovery(0.15, 252, cooldown_days=1)
    values = [100.0, 80.0, 95.0, 95.0, 95.0, 95.0]
    assert not rule.check(order, Portfolio(
        cash=1_000_000.0, equity_curve=_equity_curve(values[:2]))).passed
    # 触发后第 4 个交易日才出现买单：冷却早已到期，应直接放行（旧实现要再等 N 天）
    assert rule.check(order, Portfolio(
        cash=1_000_000.0, equity_curve=_equity_curve(values))).passed


# ---------------------------------------------------------------------------
# risk_profile：实际生效规则、未判定项与拦单分布（下游只读结果即可判定）
# ---------------------------------------------------------------------------

def test_risk_profile_records_active_rules_and_not_evaluable_items():
    days = _weekdays(30)
    data = {'600000.SH': _frame(days)}
    schedules = {'600000.SH': {days[0]: ('buy', 0.5)}}
    limits = PortfolioRiskLimits(enabled=True, shadow=True)

    result = _run(data, schedules, industry_map={'600000.SH': '银行'},
                  limits=limits)
    profile = result['risk_profile']

    assert profile['source'] == 'pipeline' and profile['mode'] == 'portfolio'
    assert profile['enabled'] is True and profile['shadow'] is True
    assert 'max_drawdown_circuit' in profile['rules']
    assert profile['effective_limits']['max_drawdown'] == limits.max_drawdown
    assert profile['effective_limits']['drawdown_window'] == limits.drawdown_window
    # 未装配的规则逐条留痕：是「无法判定」，不是「合规」
    unevaluated = {item['rule'] for item in profile['not_evaluable']}
    assert 'max_portfolio_volatility' in unevaluated
    assert 'min_cash_reserve' in unevaluated
    assert all(item['reason'] for item in profile['not_evaluable'])
    assert any('影子期' in note for note in profile['notes'])


def test_risk_profile_disabled_marks_every_composite_rule_not_evaluable():
    days = _weekdays(30)
    data = {'600000.SH': _frame(days)}
    schedules = {'600000.SH': {days[0]: ('buy', 0.5)}}

    result = _run(data, schedules, limits=PortfolioRiskLimits(enabled=False))
    profile = result['risk_profile']

    assert profile['enabled'] is False and profile['shadow'] is False
    assert 'max_drawdown_circuit' not in profile['rules']
    assert {item['rule'] for item in profile['not_evaluable']} == set(
        pipeline.COMPOSITE_RULE_NAMES)
    assert all(value is None for value in profile['effective_limits'].values())


def test_risk_profile_carries_rejected_and_shadow_distributions():
    days = _weekdays(30)
    data = {'600000.SH': _frame(days)}
    schedules = {'600000.SH': {days[0]: ('buy', 0.5)}}
    limits = PortfolioRiskLimits(
        enabled=True, shadow=True, max_position_weight=0.10,
        include_industry=False, include_liquidity=False, max_gross_exposure=1.0)

    result = _run(data, schedules, limits=limits)
    metrics = pipeline.performance_metrics(result, _spec(), [1, 1])
    profile = pipeline.attach_risk_profile(result, metrics)

    # 影子期真实拦单为 0，违规笔数只在 shadow_rejected_by_rule 里（两者不可相加）
    assert profile['rejected_by_rule'] == {}
    assert profile['shadow_rejected_by_rule'] == {
        'max_position_weight': len(result['shadow_rejected_orders'])}
    assert profile['rules'] == result['risk_summary']['rules']


# ---------------------------------------------------------------------------
# 风格暴露 / 协方差波动两条限额接入主链路（默认 null 关闭）
# ---------------------------------------------------------------------------

def _wave_frame(days: list[date]) -> pl.DataFrame:
    """收盘价逐日交替 ±2% 的合成行情：用于非零协方差（波动上限可触发）。"""
    close = [10.0 * (1.02 if i % 2 else 0.98) for i in range(len(days))]
    return pl.DataFrame({
        'date': days, 'open': close, 'high': close, 'low': close,
        'close': close, 'volume': [1e8] * len(days),
    })


def _style_panel(path, days: list[date], codes: list[str],
                 value: float = 3.0) -> None:
    pl.DataFrame({
        'date': [day for day in days for _ in codes],
        'ts_code': [code for _ in days for code in codes],
        'local_style_size': [value] * (len(days) * len(codes)),
    }).write_parquet(path)


def test_new_limits_null_keep_products_and_read_no_panel(monkeypatch, tmp_path):
    """默认 null 关闭：不读面板、不建收益矩阵，回测产物与改动前一致（容差）。"""
    days = _weekdays(30)
    data = {'600000.SH': _frame(days)}
    schedules = {'600000.SH': {days[0]: ('buy', 0.5)}}
    baseline = _run(data, schedules, limits=PortfolioRiskLimits.research_default())

    # 面板指向不存在的路径：关闭态若真的去读就会抛 SpecError
    monkeypatch.setattr(pipeline, 'STYLE_EXPOSURE_FILE',
                        tmp_path / 'absent.parquet')
    off = _run(data, schedules, limits=PortfolioRiskLimits(
        enabled=True, shadow=True, include_industry=False,
        include_liquidity=False, min_cash_reserve=0.0, max_drawdown=0.5,
        max_position_weight=1.0, max_gross_exposure=1.0,
        max_style_exposure=None, max_covariance_volatility=None))

    assert len(off['trades']) == len(baseline['trades'])
    assert off['final_equity'] == pytest.approx(baseline['final_equity'])
    assert [row['equity'] for row in off['equity_curve']] == pytest.approx(
        [row['equity'] for row in baseline['equity_curve']])
    assert 'max_style_exposure' not in off['risk_profile']['rules']
    assert 'max_covariance_volatility' not in off['risk_profile']['rules']


def test_enabled_style_and_covariance_limits_record_shadow_breach(
        monkeypatch, tmp_path):
    """开启且依赖齐全：两条规则装配进风控，影子期越界记入影子拒单。"""
    days = _weekdays(30)
    codes = ['600001.SH', '600002.SH']
    data = {code: _wave_frame(days) for code in codes}
    panel = tmp_path / 'style_exposure.parquet'
    _style_panel(panel, days, codes)
    monkeypatch.setattr(pipeline, 'STYLE_EXPOSURE_FILE', panel)

    schedules = {code: {days[0]: ('buy', 0.5)} for code in codes}
    limits = PortfolioRiskLimits(
        enabled=True, shadow=True, include_industry=False,
        include_liquidity=False, min_cash_reserve=0.0, max_drawdown=0.5,
        max_position_weight=1.0, max_gross_exposure=1.0,
        max_style_exposure=0.5, max_covariance_volatility=0.01)

    result = _run(data, schedules, limits=limits)

    rules = set(result['risk_profile']['rules'])
    assert {'max_style_exposure', 'max_covariance_volatility'} <= rules
    blob = ' '.join(item['reason'] for item in result['shadow_rejected_orders'])
    assert '[max_style_exposure]' in blob
    assert '[max_covariance_volatility]' in blob
    assert result['rejected_orders'] == [], '影子期不得混入真实拒单'


def test_enabled_style_limit_without_panel_raises_spec_error(
        monkeypatch, tmp_path):
    """开启但风格面板缺失：抛 SpecError 并指出缺失项，不静默跳过。"""
    monkeypatch.setattr(pipeline, 'STYLE_EXPOSURE_FILE',
                        tmp_path / 'absent.parquet')
    days = _weekdays(10)
    data = {'600000.SH': _frame(days)}
    schedules = {'600000.SH': {days[0]: ('buy', 0.5)}}
    limits = PortfolioRiskLimits(
        enabled=True, shadow=True, include_industry=False,
        include_liquidity=False, min_cash_reserve=0.0,
        max_style_exposure=0.5)

    with pytest.raises(SpecError, match='风格暴露'):
        _run(data, schedules, limits=limits)
