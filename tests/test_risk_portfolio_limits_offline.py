"""组合风险限额（``src/risk/portfolio_limits.py``）离线补测：只补 CI 定向子集未触达的分支。

覆盖面（每条都断言返回值或异常信息，不做只调用不断言的空跑）：

- ``DrawdownCircuitWithRecovery.check`` 的四条出口：sell 放行、曲线缺失 fail-closed、
  触发即拒（含冷却提示）、未回升 / 冷却未满的分项原因、恢复后解锁；
- ``PortfolioRiskLimits.validate`` 的非法取值分支（类型、越界、窗口、恢复参数、波动率）；
- ``from_mapping`` 的未知字段拒绝、``rule_plan`` / ``describe`` 的装配披露；
- ``build_rules`` / ``build_risk_engine`` 的行业、保留金、流动性影子装配；
- ``load_portfolio_risk_limits`` 的缺失、非法 JSON、非对象与随包配置解析。

全部用例只构造内存对象，不读写 ``data/``。
"""

from __future__ import annotations

import json

import pytest

from src.risk.portfolio_limits import (
    DEFAULT_CONFIG_PATH,
    DEFAULT_MAX_GROSS_EXPOSURE,
    DEFAULT_VOLATILITY_WINDOW,
    DrawdownCircuitWithRecovery,
    PortfolioRiskLimits,
    _ShadowableAdvParticipation,
    _ShadowableOrderVolumeRatio,
    load_portfolio_risk_limits,
)
from src.risk.rules import (
    MaxAdvParticipation,
    MaxDrawdownCircuit,
    MaxIndustryHHI,
    MaxIndustryWeight,
    MaxOrderVolumeRatio,
    MaxPortfolioVolatility,
    MaxPositionWeight,
    MinCashReserve,
    Order,
    Portfolio,
)


def _curve(values: list[float]) -> list[dict[str, object]]:
    return [{'date': f'2026-01-{index + 1:02d}', 'equity': value}
            for index, value in enumerate(values)]


def _buy() -> Order:
    return Order(ts_code='000001.SZ', side='buy', qty=100, price=10.0)


def _sell() -> Order:
    return Order(ts_code='000001.SZ', side='sell', qty=100, price=10.0)


# ----------------------------------------------------------------------
# DrawdownCircuitWithRecovery
# ----------------------------------------------------------------------

def test_recovery_rule_passes_sell_through():
    rule = DrawdownCircuitWithRecovery(0.1, 252, cooldown_days=5, recovery_ratio=0.3)
    result = rule.check(_sell(), Portfolio(cash=1_000.0, equity_curve=_curve([100.0, 50.0])))
    assert result.passed is True
    assert result.reason == ''


def test_recovery_rule_fails_closed_without_equity_curve():
    rule = DrawdownCircuitWithRecovery(0.1, 252)
    result = rule.check(_buy(), Portfolio(cash=1_000.0))
    assert result.passed is False
    assert '权益曲线缺失' in result.reason


def test_recovery_rule_triggers_and_records_trigger_index():
    rule = DrawdownCircuitWithRecovery(0.1, 252, cooldown_days=2)
    portfolio = Portfolio(cash=1_000.0, equity_curve=_curve([100.0, 85.0]))
    result = rule.check(_buy(), portfolio)
    assert result.passed is False
    assert '组合回撤 -15.00% 超过熔断上限' in result.reason
    assert '冷却 2 个交易日' in result.reason
    assert rule._blocked is True
    assert rule._trigger_index == 1


def test_recovery_rule_reports_cooldown_not_elapsed():
    rule = DrawdownCircuitWithRecovery(0.1, 252, cooldown_days=3)
    assert rule.check(_buy(), Portfolio(cash=1_000.0,
                                        equity_curve=_curve([100.0, 85.0]))).passed is False
    # 回升到 -5%（高于 -10% 熔断线），但冷却只过去 1 个交易日
    result = rule.check(_buy(), Portfolio(cash=1_000.0,
                                          equity_curve=_curve([100.0, 85.0, 95.0])))
    assert result.passed is False
    assert '冷却期未满（已过 1 / 3 个交易日）' in result.reason
    assert '未回升至' not in result.reason


def test_recovery_rule_reports_recovery_line_not_reached():
    rule = DrawdownCircuitWithRecovery(0.1, 252, cooldown_days=0, recovery_ratio=0.5)
    assert rule.check(_buy(), Portfolio(cash=1_000.0,
                                        equity_curve=_curve([100.0, 85.0]))).passed is False
    # recovery_line = -5%，当前 -8% 未回升；冷却已满
    result = rule.check(_buy(), Portfolio(cash=1_000.0,
                                          equity_curve=_curve([100.0, 85.0, 92.0])))
    assert result.passed is False
    # 提示文案用 U+2212 负号（``−5.00%``），与代码内 f-string 逐字一致
    assert '回撤 -8.00% 未回升至 \u22125.00%' in result.reason
    assert '冷却期未满' not in result.reason


def test_recovery_rule_unlocks_after_cooldown_and_recovery():
    rule = DrawdownCircuitWithRecovery(0.1, 252, cooldown_days=2)
    assert rule.check(_buy(), Portfolio(cash=1_000.0,
                                        equity_curve=_curve([100.0, 85.0]))).passed is False
    # 第 4 个交易日起冷却（2 天）已满且回撤回到 -1%
    result = rule.check(_buy(), Portfolio(cash=1_000.0,
                                          equity_curve=_curve([100.0, 85.0, 86.0, 87.0, 99.0])))
    assert result.passed is True
    assert rule._blocked is False
    assert rule._trigger_index is None


def test_recovery_rule_retrigger_restarts_cooldown():
    rule = DrawdownCircuitWithRecovery(0.1, 252, cooldown_days=2)
    assert rule.check(_buy(), Portfolio(cash=1_000.0,
                                        equity_curve=_curve([100.0, 85.0]))).passed is False
    assert rule.check(_buy(), Portfolio(cash=1_000.0,
                                        equity_curve=_curve([100.0, 85.0, 80.0]))).passed is False
    assert rule._trigger_index == 2


def test_recovery_rule_defaults_equal_base_rule_semantics():
    rule = DrawdownCircuitWithRecovery(0.1, 252, cooldown_days=0, recovery_ratio=0.0)
    base = MaxDrawdownCircuit(0.1, 252)
    at_limit = Portfolio(cash=1_000.0, equity_curve=_curve([100.0, 91.0]))
    breached = Portfolio(cash=1_000.0, equity_curve=_curve([100.0, 80.0]))
    recovered = Portfolio(cash=1_000.0, equity_curve=_curve([100.0, 80.0, 95.0]))
    for portfolio, expected in ((at_limit, True), (breached, False), (recovered, True)):
        assert rule.check(_buy(), portfolio).passed is expected
        assert base.check(_buy(), portfolio).passed is expected


@pytest.mark.parametrize('kwargs', [
    {'cooldown_days': True},
    {'cooldown_days': -1},
    {'cooldown_days': 1.5},
    {'recovery_ratio': 1.0},
    {'recovery_ratio': -0.1},
    {'recovery_ratio': 'x'},
])
def test_recovery_rule_rejects_invalid_parameters(kwargs):
    with pytest.raises(ValueError):
        DrawdownCircuitWithRecovery(0.1, 252, **kwargs)


# ----------------------------------------------------------------------
# PortfolioRiskLimits.validate
# ----------------------------------------------------------------------

@pytest.mark.parametrize('field,value', [
    ('enabled', 1),
    ('shadow', 'yes'),
])
def test_validate_rejects_non_bool_flags(field, value):
    with pytest.raises(TypeError, match=f'{field} 必须是布尔值'):
        PortfolioRiskLimits(**{field: value}).validate()


@pytest.mark.parametrize('field', [
    'max_position_weight', 'max_industry_weight', 'max_industry_hhi',
    'max_drawdown', 'max_gross_exposure', 'max_order_volume_ratio',
    'max_adv_participation',
])
def test_validate_rejects_non_numeric_and_out_of_range(field):
    with pytest.raises(TypeError, match=f'{field} 必须是数字'):
        PortfolioRiskLimits(**{field: '0.2'}).validate()
    for bad in (0, 1.5, True):
        with pytest.raises((TypeError, ValueError)):
            PortfolioRiskLimits(**{field: bad}).validate()


def test_validate_rejects_negative_cash_reserve():
    with pytest.raises(ValueError, match='min_cash_reserve 必须是非负数'):
        PortfolioRiskLimits(min_cash_reserve=-0.1).validate()


@pytest.mark.parametrize('field', [
    'drawdown_window', 'adv_window', 'volatility_window'])
def test_validate_rejects_non_positive_windows(field):
    with pytest.raises(ValueError, match=f'{field} 必须是正整数'):
        PortfolioRiskLimits(**{field: 0}).validate()
    with pytest.raises(ValueError, match=f'{field} 必须是正整数'):
        PortfolioRiskLimits(**{field: True}).validate()


def test_validate_rejects_bad_recovery_and_cooldown():
    with pytest.raises(ValueError, match='drawdown_recovery_ratio'):
        PortfolioRiskLimits(drawdown_recovery_ratio=1.0).validate()
    with pytest.raises(ValueError, match='drawdown_recovery_ratio'):
        PortfolioRiskLimits(drawdown_recovery_ratio=float('nan')).validate()
    with pytest.raises(ValueError, match='drawdown_cooldown_days'):
        PortfolioRiskLimits(drawdown_cooldown_days=-1).validate()
    with pytest.raises(ValueError, match='drawdown_cooldown_days'):
        PortfolioRiskLimits(drawdown_cooldown_days=True).validate()


@pytest.mark.parametrize('value', [0, -0.2, True])
def test_validate_rejects_bad_volatility_limit(value):
    with pytest.raises(ValueError, match='max_portfolio_volatility'):
        PortfolioRiskLimits(max_portfolio_volatility=value).validate()


# ----------------------------------------------------------------------
# from_mapping / rule_plan / describe
# ----------------------------------------------------------------------

def test_from_mapping_rejects_unknown_field():
    with pytest.raises(ValueError, match='出现未知字段'):
        PortfolioRiskLimits.from_mapping({'enabled': True, 'max_position': 0.1})


def test_from_mapping_accepts_complete_payload_and_validates():
    limits = PortfolioRiskLimits.from_mapping({
        'enabled': True,
        'shadow': True,
        'max_gross_exposure': 0.9,
        'drawdown_cooldown_days': 3,
        'drawdown_recovery_ratio': 0.5,
    }, source='unit-test')
    assert limits.enabled is True
    assert limits.shadow is True
    assert limits.max_gross_exposure == 0.9
    assert limits.drawdown_cooldown_days == 3


def test_rule_plan_disabled_returns_nothing():
    assert PortfolioRiskLimits.research_default().rule_plan() == ([], [])


def test_rule_plan_lists_active_and_disabled_rules():
    active, disabled = PortfolioRiskLimits(
        enabled=True, include_industry=False, include_liquidity=False,
        min_cash_reserve=0.0, max_portfolio_volatility=None).rule_plan()
    assert active == ['max_position_weight', 'max_gross_exposure',
                      'max_drawdown_circuit']
    rules = [item['rule'] for item in disabled]
    assert rules == ['max_industry_weight / max_industry_hhi', 'min_cash_reserve',
                     'max_order_volume_ratio / max_adv_participation',
                     'max_portfolio_volatility', 'max_style_exposure',
                     'max_covariance_volatility']
    assert all(item['reason'] for item in disabled)

    active_full, disabled_full = PortfolioRiskLimits(
        enabled=True, max_portfolio_volatility=0.2).rule_plan()
    assert 'max_industry_weight' in active_full
    assert 'max_industry_hhi' in active_full
    assert 'min_cash_reserve' not in active_full
    assert 'max_portfolio_volatility' in active_full
    assert [item['rule'] for item in disabled_full] == [
        'min_cash_reserve', 'max_style_exposure', 'max_covariance_volatility']


def test_describe_snapshot_matches_rule_plan():
    limits = PortfolioRiskLimits(enabled=True, shadow=True, max_portfolio_volatility=0.3)
    snapshot = limits.describe()
    active, disabled = limits.rule_plan()
    assert snapshot['active_rules'] == active
    assert snapshot['disabled_rules'] == disabled
    assert snapshot['shadow'] is True
    assert snapshot['max_portfolio_volatility'] == 0.3
    assert snapshot['volatility_window'] == DEFAULT_VOLATILITY_WINDOW
    assert snapshot['max_gross_exposure'] == DEFAULT_MAX_GROSS_EXPOSURE


# ----------------------------------------------------------------------
# build_rules / build_risk_engine
# ----------------------------------------------------------------------

def test_build_rules_disabled_returns_base_unchanged():
    base = [MaxPositionWeight(0.5)]
    assert PortfolioRiskLimits.research_default().build_rules(base) == base


def test_build_rules_full_assembly_without_shadow_keeps_hard_liquidity():
    limits = PortfolioRiskLimits(enabled=True, shadow=False, min_cash_reserve=0.01,
                                 max_portfolio_volatility=0.3)
    rules = limits.build_rules()
    names = [rule.name for rule in rules]
    assert names == ['max_position_weight', 'max_industry_weight', 'max_industry_hhi',
                     'max_gross_exposure', 'max_drawdown_circuit', 'min_cash_reserve',
                     'max_order_volume_ratio', 'max_adv_participation',
                     'max_portfolio_volatility']
    liquidity = [rule for rule in rules if rule.name in
                 ('max_order_volume_ratio', 'max_adv_participation')]
    assert isinstance(liquidity[0], MaxOrderVolumeRatio)
    assert not isinstance(liquidity[0], _ShadowableOrderVolumeRatio)
    assert liquidity[0].shadowable is False
    assert isinstance(liquidity[1], MaxAdvParticipation)
    assert not isinstance(liquidity[1], _ShadowableAdvParticipation)
    assert any(isinstance(rule, MaxPortfolioVolatility) for rule in rules)


def test_build_rules_shadow_uses_advisory_liquidity_classes():
    limits = PortfolioRiskLimits(enabled=True, shadow=True, include_industry=False,
                                 min_cash_reserve=0.0)
    rules = limits.build_rules()
    names = [rule.name for rule in rules]
    assert 'max_industry_weight' not in names
    assert 'min_cash_reserve' not in names
    liquidity = {rule.name: rule for rule in rules
                 if rule.name in ('max_order_volume_ratio', 'max_adv_participation')}
    assert isinstance(liquidity['max_order_volume_ratio'], _ShadowableOrderVolumeRatio)
    assert isinstance(liquidity['max_adv_participation'], _ShadowableAdvParticipation)
    assert all(rule.shadowable for rule in liquidity.values())


def test_build_risk_engine_shadow_flag_requires_enabled():
    enabled_shadow = PortfolioRiskLimits(enabled=True, shadow=True)
    assert enabled_shadow.build_risk_engine().shadow is True

    disabled = PortfolioRiskLimits(enabled=False, shadow=True)
    engine = disabled.build_risk_engine([MaxPositionWeight(0.5)])
    assert engine.shadow is False
    assert [rule.name for rule in engine.rules] == ['max_position_weight']


def test_build_risk_engine_validates_before_constructing():
    with pytest.raises(ValueError, match='max_position_weight 必须在'):
        PortfolioRiskLimits(enabled=True, max_position_weight=0).build_risk_engine()


def test_build_risk_engine_shadow_records_soft_rejections_only():
    engine = PortfolioRiskLimits(enabled=True, shadow=True).build_risk_engine()
    portfolio = Portfolio(positions={'000001.SZ': 900},
                          last_prices={'000001.SZ': 100.0}, cash=100.0,
                          equity_curve=_curve([100.0]))
    order = Order(ts_code='000001.SZ', side='buy', qty=100, price=100.0,
                  industry='银行', bar_volume=1_000.0, adv_volume=1_000.0,
                  prev_close=100.0)
    result = engine.gate([order], portfolio)
    assert result.reject_count == 0
    assert result.shadow_count >= 1
    assert result.approved_orders == [order]


# ----------------------------------------------------------------------
# load_portfolio_risk_limits
# ----------------------------------------------------------------------

def test_load_missing_file_returns_research_default(tmp_path):
    limits = load_portfolio_risk_limits(tmp_path / 'absent.json')
    assert limits.enabled is False
    assert limits.shadow is False


def test_load_rejects_invalid_json(tmp_path):
    path = tmp_path / 'limits.json'
    path.write_text('{oops', encoding='utf-8')
    with pytest.raises(ValueError, match='不是合法 JSON'):
        load_portfolio_risk_limits(path)


def test_load_rejects_non_object_payload(tmp_path):
    path = tmp_path / 'limits.json'
    path.write_text(json.dumps([1, 2]), encoding='utf-8')
    with pytest.raises(TypeError, match='顶层必须是对象'):
        load_portfolio_risk_limits(path)


def test_load_shipped_config_is_shadow_enabled():
    assert DEFAULT_CONFIG_PATH.is_file(), f'随包配置缺失：{DEFAULT_CONFIG_PATH}'
    limits = load_portfolio_risk_limits()
    assert limits.enabled is True
    assert limits.shadow is True
    assert limits.max_gross_exposure == 0.98
    assert limits.max_portfolio_volatility is None
    assert limits.include_industry is True
    assert limits.include_liquidity is True
