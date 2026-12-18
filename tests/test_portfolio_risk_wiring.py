"""组合风险限额接入回测主链路：开关关闭无差异、启用后约束生效、拒绝原因可落盘。

全部用合成行情，不读本地列存。覆盖：
- ``risk_limits`` 关闭时与默认配置逐值一致，且不新增结果键；
- 启用后单票/行业约束在成交前拦截，``rejected_orders`` 带规则名与原因；
- 波动率规则在预热后生效，预热期不误拒；
- 配置读取、未知字段与非法取值显式报错。
"""

from __future__ import annotations

import json
from datetime import date, timedelta

import polars as pl
import pytest

from src.backtest.runner import pipeline
from src.risk import PortfolioRiskLimits
from src.risk.rules import (
    MaxGrossExposure,
    MaxPortfolioVolatility,
    Order,
    Portfolio,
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
    """开关关闭：与默认（配置文件默认关闭）逐值一致，且不新增结果键。"""
    days = _weekdays(30)
    data = {'600000.SH': _frame(days)}
    schedules = {'600000.SH': {days[0]: ('buy', 0.5)}}

    baseline = _run(data, schedules)
    disabled = _run(data, schedules, limits=PortfolioRiskLimits(enabled=False))

    assert baseline['trades']
    assert disabled['trades'] == baseline['trades']
    assert disabled['final_equity'] == baseline['final_equity']
    assert 'portfolio_risk_limits' not in disabled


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

    # 关闭时 build_rules 原样返回基础规则，不追加组合约束
    base = [object()]
    assert PortfolioRiskLimits(enabled=False).build_rules(base) == base

    # 启用时组合约束齐全（含回撤与总仓位）
    names = {rule.name for rule in PortfolioRiskLimits(enabled=True).build_rules()}
    assert {'max_position_weight', 'max_industry_weight', 'max_industry_hhi',
            'max_gross_exposure', 'max_drawdown_circuit', 'min_cash_reserve',
            'max_order_volume_ratio', 'max_adv_participation'} <= names


def test_gross_exposure_rule_blocks_over_allocation():
    rule = MaxGrossExposure(1.0)
    portfolio = Portfolio(cash=100.0, positions={'600000.SH': 10},
                          last_prices={'600000.SH': 10.0})
    # 总资产 200，已有持仓 100；买入 150 后仓位 125% > 100%
    assert not rule.check(Order('600001.SH', 'buy', 15, 10.0), portfolio).passed
    assert rule.check(Order('600001.SH', 'sell', 15, 10.0), portfolio).passed
