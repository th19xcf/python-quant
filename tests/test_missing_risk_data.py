"""缺风控数据的默认处置：fail-closed 拒单、adv_gate 显式放行、拒单进 risk_flags。"""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace

from src.backtest.engine.execution_types import RiskGate
from src.backtest.engine.result_builder import ResultBuilder
from src.backtest.performance.performance_analyzer import PerformanceAnalyzer
from src.risk.rules import Portfolio


class _FakeBook:
    """RiskGate.check 只消费 book.snapshot(equity_curve, suspended)。"""

    def snapshot(self, equity_curve, suspended=None):
        return Portfolio(suspended=suspended or set())


def _check(gate: RiskGate, *, prev_close):
    return gate.check(
        ts_code='600000.SH', side='buy', qty=100, price=10.0,
        trade_date=date(2024, 1, 2), book=_FakeBook(), equity_curve=[],
        bar_volume=1_000.0, adv_volume=1_000.0, prev_close=prev_close,
        suspended=set(),
    )


def test_default_policy_is_fail_closed_with_tradability_rules():
    gate = RiskGate(None, {})
    assert gate.on_missing == 'fail_closed'
    assert gate.assembled_by_default is True
    rules = {r.name for r in gate.risk_engine.rules}
    assert {'price_limit_tradable', 'no_suspended_trade'} <= rules


def test_missing_prev_close_rejected_by_default():
    gate = RiskGate(None, {})
    rej = _check(gate, prev_close=None)
    assert rej is not None
    assert rej['rule'] == 'price_limit_tradable'
    assert '缺少前收盘价' in rej['reason']
    assert rej['qty'] == 100 and rej['side'] == 'buy'


def test_normal_order_passes_under_fail_closed():
    gate = RiskGate(None, {})
    assert _check(gate, prev_close=10.0) is None


def test_explicit_adv_gate_allows_missing_prev_close():
    """旧口径：显式 adv_gate 只装容量规则，缺涨跌停数据时放行。"""
    gate = RiskGate(None, {}, on_missing='adv_gate')
    assert gate.assembled_by_default is True
    assert {r.name for r in gate.risk_engine.rules} == {
        'max_order_volume_ratio', 'max_adv_participation'}
    assert _check(gate, prev_close=None) is None


def test_explicit_off_bypasses_and_counts():
    gate = RiskGate(None, {}, on_missing='off')
    assert gate.risk_engine is None
    assert _check(gate, prev_close=None) is None
    assert gate.bypassed_orders == 1


def test_missing_risk_flag_only_for_data_gaps():
    builder = ResultBuilder(PerformanceAnalyzer())
    missing_ctx = SimpleNamespace(rejected_orders=[{
        'side': 'buy', 'rule': 'price_limit_tradable', 'reason': '缺少前收盘价'}])
    flag = builder._missing_risk_flag(missing_ctx)
    assert flag is not None
    assert flag['stage'] == 'risk_data_missing'
    assert '1 笔' in flag['impact']

    hit_ctx = SimpleNamespace(rejected_orders=[{
        'side': 'buy', 'rule': 'price_limit_tradable', 'reason': '买入价触及涨停价'}])
    assert builder._missing_risk_flag(hit_ctx) is None


def test_build_risk_gate_exposes_risk_flags():
    gate = RiskGate(None, {})
    ctx = SimpleNamespace(
        gate=gate,
        rejected_orders=[{
            'side': 'buy', 'rule': 'price_limit_tradable', 'reason': '缺少前收盘价'}],
    )
    out = ResultBuilder(PerformanceAnalyzer())._build_risk_gate(ctx)
    assert out['rejected_missing_risk'] == 1
    assert out['risk_flags'][0]['stage'] == 'risk_data_missing'
    assert out['policy'] == 'fail_closed'
