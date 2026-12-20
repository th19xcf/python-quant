"""最小变动价位与现金计息两项执行口径的回归（2026-12-20）。

覆盖：
1. 两类标的的取整：股票 0.01、场内基金 0.001（债券 0.001 同档）；
2. 合法价位取整为恒等变换（既有结果逐位不变的依据）；
3. 撮合价取整后进入成交与成本（成交记录的 price 即为取整结果）；
4. 默认关闭：计息 0 时权益与初始资金逐位相等；开启后权益出现差异；
5. spec 覆盖：``portfolio.tick_size`` 接受 'auto' 与正数，非法值报错。
"""
import pandas as pd
import polars as pl
import pytest

from src.backtest.engine.portfolio_backtest_engine import PortfolioBacktestEngine
from src.backtest.engine.price_tick import (
    classify_instrument,
    describe_tick_policy,
    resolve_price_tick,
    round_to_tick,
)
from src.backtest.runner.errors import SpecError
from src.backtest.runner.spec import validate_spec
from src.backtest.strategies.base_strategy import BaseStrategy


class _Scripted(BaseStrategy):
    def __init__(self, script):  # noqa: ANN001
        super().__init__('scripted')
        self.script = dict(script)

    def generate_signal(self, data, index):  # noqa: ANN001, ANN201
        return self.script.get(index)

    def generate_signals_vectorized(self, df: pl.DataFrame) -> pl.Series:
        return pl.Series('signal', [self.script.get(i) for i in range(df.height)],
                         dtype=pl.Object)


class _Idle(BaseStrategy):
    def __init__(self) -> None:
        super().__init__('idle')

    def generate_signal(self, data, index):  # noqa: ANN001, ANN201
        return None

    def generate_signals_vectorized(self, df: pl.DataFrame) -> pl.Series:
        return pl.Series('signal', [None] * df.height, dtype=pl.Object)


def _panel(code: str, raw_open: float, n: int = 6) -> dict:
    """原始价带小数尾差的行情面板：raw_open/raw_close 成对给出。

    主列（open/high/low/close）按 1.37 倍复权，避免触发「复权价与原始价
    逐值相等」的输入契约拦截——撮合与成本一律走 raw_* 列。
    """
    dates = pd.date_range('2024-01-02', periods=n, freq='B')
    adjusted = raw_open * 1.37
    return {code: pl.DataFrame({
        'date': dates,
        'open': [adjusted] * n, 'high': [adjusted] * n,
        'low': [adjusted] * n, 'close': [adjusted] * n,
        'volume': [1_000_000.0] * n,
        'raw_open': [raw_open] * n, 'raw_close': [raw_open] * n,
    })}


def _run(code: str, raw_open: float, *, tick_size: float | None = None) -> dict:
    engine = PortfolioBacktestEngine(_panel(code, raw_open))
    engine.set_strategies({code: _Scripted({0: 'buy'})})
    return engine.run_backtest(initial_capital=1_000_000.0, lot_size=100,
                               tick_size=tick_size)


# ----------------------------------------------------------------------
# 一、推断与取整（纯函数）
# ----------------------------------------------------------------------

@pytest.mark.parametrize('code,expected', [
    ('600000.SH', 0.01), ('000001.SZ', 0.01), ('830799.BJ', 0.01),
    ('920001.BJ', 0.01), ('510300.SH', 0.001), ('159915.SZ', 0.001),
    ('161725.SZ', 0.001), ('113050.SH', 0.001), ('128136.SZ', 0.001),
])
def test_tick_inferred_by_instrument(code: str, expected: float) -> None:
    assert resolve_price_tick(code) == pytest.approx(expected)


def test_instrument_classification_bond_vs_fund() -> None:
    # 深市 15/16/18 段是基金，必须先于债券 '1x' 段判定
    assert classify_instrument('159915.SZ') == 'fund'
    assert classify_instrument('161725.SZ') == 'fund'
    assert classify_instrument('113050.SH') == 'bond'
    assert classify_instrument('') == 'stock'


def test_rounding_is_identity_on_legal_prices() -> None:
    """合法价位（行情源正常输出）取整必须逐位不变——等价性依据。"""
    for price in (10.23, 7.0, 100.05, 0.99):
        assert round_to_tick(price, 0.01) == price
    for price in (1.234, 3.5, 0.001, 12.345):
        assert round_to_tick(price, 0.001) == price


def test_rounding_removes_float_noise_and_half_up() -> None:
    assert round_to_tick(10.230000000000002, 0.01) == 10.23
    assert round_to_tick(1.2340000000000002, 0.001) == 1.234
    # 半分位四舍五入（不是银行家舍入，也不是方向性取整）
    assert round_to_tick(10.235, 0.01) == 10.24
    assert round_to_tick(1.2345, 0.001) == 1.235


def test_override_replaces_table() -> None:
    assert resolve_price_tick('600000.SH', 0.001) == pytest.approx(0.001)
    assert resolve_price_tick('510300.SH', 0.01) == pytest.approx(0.01)
    policy = describe_tick_policy(0.001)
    assert policy['mode'] == 'override' and policy['override'] == pytest.approx(0.001)
    assert describe_tick_policy()['mode'] == 'auto'


# ----------------------------------------------------------------------
# 二、撮合价取整（引擎端到端）
# ----------------------------------------------------------------------

@pytest.mark.parametrize('code,raw_open,expected', [
    ('600000.SH', 10.23456, 10.23),   # 股票：0.01 档
    ('510300.SH', 1.23456, 1.235),    # 场内基金：0.001 档
    ('510300.SH', 1.23449, 1.234),
])
def test_exec_price_rounded_by_instrument(code: str, raw_open: float,
                                          expected: float) -> None:
    result = _run(code, raw_open)
    assert result['trades'], '应至少成交一笔'
    trade = result['trades'][0]
    assert trade['price'] == pytest.approx(expected, abs=1e-9)
    # 成本按取整后的成交价计：佣金 5bp + 过户费（仅股票 0.1bp，基金豁免）
    # + 分档滑点，均以取整价为基数
    transfer = 0.00001 if classify_instrument(code) == 'stock' else 0.0
    rate = 0.0005 + transfer + trade['slippage_rate']
    assert trade['cost'] == pytest.approx(trade['price'] * trade['shares'] * rate,
                                          rel=1e-9)


def test_tick_override_changes_exec_price_and_cost() -> None:
    """spec 覆盖：把股票价位放宽到 0.00001，成交价回到未取整的原始值。"""
    result = _run('600000.SH', 10.23456, tick_size=0.00001)
    trade = result['trades'][0]
    assert trade['price'] == pytest.approx(10.23456, abs=1e-9)


def test_legal_price_trade_unchanged_by_tick_rounding() -> None:
    """行情价本身合法时，成交价与不开取整前一致（逐值等价）。"""
    result = _run('600000.SH', 10.23)
    assert result['trades'][0]['price'] == pytest.approx(10.23)


def test_no_raw_series_not_rounded_by_default() -> None:
    """无 raw_* 列（复权/合成价）不具备交易所价位语义：默认不取整。"""
    dates = pd.date_range('2024-01-02', periods=6, freq='B')
    panel = {'600000.SH': pl.DataFrame({
        'date': dates, 'open': [10.23456] * 6, 'high': [10.23456] * 6,
        'low': [10.23456] * 6, 'close': [10.23456] * 6,
        'volume': [1_000_000.0] * 6})}
    engine = PortfolioBacktestEngine(panel)
    engine.set_strategies({'600000.SH': _Scripted({0: 'buy'})})
    result = engine.run_backtest(initial_capital=1_000_000.0)
    assert result['trades'][0]['price'] == pytest.approx(10.23456)


def test_no_raw_series_rounded_when_overridden() -> None:
    """显式 spec 覆盖时即使无 raw_* 列也按覆盖价位取整。"""
    dates = pd.date_range('2024-01-02', periods=6, freq='B')
    panel = {'600000.SH': pl.DataFrame({
        'date': dates, 'open': [10.23456] * 6, 'high': [10.23456] * 6,
        'low': [10.23456] * 6, 'close': [10.23456] * 6,
        'volume': [1_000_000.0] * 6})}
    engine = PortfolioBacktestEngine(panel)
    engine.set_strategies({'600000.SH': _Scripted({0: 'buy'})})
    result = engine.run_backtest(initial_capital=1_000_000.0, tick_size=0.01)
    assert result['trades'][0]['price'] == pytest.approx(10.23)


# ----------------------------------------------------------------------
# 三、现金计息：默认关闭 / 开启后 equity 差异
# ----------------------------------------------------------------------

def _idle_run(cash_annual_rate: float) -> dict:
    dates = pd.date_range('2024-01-02', periods=60, freq='B')
    panel = {'600000.SH': pl.DataFrame({
        'date': dates, 'open': [10.0] * len(dates), 'high': [10.0] * len(dates),
        'low': [10.0] * len(dates), 'close': [10.0] * len(dates),
        'volume': [1_000_000.0] * len(dates)})}
    engine = PortfolioBacktestEngine(panel)
    engine.set_strategies({'600000.SH': _Idle()})
    return engine.run_backtest(initial_capital=1_000_000.0,
                               cash_annual_rate=cash_annual_rate)


def test_cash_interest_default_off_equity_unchanged() -> None:
    result = _idle_run(0.0)
    assert result['final_equity'] == pytest.approx(1_000_000.0)
    assert all(row['equity'] == pytest.approx(1_000_000.0)
               for row in result['equity_curve'])


def test_cash_interest_on_increases_equity() -> None:
    off = _idle_run(0.0)
    on = _idle_run(0.03)
    days = len(off['equity_curve']) - 1
    expected = 1_000_000.0 * (1 + 0.03 / 365) ** (days + 1)
    assert on['final_equity'] > off['final_equity']
    assert on['final_equity'] == pytest.approx(expected, rel=2e-3)
    # 计提进入权益曲线，绩效指标随之改变（年化收益不再是 0）
    assert on['performance']['total_return'] > 0


# ----------------------------------------------------------------------
# 四、spec：portfolio.tick_size 解析与校验
# ----------------------------------------------------------------------

def _raw_spec(**portfolio) -> dict:
    return {
        'spec_version': 'backtest_spec/v1',
        'name': 'tick_probe',
        'period': {'start': '2024-01-02', 'end': '2024-06-28',
                   'warmup_start': '2023-12-01'},
        'universe': {'mode': 'explicit', 'codes': ['600000.SH']},
        'rebalance': {'frequency': 'monthly', 'first_date': '2024-01-02'},
        'portfolio': {'initial_capital': 1_000_000.0, **portfolio},
        'cost': {'slippage_bps': 5.75, 'stamp_tax_basis': 'historical'},
    }


def test_spec_tick_size_defaults_to_auto() -> None:
    resolved = validate_spec(_raw_spec())['_resolved']['portfolio']
    assert resolved['tick_size'] is None
    assert resolved['cash_annual_rate'] == pytest.approx(0.0)


def test_spec_tick_size_explicit_none_equals_auto() -> None:
    """显式 None 等同 'auto'：归一化输出可二次校验（grid 回灌 spec 场景）。"""
    resolved = validate_spec(_raw_spec(tick_size=None))['_resolved']['portfolio']
    assert resolved['tick_size'] is None
    assert (validate_spec(_raw_spec(tick_size=None))['_resolved']
            == validate_spec(_raw_spec())['_resolved'])


def test_spec_tick_size_override_and_cash_rate() -> None:
    resolved = validate_spec(
        _raw_spec(tick_size=0.001, cash_annual_rate=0.015)
    )['_resolved']['portfolio']
    assert resolved['tick_size'] == pytest.approx(0.001)
    assert resolved['cash_annual_rate'] == pytest.approx(0.015)


@pytest.mark.parametrize('value', ['0.01', 0.0, -0.01, True])
def test_spec_tick_size_invalid_rejected(value) -> None:  # noqa: ANN001
    with pytest.raises(SpecError):
        validate_spec(_raw_spec(tick_size=value))
