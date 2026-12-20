"""部分成交（fill_model='partial'）撮合回归测试。

覆盖：跨日部分成交、涨跌停截断、整手取整后不足一手撤单、默认模式结果不变、
交易成本只按实际成交金额计。
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import polars as pl
import pytest

from src.backtest.costs.cost_model import CostModel
from src.backtest.engine.execution_core import EventBacktestRunner
from src.backtest.engine.portfolio_backtest_engine import PortfolioBacktestEngine
from src.backtest.performance.performance_analyzer import PerformanceAnalyzer
from src.backtest.strategies.base_strategy import BaseStrategy

CODE = '600000.SH'


class _FixedSignalStrategy(BaseStrategy):
    """在指定 bar 索引发出固定信号。"""

    def __init__(self, signals):
        super().__init__(name='部分成交固定信号')
        self.signals = dict(signals)

    def generate_signal(self, data, index):
        return self.signals.get(index, 'hold')


def _panel(*, opens, closes, volumes=None, amounts=None, days=None):
    days = days or len(closes)
    opens = np.asarray(opens, dtype=float)
    closes = np.asarray(closes, dtype=float)
    dates = pd.date_range('2023-01-02', periods=days, freq='B')
    if volumes is None:
        volumes = np.full(days, 10_000.0)
    if amounts is None:
        amounts = np.full(days, 100_000.0)
    return {
        CODE: pl.DataFrame({
            'date': dates,
            'open': opens,
            'high': np.maximum(opens, closes) * 1.001,
            'low': np.minimum(opens, closes) * 0.999,
            'close': closes,
            'volume': np.asarray(volumes, dtype=float),
            'amount': np.asarray(amounts, dtype=float),
        })
    }


def _run(data, *, signals, capital=100_000.0, **runner_kwargs):
    runner = EventBacktestRunner(
        CostModel(), PerformanceAnalyzer(), **runner_kwargs)
    return runner.run(
        data, {CODE: _FixedSignalStrategy(signals)},
        initial_capital=capital, lot_size=100,
    )


def test_partial_fill_spans_multiple_days():
    """单日成交量受参与率上限约束，剩余委托逐日续做直至成交完。"""
    days = 16
    data = _panel(opens=[10.0] * days, closes=[10.0] * days)
    # amount=10 万，adv20=10 万，参与率 0.1 → 单日成交额上限 1 万 → 1000 股/日
    result = _run(
        data, signals={0: 'buy'}, fill_model='partial',
        max_participation=0.1, max_days=12)

    buys = [t for t in result['trades'] if t['signal'] == 'buy']
    assert len(buys) >= 5
    assert all(t['filled_qty'] == t['shares'] for t in buys)
    assert all(t['filled_qty'] <= 1_000 for t in buys)
    # 剩余量单调递减，最后一笔清零
    remaining = [t['remaining_qty'] for t in buys]
    assert remaining == sorted(remaining, reverse=True)
    assert remaining[-1] == 0
    # 逐日成交天数递增，参与率不超过上限
    assert [t['fill_days'] for t in buys] == list(range(1, len(buys) + 1))
    assert all(t['participation_used'] <= 0.1 + 1e-12 for t in buys)
    assert result['partial_fill_stats']['orders'] == 1
    assert result['partial_fill_stats']['fully_filled'] == 1
    assert result['unfilled'] == []


def test_limit_up_truncates_then_resumes_next_day():
    """开盘触涨停当日不可买，剩余委托转次日继续，而不是直接作废。"""
    opens = [10.0, 11.0, 10.5, 10.5, 10.5, 10.5]
    closes = [10.0, 11.0, 10.5, 10.5, 10.5, 10.5]
    data = _panel(
        opens=opens, closes=closes,
        volumes=[10_000.0] * 6, amounts=[1_000_000.0] * 6)
    result = _run(
        data, signals={0: 'buy'}, fill_model='partial',
        max_participation=0.1, max_days=5, capital=100_000.0)

    buys = [t for t in result['trades'] if t['signal'] == 'buy']
    assert buys, '涨停后次日必须恢复成交'
    first = buys[0]
    dates = data[CODE]['date'].to_list()
    assert first['date'] == dates[2]  # 次日（索引 1）涨停被截断
    assert first['fill_days'] == 2
    assert result['expired_reason_counts'].get('not_tradable') is None


def test_odd_lot_after_rounding_is_cancelled():
    """预算换算后不足一手：整手取整为 0，撤单并计入 unfilled。"""
    data = _panel(opens=[10.0] * 4, closes=[10.0] * 4)
    result = _run(
        data, signals={0: 'buy'}, capital=500.0, fill_model='partial')

    assert result['trades'] == []
    assert result['unfilled'] and result['unfilled'][0]['reason'] == 'odd_lot'
    assert result['expired_orders'][0]['reason'] == 'odd_lot'
    stats = result['partial_fill_stats']
    assert stats['cancelled'] == 1
    assert stats['fully_filled'] == 0


def test_default_mode_result_is_unchanged():
    """默认 all_or_none 与既有引擎逐笔一致，且不产生 partial 专属字段。"""
    opens = [10.0, 10.2, 10.1, 10.3, 10.2, 10.4, 10.3, 10.5]
    closes = [10.0, 10.1, 10.2, 10.1, 10.3, 10.2, 10.4, 10.3]
    data = _panel(opens=opens, closes=closes)
    signals = {0: 'buy', 5: 'sell'}

    default = _run(data, signals=signals)
    explicit = _run(data, signals=signals, fill_model='all_or_none')

    portfolio = PortfolioBacktestEngine(data)
    portfolio.set_strategies({CODE: _FixedSignalStrategy(signals)})
    legacy = portfolio.run_backtest(initial_capital=100_000.0)

    assert default['trades'] == explicit['trades'] == legacy['trades']
    assert default['equity_curve'] == legacy['equity_curve']
    assert 'partial_fill_stats' not in default
    assert 'unfilled' not in default
    for trade in default['trades']:
        assert 'filled_qty' not in trade
        assert 'remaining_qty' not in trade
        assert 'fill_days' not in trade
        assert 'participation_used' not in trade


def test_cost_charged_only_on_filled_amount():
    """交易成本按实际成交金额计，未成交剩余部分不计费。"""
    days = 4  # 单日上限 1000 股，只够成交一部分，剩余委托在回测结束时仍未成交
    data = _panel(opens=[10.0] * days, closes=[10.0] * days)
    result = _run(
        data, signals={0: 'buy'}, fill_model='partial',
        max_participation=0.1, max_days=10)

    model = CostModel()
    buys = [t for t in result['trades'] if t['signal'] == 'buy']
    assert buys
    for trade in buys:
        expected = model.calculate_buy_cost(
            trade['shares'], trade['price'], trade_date=trade['date'],
            ts_code=CODE, adv_amount=100_000.0)
        assert trade['cost'] == pytest.approx(expected)
    spent = sum(t['shares'] * t['price'] + t['cost'] for t in buys)
    assert spent <= 100_000.0 + 1e-6

    target = buys[0]['filled_qty'] + buys[0]['remaining_qty']
    filled = sum(t['shares'] for t in buys)
    assert filled < target  # 剩余未成交
    full_cost = model.calculate_buy_cost(
        target, 10.0, trade_date=buys[0]['date'], ts_code=CODE,
        adv_amount=100_000.0)
    assert sum(t['cost'] for t in buys) < full_cost  # 未成交部分未计费
