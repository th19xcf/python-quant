#!/usr/bin/env python3

"""
策略压力测试集：连续跌停 / 长期停牌 / 一字板，以及默认强制样本外（OOS）。

P1-14：单点涨跌停规则用例已存在，但它只能证明"某一天拦截正确"。本文件把
这些极端行情串成连续多日的完整回测，验证：

1. 连续跌停期间持仓无法卖出，挂单逐日作废且不幻想成交；
2. 长期停牌期间同样不成交，复牌后挂单才可执行；
3. 一字涨停连续封板时买入不可成交，开板后按开盘价成交；
4. 单票引擎与组合引擎在极端行情下仍逐笔一致；
5. optimize_strategy 默认带 OOS 验证，仅显式传 validation='none' 才关闭。
"""

import numpy as np
import pandas as pd
import polars as pl
import pytest

from src.backtest.engine.backtest_engine import BacktestEngine
from src.backtest.engine.portfolio_backtest_engine import PortfolioBacktestEngine
from src.backtest.strategies.base_strategy import BaseStrategy
from src.backtest.strategies.ma_strategy import MAStrategy


class _IndexSignalStrategy(BaseStrategy):
    """在指定 bar 索引发出固定信号（信号在下一交易日开盘执行）。"""

    def __init__(self, signals):
        super().__init__(name='压力测试信号策略')
        self.signals = dict(signals)

    def generate_signal(self, data, index):
        return self.signals.get(index, 'hold')


class _DailySellStrategy(BaseStrategy):
    """索引 0 买入，此后每根 bar 都重复发 sell（状态型信号）。"""

    def __init__(self):
        super().__init__(name='每日卖出信号策略')

    def generate_signal(self, data, index):
        if index == 0:
            return 'buy'
        return 'sell' if index >= 1 else 'hold'


def _stress_df(opens, closes, volumes=None):
    """构造无复权列的行情表：high/low 取开收盘的包络。"""
    days = len(closes)
    dates = pd.date_range('2023-01-02', periods=days, freq='B')
    opens = np.asarray(opens, dtype=float)
    closes = np.asarray(closes, dtype=float)
    return pl.DataFrame({
        'date': dates,
        'open': opens,
        'high': np.maximum(opens, closes),
        'low': np.minimum(opens, closes),
        'close': closes,
        'volume': np.full(days, 1_000_000.0) if volumes is None else np.asarray(volumes, dtype=float),
    })


def test_consecutive_limit_down_blocks_sell_until_board_opens():
    """连续跌停三日：卖单保留 intent 逐日重试，开板日按开盘价成交。"""
    data = _stress_df(
        opens=[100.0, 100.0, 90.0, 81.0, 72.9, 75.0],
        closes=[100.0, 100.0, 90.0, 81.0, 72.9, 75.0],
    )
    dates = data['date'].to_list()

    engine = BacktestEngine(data)
    # 第 2 根 bar 的卖单在 3/4 根跌停卖不出（保留 intent），第 5 根开板成交
    engine.set_strategy(_IndexSignalStrategy({0: 'buy', 2: 'sell'}))
    result = engine.run_backtest(initial_capital=1_000_000.0, ts_code='600000.SH')

    assert [t['signal'] for t in result['trades']] == ['buy', 'sell']
    buy, sell = result['trades']
    assert buy['date'] == dates[1]
    assert abs(buy['price'] - 100.0) < 1e-9
    assert sell['date'] == dates[5]
    assert abs(sell['price'] - 75.0) < 1e-9
    assert sell['shares'] == buy['shares']

    # 跌停期间不再「当日作废」，而是逐日保留 intent 并把受阻原因记入
    # blocked_orders（可统计「因跌停卖不出」），持仓不会被无声锁死
    assert result['expired_orders'] == []
    blocked = result['blocked_orders']
    assert [b['date'] for b in blocked] == [dates[3], dates[4]]
    assert {b['blocked_by'] for b in blocked} == {'limit_down'}
    assert result['blocked_reason_counts'] == {'limit_down': 2}
    assert {t['price'] for t in result['trades']} == {100.0, 75.0}


def test_limit_down_retention_exhausts_ttl_then_expires():
    """跌停超过保留上限时作废，并在 expired_orders 标注 blocked_by。"""
    data = _stress_df(
        opens=[100.0, 100.0, 90.0, 81.0, 72.9, 65.61, 59.05],
        closes=[100.0, 100.0, 90.0, 81.0, 72.9, 65.61, 59.05],
    )
    dates = data['date'].to_list()

    engine = BacktestEngine(data)
    engine.blocked_sell_ttl_days = 2
    engine.set_strategy(_IndexSignalStrategy({0: 'buy', 2: 'sell'}))
    result = engine.run_backtest(initial_capital=1_000_000.0, ts_code='600000.SH')

    # 只成交了买入；卖单在连续跌停 2 天后超限作废
    assert [t['signal'] for t in result['trades']] == ['buy']
    expired = result['expired_orders']
    assert len(expired) == 1
    assert expired[0]['reason'] == 'limit_locked_ttl'
    assert expired[0]['blocked_by'] == 'limit_down'
    assert expired[0]['blocked_days'] == 3
    assert expired[0]['date'] == dates[5]
    assert result['expired_reason_counts'] == {'limit_locked_ttl': 1}


def test_daily_repeated_sell_signal_still_exhausts_ttl():
    """G11：状态型信号每天重复 sell 时，不得重置受阻天数。

    修复前每根 bar 的新 sell 信号都会 ``_clear_block_tracking``，连续跌停
    永远不触发 TTL；修复后重复确认同一笔受阻卖单应累计 ``blocked_days``。
    """
    data = _stress_df(
        opens=[100.0, 100.0, 90.0, 81.0, 72.9, 65.61, 59.05],
        closes=[100.0, 100.0, 90.0, 81.0, 72.9, 65.61, 59.05],
    )
    dates = data['date'].to_list()

    engine = BacktestEngine(data)
    engine.blocked_sell_ttl_days = 2
    engine.set_strategy(_DailySellStrategy())
    result = engine.run_backtest(initial_capital=1_000_000.0, ts_code='600000.SH')

    assert [t['signal'] for t in result['trades']] == ['buy']
    expired = result['expired_orders']
    assert len(expired) == 1
    assert expired[0]['reason'] == 'limit_locked_ttl'
    assert expired[0]['blocked_days'] == 3
    assert expired[0]['date'] == dates[4]


def test_long_suspension_expires_orders_then_resumes_trading():
    """停牌三日：卖单保留 intent，复牌首日按开盘价成交。"""
    volumes = [1_000_000.0, 1_000_000.0, 0.0, 0.0, 0.0, 1_000_000.0]
    data = _stress_df(opens=[100.0] * 6, closes=[100.0] * 6, volumes=volumes)
    dates = data['date'].to_list()

    engine = BacktestEngine(data)
    engine.set_strategy(_IndexSignalStrategy({0: 'buy', 2: 'sell'}))
    result = engine.run_backtest(initial_capital=1_000_000.0, ts_code='600000.SH')

    assert [t['signal'] for t in result['trades']] == ['buy', 'sell']
    assert result['trades'][0]['date'] == dates[1]
    assert result['trades'][1]['date'] == dates[5]

    # 停牌期间保留 intent，受阻原因记为 suspended
    assert result['expired_orders'] == []
    assert [b['date'] for b in result['blocked_orders']] == [dates[3], dates[4]]
    assert {b['blocked_by'] for b in result['blocked_orders']} == {'suspended'}


def test_consecutive_one_line_limit_up_blocks_buy_until_opened():
    """一字涨停连续两日：买入逐日作废，开板后按开盘价成交。"""
    data = _stress_df(
        opens=[100.0, 110.0, 121.0, 121.0],
        closes=[100.0, 110.0, 121.0, 121.0],
    )
    dates = data['date'].to_list()

    engine = BacktestEngine(data)
    engine.set_strategy(_IndexSignalStrategy({0: 'buy', 1: 'buy', 2: 'buy'}))
    result = engine.run_backtest(initial_capital=1_000_000.0, ts_code='600000.SH')

    # 前两次挂单被一字板拦截，第三次在开板日（第 4 根 bar）成交
    assert len(result['trades']) == 1
    trade = result['trades'][0]
    assert trade['signal'] == 'buy'
    assert trade['date'] == dates[3]
    assert abs(trade['price'] - 121.0) < 1e-9

    expired = result['expired_orders']
    assert [e['date'] for e in expired] == [dates[1], dates[2]]
    assert {e['reason'] for e in expired} == {'not_tradable'}
    assert all(e['side'] == 'buy' for e in expired)


def test_single_and_portfolio_engines_agree_under_stress():
    """极端行情下 N=1 组合引擎与单票引擎仍必须逐笔一致。"""
    data = _stress_df(
        opens=[100.0, 100.0, 90.0, 81.0, 72.9, 75.0],
        closes=[100.0, 100.0, 90.0, 81.0, 72.9, 75.0],
    )
    signals = _IndexSignalStrategy({0: 'buy', 2: 'sell', 3: 'sell', 4: 'sell'})

    single = BacktestEngine(data)
    single.set_strategy(signals)
    single_result = single.run_backtest(initial_capital=1_000_000.0, ts_code='600000.SH')

    portfolio = PortfolioBacktestEngine({'600000.SH': data})
    portfolio.set_strategy('600000.SH', signals)
    portfolio_result = portfolio.run_backtest(initial_capital=1_000_000.0)

    assert single_result['trades'] == portfolio_result['trades']
    assert single_result['expired_orders'] == portfolio_result['expired_orders']
    assert single_result['equity_curve'] == portfolio_result['equity_curve']
    assert single_result['final_equity'] == portfolio_result['final_equity']


def _oscillating(days=160):
    dates = pd.date_range('2023-01-02', periods=days, freq='B')
    close = 100.0 + 10.0 * np.sin(np.arange(days) / 10.0)
    return pl.DataFrame({
        'date': dates,
        'open': close * 1.0005,
        'high': close * 1.01,
        'low': close * 0.99,
        'close': close,
        'volume': np.full(days, 1_000_000.0),
    })


def test_optimize_strategy_enforces_oos_by_default():
    """默认必须执行 OOS 验证；只有显式 validation='none' 才关闭。"""
    data = _oscillating()

    engine = BacktestEngine(data)
    engine.set_strategy(MAStrategy(short_window=5, long_window=20))
    default_result = engine.optimize_strategy(
        {'short_window': [3]}, initial_capital=1_000_000.0, max_workers=1,
    )
    assert 'oos_validation' in default_result
    assert default_result['oos_validation']['enabled'] is True
    # 默认开启 3 折滚动验证；该样本若切不出各折，必须显式标记未启用并给出原因
    walk_forward = default_result['oos_validation']['walk_forward']
    assert default_result['leakage_guard']['walk_forward_windows'] == 3
    if not walk_forward['enabled']:
        assert walk_forward.get('reason')

    engine = BacktestEngine(data)
    engine.set_strategy(MAStrategy(short_window=5, long_window=20))
    from src.backtest.engine.backtest_engine import WalkForwardDisabledWarning

    with pytest.warns(WalkForwardDisabledWarning):  # 显式关闭必须告警
        single = engine.optimize_strategy(
            {'short_window': [3]}, initial_capital=1_000_000.0, max_workers=1,
            walk_forward_windows=0,
        )
    # 显式关闭时必须标记未启用并给出原因（历史行为）
    assert single['oos_validation']['walk_forward']['enabled'] is False
    assert 'walk_forward_windows' in single['oos_validation']['walk_forward']['reason']

    engine = BacktestEngine(data)
    engine.set_strategy(MAStrategy(short_window=5, long_window=20))
    opt_out = engine.optimize_strategy(
        {'short_window': [3]}, initial_capital=1_000_000.0, max_workers=1,
        validation='none', apply_best_params=False,
    )
    assert 'oos_validation' not in opt_out


def test_optimize_strategy_reports_disabled_oos_on_short_data():
    """数据不足以切分样本内外时必须显式标记未启用，而不是静默跳过。"""
    data = _oscillating(days=30)

    engine = BacktestEngine(data)
    engine.set_strategy(MAStrategy(short_window=5, long_window=20))
    result = engine.optimize_strategy(
        {'short_window': [3]}, initial_capital=1_000_000.0, max_workers=1,
        oos_ratio=0.3, apply_best_params=False,
    )

    oos = result['oos_validation']
    assert oos['enabled'] is False
    assert '不足以' in oos['reason']
