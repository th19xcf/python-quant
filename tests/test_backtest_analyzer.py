#!/usr/bin/env python3

"""
测试回测结果分析和可视化功能
"""

import numpy as np
import polars as pl
from loguru import logger

from src.backtest.engine.backtest_engine import BacktestEngine
from src.backtest.performance.performance_analyzer import PerformanceAnalyzer
from src.backtest.strategies.trend_following_strategy import TrendFollowingStrategy


def _generate_sample_data(start_date: str = "2023-01-01", end_date: str = "2023-12-31") -> pl.DataFrame:
    """生成模拟股票数据"""
    np.random.seed(42)
    date_range = pl.date_range(
        start=pl.lit(start_date).str.to_date(),
        end=pl.lit(end_date).str.to_date(),
        interval="1d",
        eager=True
    )
    n = len(date_range)
    close = 100 * np.cumprod(1 + np.random.normal(0.001, 0.02, n))
    return pl.DataFrame({
        'date': date_range,
        'open': close * (1 + np.random.normal(0, 0.01, n)),
        'high': close * (1 + np.abs(np.random.normal(0, 0.015, n))),
        'low': close * (1 - np.abs(np.random.normal(0, 0.015, n))),
        'close': close,
        'volume': np.random.randint(1000000, 5000000, n)
    })


def test_backtest_analyzer():
    """
    测试回测结果分析器
    """
    logger.info("=== 测试回测结果分析器 ===")
    # 生成模拟数据
    data = _generate_sample_data()

    # 创建回测引擎和策略
    engine = BacktestEngine(data)
    strategy = TrendFollowingStrategy()
    strategy.params['short_window'] = 5
    strategy.params['long_window'] = 20
    engine.set_strategy(strategy)

    # 运行回测
    result = engine.run_backtest(initial_capital=100000)
    logger.info("{} {}", "回测完成，结果:", result)
    # 使用性能分析器分析回测结果
    analyzer = PerformanceAnalyzer()
    equity_curve = result.get('equity_curve', [])
    trades = result.get('trades', [])
    analysis_result = analyzer.analyze(equity_curve, trades)
    logger.info("{} {}", "\n分析结果:", analysis_result)
    logger.info("\n测试完成！")

# ----------------------------------------------------------------------
# 绩效指标口径回归：年化日历跨度、盈亏比、按股数分摊
# ----------------------------------------------------------------------

def test_annual_return_uses_calendar_span():
    """一年翻倍应按日历跨度折算为 100%，而非按 bar 数复利。"""
    from datetime import date

    from src.backtest.performance.performance_analyzer import CALENDAR_DAYS_PER_YEAR

    analyzer = PerformanceAnalyzer()
    curve = [
        {'date': date(2024, 1, 1), 'equity': 100.0},
        {'date': date(2024, 12, 31), 'equity': 200.0},
    ]
    result = analyzer.analyze(curve, [])
    days = (date(2024, 12, 31) - date(2024, 1, 1)).days
    expected = (2 ** (CALENDAR_DAYS_PER_YEAR / days) - 1) * 100
    assert abs(result['annual_return'] - expected) < 1e-6
    assert result['scope'] == 'full_sample'
    assert result['units'] == 'percent'


def test_annual_return_falls_back_when_dates_missing():
    """日期缺失时退回 bar 数口径，不抛异常。"""
    analyzer = PerformanceAnalyzer()
    curve = [{'equity': 100.0}, {'equity': 110.0}]
    result = analyzer.analyze(curve, [])
    assert isinstance(result['annual_return'], float)


def test_average_profit_loss_is_zero_when_no_losses():
    """全胜时盈亏比无定义，应返回 0，而不是用 1 元作分母。"""
    analyzer = PerformanceAnalyzer()
    trades = [
        {'stock_code': 'A', 'signal': 'buy', 'price': 10.0, 'shares': 100, 'cost': 0},
        {'stock_code': 'A', 'signal': 'sell', 'price': 11.0, 'shares': 100, 'cost': 0},
    ]
    assert analyzer._calculate_average_profit_loss(trades) == 0


def test_pair_profit_uses_matched_sell_shares():
    """部分卖出时按重叠股数计量，不得用买入股数放大盈亏。"""
    buy = {'price': 10.0, 'shares': 1000, 'cost': 0}
    sell = {'price': 11.0, 'shares': 200, 'cost': 0}
    assert PerformanceAnalyzer._pair_profit(buy, sell) == 200.0


def test_pair_profit_raises_when_shares_unparsable():
    """解析失败：shares 缺失或双方均为 0 股时抛 TradeRecordInvalid，不按 0 计。"""
    import pytest

    from src.backtest.performance.performance_analyzer import TradeRecordInvalid

    sell = {'price': 11.0, 'shares': 100, 'cost': 0}
    with pytest.raises(TradeRecordInvalid, match='shares'):
        PerformanceAnalyzer._pair_profit({'price': 10.0, 'cost': 0}, sell)
    with pytest.raises(TradeRecordInvalid):
        PerformanceAnalyzer._pair_profit({'price': 10.0, 'shares': None, 'cost': 0},
                                         sell)
    with pytest.raises(TradeRecordInvalid):
        PerformanceAnalyzer._pair_profit({'price': 10.0, 'shares': 0, 'cost': 0},
                                         {'price': 11.0, 'shares': 0, 'cost': 0})


def test_legal_zero_cost_kept_and_missing_cost_raises():
    """合法无值：cost 明确为 0 照常计盈亏；cost 字段缺失属解析失败。"""
    import pytest

    from src.backtest.performance.performance_analyzer import TradeRecordInvalid

    buy = {'price': 10.0, 'shares': 100, 'cost': 0}
    sell = {'price': 11.0, 'shares': 100, 'cost': 0}
    assert PerformanceAnalyzer._pair_profit(buy, sell) == pytest.approx(100.0)
    with pytest.raises(TradeRecordInvalid, match='cost'):
        PerformanceAnalyzer._pair_profit({'price': 10.0, 'shares': 100}, sell)


def test_pair_trades_fifo_per_stock():
    """买卖按标的分组并 FIFO 配对，不跨标的串配。"""
    trades = [
        {'stock_code': 'A', 'signal': 'buy', 'price': 10.0, 'shares': 100},
        {'stock_code': 'B', 'signal': 'buy', 'price': 20.0, 'shares': 100},
        {'stock_code': 'A', 'signal': 'sell', 'price': 11.0, 'shares': 100},
        {'stock_code': 'B', 'signal': 'sell', 'price': 19.0, 'shares': 100},
    ]
    pairs = PerformanceAnalyzer._pair_trades(trades)
    assert len(pairs) == 2
    assert pairs[0][1]['stock_code'] == 'A'
    assert pairs[1][1]['stock_code'] == 'B'


# ----------------------------------------------------------------------
# 口径契约回归：回撤符号唯一、波动率/夏普统一 ddof=1
# ----------------------------------------------------------------------

def test_max_drawdown_sign_contract_is_single():
    """回撤符号唯一契约：曲线 <=0 小数、内核 <=0 百分数，两处不得异号。"""
    from datetime import date

    import pytest

    from src.backtest.performance.performance_analyzer import max_drawdown_curve

    curve = [
        {'date': date(2024, 1, 2), 'equity': 100.0},
        {'date': date(2024, 1, 3), 'equity': 80.0},
        {'date': date(2024, 1, 4), 'equity': 90.0},
    ]
    dd, dd_day = max_drawdown_curve([(c['date'], c['equity']) for c in curve])
    assert dd == pytest.approx(-0.2)
    assert dd_day == date(2024, 1, 3)

    kernel = PerformanceAnalyzer().analyze(curve, [])
    assert kernel['max_drawdown'] == pytest.approx(-20.0)
    assert kernel['max_drawdown'] <= 0
    # Calmar 用回撤幅度作分母，符号只跟随年化收益
    assert kernel['calmar'] == pytest.approx(kernel['annual_return'] / 20.0)


def test_volatility_and_sharpe_use_sample_std():
    """波动率与夏普统一 ddof=1（样本标准差），与 benchmark_eval 的 IR 同口径。"""
    from datetime import date, timedelta

    import pytest

    analyzer = PerformanceAnalyzer()
    returns_in = [0.01, -0.02, 0.015, -0.005, 0.003, 0.0, 0.02]
    equity = 100.0
    curve = [{'date': date(2024, 1, 1), 'equity': equity}]
    for i, r in enumerate(returns_in):
        equity *= 1.0 + r
        curve.append({'date': date(2024, 1, 1) + timedelta(days=i + 1), 'equity': equity})
    result = analyzer.analyze(curve, [])

    equities = np.asarray([c['equity'] for c in curve], dtype=float)
    returns = (equities[1:] - equities[:-1]) / equities[:-1]
    assert result['volatility'] == pytest.approx(
        float(np.std(returns, ddof=1)) * np.sqrt(252) * 100)
    assert result['sharpe_ratio'] == pytest.approx(
        float(np.mean(returns)) / float(np.std(returns, ddof=1)) * np.sqrt(252))


if __name__ == "__main__":
    test_backtest_analyzer()
