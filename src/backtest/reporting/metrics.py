"""绩效指标计算（报告层，只读消费净值曲线与交易记录）。

单位口径
--------
- 收益率、波动率、回撤、换手、成本占比一律**小数**（``0.12`` = 12%），与
  runner ``performance_metrics`` 一致；百分号只出现在渲染层。
- 年化收益与最大回撤直接复用 ``performance_analyzer`` 的唯一实现
  （365.25 日历天），不在报告层另写一套公式。
- 换手与成本口径镜像 ``runner.pipeline.performance_metrics``，便于报告与
  run 记录逐项对照。
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from src.backtest.performance.performance_analyzer import (
    PerformanceAnalyzer,
    annualized_return,
    max_drawdown_curve,
)
from src.utils.dates import as_date

from .extended_metrics import (
    DEFAULT_PARTICIPATION_CAP,
    benchmark_relative,
    capacity_estimate,
    distribution_stats,
    slippage_sensitivity,
)

CALENDAR_DAYS_PER_YEAR = 365.25


def resolve_periods_per_year(frequency: str) -> tuple[str, int]:
    """把频率映射为 ``(规范频率, 年化因子)``；复用绩效分析器的唯一映射表。"""
    resolved, factor, _fallback = PerformanceAnalyzer._resolve_frequency(frequency)
    return resolved, factor


def daily_returns(equity: pd.Series) -> pd.Series:
    """净值 → 简单收益率序列（首点无收益，不插值、不回填）。"""
    returns = equity.pct_change(fill_method=None)
    return returns.dropna()


def drawdown_series(equity: pd.Series) -> pd.Series:
    """净值 → 水下曲线（相对历史新高的回撤，``<= 0`` 的小数）。"""
    peak = equity.cummax()
    return equity / peak - 1.0


def drawdown_episodes(equity: pd.Series, top_n: int = 5) -> list[dict[str, Any]]:
    """识别回撤区间（峰 → 谷 → 修复），按深度从深到浅返回前 ``top_n`` 段。

    未修复的区间 ``recovery_date`` 为 ``None``，``length_days`` 计到序列末点。
    """
    episodes: list[dict[str, Any]] = []
    values = equity.to_numpy(dtype=float)
    days = equity.index
    if len(values) < 2:
        return episodes
    peak_value = float(values[0])
    peak_day = days[0]
    current: dict[str, Any] | None = None
    for offset in range(1, len(values)):
        day = days[offset]
        value = values[offset]
        if value >= peak_value:
            if current is not None:
                current['recovery_date'] = day.date().isoformat()
                current['length_days'] = int((day - current['_peak_day']).days)
                episodes.append(current)
                current = None
            peak_value, peak_day = value, day
            continue
        if current is None:
            current = {
                'peak_date': peak_day.date().isoformat(),
                'peak_equity': float(peak_value),
                'trough_date': day.date().isoformat(),
                'trough_equity': float(value),
                '_peak_day': peak_day,
            }
        elif value < current['trough_equity']:
            current['trough_date'] = day.date().isoformat()
            current['trough_equity'] = float(value)
    if current is not None:
        current['recovery_date'] = None
        current['length_days'] = int((days[-1] - current['_peak_day']).days)
        episodes.append(current)

    result: list[dict[str, Any]] = []
    for item in episodes:
        item.pop('_peak_day')
        depth = item['trough_equity'] / item['peak_equity'] - 1.0
        item['depth'] = float(depth)
        result.append(item)
    result.sort(key=lambda item: item['depth'])
    return result[:top_n]


def _period_returns(returns: pd.Series, by: list[np.ndarray]) -> pd.Series:
    """把单期收益按给定分组键复利成区间收益。"""
    return (1.0 + returns).groupby(by).prod() - 1.0


def compute_metrics(equity: pd.Series, *, trades: pd.DataFrame | None = None,
                    benchmark: pd.Series | None = None,
                    frequency: str = 'daily', risk_free_rate: float = 0.0,
                    rolling_window: int = 252,
                    top_drawdowns: int = 5,
                    participation_cap: float = DEFAULT_PARTICIPATION_CAP
                    ) -> dict[str, Any]:
    """计算报告所需全部指标（小数口径），净值不足两点时由调用方判 ``requires_data``。

    Args:
        equity: 升序、日期唯一、严格为正的净值序列。
        trades: 归一化交易记录；``None`` 表示未提供（换手与成本返回 ``None``）。
        benchmark: 基准净值序列（可选）；缺失时 IR/TE 标 ``requires_data``。
        frequency: ``daily`` / ``weekly`` / ``monthly``，决定风险指标年化因子。
        risk_free_rate: 年化无风险利率（小数），折算到单期后再算 Sharpe/Sortino。
        rolling_window: 滚动回撤观察窗口（按期数计，日频默认 252）。
        top_drawdowns: 返回的最差回撤区间条数。
        participation_cap: 容量估算的 ADV 参与率上限（小数）。
    """
    resolved, factor = resolve_periods_per_year(frequency)
    returns = daily_returns(equity)
    start_day, end_day = equity.index[0], equity.index[-1]
    days = int((end_day - start_day).days)
    years = days / CALENDAR_DAYS_PER_YEAR

    initial_equity = float(equity.iloc[0])
    final_equity = float(equity.iloc[-1])
    cumulative_return = final_equity / initial_equity - 1.0
    annual_return = annualized_return(initial_equity, final_equity, days)

    volatility: float | None = None
    sharpe: float | None = None
    sortino: float | None = None
    rf_period = risk_free_rate / factor
    if len(returns) >= 2:
        std = float(returns.std(ddof=1))
        volatility = std * float(np.sqrt(factor))
        if std > 0:
            sharpe = float((returns.mean() - rf_period) / std * np.sqrt(factor))
        excess = returns - rf_period
        downside_dev = float(np.sqrt(np.mean(np.square(excess.clip(upper=0.0)))))
        if downside_dev > 0:
            sortino = float(excess.mean() / downside_dev * np.sqrt(factor))

    dd = drawdown_series(equity)
    worst_dd, worst_day = max_drawdown_curve(
        zip(equity.index, equity.to_numpy(dtype=float), strict=True))
    worst_day_date = as_date(worst_day)
    max_drawdown = abs(float(worst_dd))
    episodes = drawdown_episodes(equity, top_n=top_drawdowns)
    worst_episode = episodes[0] if episodes else None
    calmar = annual_return / max_drawdown if max_drawdown > 0 else None

    longest_underwater = max(
        (item['length_days'] for item in episodes), default=0)
    rolling_worst = dd.rolling(rolling_window, min_periods=rolling_window).min()

    monthly = _period_returns(returns, [returns.index.year, returns.index.month])
    annual = _period_returns(returns, [returns.index.year])
    distribution = distribution_stats(returns)

    summary: dict[str, Any] = {
        'start': start_day.date().isoformat(),
        'end': end_day.date().isoformat(),
        'days': days,
        'years': round(years, 4),
        'observations': int(len(returns)),
        'initial_equity': initial_equity,
        'final_equity': final_equity,
        'nav_final': final_equity / initial_equity,
        'cumulative_return': float(cumulative_return),
        'annual_return': float(annual_return),
        'volatility': volatility,
        'sharpe': sharpe,
        'sortino': sortino,
        'max_drawdown': max_drawdown,
        'max_dd_date': (worst_day_date.isoformat()
                        if worst_day_date is not None else None),
        'max_dd_peak_date': worst_episode['peak_date'] if worst_episode else None,
        'max_dd_trough_date': worst_episode['trough_date'] if worst_episode else None,
        'max_dd_recovery_date': (worst_episode['recovery_date']
                                 if worst_episode else None),
        'max_dd_duration_days': (worst_episode['length_days']
                                 if worst_episode else 0),
        'calmar': calmar,
        'best_day': float(returns.max()) if len(returns) else None,
        'best_day_date': (returns.idxmax().date().isoformat()
                          if len(returns) else None),
        'worst_day': float(returns.min()) if len(returns) else None,
        'worst_day_date': (returns.idxmin().date().isoformat()
                           if len(returns) else None),
        'positive_day_ratio': (float((returns > 0).mean())
                               if len(returns) else None),
        'skew': distribution['skew'],
        'kurtosis': distribution['kurtosis'],
    }

    drawdown_block: dict[str, Any] = {
        'current': float(dd.iloc[-1]),
        'worst': max_drawdown,
        'longest_underwater_days': int(longest_underwater),
        'rolling_window': int(rolling_window),
        'rolling_worst_last': (float(rolling_worst.dropna().iloc[-1])
                               if rolling_worst.notna().any() else None),
        'episodes': episodes,
        'series': [[day.date().isoformat(), float(value)]
                   for day, value in dd.items()],
        'rolling_worst': [[day.date().isoformat(), float(value)]
                          for day, value in rolling_worst.dropna().items()],
    }

    return {
        'units': 'decimal',
        'frequency': resolved,
        'annualization_factor': factor,
        'risk_free_rate': risk_free_rate,
        'summary': summary,
        'monthly': [{'year': int(year), 'month': int(month), 'return': float(value)}
                    for (year, month), value in monthly.items()],
        'annual': [{'year': int(year), 'return': float(value)}
                   for year, value in annual.items()],
        'drawdown': drawdown_block,
        'turnover': _turnover_block(trades, equity, years),
        'cost': _cost_block(trades, equity, years, initial_equity, final_equity),
        'distribution': distribution,
        'benchmark': benchmark_relative(equity, returns, benchmark, factor),
        'capacity': capacity_estimate(trades,
                                      participation_cap=participation_cap),
        'slippage': slippage_sensitivity(equity, trades, factor,
                                         risk_free_rate),
    }


def _turnover_block(trades: pd.DataFrame | None, equity: pd.Series,
                    years: float) -> dict[str, Any] | None:
    """换手：单边 = 买入成交额 / 平均权益 / 年；双边 = (买 + 卖) / 平均权益 / 年。"""
    if trades is None:
        return None
    average_equity = float(equity.mean())
    buy = _notional(trades, 'buy')
    sell = _notional(trades, 'sell')
    if average_equity <= 0 or years <= 0:
        return {'one_way': 0.0, 'two_way': 0.0, 'buy_notional': buy,
                'sell_notional': sell, 'average_equity': average_equity}
    return {
        'one_way': buy / average_equity / years,
        'two_way': (buy + sell) / average_equity / years,
        'buy_notional': buy,
        'sell_notional': sell,
        'average_equity': average_equity,
    }


def _cost_block(trades: pd.DataFrame | None, equity: pd.Series, years: float,
                initial_equity: float, final_equity: float
                ) -> dict[str, Any] | None:
    """成本：总额、占成交额 bps、占毛利比、年化占平均权益百分比。"""
    if trades is None:
        return None
    average_equity = float(equity.mean())
    total = float(trades['cost'].sum())
    notional = _notional(trades, 'buy') + _notional(trades, 'sell')
    gross = final_equity - initial_equity + total
    return {
        'total': total,
        'bps': (total / notional * 1e4) if notional > 0 else None,
        'share_of_gross': (total / gross) if gross > 0 else None,
        'annual_pct': PerformanceAnalyzer.annual_cost_ratio(
            total, average_equity, years),
        'trade_rows': int(len(trades)),
    }


def _notional(trades: pd.DataFrame, signal: str) -> float:
    """按方向汇总成交额（价 × 股数）。"""
    subset = trades.loc[trades['signal'] == signal]
    return float((subset['price'] * subset['shares']).sum())
