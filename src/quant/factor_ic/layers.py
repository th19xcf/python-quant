"""因子分层组合：分位建层、等权日收益、换手与多空净值。

口径：
    - 每个交易日只用当日已实现的「因子值 + 前瞻收益」样本，先按因子升序排名
      等频分 ``quantiles`` 层，``layer_1`` 为因子最小层，``layer_q`` 为最大层；
    - 层内等权，日收益 = 层内前瞻收益均值（前瞻收益已由 ``panels`` 平移，无前视）；
    - 换手 = ``0.5 * Σ|w_t - w_{t-1}|``（等权、忽略权重漂移），首日建仓不计入
      均值，日频换手 × ``annualization`` 得年化换手；
    - 多空 = 最高层 − 最低层，净值 ``cumprod(1 + r)``，不扣交易成本（成本口径
      由消费方另行施加，这里只报毛收益）。
"""

from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np
import pandas as pd

from .panels import RequiresDataError

UNIVERSE_COL = 'universe'
LONG_SHORT_COL = 'long_short'


@dataclass(frozen=True)
class LayerPortfolios:
    """分层日收益表与逐日持仓（用于换手计算与复核）。"""

    daily: pd.DataFrame
    holdings: tuple[tuple[frozenset[str], ...], ...]
    labels: tuple[str, ...]


def _one_way_turnover(prev: frozenset[str], cur: frozenset[str]) -> float:
    if not prev and not cur:
        return 0.0
    prev_w = {code: 1.0 / len(prev) for code in prev}
    cur_w = {code: 1.0 / len(cur) for code in cur}
    names = prev_w.keys() | cur_w.keys()
    return 0.5 * sum(abs(cur_w.get(code, 0.0) - prev_w.get(code, 0.0))
                     for code in names)


def build_layer_portfolios(
    factor_wide: pd.DataFrame,
    forward_wide: pd.DataFrame,
    *,
    quantiles: int = 5,
    min_names_per_layer: int = 2,
) -> LayerPortfolios:
    """按因子分位建层，返回日收益表（含 ``universe`` 与 ``long_short``）。"""
    if quantiles < 2:
        raise ValueError('quantiles 至少为 2')
    if min_names_per_layer < 1:
        raise ValueError('min_names_per_layer 至少为 1')
    need = quantiles * min_names_per_layer

    dates = factor_wide.index.intersection(forward_wide.index).sort_values()
    codes = factor_wide.columns.intersection(forward_wide.columns)
    if len(dates) == 0 or len(codes) == 0:
        raise RequiresDataError('因子面板与收益面板没有共同交易日或共同代码，无法分层')

    labels = tuple(f'layer_{i + 1}' for i in range(quantiles))
    rows: dict[pd.Timestamp, list[float]] = {}
    holdings: list[tuple[frozenset[str], ...]] = []
    kept_dates: list[pd.Timestamp] = []

    factor = factor_wide.loc[dates, codes]
    forward = forward_wide.loc[dates, codes]
    for day in dates:
        f = factor.loc[day]
        r = forward.loc[day]
        mask = f.notna() & r.notna()
        n_valid = int(mask.sum())
        if n_valid < need:
            continue
        f_valid = f[mask]
        r_valid = r[mask]
        ranks = f_valid.rank(method='first').to_numpy(dtype='float64')
        # 升序排名等频分桶：因子最小的一批进 layer_1
        bucket = np.minimum(((ranks - 1.0) * quantiles / n_valid).astype(int),
                            quantiles - 1)
        layer_returns: list[float] = []
        day_holdings: list[frozenset[str]] = []
        for index in range(quantiles):
            selected = bucket == index
            names = f_valid.index[selected]
            day_holdings.append(frozenset(str(code) for code in names))
            layer_returns.append(
                float(r_valid[selected].mean()) if selected.any() else math.nan)
        rows[day] = [*layer_returns, float(r_valid.mean()),
                     layer_returns[-1] - layer_returns[0]]
        holdings.append(tuple(day_holdings))
        kept_dates.append(day)

    if not rows:
        raise RequiresDataError(
            f'没有交易日满足每层至少 {min_names_per_layer} 只（共需 {need} 只），'
            '分层组合无法构建')

    daily = pd.DataFrame.from_dict(
        rows, orient='index',
        columns=[*labels, UNIVERSE_COL, LONG_SHORT_COL])
    daily.index.name = 'date'
    # dates 已升序，kept_dates / holdings 与 daily.index 顺序一致
    assert kept_dates == list(daily.index)
    return LayerPortfolios(daily=daily, holdings=tuple(holdings), labels=labels)


def _annualized_return(returns: pd.Series, annualization: int) -> float:
    values = returns.dropna()
    n = int(values.size)
    if n == 0:
        return math.nan
    nav = float((1.0 + values).prod())
    if nav <= 0:
        return math.nan
    return nav ** (annualization / n) - 1.0


def _max_drawdown(returns: pd.Series) -> float:
    values = returns.fillna(0.0)
    if values.empty:
        return math.nan
    nav = (1.0 + values).cumprod()
    drawdown = nav / nav.cummax() - 1.0
    return float(drawdown.min())


def _spearman(a: pd.Series, b: pd.Series) -> float:
    if len(a) < 3 or a.nunique() < 2 or b.nunique() < 2:
        # 常量输入的相关无定义，直接返回缺失，不让底层库发告警
        return math.nan
    value = float(a.corr(b, method='spearman'))
    return value if math.isfinite(value) else math.nan


def summarize_layers(
    portfolios: LayerPortfolios,
    *,
    quantiles: int = 5,
    annualization: int = 252,
) -> tuple[pd.DataFrame, dict[str, float], float]:
    """返回（分层统计表，多空统计，分层单调性）。

    单调性 = 层序号 1..q 与各层日均收益的 Spearman 相关；越接近 1 表示因子
    越高层收益越高，为单调递增。
    """
    daily = portfolios.daily
    labels = portfolios.labels
    if len(labels) != quantiles:
        raise ValueError('labels 与 quantiles 不一致')

    turnover: dict[str, list[float]] = {label: [] for label in labels}
    for position, day in enumerate(daily.index):
        current = portfolios.holdings[position]
        if position == 0:
            for label in labels:
                turnover[label].append(math.nan)
            continue
        previous = portfolios.holdings[position - 1]
        for index, label in enumerate(labels):
            turnover[label].append(
                _one_way_turnover(previous[index], current[index]))

    universe_mean = float(daily[UNIVERSE_COL].mean())
    records: dict[str, dict[str, float]] = {}
    for index, label in enumerate(labels):
        series = daily[label]
        mean_daily = float(series.mean())
        std = float(series.std(ddof=1))
        turn = pd.Series(turnover[label], index=daily.index).dropna()
        records[label] = {
            'mean_daily': mean_daily,
            'ann_return': _annualized_return(series, annualization),
            'ann_vol': std * math.sqrt(annualization) if math.isfinite(std) else math.nan,
            'sharpe': (mean_daily / std * math.sqrt(annualization)
                       if std and math.isfinite(std) else math.nan),
            'excess_ann': (mean_daily - universe_mean) * annualization,
            'turnover_daily': float(turn.mean()) if not turn.empty else math.nan,
            'turnover_annual': (float(turn.mean()) * annualization
                                if not turn.empty else math.nan),
            'win_rate': float((series > 0).mean()),
            'n_days': float(series.notna().sum()),
        }

    layer_stats = pd.DataFrame.from_dict(records, orient='index')
    if layer_stats.empty:
        raise RequiresDataError('分层统计为空')

    ls = daily[LONG_SHORT_COL]
    ls_nav = (1.0 + ls.fillna(0.0)).cumprod()
    ls_std = float(ls.std(ddof=1))
    long_short = {
        'ann_return': _annualized_return(ls, annualization),
        'ann_vol': ls_std * math.sqrt(annualization) if math.isfinite(ls_std) else math.nan,
        'sharpe': (float(ls.mean()) / ls_std * math.sqrt(annualization)
                   if ls_std and math.isfinite(ls_std) else math.nan),
        'max_drawdown': _max_drawdown(ls),
        'win_rate': float((ls > 0).mean()),
        'final_nav': float(ls_nav.iloc[-1]),
        'n_days': float(ls.notna().sum()),
    }
    monotonicity = _spearman(
        pd.Series(range(1, quantiles + 1), dtype='float64'),
        pd.Series([records[label]['mean_daily'] for label in labels],
                  dtype='float64'))
    return layer_stats, long_short, monotonicity
