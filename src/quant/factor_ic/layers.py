"""因子分层组合：分位建层、等权日收益、换手与多空净值。

口径：
    - 分层排序域默认「因子非空全域」（含前瞻收益缺失的标的），与判决链路
      ``src/alpha/evaluation/`` 一致；``rank_domain='valid'`` 为旧的
      「因子∩收益非空子集」排序域，仅由 ``legacy`` 路径使用；
    - 每个交易日先按因子升序 ``rank(method='first')`` 等频分 ``quantiles`` 层，
      ``layer_1`` 为因子最小层，``layer_q`` 为最大层；层内等权，日收益 = 层内
      前瞻收益非空样本均值（前瞻收益已由 ``panels`` 平移，无前视）；
    - 换手 = ``0.5 * Σ|w_t - w_{t-1}|``（等权、忽略权重漂移），首日建仓不计入
      均值，日频换手 × ``periods_per_year`` 得年化换手；
    - 多空 = 最高层 − 最低层，净值 ``cumprod(1 + r)``，不扣交易成本（成本口径
      由消费方另行施加，这里只报毛收益）；
    - 年化按「每期实际交易日数」折算：``periods_per_year = annualization /
      period_days``，21 日网格上传 ``period_days=21`` 即 252/21=12 倍，不得把
      每期当 1 个交易日乘 252。

本链非判决口径；判决口径见 ``src/alpha/evaluation/``（基准 8.4781% / 195 期）。
"""

from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np
import pandas as pd

from .panels import RequiresDataError

UNIVERSE_COL = 'universe'
LONG_SHORT_COL = 'long_short'
RANK_DOMAINS: tuple[str, ...] = ('factor', 'valid')


@dataclass(frozen=True)
class LayerPortfolios:
    """分层日收益表与逐日持仓/换手（用于换手计算与复核）。

    ``holdings`` 仅旧循环实现（``rank_domain='valid'``）或对拍参考实现填充；
    向量化默认实现用 ``turnover``（逐日、逐层换手率）代替，避免每天为每层
    生成 ``frozenset`` 造成内存膨胀。
    """

    daily: pd.DataFrame
    holdings: tuple[tuple[frozenset[str], ...], ...] | None
    labels: tuple[str, ...]
    turnover: pd.DataFrame | None = None


def _one_way_turnover(prev: frozenset[str], cur: frozenset[str]) -> float:
    if not prev and not cur:
        return 0.0
    prev_w = {code: 1.0 / len(prev) for code in prev}
    cur_w = {code: 1.0 / len(cur) for code in cur}
    names = prev_w.keys() | cur_w.keys()
    return 0.5 * sum(abs(cur_w.get(code, 0.0) - prev_w.get(code, 0.0))
                     for code in names)


def _pairwise_turnover(matrix: np.ndarray) -> np.ndarray:
    """布尔成员矩阵（日期×代码）→ 相邻两日等权组合的单边换手序列（首日 NaN）。"""
    prev = matrix[:-1]
    cur = matrix[1:]
    inter = (prev & cur).sum(axis=1).astype('float64')
    n_prev = prev.sum(axis=1).astype('float64')
    n_cur = cur.sum(axis=1).astype('float64')
    inv_prev = np.divide(1.0, n_prev, out=np.zeros_like(n_prev), where=n_prev > 0)
    inv_cur = np.divide(1.0, n_cur, out=np.zeros_like(n_cur), where=n_cur > 0)
    term = np.abs(inv_cur - inv_prev) * inter
    term += np.divide(n_cur - inter, n_cur, out=np.zeros_like(n_cur), where=n_cur > 0)
    term += np.divide(n_prev - inter, n_prev, out=np.zeros_like(n_prev),
                      where=n_prev > 0)
    out = np.full(matrix.shape[0], np.nan)
    out[1:] = 0.5 * term
    return out


def _build_layer_portfolios_loop(
    factor_wide: pd.DataFrame,
    forward_wide: pd.DataFrame,
    *,
    quantiles: int,
    min_names_per_layer: int,
    rank_domain: str,
) -> LayerPortfolios:
    """逐日循环参考实现：``rank_domain='valid'`` 时与旧实现逐位一致。

    同时作为向量化默认实现的数值对拍参考（``rank_domain='factor'``）。
    """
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
        domain = f.notna() if rank_domain == 'factor' else (f.notna() & r.notna())
        n_domain = int(domain.sum())
        if n_domain < need:
            continue
        f_domain = f[domain]
        r_domain = r[domain]
        if not r_domain.notna().any():
            # 当日完全没有可用收益（如末个交易日无前瞻收益），整日剔除
            continue
        ranks = f_domain.rank(method='first').to_numpy(dtype='float64')
        if rank_domain == 'factor':
            # 与判决链路 assign_quantiles 完全一致：ceil(rank*q/n) 截到 1..q
            assigned = np.ceil(ranks * quantiles / n_domain)
            bucket = np.minimum(assigned, quantiles) - 1.0
        else:
            # 旧行为按 floor 公式分桶，保持 legacy 逐位一致
            bucket = np.minimum(((ranks - 1.0) * quantiles / n_domain).astype(int),
                                quantiles - 1)
        layer_returns: list[float] = []
        day_holdings: list[frozenset[str]] = []
        for index in range(quantiles):
            selected = bucket == index
            names = f_domain.index[selected]
            day_holdings.append(frozenset(str(code) for code in names))
            values = r_domain[selected].dropna()
            layer_returns.append(float(values.mean()) if len(values) else math.nan)
        rows[day] = [*layer_returns, float(r_domain.mean()),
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
    assert kept_dates == list(daily.index)
    return LayerPortfolios(daily=daily, holdings=tuple(holdings), labels=labels)


def build_layer_portfolios(
    factor_wide: pd.DataFrame,
    forward_wide: pd.DataFrame,
    *,
    quantiles: int = 5,
    min_names_per_layer: int = 2,
    rank_domain: str = 'factor',
) -> LayerPortfolios:
    """按因子分位建层，返回日收益表（含 ``universe`` 与 ``long_short``）。

    ``rank_domain='factor'``（默认）：在「因子非空全域」上排名分桶，与判决
    链路一致；``rank_domain='valid'``：在「因子∩收益非空子集」上排名，复现
    旧行为（仅 ``legacy`` 使用，走逐日循环以保证逐位一致）。
    """
    if quantiles < 2:
        raise ValueError('quantiles 至少为 2')
    if min_names_per_layer < 1:
        raise ValueError('min_names_per_layer 至少为 1')
    if rank_domain not in RANK_DOMAINS:
        raise ValueError(f'rank_domain 必须是 {RANK_DOMAINS} 之一')
    if rank_domain == 'valid':
        return _build_layer_portfolios_loop(
            factor_wide, forward_wide, quantiles=quantiles,
            min_names_per_layer=min_names_per_layer, rank_domain=rank_domain)

    need = quantiles * min_names_per_layer
    dates = factor_wide.index.intersection(forward_wide.index).sort_values()
    codes = factor_wide.columns.intersection(forward_wide.columns)
    if len(dates) == 0 or len(codes) == 0:
        raise RequiresDataError('因子面板与收益面板没有共同交易日或共同代码，无法分层')

    labels = tuple(f'layer_{i + 1}' for i in range(quantiles))
    # 索引/列已完全对齐时直接消费原表，避免整表 .loc 复制（真实全市场约 17.6 MB）
    factor = (factor_wide if dates.equals(factor_wide.index)
              and codes.equals(factor_wide.columns)
              else factor_wide.loc[dates, codes])
    forward = (forward_wide if dates.equals(forward_wide.index)
               and codes.equals(forward_wide.columns)
               else forward_wide.loc[dates, codes])
    f_mask = factor.notna()
    factor_values = f_mask.to_numpy()
    forward_values = forward.to_numpy(dtype='float64')
    n_factor = factor_values.sum(axis=1)
    # 排序域是「因子非空全域」，但当日若一只可用收益都没有则整日剔除
    n_valid_ret = ((~np.isnan(forward_values)) & factor_values).sum(axis=1)
    keep = (n_factor >= need) & (n_valid_ret >= 1)
    if not keep.any():
        raise RequiresDataError(
            f'没有交易日满足每层至少 {min_names_per_layer} 只（共需 {need} 只），'
            '分层组合无法构建')

    kept_dates = dates[keep]
    n_kept = n_factor[keep].astype('float64')
    factor_rows = factor if bool(keep.all()) else factor.loc[keep]
    # 一次全表 rank(axis=1)：NaN 自动排除，只在「因子非空全域」上分桶
    ranks = factor_rows.rank(axis=1, method='first').to_numpy(
        dtype='float64', copy=True)
    # 原地算分桶，省掉一份 (日期×代码) 的中间浮点矩阵；
    # 分桶与判决链路一致：ceil(rank*q/n) 截到 1..q，再转 0..q-1
    ranks *= quantiles
    ranks /= n_kept[:, None]
    np.ceil(ranks, out=ranks)
    np.minimum(ranks, quantiles, out=ranks)
    ranks -= 1.0
    ranks[np.isnan(ranks)] = -1.0
    bucket = ranks.astype('int64')
    del ranks
    returns = forward_values if bool(keep.all()) else forward_values[keep]
    has_ret = (~np.isnan(returns)) & (factor_values if bool(keep.all())
                                      else factor_values[keep])

    layer_matrix = np.full((len(kept_dates), quantiles), np.nan)
    turnover = pd.DataFrame(np.nan, index=kept_dates, columns=list(labels))
    for index in range(quantiles):
        member = bucket == index
        selected = member & has_ret
        counts = selected.sum(axis=1)
        sums = np.where(selected, returns, 0.0).sum(axis=1)
        layer_matrix[:, index] = np.divide(
            sums, counts, out=np.full(len(kept_dates), np.nan), where=counts > 0)
        turnover.iloc[:, index] = _pairwise_turnover(member)

    universe_counts = has_ret.sum(axis=1)
    universe_sums = np.where(has_ret, returns, 0.0).sum(axis=1)
    universe = np.divide(
        universe_sums, universe_counts,
        out=np.full(len(kept_dates), np.nan), where=universe_counts > 0)
    columns = [*labels, UNIVERSE_COL, LONG_SHORT_COL]
    matrix = np.column_stack([
        layer_matrix, universe, layer_matrix[:, -1] - layer_matrix[:, 0]])
    daily = pd.DataFrame(matrix, index=kept_dates, columns=columns)
    daily.index.name = 'date'
    turnover.index.name = 'date'
    return LayerPortfolios(daily=daily, holdings=None, labels=labels,
                           turnover=turnover)


def _annualized_return(returns: pd.Series, periods_per_year: float) -> float:
    values = returns.dropna()
    n = int(values.size)
    if n == 0:
        return math.nan
    nav = float((1.0 + values).prod())
    if nav <= 0:
        return math.nan
    return nav ** (periods_per_year / n) - 1.0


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
    period_days: int = 1,
) -> tuple[pd.DataFrame, dict[str, float], float]:
    """返回（分层统计表，多空统计，分层单调性）。

    单调性 = 层序号 1..q 与各层日均收益的 Spearman 相关；越接近 1 表示因子
    越高层收益越高，为单调递增。年化统一用 ``periods_per_year =
    annualization / period_days``：21 日网格须传 ``period_days=21``。
    """
    if period_days < 1:
        raise ValueError('period_days 至少为 1')
    daily = portfolios.daily
    labels = portfolios.labels
    if len(labels) != quantiles:
        raise ValueError('labels 与 quantiles 不一致')
    periods_per_year = annualization / period_days

    turnover: dict[str, pd.Series] = {}
    if portfolios.turnover is not None:
        for label in labels:
            turnover[label] = portfolios.turnover[label].dropna()
    else:
        if portfolios.holdings is None:
            raise ValueError('LayerPortfolios 既无 turnover 也无 holdings，无法计算换手')
        raw: dict[str, list[float]] = {label: [] for label in labels}
        for position in range(len(daily.index)):
            current = portfolios.holdings[position]
            if position == 0:
                for label in labels:
                    raw[label].append(math.nan)
                continue
            previous = portfolios.holdings[position - 1]
            for index, label in enumerate(labels):
                raw[label].append(
                    _one_way_turnover(previous[index], current[index]))
        for label in labels:
            turnover[label] = pd.Series(raw[label], index=daily.index).dropna()

    universe_mean = float(daily[UNIVERSE_COL].mean())
    records: dict[str, dict[str, float]] = {}
    for index, label in enumerate(labels):
        series = daily[label]
        mean_daily = float(series.mean())
        std = float(series.std(ddof=1))
        turn = turnover[label]
        records[label] = {
            'mean_daily': mean_daily,
            'ann_return': _annualized_return(series, periods_per_year),
            'ann_vol': (std * math.sqrt(periods_per_year)
                        if math.isfinite(std) else math.nan),
            'sharpe': (mean_daily / std * math.sqrt(periods_per_year)
                       if std and math.isfinite(std) else math.nan),
            'excess_ann': (mean_daily - universe_mean) * periods_per_year,
            'turnover_daily': float(turn.mean()) if not turn.empty else math.nan,
            'turnover_annual': (float(turn.mean()) * periods_per_year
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
        'ann_return': _annualized_return(ls, periods_per_year),
        'ann_vol': (ls_std * math.sqrt(periods_per_year)
                    if math.isfinite(ls_std) else math.nan),
        'sharpe': (float(ls.mean()) / ls_std * math.sqrt(periods_per_year)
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
