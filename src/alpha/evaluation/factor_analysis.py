#!/usr/bin/env python3

"""原生 Alphalens 风格因子评估（不依赖 alphalens 包，只读研究评估）。

与 ``alphalens_adapter`` 的口径保持一致，避免同一因子出两套结论：

1. **价格口径**：面板中的建仓价列必须是后复权（hfq）价，本模块不做复权换算。
2. **信号与建仓**：因子在 T 日收盘后产生，评估时把因子索引整体前移到下一个
   交易日 T+1，再用 T+1 的建仓价计算 T+1 → T+1+N 的前向收益，等价于
   "T+1 建仓、持有 N 个交易日"。当日收盘成交式未来函数不会出现。
3. **前向收益**：``price.shift(-N) / price - 1``，不做前向填充；某标的缺价则
   该期收益为 NaN 并退出当期截面，避免 ffill 制造虚假收益。
4. **IC 口径**：逐期截面相关，Pearson 与 Spearman 各一份；ICIR 定义为
   截面 IC 序列的 ``mean / std(ddof=1)``（默认用 Rank IC 口径）。
5. **分层**：按日截面因子秩等分 ``quantiles`` 层（``rank(method="first")``），
   层内等权平均前向收益，再对交易日取均值；多空 = 顶层 − 底层。
6. **换手**：顶/底分位 ``1 - |S_t ∩ S_{t-1}| / |S_{t-1}|``；自相关三键并存：
   ``factor_rank_autocorr``（原始连续因子值的逐期秩自相关）、
   ``quantile_autocorr``（分位归属的自相关）、``rank_autocorrelation``
   （历史键，实为分位归属自相关，已 deprecated，只为兼容旧调用方保留）。
7. **覆盖率**：当日有效因子数 / 当日有价格标的数，按交易日取均值。

本模块只产出研究评估结果，不参与撮合、不改 ``data/``、不替代 L3 判据。
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, Sequence

import numpy as np
import pandas as pd
import polars as pl
from loguru import logger

_IC_METHODS = ('pearson', 'spearman')


@dataclass(frozen=True)
class FactorAnalysisConfig:
    """因子评估配置（不含路径类参数，便于缓存与口径判定）。"""

    factor_column: str
    periods: tuple[int, ...] = (1, 5, 10, 20)
    quantiles: int = 5
    entry_price: str = 'open'
    date_col: str = 'date'
    code_col: str = 'ts_code'
    segments: tuple[tuple[str, str, str], ...] = ()

    def __post_init__(self) -> None:
        if not self.periods or any(int(p) <= 0 for p in self.periods):
            raise ValueError(f"periods 必须为正整数序列，实际为 {self.periods!r}")
        if int(self.quantiles) < 2:
            raise ValueError(f"quantiles 至少为 2，实际为 {self.quantiles}")
        for label, start, end in self.segments:
            if not label:
                raise ValueError("分段名称不能为空")
            if pd.Timestamp(start) > pd.Timestamp(end):
                raise ValueError(f"分段 {label} 的起始日晚于结束日")


@dataclass
class FactorAnalysisResult:
    """一次因子评估的全部 DataFrame 结果（调用方自行落盘或展示）。"""

    factor: str
    summary: pd.DataFrame
    ic: pd.DataFrame
    rank_ic: pd.DataFrame
    quantile_returns: pd.DataFrame
    long_short: pd.DataFrame
    turnover: pd.DataFrame
    coverage: pd.DataFrame
    yearly: pd.DataFrame
    segments: pd.DataFrame
    meta: dict[str, Any] = field(default_factory=dict)


def _to_pandas(panel: Any) -> pd.DataFrame:
    """把 Polars/pandas 面板统一为 pandas（只做格式转换，不改数值）。"""
    if isinstance(panel, pl.DataFrame):
        return panel.to_pandas()
    if isinstance(panel, pd.DataFrame):
        return panel.copy()
    raise TypeError(f"面板必须为 Polars/pandas DataFrame，实际为 {type(panel).__name__}")


def prepare_panel(panel: Any, config: FactorAnalysisConfig) -> pd.DataFrame:
    """校验列、清洗日期与数值、按 (date, asset) 去重（保留最后一条）。

    与适配层不同，这里**保留因子缺失行**：覆盖率需要知道当日有多少标的没有
    因子值；后续计算前向收益与 IC 时再按有限值过滤。
    """
    frame = _to_pandas(panel)
    if frame.empty:
        raise ValueError("因子面板为空，无法评估")

    required = [config.code_col, config.date_col,
                config.factor_column, config.entry_price]
    missing = [col for col in required if col not in frame.columns]
    if missing:
        raise ValueError(f"因子面板缺少列 {missing}；实际列 {list(frame.columns)}")

    frame = frame[required].copy()
    frame[config.date_col] = pd.to_datetime(
        frame[config.date_col], errors='coerce')
    frame[config.factor_column] = pd.to_numeric(
        frame[config.factor_column], errors='coerce')
    frame[config.entry_price] = pd.to_numeric(
        frame[config.entry_price], errors='coerce')
    frame = frame.replace([np.inf, -np.inf], np.nan)
    frame = frame.dropna(subset=[config.code_col, config.date_col])
    if frame.empty:
        raise ValueError("因子面板清洗后无有效记录（代码或日期为空）")

    duplicated = int(frame.duplicated(
        subset=[config.date_col, config.code_col], keep='last').sum())
    if duplicated:
        logger.warning(
            f"[factor-analysis] 面板存在 {duplicated} 条重复 (date, asset)，已保留最后一条")
        frame = frame.drop_duplicates(
            subset=[config.date_col, config.code_col], keep='last')

    frame[config.date_col] = frame[config.date_col].dt.normalize()
    return frame.sort_values(
        [config.date_col, config.code_col]).reset_index(drop=True)


def build_factor_inputs(panel: Any, config: FactorAnalysisConfig,
                        ) -> tuple[pd.Series, pd.DataFrame]:
    """整理为执行日因子序列与价格宽表。

    Returns:
        (factor, prices):
            factor: MultiIndex(date, asset) 的因子值，date 已前移到执行日 T+1；
            prices: index=交易日，columns=标的，值为建仓价（hfq）宽表。
    """
    frame = prepare_panel(panel, config)

    prices = frame.pivot_table(
        index=config.date_col,
        columns=config.code_col,
        values=config.entry_price,
        aggfunc='last',
    ).sort_index()
    prices = prices[~prices.index.duplicated(keep='last')]
    prices = prices.dropna(axis=1, how='all')
    if prices.shape[0] < 2:
        raise ValueError(
            f"有效交易日不足：至少需要 2 个交易日，实际 {prices.shape[0]}")
    prices.index.name = 'date'
    prices.columns.name = 'asset'

    factor = frame.set_index([config.date_col, config.code_col])[
        config.factor_column]
    factor.index = factor.index.set_names(['date', 'asset'])

    dates = pd.DatetimeIndex(factor.index.get_level_values('date'))
    positions = prices.index.searchsorted(dates, side='right')
    keep = positions < len(prices.index)
    if not keep.any():
        raise ValueError("所有因子信号日均无后继交易日，无法按 T+1 建仓口径评估")

    exec_dates = prices.index[positions[keep]]
    assets = factor.index.get_level_values('asset')[keep]
    shifted = pd.Series(
        factor.to_numpy()[keep],
        index=pd.MultiIndex.from_arrays(
            [exec_dates, assets], names=['date', 'asset']),
        name=config.factor_column,
    )
    shifted = shifted[~shifted.index.duplicated(keep='last')].sort_index()
    return shifted, prices


def compute_forward_returns(prices: pd.DataFrame,
                            periods: Sequence[int]) -> dict[str, pd.DataFrame]:
    """按建仓价计算 N 个交易日的前向收益宽表（不做 ffill）。"""
    out: dict[str, pd.DataFrame] = {}
    for period in periods:
        out[f'{int(period)}D'] = prices.shift(-int(period)) / prices - 1.0
    return out


def _cross_sectional_corr(factor: np.ndarray, returns: np.ndarray,
                          method: str) -> float:
    """单期截面相关；有效样本不足或任一侧无波动时返回 NaN。"""
    mask = np.isfinite(factor) & np.isfinite(returns)
    if int(mask.sum()) < 3:
        return float('nan')
    factor = factor[mask]
    returns = returns[mask]
    if np.ptp(factor) == 0 or np.ptp(returns) == 0:
        return float('nan')
    if method == 'spearman':
        factor = pd.Series(factor).rank(method='average').to_numpy()
        returns = pd.Series(returns).rank(method='average').to_numpy()
    return float(np.corrcoef(factor, returns)[0, 1])


def compute_information_coefficient(
    factor_wide: pd.DataFrame,
    forward_returns: pd.DataFrame,
    method: Literal['pearson', 'spearman'] = 'pearson',
) -> pd.Series:
    """逐期截面 IC 序列（index=交易日）。

    Args:
        factor_wide: index=交易日、columns=标的的因子宽表。
        forward_returns: 同形状的前向收益宽表。
        method: ``pearson`` 或 ``spearman``。
    """
    if method not in _IC_METHODS:
        raise ValueError(f"method 必须为 {_IC_METHODS} 之一，实际为 {method!r}")
    aligned = factor_wide.reindex(
        index=forward_returns.index, columns=forward_returns.columns)
    factor_values = aligned.to_numpy(dtype=float)
    return_values = forward_returns.to_numpy(dtype=float)
    values = [
        _cross_sectional_corr(factor_values[i], return_values[i], method)
        for i in range(len(forward_returns.index))
    ]
    return pd.Series(values, index=forward_returns.index, name=method)


def assign_quantiles(factor_wide: pd.DataFrame, quantiles: int) -> pd.DataFrame:
    """逐日按因子秩等分 1..quantiles 层；因子缺失处为 NaN。"""
    ranks = factor_wide.rank(axis=1, method='first')
    counts = factor_wide.notna().sum(axis=1).replace(0, np.nan)
    percent = ranks.div(counts, axis=0)
    assigned = np.ceil(percent * int(quantiles))
    return assigned.clip(upper=int(quantiles))


def compute_quantile_returns(
    factor_wide: pd.DataFrame,
    forward_returns: pd.DataFrame,
    quantiles: int,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """逐日分层收益与分层归属。

    2026-12-27：不再构造 ``repeat/ravel`` 的长表中间 DataFrame，改为在
    宽表上把「日期 × 标的」压平后，用 ``np.bincount`` 按分位标签一次累加
    求和与计数（累加顺序与旧长表行序一致），峰值内存由整张长表降为若干
    一维数组。与旧实现逐位一致：同一 ``(date, quantile)`` 的成员相同、
    累加次序相同，除法仍在最后一步。

    Returns:
        (daily, assigned):
            daily: index=交易日、columns=1..quantiles 的层内等权前向收益；
            assigned: 与 ``factor_wide`` 同形的分位归属（1..quantiles/NaN）。
    """
    assigned = assign_quantiles(factor_wide, quantiles)
    returns = forward_returns.reindex(
        index=assigned.index, columns=assigned.columns)
    n_quantiles = int(quantiles)
    n_dates = int(assigned.shape[0])
    labels = assigned.to_numpy(dtype=float).ravel()
    values = returns.to_numpy(dtype=float).ravel()

    # 旧实现 dropna(subset=['quantile', 'ret'])：只剔 NaN，inf 保留参与均值。
    valid = ~np.isnan(labels) & ~np.isnan(values)
    if not valid.any():
        empty = pd.DataFrame(columns=range(1, n_quantiles + 1), dtype=float)
        empty.index.name = 'date'
        return empty, assigned

    bins = (np.repeat(np.arange(n_dates, dtype=np.int32), assigned.shape[1])[valid]
            * n_quantiles + (labels[valid] - 1.0)).astype(np.int32)
    weights = values[valid]
    size = n_dates * n_quantiles
    counts = np.bincount(bins, minlength=size).reshape(n_dates, n_quantiles)
    sums = np.bincount(
        bins, weights=weights, minlength=size).reshape(n_dates, n_quantiles)
    data = np.full((n_dates, n_quantiles), np.nan, dtype=float)
    np.divide(sums, counts, out=data, where=counts > 0)

    # 旧实现的 daily 只含有至少一个可用配对的交易日。
    keep = counts.sum(axis=1) > 0
    daily = pd.DataFrame(
        data[keep],
        index=assigned.index[keep],
        columns=pd.Index(range(1, n_quantiles + 1), name='quantile',
                         dtype='int64'),
    )
    daily.index.name = 'date'
    return daily, assigned


def long_short_spread(daily: pd.DataFrame, quantiles: int) -> pd.Series:
    """逐日多空价差 = 最高分位组 − 最低分位组（Q_N − Q_1）。

    任一端口当日为空即返回 NaN（不可比），不得退化为「当日可用组最大 − 最小」：
    后者在分组缺失时把 Q_N−Q_1 换成「次高−次低」，系统性放大价差。
    返回序列与 ``daily`` 同索引；NaN 表示不可比，0.0 表示真零收益。
    """
    top, bottom = int(quantiles), 1
    columns = set(daily.columns)
    if top not in columns or bottom not in columns:
        return pd.Series(np.nan, index=daily.index, dtype=float)
    return (daily[top] - daily[bottom]).astype(float)


def compute_quantile_turnover(assigned: pd.DataFrame, quantile: int) -> pd.Series:
    """单一分位的逐日换手率 ``1 - |S_t ∩ S_{t-1}| / |S_{t-1}|``。

    2026-12-23：由逐日 ``membership.loc[date]`` 行级取数改为一次性布尔矩阵
    相邻行按位与/计数，只保留一层真值矩阵，无 pandas 行索引 API。
    与旧实现逐位一致：首日 NaN、上期成员数 0 时 NaN，其余
    ``1 - 交集数 / 上期成员数``。
    """
    membership = (assigned == quantile).to_numpy(dtype=bool)
    dates = list(assigned.index)
    if membership.shape[0] == 0:
        return pd.Series([], index=pd.DatetimeIndex(dates), name=str(quantile))
    previous = membership[:-1]
    current = membership[1:]
    previous_sizes = previous.sum(axis=1)
    intersection = (previous & current).sum(axis=1)
    with np.errstate(invalid='ignore', divide='ignore'):
        ratio = intersection / previous_sizes
    values = np.concatenate([[np.nan], 1.0 - ratio])
    return pd.Series(values, index=pd.DatetimeIndex(dates), name=str(quantile))


def _adjacent_row_rank_autocorr(frame: pd.DataFrame, name: str) -> pd.Series:
    """相邻交易日「行内秩」的相关序列（逐行 ``corrwith``，成对剔 NaN）。"""
    ranks = frame.rank(axis=1, method='average')
    autocorr = ranks.corrwith(ranks.shift(1), axis=1)
    autocorr.name = name
    return autocorr


def compute_factor_rank_autocorr(factor_wide: pd.DataFrame) -> pd.Series:
    """原始连续因子值的逐期秩（Spearman）自相关：``rank(因子_t)`` 与
    ``rank(因子_{t-1})`` 在共同标的上的皮尔逊相关。

    这是"因子秩稳定性"的原本含义：衡量因子值排序本身是否延续，不受分层
    切点影响。与 ``quantile_autocorr``（分位归属稳定性）可能明显不同——
    因子整体单调平移但仍留在同组时，本指标会明显下降，而分位归属自相关
    可能仍是 1.0。
    """
    return _adjacent_row_rank_autocorr(factor_wide, 'factor_rank_autocorr')


def compute_quantile_autocorr(assigned: pd.DataFrame) -> pd.Series:
    """分位归属自相关（显式命名的 ``rank_autocorrelation`` 同算法版本）。

    输入为 ``assign_quantiles`` 的分位归属宽表，只关心"标的昨天在 Q_k、
    今天是否仍在 Q_k"，跨日换组即下降；因子在组内的排序抖动不影响本值。
    """
    return _adjacent_row_rank_autocorr(assigned, 'quantile_autocorr')


def compute_rank_autocorrelation(assigned: pd.DataFrame) -> pd.Series:
    """Deprecated：名字叫"因子秩自相关"，实为**分位归属稳定性**。

    保留仅为兼容旧调用方（``turnover['rank_autocorrelation']``），数值与
    改名前逐位一致；新代码请按语义择优使用 ``compute_factor_rank_autocorr``
    （原始因子秩自相关）或 ``compute_quantile_autocorr``（分位归属自相关）。
    """
    return _adjacent_row_rank_autocorr(assigned, 'rank_autocorrelation')


def compute_coverage(factor_wide: pd.DataFrame,
                     prices: pd.DataFrame) -> pd.DataFrame:
    """逐日覆盖率：有效因子数 / 当日有价格标的数。"""
    aligned_factor = factor_wide.reindex(
        index=prices.index, columns=prices.columns)
    n_assets = prices.notna().sum(axis=1)
    n_factor = aligned_factor.notna().sum(axis=1)
    coverage = n_factor.div(n_assets.replace(0, np.nan))
    frame = pd.DataFrame({
        'n_assets': n_assets,
        'n_factor': n_factor,
        'coverage': coverage,
    })
    frame.index.name = 'date'
    return frame


def _series_stats(series: pd.Series) -> dict[str, float]:
    """IC 序列的均值、标准差、ICIR、正 IC 占比、有效期数。"""
    values = series.dropna()
    n_dates = int(len(values))
    if n_dates == 0:
        return {'mean': float('nan'), 'std': float('nan'), 'icir': float('nan'),
                'positive_ratio': float('nan'), 'n_dates': 0}
    mean = float(values.mean())
    std = float(values.std(ddof=1)) if n_dates > 1 else float('nan')
    icir = mean / std if std and math.isfinite(std) and std != 0 else float('nan')
    return {
        'mean': mean,
        'std': std,
        'icir': float(icir),
        'positive_ratio': float((values > 0).mean()),
        'n_dates': n_dates,
    }


def _monotonicity(mean_returns: pd.Series) -> tuple[float, bool, bool]:
    """分层收益对分位序号的 Spearman 相关与严格单调标记。"""
    values = mean_returns.dropna()
    if len(values) < 2:
        return float('nan'), False, False
    x = values.index.to_numpy(dtype=float)
    y = values.to_numpy(dtype=float)
    if np.ptp(x) == 0 or np.ptp(y) == 0:
        rho = float('nan')
    else:
        rho = float(np.corrcoef(
            pd.Series(x).rank().to_numpy(),
            pd.Series(y).rank().to_numpy(),
        )[0, 1])
    diffs = np.diff(y)
    return rho, bool(np.all(diffs >= 0)), bool(np.all(diffs <= 0))


def _build_summary(
    ic: pd.DataFrame,
    rank_ic: pd.DataFrame,
    quantile_returns: pd.DataFrame,
    long_short: pd.DataFrame,
    coverage: pd.DataFrame,
) -> pd.DataFrame:
    """按持有期汇总 IC、ICIR、分层单调性与多空收益。"""
    rows: list[dict[str, Any]] = []
    coverage_mean = (float(coverage['coverage'].mean())
                     if not coverage.empty else float('nan'))
    for period in ic.columns:
        ic_stats = _series_stats(ic[period])
        rank_stats = _series_stats(rank_ic[period])
        mean_returns = quantile_returns[period]
        rho, increasing, decreasing = _monotonicity(mean_returns)
        ls = long_short[period].dropna()
        ls_days = int(len(long_short[period]))
        rows.append({
            'period': period,
            'n_dates': rank_stats['n_dates'],
            'ic_mean': ic_stats['mean'],
            'ic_std': ic_stats['std'],
            'ic_positive_ratio': ic_stats['positive_ratio'],
            'rank_ic_mean': rank_stats['mean'],
            'rank_ic_std': rank_stats['std'],
            'rank_icir': rank_stats['icir'],
            'rank_ic_positive_ratio': rank_stats['positive_ratio'],
            'bottom_quantile_return': float(mean_returns.iloc[0])
            if len(mean_returns) else float('nan'),
            'top_quantile_return': float(mean_returns.iloc[-1])
            if len(mean_returns) else float('nan'),
            'long_short_return': float(ls.mean()) if len(ls) else float('nan'),
            'long_short_win_ratio': float((ls > 0).mean()) if len(ls) else float('nan'),
            # 可比日数 / 不可比日数（Q1 或 Q_N 为空）：把「不可比」与「零收益」分开
            'long_short_comparable_days': int(len(ls)),
            'long_short_uncomparable_days': ls_days - int(len(ls)),
            'quantile_monotonicity': rho,
            'monotonic_increasing': increasing,
            'monotonic_decreasing': decreasing,
            'coverage_mean': coverage_mean,
        })
    summary = pd.DataFrame(rows)
    if not summary.empty:
        summary = summary.set_index('period')
    return summary


def _aggregate_rows(block_ic: pd.DataFrame, block_rank: pd.DataFrame,
                    scope: str, label: str, start: pd.Timestamp,
                    end: pd.Timestamp) -> list[dict[str, Any]]:
    """把某一时间窗内的 IC 按持有期聚合成若干行。"""
    rows: list[dict[str, Any]] = []
    for period in block_ic.columns:
        stats = _series_stats(block_rank[period])
        rows.append({
            'scope': scope,
            'label': label,
            'start': start.date().isoformat(),
            'end': end.date().isoformat(),
            'period': period,
            'n_dates': stats['n_dates'],
            'ic_mean': float(block_ic[period].dropna().mean())
            if block_ic[period].notna().any() else float('nan'),
            'rank_ic_mean': stats['mean'],
            'rank_icir': stats['icir'],
            'rank_ic_positive_ratio': stats['positive_ratio'],
        })
    return rows


def summarize_by_year(ic: pd.DataFrame, rank_ic: pd.DataFrame) -> pd.DataFrame:
    """按自然年度汇总 IC 与 Rank IC（index 为年份）。"""
    if ic.empty:
        return pd.DataFrame()
    rows: list[dict[str, Any]] = []
    years = sorted({int(year) for year in ic.index.year})
    for year in years:
        mask = ic.index.year == year
        rows.extend(_aggregate_rows(
            ic.loc[mask], rank_ic.loc[mask], 'year', str(year),
            pd.Timestamp(year=year, month=1, day=1),
            pd.Timestamp(year=year, month=12, day=31),
        ))
    return pd.DataFrame(rows)


def summarize_by_segments(
    ic: pd.DataFrame,
    rank_ic: pd.DataFrame,
    segments: Sequence[tuple[str, str, str]],
) -> pd.DataFrame:
    """按自定义时间分段汇总（标签 / 起始日 / 结束日）。"""
    if not segments:
        return pd.DataFrame()
    rows: list[dict[str, Any]] = []
    for label, start, end in segments:
        start_ts = pd.Timestamp(start)
        end_ts = pd.Timestamp(end)
        mask = (ic.index >= start_ts) & (ic.index <= end_ts)
        rows.extend(_aggregate_rows(
            ic.loc[mask], rank_ic.loc[mask], 'segment', label,
            start_ts, end_ts,
        ))
    return pd.DataFrame(rows)


def analyze_factor(panel: Any, config: FactorAnalysisConfig,
                   ) -> FactorAnalysisResult:
    """跑一次完整因子评估，返回全部 DataFrame 结果。

    Raises:
        ValueError: 面板为空、缺列、有效交易日不足等（调用方应转为
            ``requires_data`` 状态，不得伪造数值）。
    """
    factor, prices = build_factor_inputs(panel, config)
    forward = compute_forward_returns(prices, config.periods)
    factor_wide = factor.unstack('asset').reindex(
        index=prices.index, columns=prices.columns)

    ic = pd.DataFrame({
        name: compute_information_coefficient(factor_wide, frame, 'pearson')
        for name, frame in forward.items()
    })
    rank_ic = pd.DataFrame({
        name: compute_information_coefficient(factor_wide, frame, 'spearman')
        for name, frame in forward.items()
    })

    quantile_daily: dict[str, pd.Series] = {}
    long_short: dict[str, pd.Series] = {}
    assigned: pd.DataFrame | None = None
    for name, frame in forward.items():
        daily, frame_assigned = compute_quantile_returns(
            factor_wide, frame, config.quantiles)
        quantile_daily[name] = daily.mean(axis=0)
        long_short[name] = long_short_spread(daily, config.quantiles)
        if assigned is None:
            assigned = frame_assigned

    quantile_returns = pd.DataFrame(quantile_daily)
    quantile_returns.index.name = 'quantile'
    long_short_frame = pd.DataFrame(long_short)
    long_short_frame.index.name = 'date'

    assigned = assigned if assigned is not None else pd.DataFrame()
    top_turnover = compute_quantile_turnover(assigned, int(config.quantiles))
    bottom_turnover = compute_quantile_turnover(assigned, 1)
    turnover = pd.DataFrame({
        'top_quantile': top_turnover,
        'bottom_quantile': bottom_turnover,
        # 旧键：名为因子秩自相关，实为分位归属稳定性，数值保持逐位不变
        'rank_autocorrelation': compute_rank_autocorrelation(assigned),
        'quantile_autocorr': compute_quantile_autocorr(assigned),
        'factor_rank_autocorr': compute_factor_rank_autocorr(factor_wide),
    })
    turnover.index.name = 'date'

    coverage = compute_coverage(factor_wide, prices)
    summary = _build_summary(
        ic, rank_ic, quantile_returns, long_short_frame, coverage)
    yearly = summarize_by_year(ic, rank_ic)
    segments = summarize_by_segments(ic, rank_ic, config.segments)

    primary = f'{int(config.periods[0])}D'
    valid_pairs = int(
        (factor_wide.notna() & forward[primary].notna()).to_numpy().sum())
    meta = {
        'factor': config.factor_column,
        'periods': [f'{int(p)}D' for p in config.periods],
        'quantiles': int(config.quantiles),
        'entry_price': config.entry_price,
        'entry_rule': f"信号 T 日产生 → T+1 以 {config.entry_price} 价建仓，持有 N 个交易日",
        'price_adjustment': 'hfq',
        'n_dates': int(len(prices.index)),
        'n_assets': int(prices.shape[1]),
        'n_valid_pairs': valid_pairs,
        'coverage_mean': float(coverage['coverage'].mean())
        if not coverage.empty else float('nan'),
        'generated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        'status': 'ok',
    }
    return FactorAnalysisResult(
        factor=config.factor_column,
        summary=summary,
        ic=ic,
        rank_ic=rank_ic,
        quantile_returns=quantile_returns,
        long_short=long_short_frame,
        turnover=turnover,
        coverage=coverage,
        yearly=yearly,
        segments=segments,
        meta=meta,
    )


def _format_percent(value: Any) -> str:
    if value is None or (isinstance(value, float) and not math.isfinite(value)):
        return '—'
    try:
        return f'{float(value):.2%}'
    except (TypeError, ValueError):
        return '—'


def _format_number(value: Any, digits: int = 4) -> str:
    if value is None or (isinstance(value, float) and not math.isfinite(value)):
        return '—'
    try:
        return f'{float(value):.{digits}f}'
    except (TypeError, ValueError):
        return '—'


def _format_bool(value: Any) -> str:
    if value is True:
        return '是'
    if value is False:
        return '否'
    return '—'


def _display_summary(summary: pd.DataFrame) -> pd.DataFrame:
    """把 summary 转成可直接渲染的字符串表。"""
    columns = {
        'n_dates': ('有效期数', lambda v: str(int(v)) if pd.notna(v) else '—'),
        'ic_mean': ('IC 均值(Pearson)', lambda v: _format_number(v, 4)),
        'ic_std': ('IC 标准差', lambda v: _format_number(v, 4)),
        'ic_positive_ratio': ('IC>0 占比', _format_percent),
        'rank_ic_mean': ('Rank IC 均值', lambda v: _format_number(v, 4)),
        'rank_ic_std': ('Rank IC 标准差', lambda v: _format_number(v, 4)),
        'rank_icir': ('Rank ICIR', lambda v: _format_number(v, 3)),
        'rank_ic_positive_ratio': ('Rank IC>0 占比', _format_percent),
        'bottom_quantile_return': ('底层收益', _format_percent),
        'top_quantile_return': ('顶层收益', _format_percent),
        'long_short_return': ('多空收益(顶-底)', _format_percent),
        'long_short_win_ratio': ('多空>0 占比', _format_percent),
        'quantile_monotonicity': ('分层单调性', lambda v: _format_number(v, 3)),
        'monotonic_increasing': ('单调递增', _format_bool),
        'monotonic_decreasing': ('单调递减', _format_bool),
        'coverage_mean': ('平均覆盖率', _format_percent),
    }
    rows = []
    for period, row in summary.iterrows():
        display = {'持有期': period}
        for key, (label, formatter) in columns.items():
            display[label] = formatter(row.get(key))
        rows.append(display)
    return pd.DataFrame(rows)


def _display_quantiles(quantile_returns: pd.DataFrame) -> pd.DataFrame:
    display = quantile_returns.copy()
    display.index = [f'Q{int(q)}' for q in display.index]
    display.index.name = '分位'
    for column in display.columns:
        display[column] = display[column].map(_format_percent)
    return display.reset_index()


def _display_aggregate(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return frame
    display = frame[['label', 'start', 'end', 'period', 'n_dates',
                     'ic_mean', 'rank_ic_mean', 'rank_icir',
                     'rank_ic_positive_ratio']].copy()
    display.columns = ['区间', '起始日', '结束日', '持有期', '有效期数',
                       'IC 均值', 'Rank IC 均值', 'Rank ICIR', 'Rank IC>0 占比']
    display['有效期数'] = display['有效期数'].astype(int).astype(str)
    for column in ['IC 均值', 'Rank IC 均值', 'Rank ICIR']:
        display[column] = display[column].map(lambda v: _format_number(v, 4))
    display['Rank IC>0 占比'] = display['Rank IC>0 占比'].map(_format_percent)
    return display


def _to_markdown_table(frame: pd.DataFrame) -> str:
    """自带 Markdown 表格渲染，避免依赖 tabulate 可选包。"""
    if frame.empty:
        return '（无可用数据）'
    headers = [str(column) for column in frame.columns]
    lines = [
        '| ' + ' | '.join(headers) + ' |',
        '|' + '|'.join(['---'] * len(headers)) + '|',
    ]
    for _, row in frame.iterrows():
        lines.append('| ' + ' | '.join(str(value) for value in row) + ' |')
    return '\n'.join(lines)


def render_markdown(result: FactorAnalysisResult, title: str | None = None) -> str:
    """生成 Markdown tear sheet（纯文本表格，无外部依赖）。"""
    meta = result.meta
    heading = title or f'因子评估报告 - {result.factor}'
    parts = [
        f'# {heading}',
        '',
        f"- 生成时间：{meta.get('generated_at', '')}",
        f"- 因子列：`{result.factor}`；分层：{meta.get('quantiles')} 层；"
        f"持有期：{', '.join(meta.get('periods', []))}",
        f"- 建仓口径：{meta.get('entry_rule', '')}；价格：后复权（hfq）",
        f"- 样本：{meta.get('n_dates')} 个交易日 × {meta.get('n_assets')} 个标的，"
        f"有效因子-收益配对 {meta.get('n_valid_pairs')}，"
        f"平均覆盖率 {_format_percent(meta.get('coverage_mean'))}",
        '',
        '> 本报告仅为只读研究评估，不参与撮合、不改数据、不替代 L3 验收判据。',
        '',
        '## 关键指标',
        '',
        _to_markdown_table(_display_summary(result.summary)),
        '',
        '## 分层平均收益（层内等权）',
        '',
        _to_markdown_table(_display_quantiles(result.quantile_returns)),
        '',
        '## 换手与因子秩自相关',
        '',
        f"- 顶层换手均值：{_format_percent(result.turnover['top_quantile'].mean())}",
        f"- 底层换手均值：{_format_percent(result.turnover['bottom_quantile'].mean())}",
        f"- 秩自相关均值：{_format_number(result.turnover['rank_autocorrelation'].mean(), 3)}",
        '',
        '## 年度汇总',
        '',
        _to_markdown_table(_display_aggregate(result.yearly)),
    ]
    if not result.segments.empty:
        parts.extend([
            '',
            '## 分段汇总',
            '',
            _to_markdown_table(_display_aggregate(result.segments)),
        ])
    return '\n'.join(parts) + '\n'


def _render_html_table(frame: pd.DataFrame) -> str:
    if frame.empty:
        return '<p class="muted">无可用数据。</p>'
    return frame.to_html(index=False, border=0, classes='tbl', na_rep='—')


def render_html(result: FactorAnalysisResult, title: str | None = None) -> str:
    """生成轻量 HTML tear sheet（内联 CSS，无外部资源与绘图依赖）。"""
    import html as _html

    meta = result.meta
    heading = _html.escape(title or f'因子评估报告 - {result.factor}')
    period_rows = ''.join(
        f'<tr><td>{period}</td>'
        f'<td>{_format_number(row["ic_mean"], 4)}</td>'
        f'<td>{_format_number(row["rank_ic_mean"], 4)}</td>'
        f'<td>{_format_number(row["rank_icir"], 3)}</td>'
        f'<td>{_format_percent(row["rank_ic_positive_ratio"])}</td>'
        f'<td>{_format_percent(row["long_short_return"])}</td>'
        f'<td>{_format_percent(row["coverage_mean"])}</td></tr>'
        for period, row in result.summary.iterrows()
    )
    segment_block = ''
    if not result.segments.empty:
        segment_block = (
            '<h2>分段汇总</h2>'
            f'{_render_html_table(_display_aggregate(result.segments))}'
        )
    return f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="UTF-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1.0"/>
<title>{heading}</title>
<style>
body{{font-family:'Microsoft YaHei',Arial,sans-serif;background:#f5f6f8;margin:0;padding:24px;color:#222}}
.container{{max-width:1120px;margin:0 auto;background:#fff;padding:28px;box-shadow:0 1px 8px rgba(0,0,0,.08)}}
h1{{border-bottom:2px solid #2f6fbf;padding-bottom:10px;font-size:24px}}
h2{{border-left:4px solid #2f6fbf;padding-left:10px;margin-top:30px;font-size:18px}}
.meta{{color:#555;line-height:1.9;font-size:14px}}
.note{{background:#f2f6fc;border-left:4px solid #2f6fbf;padding:10px 14px;color:#345;font-size:14px}}
.tbl{{width:100%;border-collapse:collapse;margin-top:10px;font-size:14px}}
.tbl th,.tbl td{{border:1px solid #dde;padding:7px 9px;text-align:right}}
.tbl th:first-child,.tbl td:first-child{{text-align:left}}
.tbl th{{background:#eef3fa}}
.muted{{color:#888}}
.footer{{margin-top:32px;border-top:1px solid #e3e3e3;padding-top:12px;color:#888;font-size:12px}}
</style></head><body><div class="container">
<h1>{heading}</h1>
<p class="meta">因子列 <b>{_html.escape(result.factor)}</b> ｜ 分层 {meta.get('quantiles')} 层 ｜
持有期 {', '.join(meta.get('periods', []))}<br/>
建仓口径：{_html.escape(str(meta.get('entry_rule', '')))}；价格为后复权（hfq）<br/>
样本：{meta.get('n_dates')} 个交易日 × {meta.get('n_assets')} 个标的，
有效因子-收益配对 {meta.get('n_valid_pairs')}，
平均覆盖率 {_format_percent(meta.get('coverage_mean'))}</p>
<p class="note">本报告仅为只读研究评估，不参与撮合、不改数据、不替代 L3 验收判据。</p>
<h2>关键指标</h2>
<table class="tbl"><tr><th>持有期</th><th>IC 均值(Pearson)</th><th>Rank IC 均值</th>
<th>Rank ICIR</th><th>Rank IC&gt;0 占比</th><th>多空收益(顶-底)</th><th>平均覆盖率</th></tr>
{period_rows}</table>
<h2>分层平均收益（层内等权）</h2>
{_render_html_table(_display_quantiles(result.quantile_returns))}
<h2>换手与因子秩自相关</h2>
<p class="meta">顶层换手均值 {_format_percent(result.turnover['top_quantile'].mean())} ｜
底层换手均值 {_format_percent(result.turnover['bottom_quantile'].mean())} ｜
秩自相关均值 {_format_number(result.turnover['rank_autocorrelation'].mean(), 3)}</p>
<h2>年度汇总</h2>
{_render_html_table(_display_aggregate(result.yearly))}
{segment_block}
<div class="footer">生成时间 {meta.get('generated_at', '')} ｜ 原生向量化因子评估（只读）</div>
</div></body></html>
"""


__all__ = [
    'FactorAnalysisConfig',
    'FactorAnalysisResult',
    'analyze_factor',
    'assign_quantiles',
    'build_factor_inputs',
    'compute_coverage',
    'compute_factor_rank_autocorr',
    'compute_forward_returns',
    'compute_information_coefficient',
    'compute_quantile_autocorr',
    'compute_quantile_returns',
    'compute_quantile_turnover',
    'compute_rank_autocorrelation',
    'prepare_panel',
    'render_html',
    'render_markdown',
    'summarize_by_segments',
    'summarize_by_year',
]
