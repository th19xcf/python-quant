"""逐日 IC / RankIC 与汇总统计。

口径：
    - 每日在有「因子值 + 前瞻收益」的同一批代码上做横截面相关；
    - ``ic`` 为 Pearson，``rank_ic`` 为 Spearman（先秩变换再 Pearson，含并列取平均秩）；
    - 有效样本少于 ``min_obs`` 或因子/收益任一为常数的交易日不计入，不补值；
    - ``icir = 日 IC 均值 / 日 IC 标准差（ddof=1）``，不再年化（年化会依赖交易日数，
      混入频率口径，故只报原始值）。
"""

from __future__ import annotations

import math

import numpy as np
import pandas as pd

from .panels import RequiresDataError

DAILY_COLUMNS: tuple[str, ...] = ('ic', 'rank_ic', 'n_obs')


def _safe_corr(x: np.ndarray, y: np.ndarray) -> float:
    if x.size < 2:
        return math.nan
    if np.ptp(x) == 0 or np.ptp(y) == 0:
        return math.nan
    value = float(np.corrcoef(x, y)[0, 1])
    return value if math.isfinite(value) else math.nan


def daily_ic(
    factor_wide: pd.DataFrame,
    forward_wide: pd.DataFrame,
    *,
    min_obs: int = 5,
) -> pd.DataFrame:
    """返回 index=交易日、columns=[ic, rank_ic, n_obs] 的逐日 IC 表。"""
    if min_obs < 2:
        raise ValueError('min_obs 至少为 2')

    dates = factor_wide.index.intersection(forward_wide.index)
    codes = factor_wide.columns.intersection(forward_wide.columns)
    if len(dates) == 0 or len(codes) == 0:
        raise RequiresDataError(
            '因子面板与收益面板没有共同交易日或共同代码，无法计算 IC')

    if dates.equals(factor_wide.index) and codes.equals(factor_wide.columns):
        factor = factor_wide
    else:
        factor = factor_wide.loc[dates, codes]
    if dates.equals(forward_wide.index) and codes.equals(forward_wide.columns):
        forward = forward_wide
    else:
        forward = forward_wide.loc[dates, codes]
    # 秩只算一次：先在「因子∩收益有效」子集上置 NaN 再整表 rank(axis=1)，
    # 与逐日对有效子集 rank 的秩值逐位相同；逐行再取有效列做相关。
    valid = factor.notna() & forward.notna()
    f_values = factor.to_numpy(dtype='float64')
    r_values = forward.to_numpy(dtype='float64')
    f_ranks = factor.where(valid).rank(axis=1).to_numpy(dtype='float64')
    r_ranks = forward.where(valid).rank(axis=1).to_numpy(dtype='float64')
    valid_np = valid.to_numpy()

    records: dict[pd.Timestamp, tuple[float, float, int]] = {}
    for position, day in enumerate(dates):
        mask = valid_np[position]
        n_obs = int(mask.sum())
        if n_obs < min_obs:
            continue
        ic = _safe_corr(f_values[position][mask], r_values[position][mask])
        rank_ic = _safe_corr(f_ranks[position][mask], r_ranks[position][mask])
        if math.isnan(ic) and math.isnan(rank_ic):
            continue
        records[day] = (ic, rank_ic, n_obs)

    if not records:
        raise RequiresDataError(
            f'没有满足 min_obs={min_obs} 的交易日，IC 无法计算')

    frame = pd.DataFrame.from_dict(
        records, orient='index', columns=list(DAILY_COLUMNS))
    frame.index.name = 'date'
    return frame.sort_index()


def _series_stats(series: pd.Series) -> dict[str, float]:
    values = series.dropna()
    n = int(values.size)
    if n < 2:
        return {'mean': math.nan, 'std': math.nan, 'ir': math.nan,
                't': math.nan, 'positive_ratio': math.nan}
    mean = float(values.mean())
    std = float(values.std(ddof=1))
    if std <= 0:
        return {'mean': mean, 'std': std, 'ir': math.nan,
                't': math.nan, 'positive_ratio': float((values > 0).mean())}
    return {
        'mean': mean,
        'std': std,
        'ir': mean / std,
        't': mean / (std / math.sqrt(n)),
        'positive_ratio': float((values > 0).mean()),
    }


def summarize_ic(daily: pd.DataFrame) -> dict[str, float]:
    """把逐日 IC 表折成标量：均值、标准差、ICIR、t 值、正比例与交易日数。"""
    if daily.empty:
        raise RequiresDataError('逐日 IC 表为空，无法汇总')
    ic = _series_stats(daily['ic'])
    rank = _series_stats(daily['rank_ic'])
    return {
        'n_days': float(len(daily)),
        'mean_n_obs': float(daily['n_obs'].mean()),
        'ic_mean': ic['mean'],
        'ic_std': ic['std'],
        'icir': ic['ir'],
        'ic_t': ic['t'],
        'ic_positive_ratio': ic['positive_ratio'],
        'rank_ic_mean': rank['mean'],
        'rank_ic_std': rank['std'],
        'rank_icir': rank['ir'],
        'rank_ic_t': rank['t'],
        'rank_ic_positive_ratio': rank['positive_ratio'],
    }
