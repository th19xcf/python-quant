"""滚动分位公共实现：供市场趋势 / 行业热度 / 风格轮动三处状态判定共用。"""

from __future__ import annotations

import math

import numpy as np


def rolling_percentile(
    values: np.ndarray,
    *,
    window: int,
    min_samples: int,
) -> np.ndarray:
    """逐点计算分位（0~100）；并列值取中位秩，不足 min_samples 给 NaN。"""
    out = np.full(values.shape, np.nan, dtype=float)
    for index in range(values.size):
        current = values[index]
        if math.isnan(current):
            continue
        start = max(0, index - window + 1)
        sample = values[start: index + 1]
        sample = sample[~np.isnan(sample)]
        if sample.size >= min_samples:
            less = float(np.count_nonzero(sample < current))
            equal = float(np.count_nonzero(sample == current))
            out[index] = (less + 0.5 * equal) / sample.size * 100.0
    return out
