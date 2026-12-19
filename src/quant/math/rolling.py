"""滚动分位公共实现：供市场趋势 / 行业热度 / 风格轮动三处状态判定共用。"""

from __future__ import annotations

import math
import operator

import numpy as np

#: 快速内核单块比对的窗口字节上限（仅控制临时内存，不改变结果）
_BLOCK_BYTES = 32 * 1024 * 1024

#: 快速内核开关：置 False 即回退逐点参考实现（A/B 与排障用）
FAST_KERNEL_ENABLED = True


def rolling_percentile(
    values: np.ndarray,
    *,
    window: int,
    min_samples: int,
) -> np.ndarray:
    """逐点计算分位（0~100）；并列值取中位秩，不足 min_samples 给 NaN。"""
    array = _as_float_1d(values)
    size = _as_positive_int(window, 'window')
    need = _as_positive_int(min_samples, 'min_samples')
    if need > size:
        raise ValueError(f'min_samples 不得大于 window：{need} > {size}')
    if FAST_KERNEL_ENABLED:
        return _fast_rolling_percentile(array, window=size, min_samples=need)
    return _reference_rolling_percentile(array, window=size, min_samples=need)


def _as_float_1d(values: np.ndarray) -> np.ndarray:
    array = np.asarray(values, dtype=float)
    if array.ndim != 1:
        raise ValueError(f'values 必须是一维序列，实际 ndim={array.ndim}')
    return array


def _as_positive_int(value: int, name: str) -> int:
    try:
        number = operator.index(value)
    except TypeError as exc:
        raise TypeError(f'{name} 必须是整数，实际为 {type(value).__name__}') from exc
    if number <= 0:
        raise ValueError(f'{name} 必须为正整数，实际为 {number}')
    return number


def _reference_rolling_percentile(
    values: np.ndarray, *, window: int, min_samples: int
) -> np.ndarray:
    """参考实现：逐点取窗口切片后计数（语义基准，慢但直白）。"""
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


def _fast_rolling_percentile(
    values: np.ndarray, *, window: int, min_samples: int
) -> np.ndarray:
    """快速实现：左侧补 NaN 后用滑窗视图分块比对，NaN 不参与计数。

    与参考实现同语义——窗口内 NaN 既不进分子也不进分母（分母为窗口有效值个数），
    并列值按 ``(less + 0.5 × equal) / 有效值个数 × 100`` 取中位秩。
    """
    out = np.full(values.size, np.nan, dtype=float)
    if values.size == 0:
        return out
    padded = np.concatenate((np.full(window - 1, np.nan), values))
    counts = np.zeros(padded.size + 1, dtype=np.int64)
    np.cumsum(~np.isnan(padded), out=counts[1:])
    windows = np.lib.stride_tricks.sliding_window_view(padded, window)
    step = max(1, _BLOCK_BYTES // (window * 8))
    for start in range(0, values.size, step):
        stop = min(start + step, values.size)
        block = windows[start:stop]
        current = values[start:stop, None]
        # NaN 参与比较恒为 False，因此小于 / 等于计数天然排除窗口内缺失值
        less = np.count_nonzero(block < current, axis=1)
        equal = np.count_nonzero(block == current, axis=1)
        samples = counts[start + window: stop + window] - counts[start:stop]
        enough = (samples >= min_samples) & ~np.isnan(current[:, 0])
        divisor = np.maximum(samples, 1)
        out[start:stop] = np.where(
            enough, (less + 0.5 * equal) / divisor * 100.0, np.nan
        )
    return out
