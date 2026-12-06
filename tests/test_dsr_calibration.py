"""L3 数学校准门禁与两种 DSR 口径的回归用例（TD-B-03）。

四行对拍表与 N=1 零基准 0.947587 原先只写在一次性影子脚本里，这里改为
调用正式模块 ``l3_calibration_gate``，确保门禁随代码而不是随手抄数字。
"""

import math

import numpy as np
from scipy.stats import kurtosis, skew

from src.backtest.performance.benchmark_eval import (
    L3_ANNUAL_BARS,
    L3_CALIBRATION_V,
    L3_HOLDING_BARS,
    L3_N1_ZERO_BASELINE,
    deflated_sharpe_ratio,
    l3_calibration_gate,
    l3_deflated_sharpe_ratio,
)


def test_four_row_and_n1_gate_all_pass():
    rows = l3_calibration_gate()
    assert len(rows) == 5
    failed = [row for row in rows if not row['pass']]
    assert not failed, f'校准行未通过：{failed}'


def test_n1_zero_baseline_is_documented_value():
    n1 = l3_calibration_gate()[-1]
    assert n1['expected'] == L3_N1_ZERO_BASELINE
    assert abs(float(n1['got']) - 0.947587) <= 0.005


def test_generic_and_l3_dsr_use_different_zero_baselines():
    """同一样本下通用 DSR 与 L3 V1 结果不同，证明两套口径不可互换。"""
    # 零均值对称样本：两种口径的 z 都落回 (0,1) 内部，差异可观测。
    returns = [0.01 * ((i % 7) - 3) for i in range(119)]
    x = np.asarray(returns, dtype=float)
    sharpe = float(np.mean(x) / np.std(x, ddof=1))
    g3 = float(skew(x, bias=False))
    g4 = float(kurtosis(x, fisher=False, bias=False))
    generic = deflated_sharpe_ratio(returns, n_trials=4)
    v1 = l3_deflated_sharpe_ratio(
        sharpe, g3, g4, x.size, 4, L3_CALIBRATION_V)
    assert math.isfinite(generic) and math.isfinite(v1)
    assert abs(generic - v1) > 1e-6, '两种 DSR 口径不应给出相同结果'
    # 口径差异必须写在正式函数文档里，避免后续再混用。
    assert 'sqrt(V)' in (deflated_sharpe_ratio.__doc__ or '')
