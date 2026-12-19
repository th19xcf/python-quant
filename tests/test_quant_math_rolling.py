"""滚动分位公共函数边界测试：全 NaN、样本不足、并列值、窗口大于序列。"""

from __future__ import annotations

import numpy as np
import pytest

from src.quant.math.rolling import rolling_percentile


def test_rolling_percentile_boundaries() -> None:
    # 全 NaN：没有任何有效样本，全部输出 NaN
    result = rolling_percentile(np.full(4, np.nan), window=3, min_samples=2)
    assert np.isnan(result).all()

    # 样本不足：前两点有效样本少于 min_samples，给 NaN，其余按实际窗口算
    result = rolling_percentile(np.array([1.0, 2.0, 3.0, 4.0]), window=4, min_samples=3)
    assert np.isnan(result[:2]).all()
    assert result[2] == pytest.approx(83.3333333333)  # [1,2,3]：less=2, equal=1
    assert result[3] == pytest.approx(87.5)  # [1,2,3,4]：less=3, equal=1

    # 并列值取中位秩：equal 计半分
    result = rolling_percentile(np.array([1.0, 2.0, 2.0, 2.0]), window=4, min_samples=2)
    assert np.isnan(result[0])
    assert result[1] == pytest.approx(75.0)  # [1,2]：less=1, equal=1
    assert result[2] == pytest.approx(66.6666666667)  # [1,2,2]：less=1, equal=2
    assert result[3] == pytest.approx(62.5)  # [1,2,2,2]：less=1, equal=3

    # 窗口大于序列：只用已有样本，起点处也按实际样本数计算（单点即 50）
    result = rolling_percentile(np.array([3.0, 1.0, 2.0]), window=10, min_samples=1)
    assert result[0] == pytest.approx(50.0)
    assert result[1] == pytest.approx(25.0)  # [3,1]：less=0, equal=1
    assert result[2] == pytest.approx(50.0)  # [3,1,2]：less=1, equal=1
