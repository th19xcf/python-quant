"""``benchmark_eval.alpha_beta_hac`` 的 HAC 口径回归测试。

钉住 HAC 口径：α 为不扣无风险利率的回归截距。

说明
----
- 回归为 ``y = α + β·x + ε``，``y`` 为策略收益、``x`` 为基准收益；
  ``alpha_ann = α × periods_per_year``，不做无风险利率扣减；
- 标准误为 Newey-West HAC，滞后阶数由 ``maxlags`` 控制（默认 3），
  点估计不随 ``maxlags`` 变化，只有 t 值变化；
- 退化输入（样本不足、滞后超过样本量、基准含非有限值或极差为零）
  一律返回空字典，与实现中的单点退化判定同口径。
"""

from __future__ import annotations

import math

import numpy as np
import pytest

from src.backtest.performance.benchmark_eval import MIN_MONTHS, alpha_beta_hac

#: 合成样本期数（≥ MIN_MONTHS，且远大于测试用最大滞后 6）。
N_MONTHS = 36
ALPHA = 0.004
BETA = 0.9


def _synthetic_pair(n: int = N_MONTHS, *, seed: int = 20261227) -> tuple[list[float], list[float]]:
    """构造 y = ALPHA + BETA·x + 噪声，噪声对 ``[1, x]`` 精确正交。

    正交化后 OLS 点估计在数值精度内严格等于设定值，噪声仍保留异方差与
    一阶自相关，因此 HAC t 值对 ``maxlags`` 敏感。
    """
    rng = np.random.default_rng(seed)
    x = 0.01 + 0.03 * rng.standard_normal(n)
    raw = rng.standard_normal(n)
    raw = raw + 0.6 * np.roll(raw, 1)                       # 一阶自相关
    raw = raw * np.linspace(0.5, 2.0, n)                    # 异方差
    design = np.column_stack([np.ones(n), x])
    noise = raw - design @ np.linalg.lstsq(design, raw, rcond=None)[0]
    y = ALPHA + BETA * x + noise
    return y.tolist(), x.tolist()


def _ols_point_estimates(y: np.ndarray, x: np.ndarray) -> tuple[float, float]:
    """独立实现的最小二乘点估计，用于对拍 ``alpha_beta_hac`` 的 α / β。"""
    design = np.column_stack([np.ones(y.size), x])
    coef = np.linalg.lstsq(design, y, rcond=None)[0]
    return float(coef[0]), float(coef[1])


def test_known_answer_recovers_intercept_and_slope() -> None:
    """已知答案回归：截距与斜率回到设定值（容差 1e-10）。"""
    y_list, x_list = _synthetic_pair()
    res = alpha_beta_hac(y_list, x_list)

    assert res, '样本充足且基准有波动，不应返回空字典'
    assert res['alpha_ann'] == pytest.approx(ALPHA * 12, abs=1e-10), '年化 α 未回到设定截距 × 12'
    assert res['beta'] == pytest.approx(BETA, abs=1e-10), 'β 未回到设定斜率'
    assert res['n_months'] == N_MONTHS, '样本数应为全部有效对齐月份'


def test_hac_t_values_respond_to_maxlags() -> None:
    """HAC t 值随 maxlags 变化，且两种滞后下都有限。"""
    y_list, x_list = _synthetic_pair()
    lag0 = alpha_beta_hac(y_list, x_list, maxlags=0)
    lag6 = alpha_beta_hac(y_list, x_list, maxlags=6)

    assert lag0 and lag6, '两种滞后都应产出结果'
    for key in ('alpha_t', 'beta_t'):
        assert math.isfinite(lag0[key]) and math.isfinite(lag6[key]), f'{key} 应为有限值'
        assert lag0[key] != lag6[key], f'{key} 不应在 maxlags=0 与 6 下相同'
    # 点估计与滞后无关，只有标准误（t 值）变
    assert lag0['alpha_ann'] == pytest.approx(lag6['alpha_ann'], abs=1e-10), '点估计不应随 maxlags 变化'
    assert lag0['beta'] == pytest.approx(lag6['beta'], abs=1e-10), '点估计不应随 maxlags 变化'


def test_default_maxlags_is_three_and_keyword_is_passed_through() -> None:
    """maxlags 默认 3，传关键字时按传入值生效。"""
    y_list, x_list = _synthetic_pair()
    default = alpha_beta_hac(y_list, x_list)
    explicit = alpha_beta_hac(y_list, x_list, maxlags=6)

    assert default['maxlags'] == 3, '默认滞后阶数应为 3'
    assert explicit['maxlags'] == 6, '关键字传入的 maxlags 应透传'
    assert default['alpha_t'] != explicit['alpha_t'], '滞后阶数变化时 t 值应随之变化'


def test_constant_benchmark_degenerate_behavior() -> None:
    """常数基准一律返回空字典（严格零与浮点常数同口径）。

    - ``x`` 全为 ``0.0``：基准无波动，回归不可识别；
    - ``x`` 全为 ``0.01``：``np.std(ddof=1)`` 会留下 1e-18 级浮点残差，
      旧实现靠方差闸门放行后由 ``statsmodels.add_constant`` 因 ``ptp == 0``
      不追加常数项，取 ``params[1]`` 时抛 ``IndexError``；现改为回归前用
      极差判零，两条路径统一返回空字典。
    """
    y_list, _ = _synthetic_pair()

    assert alpha_beta_hac(y_list, [0.0] * N_MONTHS) == {}, '严格零方差基准应返回空字典'
    assert alpha_beta_hac(y_list, [0.01] * N_MONTHS) == {}, '浮点常数基准应返回空字典'


def test_nan_benchmark_returns_empty_dict() -> None:
    """基准含 NaN 且有效样本不足 MIN_MONTHS 时返回空字典。"""
    y_list, x_list = _synthetic_pair()
    x_nan = list(x_list)
    for i in range(N_MONTHS - MIN_MONTHS + 1):
        x_nan[i] = math.nan

    assert alpha_beta_hac(y_list, x_nan) == {}, 'NaN 过滤后样本不足应返回空字典'


def test_short_sample_returns_empty_dict() -> None:
    """有效样本少于 MIN_MONTHS 时返回空字典。"""
    y_list, x_list = _synthetic_pair(n=MIN_MONTHS - 1)
    assert alpha_beta_hac(y_list, x_list) == {}, '样本不足 MIN_MONTHS 应返回空字典'


def test_maxlags_not_smaller_than_sample_returns_empty_dict() -> None:
    """滞后阶数不小于样本量时返回空字典（自由度不足）。"""
    y_list, x_list = _synthetic_pair(n=MIN_MONTHS)
    assert alpha_beta_hac(y_list, x_list, maxlags=MIN_MONTHS) == {}, '滞后超过样本量应返回空字典'


def test_alpha_ann_is_alpha_times_periods_per_year() -> None:
    """alpha_ann = α × periods_per_year（与独立最小二乘 α 对拍）。"""
    y_list, x_list = _synthetic_pair()
    y = np.asarray(y_list)
    x = np.asarray(x_list)
    alpha_indep, _ = _ols_point_estimates(y, x)

    res = alpha_beta_hac(y_list, x_list)
    assert res['alpha_ann'] == pytest.approx(alpha_indep * 12, abs=1e-10), 'alpha_ann 应为 α × 12'
    # 年化只随 periods_per_year 线性缩放，252 期年化应恰为 12 期年化的 21 倍
    res_252 = alpha_beta_hac(y_list, x_list, periods_per_year=252)
    assert res_252['alpha_ann'] == pytest.approx(res['alpha_ann'] * 21, abs=1e-10), '年化因子应为线性缩放'
