#!/usr/bin/env python3

"""评估侧基准与显著性工具。

本模块**不构造任何基准序列**，只消费调用方传入的策略与基准收益：

1. **基准来源**——判决基准的唯一实现在 ``tools/benchmark_equal_weight.py``
   （同期同池等权全市场、21 日再平衡、t+1→t+22 开盘、后复权总收益、252 轴），
   见 ``docs/决策登记_基准口径与优化器开关_2026-12-24.md`` §1.2；``000985``
   等价格指数只作披露列，不得冒充基准；
2. **IR**——月度超额序列的年化超额 / 超额波动（样本标准差 ``ddof=1``，
   与 ``performance_analyzer.sample_std`` 同口径）；
3. **α 与 Newey-West t 值**——对基准做月度回归，协方差矩阵用 HAC
   （默认滞后 3 期，可传 3~6），避免朴素 OLS 低估 t 值。
"""

from __future__ import annotations

import math
from typing import Iterable

import numpy as np
import polars as pl

from src.backtest.performance.performance_analyzer import sample_std

#: 等权基准最少样本：少于 12 个月不报 IR / α，避免小样本结论。
MIN_MONTHS = 12


def information_ratio(excess_returns: Iterable[float], *,
                      periods_per_year: int = 12) -> float:
    """IR = 年化超额 / 超额波动（月度序列默认 12 期/年）。"""
    x = np.asarray(list(excess_returns), dtype=float)
    x = x[np.isfinite(x)]
    if x.size < 2:
        return float('nan')
    std = sample_std(x)
    if std == 0:
        return float('nan')
    return float(np.mean(x) * periods_per_year / (std * math.sqrt(periods_per_year)))


def alpha_beta_hac(strategy_returns: Iterable[float],
                   benchmark_returns: Iterable[float], *,
                   periods_per_year: int = 12, maxlags: int = 3) -> dict:
    """对基准做月度回归，返回年化 α、Newey-West t 值、β 与 IR。

    策略与基准按位置对齐（调用方先做月度表 join），同一期内两个序列
    必须成对。样本少于 ``MIN_MONTHS`` 或滞后超过样本量时返回空字典。

    口径提示：``alpha`` 是对基准回归的截距项，**不扣无风险利率**，因此
    不是 CAPM 意义上的 α；``alpha_ann`` 为 ``alpha × periods_per_year``
    的线性年化（月度序列即 ``×12``），不做复利换算。
    """
    y = np.asarray(list(strategy_returns), dtype=float)
    x = np.asarray(list(benchmark_returns), dtype=float)
    if y.shape != x.shape or y.size < MIN_MONTHS or y.size <= maxlags + 1:
        return {}

    mask = np.isfinite(y) & np.isfinite(x)
    y, x = y[mask], x[mask]
    if y.size < MIN_MONTHS:
        return {}
    # 退化判定集中在此一处：基准有效样本不足、含非有限值、或极差为零
    # （浮点常数序列亦命中，否则 add_constant 判定已有常数项而不追加，
    # 取 params[1] 会 IndexError）。用极差判零比方差更稳，避免浮点相消。
    if not np.all(np.isfinite(x)) or float(np.ptp(x)) <= 0.0:
        return {}

    import statsmodels.api as sm

    model = sm.OLS(y, sm.add_constant(x)).fit(
        cov_type='HAC', cov_kwds={'maxlags': int(maxlags)})
    alpha = float(model.params[0])
    beta = float(model.params[1])
    excess = y - x
    return {
        'alpha_ann': alpha * periods_per_year,
        'alpha_t': float(model.tvalues[0]),
        'beta': beta,
        'beta_t': float(model.tvalues[1]),
        'ir': information_ratio(excess, periods_per_year=periods_per_year),
        'excess_ann': float(np.mean(excess) * periods_per_year),
        'n_months': int(y.size),
        'maxlags': int(maxlags),
    }


#: 三段固定样本外切分（起止日，含端点）。
THREE_WAY_OOS_SPLITS: tuple[tuple[str, str], ...] = (
    ('2010-01-01', '2015-12-31'),
    ('2016-01-01', '2020-12-31'),
    ('2021-01-01', '2026-12-31'),
)

EULER_GAMMA = 0.5772156649015329


def deflated_sharpe_ratio(returns: Iterable[float], *, n_trials: int = 1,
                          periods_per_year: int = 12) -> float:
    """超额收益序列的 Deflated Sharpe Ratio（Bailey & López de Prado, 2014）。

    ``n_trials`` 为同一研究内的独立尝试次数；``n_trials=1`` 时退化为
    单次试验的 PSR（阈值取 0）。返回值是「真实夏普 > 0」的概率。

    口径提示：本函数用单序列近似 ``sr0 = sqrt(denom/(n-1)) * (...)``，
    与 L3 验收链 V1 口径 ``sr0 = sqrt(V) * (...)``（``V=h/T_eff``，见
    :func:`l3_deflated_sharpe_ratio`）**不是同一算法**，两者结果不可互换；
    ``periods_per_year`` 目前不参与计算，仅为兼容既有调用方保留。
    """
    from scipy.stats import kurtosis, norm, skew

    x = np.asarray(list(returns), dtype=float)
    x = x[np.isfinite(x)]
    n = x.size
    if n < 3 or n_trials < 1:
        return float('nan')
    std = sample_std(x)
    if std == 0:
        return float('nan')
    sr = float(np.mean(x) / std)
    g3 = float(skew(x, bias=False))
    g4 = float(kurtosis(x, fisher=False, bias=False))
    if not all(np.isfinite(v) for v in (g3, g4)):
        return float('nan')
    denom = 1.0 - g3 * sr + (g4 - 1.0) / 4.0 * sr * sr
    if denom <= 0:
        return float('nan')
    if n_trials <= 1:
        sr0 = 0.0
    else:
        sr0 = math.sqrt(denom / (n - 1)) * (
            (1.0 - EULER_GAMMA) * norm.ppf(1.0 - 1.0 / n_trials)
            + EULER_GAMMA * norm.ppf(1.0 - 1.0 / (n_trials * math.e)))
    z = (sr - sr0) * math.sqrt(n - 1) / math.sqrt(denom)
    return float(norm.cdf(z))


#: L3 验收链 V1 口径的持有期与年化交易日数（``sr = 年化 / sqrt(252/h)``）。
L3_HOLDING_BARS = 21
L3_ANNUAL_BARS = 252
#: 四行对拍固定使用的有效方差 ``V = h / T_eff``。
L3_CALIBRATION_V = 0.00509
#: N=1 零基准样例的文档值（标准附录 B）。
L3_N1_ZERO_BASELINE = 0.947587


def l3_deflated_sharpe_ratio(sharpe: float, skew: float, kurtosis: float,
                             n_windows: int, n_trials: int,
                             effective_variance: float) -> float:
    """L3 验收链 V1 口径的 DSR。

    与通用 :func:`deflated_sharpe_ratio` 的区别只在零基准：这里用
    ``sr0 = sqrt(V) * (...)``，``V`` 为 ``effective_variance``（即 ``h/T_eff``）；
    通用实现用 ``sqrt(denom/(n-1))`` 的单序列近似。``n_trials=1`` 时两者
    都退化为 ``sr0=0``。返回值是「真实夏普 > 0」的概率，输入非法返回 NaN。
    """
    from scipy.stats import norm

    denom = 1.0 - skew * sharpe + (kurtosis - 1.0) / 4.0 * sharpe * sharpe
    if denom <= 0 or n_windows < 3:
        return float('nan')
    if n_trials <= 1:
        sr0 = 0.0
    else:
        sr0 = math.sqrt(effective_variance) * (
            (1.0 - EULER_GAMMA) * norm.ppf(1.0 - 1.0 / n_trials)
            + EULER_GAMMA * norm.ppf(1.0 - 1.0 / (n_trials * math.e)))
    z = (sharpe - sr0) * math.sqrt(n_windows - 1) / math.sqrt(denom)
    return float(norm.cdf(z))


def l3_calibration_gate(tolerance: float = 0.005) -> list[dict[str, object]]:
    """L3 数学校准门禁：四行对拍 + N=1 零基准，返回逐行结果。

    四行表与 0.947587 零基准来自 L3 单信号检验标准的影子试运行方案，
    原来只写在一次性脚本里；此处产品化，供测试与工具复用。
    """
    rows = [(210, 4, 0.66, 0.950), (210, 4, 0.51, 0.850),
            (210, 10, 0.79, 0.950), (210, 20, 0.87, 0.950)]
    results: list[dict[str, object]] = []
    for n_windows, n_trials, annual, expected in rows:
        sharpe = annual / math.sqrt(L3_ANNUAL_BARS / L3_HOLDING_BARS)
        got = l3_deflated_sharpe_ratio(
            sharpe, 0.0, 3.0, n_windows, n_trials, L3_CALIBRATION_V)
        results.append({
            'case': f'K={n_windows},N={n_trials},ann={annual}',
            'expected': expected, 'got': round(got, 6),
            'diff': round(abs(got - expected), 6),
            'pass': abs(got - expected) <= tolerance,
        })
    sharpe_n1 = 0.60 / math.sqrt(L3_ANNUAL_BARS / L3_HOLDING_BARS)
    got_n1 = l3_deflated_sharpe_ratio(
        sharpe_n1, 0.0, 3.0, 90, 1, 0.0)
    results.append({
        'case': 'N=1,K=90,ann=0.60', 'expected': L3_N1_ZERO_BASELINE,
        'got': round(got_n1, 6),
        'diff': round(abs(got_n1 - L3_N1_ZERO_BASELINE), 6),
        'pass': abs(got_n1 - L3_N1_ZERO_BASELINE) <= tolerance,
    })
    return results


def excess_deflated_sharpe(strategy_returns: Iterable[float],
                           benchmark_returns: Iterable[float], *,
                           n_trials: int = 1,
                           periods_per_year: int = 12) -> float:
    """超额序列（策略 − 基准）的 DSR；两序列按位置对齐。"""
    y = np.asarray(list(strategy_returns), dtype=float)
    b = np.asarray(list(benchmark_returns), dtype=float)
    if y.shape != b.shape or y.size == 0:
        return float('nan')
    mask = np.isfinite(y) & np.isfinite(b)
    return deflated_sharpe_ratio(y[mask] - b[mask], n_trials=n_trials,
                                 periods_per_year=periods_per_year)


def pbo_cscv(returns_matrix: Iterable[Iterable[float]], *,
             n_blocks: int = 16,
             performance: str = 'sharpe') -> float:
    """PBO（回测过拟合概率），用 CSCV 组合对称交叉验证估计。

    口径（Bailey & López de Prado 2014）：把 M 条候选策略的同期收益排成
    ``M × T`` 矩阵，切成 S 个等长连续块（S 必须为偶数，默认 16）；遍历
    ``C(S, S/2)`` 种把块分成两半的方式，每一半轮换作 IS / OOS。每个分割
    在 IS 上按 ``performance`` 选第一名，看它在 OOS 的排名分位。PBO =
    OOS 排名落在后 50%（即选中策略在样本外跑输中位数）的分割占比。

    - 纯随机候选：PBO 应接近 0.5（选出来的第一名在样本外没有优势）。
    - 注入真实优势：PBO 应明显低于 0.5。

    参数
    ----
    returns_matrix : M×T，每行一条候选策略的收益序列（须等长、同期对齐）。
    n_blocks : 偶数块数，默认 16；块数越多分割越多（C(S,S/2)），更稳但更慢。
    performance : ``'sharpe'``（默认，按均值/标准差）或 ``'mean'``。

    返回
    ----
    float: PBO ∈ [0, 1]；候选不足 2 条或块数不足时返回 ``nan``。
    """
    import itertools

    mat = np.asarray([list(r) for r in returns_matrix], dtype=float)
    if mat.ndim != 2:
        return float('nan')
    m, t = mat.shape
    if m < 2 or t < 2 or n_blocks < 2 or n_blocks % 2 != 0 or t < n_blocks:
        return float('nan')
    mat = mat[:, :n_blocks * (t // n_blocks)]  # 丢弃尾部不足一块的观测
    if mat.shape[1] < n_blocks:
        return float('nan')
    blocks = np.array_split(mat, n_blocks, axis=1)

    def _perf(block: np.ndarray) -> np.ndarray:
        if performance == 'mean':
            return np.nanmean(block, axis=1)
        sd = np.nanstd(block, axis=1, ddof=1)
        mean = np.nanmean(block, axis=1)
        return np.divide(mean, sd, out=np.zeros_like(mean), where=sd > 0)

    half = n_blocks // 2
    underperform = 0
    total = 0
    for is_combo in itertools.combinations(range(n_blocks), half):
        is_idx = list(is_combo)
        oos_idx = [i for i in range(n_blocks) if i not in is_idx]
        is_perf = _perf(np.concatenate([blocks[i] for i in is_idx], axis=1))
        oos_perf = _perf(np.concatenate([blocks[i] for i in oos_idx], axis=1))
        if not (np.all(np.isfinite(is_perf)) and np.all(np.isfinite(oos_perf))):
            continue
        # 两条对称分割（IS/OOS 互换）各计一次，排名口径为 0=最差、m-1=最好
        for a_perf, b_perf in ((is_perf, oos_perf), (oos_perf, is_perf)):
            best = int(np.argmax(a_perf))
            rank = int(np.sum(b_perf < b_perf[best]))  # 0..m-1
            if rank < m / 2:  # 落在后 50% → 过拟合命中
                underperform += 1
            total += 1
    return float('nan') if total == 0 else underperform / total


def pbo_cscv_selfcheck(seed: int = 20261214, *, n_blocks: int = 16,
                       n_paths: int = 100, tolerance: float = 0.15) -> list[dict]:
    """PBO 自检：纯随机集合应 ≈0.5，注入真实优势应明显 <0.5。

    注意 CSCV 的单集合 PBO 有 Monte Carlo 波动（同一分布不同种子可差
    0.1~0.2），所以自检固定种子 + S=16，并以「随机 ≈0.5、注入 <0.35」
    为判据；这不代表任意单次 PBO=0.3 都算过拟合，判据只对集合生效。

    返回逐项结果字典（含 expected / got / pass），供回归测试与人工复核共用。
    """
    rng = np.random.default_rng(seed)
    noise = rng.normal(0, 0.01, size=(n_paths, n_blocks * 12))
    pbo_noise = pbo_cscv(noise, n_blocks=n_blocks)
    # 注入：第一条策略每期 +0.4% 稳定优势，其余为噪声
    with_signal = noise.copy()
    with_signal[0] += 0.004
    pbo_signal = pbo_cscv(with_signal, n_blocks=n_blocks)

    return [
        {'case': f'random_paths={n_paths},S={n_blocks}',
         'expected': '≈0.5', 'got': round(pbo_noise, 4),
         'pass': abs(pbo_noise - 0.5) <= tolerance},
        {'case': f'one_dominant_path,S={n_blocks}',
         'expected': '<0.35', 'got': round(pbo_signal, 4),
         'pass': pbo_signal < 0.35},
    ]
