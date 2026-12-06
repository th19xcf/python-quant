#!/usr/bin/env python3
"""L3 统计引擎的可复用实现：两阶段经验 p、V3 方差 bootstrap、横截面零分布。

口径来源：docs/回测验收阶梯_L3_单信号检验标准.md §2.2、§2.2.1、附录 A.1/A.2。
本模块只做统计计算，不取数、不写产物；DSR 统一复用
``src/backtest/performance/benchmark_eval.l3_deflated_sharpe_ratio``（V1 口径），
不在本文件重写第二套 DSR。

固定随机源：``numpy.random.Philox``，种子由调用方传入并写入 evidence 的
``rng_seed`` / ``rng_bit_generator``，同一输入与种子必须逐位可复现。
"""
from __future__ import annotations

import time

import numpy as np

PHILOX_VERSION = "philox-mt-64-v1"
#: 两阶段经验 p 的固定档位：先 500，再扩到 5000 组。
N_FIRST = 500
N_FINAL = 5000
#: 第一阶段 p 落在此区间才扩样；明显不显著不浪费算力。
EXPAND_MAX_P = 0.10


def philox(seed: int) -> np.random.Generator:
    """固定位宽与算法版本的随机源，避免默认 BitGenerator 漂移。"""
    return np.random.Generator(np.random.Philox(key=int(seed)))


def _pvalue(actual, nulls):
    x = np.asarray(nulls, dtype=float)
    x = x[np.isfinite(x)]
    unique = np.unique(x)
    if unique.size == 0:
        return None, 0, 0
    hits = int(np.count_nonzero(unique >= actual))
    return (1 + hits) / (1 + unique.size), int(unique.size), int(x.size - unique.size)


def two_stage_empirical_p(actual, sampler, *, seed, n_first=N_FIRST,
                          n_final=N_FINAL):
    """两阶段经验 p 值。

    ``sampler(rng, n) -> ndarray`` 生成 n 组零分布统计量。先在 ``n_first``
    组上算 p；若 p 不超过 ``EXPAND_MAX_P`` 则扩到 ``n_final`` 组重算。
    分母一律为「实际不同伪样本数 + 1」，重复样本只计一次。
    """
    if n_first <= 0 or n_final < n_first:
        raise ValueError("档位必须满足 0 < n_first <= n_final")
    rng = philox(seed)
    first = sampler(rng, n_first)
    p1, unique1, dup1 = _pvalue(actual, first)
    if p1 is None:
        return {"p_empirical": None, "stage": "uncomputable",
                "B": 0, "B_final": 0, "n_duplicate_null_samples": dup1,
                "p_first": None, "expanded": False, "rng_seed": seed,
                "rng_bit_generator": PHILOX_VERSION}
    expanded = p1 <= EXPAND_MAX_P
    if expanded:
        total = sampler(rng, n_final)
        p, unique, dup = _pvalue(actual, total)
        b_final = n_final
    else:
        p, unique, dup = p1, unique1, dup1
        b_final = n_first
    return {"p_empirical": float(p), "p_first": float(p1),
            "stage": "expanded" if expanded else "first",
            "B": int(n_first), "B_final": int(b_final),
            "n_duplicate_null_samples": int(dup),
            "unique_null_samples": int(unique), "expanded": expanded,
            "rng_seed": seed, "rng_bit_generator": PHILOX_VERSION}


def _sharpe(x):
    x = np.asarray(x, dtype=float)
    sd = float(x.std(ddof=1)) if x.size > 2 else 0.0
    return float(x.mean() / sd) if sd > 0 else float("nan")


def v3_variance_bootstrap(window_returns, *, n_boot=N_FINAL, seed):
    """A.1 ``L3-VRULE-BOOT-v1``：窗口收益有放回重采样的方差 bootstrap。

    返回夏普抽样分布的分位与方差，供跨试验方差 ``V`` 对照使用。
    """
    x = np.asarray(window_returns, dtype=float)
    x = x[np.isfinite(x)]
    if x.size < 3:
        return {"v_boot": None, "p05": None, "p95": None,
                "n_boot": 0, "status": "unestimable",
                "reason": "有效窗口少于 3"}
    rng = philox(seed)
    idx = rng.integers(0, x.size, size=(int(n_boot), x.size))
    samples = x[idx]
    mean = samples.mean(axis=1)
    sd = samples.std(axis=1, ddof=1)
    with np.errstate(divide="ignore", invalid="ignore"):
        sr = np.where(sd > 0, mean / sd, np.nan)
    sr = sr[np.isfinite(sr)]
    if sr.size < 3:
        return {"v_boot": None, "p05": None, "p95": None,
                "n_boot": int(n_boot), "status": "unestimable",
                "reason": "有效重采样少于 3"}
    return {"v_boot": float(np.var(sr, ddof=1)),
            "p05": float(np.percentile(sr, 5)),
            "p95": float(np.percentile(sr, 95)),
            "n_boot": int(n_boot), "status": "ok",
            "rng_seed": seed, "rng_bit_generator": PHILOX_VERSION,
            "resample_version": "L3-VRULE-BOOT-v1"}


def _rank_ic_rows(signal, forward):
    """逐行 RankIC；行内有效样本少于 3 返回 NaN。"""
    from scipy.stats import rankdata

    n_rows = signal.shape[0]
    out = np.full(n_rows, np.nan)
    for i in range(n_rows):
        s = signal[i]
        f = forward[i]
        mask = np.isfinite(s) & np.isfinite(f)
        if mask.sum() < 3:
            continue
        a = rankdata(s[mask])
        b = rankdata(f[mask])
        sa, sb = a.std(), b.std()
        if sa == 0 or sb == 0:
            continue
        out[i] = float(np.corrcoef(a, b)[0, 1])
    return out


def cross_section_null_rank_ic(signal, forward_returns, *, n_perm=500, seed):
    """A.2 第 1 款：同日独立置换信号的横截面零分布。

    ``signal`` / ``forward_returns`` 形状为 ``(调仓日, 股票)``，同日独立置换，
    每行保留边缘分布，只破坏信号与收益的对应关系。返回经验 p 与零分布分位。
    向量化实现：一次生成 ``(n_perm, n_dates)`` 的行内置换索引。
    """
    s = np.asarray(signal, dtype=float)
    f = np.asarray(forward_returns, dtype=float)
    if s.shape != f.shape or s.ndim != 2:
        raise ValueError("signal 与 forward_returns 必须是同形状二维数组")
    actual_rows = _rank_ic_rows(s, f)
    actual = float(np.nanmean(actual_rows)) if np.isfinite(actual_rows).any() else None
    if actual is None:
        return {"p_empirical": None, "status": "unestimable",
                "reason": "实际 RankIC 不可计算", "B": 0}
    rng = philox(seed)
    n_dates, n_stocks = s.shape
    null_means = np.empty(int(n_perm), dtype=float)
    if np.isfinite(s).all() and np.isfinite(f).all():
        # 快速路径：行内秩只算一次，置换秩等价于置换原值后再取秩。
        from scipy.stats import rankdata

        s_rank = rankdata(s, axis=1)
        f_rank = rankdata(f, axis=1)
        base = np.tile(np.arange(n_stocks), (n_dates, 1))
        a_f = f_rank - f_rank.mean(axis=1, keepdims=True)
        den_f = np.sqrt((a_f * a_f).sum(axis=1))
        for k in range(int(n_perm)):
            perm = rng.permuted(base, axis=1)
            shuffled = np.take_along_axis(s_rank, perm, axis=1)
            a_s = shuffled - shuffled.mean(axis=1, keepdims=True)
            den_s = np.sqrt((a_s * a_s).sum(axis=1))
            with np.errstate(divide="ignore", invalid="ignore"):
                rho = (a_s * a_f).sum(axis=1) / (den_s * den_f)
            rho[den_s == 0] = np.nan
            null_means[k] = float(np.nanmean(rho)) if np.isfinite(rho).any() else np.nan
    else:
        for k in range(int(n_perm)):
            perm = rng.permuted(np.tile(np.arange(n_stocks), (n_dates, 1)), axis=1)
            shuffled = np.take_along_axis(s, perm, axis=1)
            rows = _rank_ic_rows(shuffled, f)
            null_means[k] = (
                float(np.nanmean(rows)) if np.isfinite(rows).any() else np.nan)
    valid = null_means[np.isfinite(null_means)]
    if valid.size == 0:
        return {"p_empirical": None, "status": "unestimable",
                "reason": "零分布为空", "B": 0}
    unique = np.unique(valid)
    p = (1 + int(np.count_nonzero(unique >= actual))) / (1 + unique.size)
    return {"p_empirical": float(p), "actual": actual,
            "null_mean": float(valid.mean()),
            "null_p95": float(np.percentile(valid, 95)),
            "B": int(valid.size),
            "n_duplicate_null_samples": int(valid.size - unique.size),
            "status": "ok", "rng_seed": seed,
            "rng_bit_generator": PHILOX_VERSION,
            "null_distribution": "cross_section_independent_permutation"}


def perf_report(*, n_perm=N_FINAL, n_dates=20, n_stocks=300, seed=20261206):
    """统计模块性能基准：两阶段 p、V3 bootstrap、横截面零分布各跑一次。"""
    rng = philox(seed)
    windows = rng.normal(0.004, 0.03, 210)
    signal = rng.normal(size=(n_dates, n_stocks))
    forward = 0.02 * signal + rng.normal(size=(n_dates, n_stocks))
    t0 = time.perf_counter()
    two_stage_empirical_p(
        float(np.mean(windows)),
        lambda r, n: r.normal(0.0, 0.01, n), seed=seed)
    t_p = time.perf_counter() - t0
    t0 = time.perf_counter()
    v3_variance_bootstrap(windows, n_boot=n_perm, seed=seed)
    t_v3 = time.perf_counter() - t0
    t0 = time.perf_counter()
    cross_section_null_rank_ic(signal, forward, n_perm=n_perm, seed=seed)
    t_cs = time.perf_counter() - t0
    return {"n_perm": int(n_perm), "n_dates": int(n_dates),
            "n_stocks": int(n_stocks),
            "seconds_two_stage_p": round(t_p, 4),
            "seconds_v3_bootstrap": round(t_v3, 4),
            "seconds_cross_section_null": round(t_cs, 4),
            "seconds_total": round(t_p + t_v3 + t_cs, 4)}
