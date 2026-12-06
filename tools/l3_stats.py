#!/usr/bin/env python3
# [LEGACY] P2-1 登记：内部统计模块，无命令行入口，不单独对外提供入口。
"""L3 统计引擎（S5）：两阶段经验 p、V3 bootstrap、横截面零分布与 S3/S4 汇总。

口径来源：docs/回测验收阶梯_L3_单信号检验标准.md §2.1、§2.2、§2.2.1、
附录 A.1/A.2。本模块只做统计计算：输入是 S3 窗口结果与 S4 窗口净收益，
不取数、不写产物；DSR 统一复用
``src/backtest/performance/benchmark_eval.l3_deflated_sharpe_ratio``（V1 口径），
四行表与 0.947587 门禁复用 ``l3_calibration_gate``，不在本文件重写第二套。

固定随机源：``numpy.random.Philox``，种子按 §2.2.1 由
``spec_hash|data_end|L3-RESAMPLE-v1`` 的 sha256 前 16 位派生，并写入 evidence
的 ``rng_seed`` / ``rng_bit_generator``，同一输入与种子必须逐位可复现。
"""
from __future__ import annotations

import hashlib
import time
from typing import Any, Callable, Mapping, Sequence

import numpy as np

PHILOX_VERSION = "philox-mt-64-v1"
#: §2.2.1 固定随机算法与版本，evidence 原样写入。
RNG_ALGORITHM = "philox-4x32-10"
RNG_VERSION = "v1"
RESAMPLE_VERSION = "L3-RESAMPLE-v1"
#: V3 方差 bootstrap 独立随机流的前缀（§2.2.1 第 5 款）。
BOOT_SALT = "L3-VRULE-BOOT-v1"
BOOT_VERSION = "L3-VRULE-BOOT-v1"
#: A.1 V3 固定重抽样次数。
N_BOOT = 1000
#: 两阶段经验 p 的固定档位：先 500，再按 §2.2 扩到 5000 组。
N_FIRST = 500
N_FINAL = 5000
#: §2.2：仅当第一阶段 p 落在 [0.03, 0.07] 临界区间才扩样。
EXPAND_MIN_P = 0.03
EXPAND_MAX_P = 0.07
#: 进入已接受信号清单前的人工复核触发阈值；B 小于该值仍按实际 M 出证据，
#: 只置 ``sample_limited=True`` 并触发人工复核，不再阻断 p 与判决。
MIN_NULL_SAMPLES = 500
#: 年化交易日数，用于把窗口 Sharpe 换算成年化净 Sharpe。
TRADING_DAYS = 252
SUMMARY_FIELDS = (
    "n_windows", "mean", "std", "sharpe", "annualized_net_sharpe",
    "skew", "kurtosis", "win_rate",
)
SAMPLE_FIELDS = (
    "K", "K_full", "K_void", "K_void_ratio", "K_seg", "K_void_seg",
    "T_eff", "tail_days", "h", "shift_count",
)
STATISTICS_EVIDENCE_KEYS = (
    "DSR", "stat", "p_empirical", "p_stage", "B", "B_final",
    "rng_algorithm", "rng_version", "rng_seed", "resample_version",
    "n_unique_null_samples", "n_duplicate_null_samples", "p_expand_blocked",
    *SAMPLE_FIELDS,
)


class StatisticsError(ValueError):
    """统计输入非法或 S3/S4 产物对不上。"""


class StatisticsUnavailable(StatisticsError):
    """统计不可估计或数据不足；调用方不得用默认值补齐。"""

    def __init__(self, message: str, reasons: Sequence[str] = ()) -> None:
        super().__init__(message)
        self.reasons = list(reasons)


def philox(seed: int) -> np.random.Generator:
    """固定位宽与算法版本的随机源，避免默认 BitGenerator 漂移。"""
    return np.random.Generator(np.random.Philox(key=int(seed)))


def _pvalue(actual, nulls, keys=None):
    """经验 p 与去重计数。

    ``keys`` 为 None 时按统计量数值去重（横截面/随机零分布）；给出与
    ``nulls`` 对齐的平移量等身份键时按身份去重（A.2 第 2 款：择时按平移量
    去重、``n_duplicate_null_samples`` 固定为 0），同一身份只保留首次出现。
    """
    x = np.asarray(nulls, dtype=float)
    mask = np.isfinite(x)
    x = x[mask]
    if keys is not None:
        key_array = np.asarray(keys)[:mask.size][mask]
        if x.size == 0 or key_array.size != x.size:
            return None, 0, 0
        _, first = np.unique(key_array, return_index=True)
        unique_values = x[first]
        unique_count = int(unique_values.size)
        duplicates = int(x.size - unique_count)
    else:
        unique_values = np.unique(x)
        if unique_values.size == 0:
            return None, 0, 0
        unique_count = int(unique_values.size)
        duplicates = int(x.size - unique_count)
    hits = int(np.count_nonzero(unique_values >= actual))
    return (1 + hits) / (1 + unique_count), unique_count, duplicates


def two_stage_empirical_p(actual, sampler, *, seed, n_first=N_FIRST,
                          n_final=N_FINAL, expand_min_p=EXPAND_MIN_P,
                          expand_max_p=EXPAND_MAX_P, dedupe_keys=None):
    """两阶段经验 p 值。

    ``sampler(rng, n) -> ndarray`` 生成 n 组零分布统计量。先在 ``n_first``
    组上算 p；按 §2.2，仅当 p 落在 ``[expand_min_p, expand_max_p]``（默认
    0.03~0.07，含端点）的临界区间才扩到 ``n_final`` 组重算。分母一律为
    「实际不同伪样本数 + 1」，重复样本只计一次。

    可用伪样本少于请求档位时按实际数量判决，并置 ``p_expand_blocked``，
    不得重复抽样凑数、也不得用预设档位虚报 ``B_final``。``dedupe_keys``
    给出与伪样本同序的身份键（如择时平移量），按身份去重；不给时按数值去重。
    """
    if n_first <= 0 or n_final < n_first:
        raise ValueError("档位必须满足 0 < n_first <= n_final")

    def _keys(size):
        if dedupe_keys is None:
            return None
        source = dedupe_keys(size) if callable(dedupe_keys) else dedupe_keys
        return list(source)[:int(size)]

    rng = philox(seed)
    first = np.asarray(sampler(rng, n_first), dtype=float)
    p1, unique1, dup1 = _pvalue(actual, first, _keys(first.size))
    if p1 is None:
        return {"p_empirical": None, "stage": "uncomputable",
                "B": int(first.size), "B_final": int(first.size),
                "n_duplicate_null_samples": dup1,
                "p_first": None, "expanded": False,
                "p_expand_blocked": False, "rng_seed": seed,
                "rng_bit_generator": PHILOX_VERSION}
    expanded = expand_min_p <= p1 <= expand_max_p
    if expanded:
        total = np.asarray(sampler(rng, n_final), dtype=float)
        p, unique, dup = _pvalue(actual, total, _keys(total.size))
        b_final = int(total.size)
        blocked = b_final < n_final
    else:
        p, unique, dup = p1, unique1, dup1
        b_final = int(first.size)
        blocked = False
    return {"p_empirical": float(p), "p_first": float(p1),
            "stage": "expanded" if expanded else "first",
            "B": int(first.size), "B_final": int(b_final),
            "n_duplicate_null_samples": int(dup),
            "unique_null_samples": int(unique), "expanded": expanded,
            "p_expand_blocked": bool(blocked),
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


#: 公开别名：横截面输入模块复用逐行 RankIC，不另写第二套。
rank_ic_rows = _rank_ic_rows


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


def derive_seed(spec_hash, data_end, *, salt=RESAMPLE_VERSION) -> int:
    """§2.2.1：``spec_hash|data_end|固定串`` 的 sha256 前 16 位转 uint64。"""
    text = f'{spec_hash}|{data_end}|{salt}'
    return int(hashlib.sha256(text.encode('utf-8')).hexdigest()[:16], 16)


def ts_null_shifts(t_eff, h, seed, *, n_first=N_FIRST,
                   n_final=N_FINAL) -> dict[str, Any]:
    """A.2 第 2 款：择时线循环平移植的无放回抽样方案。

    平移量范围 ``[h, T_eff-h]``，共 ``M = T_eff-2h+1`` 个；M 不足档位时
    枚举全部 M 个，不重复抽样凑数。返回方案按同一排列取前缀，前 500 个
    在扩样时保持不变。
    """
    if isinstance(h, bool) or not isinstance(h, int) or h < 1:
        raise StatisticsError(f'h 必须是正整数，实际 {h!r}')
    total = int(t_eff) - 2 * int(h) + 1
    if total < 1:
        return {'M': total, 'shifts': [], 'n_first': 0, 'n_final': 0,
                'reason': '可用循环平移量 M<1，按数据不足处理'}
    order = philox(seed).permutation(total)
    take = min(int(n_final), total)
    return {'M': total, 'shifts': [int(h) + int(index) for index in order[:take]],
            'n_first': min(int(n_first), take), 'n_final': take, 'reason': ''}


def ts_shift_sampler(shifts: Sequence[int],
                     evaluator: Callable[[int], float]) -> Callable:
    """把平移量方案包成两阶段 p 的 sampler；同一平移量只复算一次。

    若 ``evaluator`` 提供 ``evaluate_many(shifts)``（批量向量化实现），
    同一批未缓存的平移量一次算完；否则回退到逐次调用，语义与逐次完全一致。
    """
    plan = [int(shift) for shift in shifts]
    cache: dict[int, float] = {}
    batch = getattr(evaluator, 'evaluate_many', None)

    def sampler(_rng, n):
        take = min(int(n), len(plan))
        pending = [shift for shift in plan[:take] if shift not in cache]
        if pending:
            if batch is not None:
                values = np.asarray(batch(pending), dtype=float)
                for shift, value in zip(pending, values, strict=True):
                    cache[shift] = (float(value) if np.isfinite(value)
                                    else float('nan'))
            else:
                for shift in pending:
                    value = float(evaluator(shift))
                    cache[shift] = (value if np.isfinite(value)
                                    else float('nan'))
        return np.asarray([cache[shift] for shift in plan[:take]], dtype=float)

    return sampler


def shift_null_dsr_batch(values, shifts, *, h, k, t_eff, n_trials,
                         batch_size: int = 256):
    """A.2 循环平移植零分布：批量复算平移后窗口 DSR。

    与 ``l3_pipeline._shift_evaluator`` 的单次实现同式：同一 ``np.roll``
    取数、同一 ``prod(1+r)-1`` 逐窗聚合、同一偏度/峰度与 DSR 公式；区别只在
    把逐平移的 Python 循环改成按批矩阵运算。返回与 ``shifts`` 同序的 DSR
    数组，不可估计（非有限、分母非正、窗口少于 3）为 NaN。

    输入逐日序列在上游契约里已保证有限，故批量路径不再逐行剔除非有限值。
    """
    import math

    from scipy.stats import kurtosis, norm, skew

    from src.backtest.performance.benchmark_eval import EULER_GAMMA

    plan = np.asarray([int(shift) for shift in shifts], dtype=np.int64)
    out = np.full(plan.size, np.nan, dtype=float)
    series = np.asarray(values, dtype=float)
    span = int(k) * int(h)
    if plan.size == 0 or series.size == 0 or span <= 0:
        return out
    if int(k) < 3 or int(t_eff) <= 0:
        return out
    if int(n_trials) <= 1:
        sr0 = 0.0
    else:
        sr0 = math.sqrt(float(h) / float(t_eff)) * (
            (1.0 - EULER_GAMMA) * norm.ppf(1.0 - 1.0 / n_trials)
            + EULER_GAMMA * norm.ppf(1.0 - 1.0 / (n_trials * math.e)))
    base = np.arange(span)
    step = max(1, int(batch_size))
    for start in range(0, plan.size, step):
        chunk = plan[start:start + step]
        # np.roll(series, shift)[i] == series[(i - shift) % T]；一次取整批。
        index = (base[None, :] - chunk[:, None]) % series.size
        block = series[index].reshape(chunk.size, int(k), int(h))
        aggregated = np.prod(1.0 + block, axis=2) - 1.0
        mean = aggregated.mean(axis=1)
        sd = aggregated.std(axis=1, ddof=1)
        with np.errstate(divide='ignore', invalid='ignore'):
            sharpe = np.where(sd > 0, mean / sd, np.nan)
            g3 = skew(aggregated, axis=1, bias=False)
            g4 = kurtosis(aggregated, axis=1, fisher=False, bias=False)
            denom = (1.0 - g3 * sharpe
                     + (g4 - 1.0) / 4.0 * sharpe * sharpe)
            z = (sharpe - sr0) * math.sqrt(int(k) - 1) / np.sqrt(denom)
            dsr = norm.cdf(z)
        usable = (denom > 0) & np.isfinite(dsr)
        out[start:start + chunk.size] = np.where(usable, dsr, np.nan)
    return out


def _frozen_sampler(values) -> Callable:
    """在已冻结的零分布序列上取前缀；扩样时保留前 500 个不变。"""
    frozen = np.asarray(values, dtype=float)

    def sampler(_rng, n):
        return frozen[:min(int(n), frozen.size)]

    return sampler


def _assemble_windows(windows: Mapping[str, Any],
                      execution: Mapping[str, Any]) -> dict[str, Any]:
    """校验 S3 样本键与 S4 窗口净收益逐窗对齐，不做任何补齐。"""
    if not isinstance(windows, Mapping):
        raise StatisticsError('windows 必须是 l3_windows.build_windows 的输出')
    required = ('line', 'h', 'data_state', *SAMPLE_FIELDS)
    missing = [key for key in required if key not in windows]
    if missing:
        raise StatisticsError(f'S3 窗口结果缺键：{missing}')
    h = windows['h']
    k = windows['K']
    if isinstance(h, bool) or not isinstance(h, int) or h < 1:
        raise StatisticsError(f'h 必须是正整数，实际 {h!r}')
    if k != windows['T_eff'] // h:
        raise StatisticsError('样本恒等式失败：K 必须等于 floor(T_eff/h)')
    if sum(windows['K_seg']) != k:
        raise StatisticsError('样本恒等式失败：K_seg 之和必须等于 K')
    if sum(windows['K_void_seg']) != windows['K_void']:
        raise StatisticsError('样本恒等式失败：K_void_seg 之和必须等于 K_void')
    if windows['K_full'] != k + windows['K_void']:
        raise StatisticsError('样本恒等式失败：K_full 必须等于 K+K_void')
    if not isinstance(execution, Mapping) or 'window_returns' not in execution:
        raise StatisticsError('execution 必须是 l3_execution.execute 的输出')
    rows = sorted(execution['window_returns'], key=lambda row: row['index'])
    if len(rows) != k:
        raise StatisticsError(
            f'S4 窗口净收益 {len(rows)} 条与 S3 有效窗口 K={k} 不一致')
    returns = []
    segments = []
    for row in rows:
        value = float(row['net_return'])
        if not np.isfinite(value):
            raise StatisticsError(
                f'{row.get("window_id", "<unknown>")}: 窗口净收益非有限')
        returns.append(value)
        segments.append(int(row.get('segment', 0)))
    sufficient = bool(windows.get(
        'data_sufficient', windows['data_state'] == '数据充分'))
    reasons = list(windows.get('data_insufficient_reasons') or [])
    return {
        'line': str(windows['line']),
        **{key: windows[key] for key in SAMPLE_FIELDS},
        'data_state': str(windows['data_state']),
        'data_sufficient': sufficient,
        'data_insufficient_reasons': reasons,
        'net_returns': returns,
        'segments': segments,
    }


def _summary_stats(returns: Sequence[float], h: int) -> dict[str, Any]:
    """窗口净收益的典型统计量；不可估计的项保持 None，不填默认值。"""
    x = np.asarray(returns, dtype=float)
    out: dict[str, Any] = dict.fromkeys(SUMMARY_FIELDS)
    out['n_windows'] = int(x.size)
    if x.size == 0:
        return out
    out['mean'] = float(x.mean())
    out['win_rate'] = float(np.count_nonzero(x > 0) / x.size)
    if x.size >= 2:
        sd = float(x.std(ddof=1))
        out['std'] = sd
        if sd > 0:
            sharpe = float(x.mean() / sd)
            out['sharpe'] = sharpe
            out['annualized_net_sharpe'] = float(
                sharpe * np.sqrt(TRADING_DAYS / h))
    if x.size >= 3:
        from scipy.stats import kurtosis, skew

        g3 = float(skew(x, bias=False))
        g4 = float(kurtosis(x, fisher=False, bias=False))
        out['skew'] = g3 if np.isfinite(g3) else None
        out['kurtosis'] = g4 if np.isfinite(g4) else None
    return out


def _bootstrap_seed(seed: int, spec_hash, data_end) -> int:
    if spec_hash is not None and data_end is not None:
        return derive_seed(spec_hash, data_end, salt=BOOT_SALT)
    return int(seed)


def evaluate(  # noqa: C901
    windows: Mapping[str, Any],
    execution: Mapping[str, Any],
    *,
    n_trials: int,
    seed: int | None = None,
    spec_hash: str | None = None,
    data_end: Any = None,
    v_rule: str = 'V1',
    n_boot: int = N_BOOT,
    frozen_null_samples=None,
    null_sampler: Callable | None = None,
    shift_evaluator: Callable[[int], float] | None = None,
    cross_section: Mapping[str, Any] | None = None,
    n_perm_cross_section: int = 500,
) -> dict[str, Any]:
    """把 S3 窗口与 S4 窗口净收益汇总成契约统计字段。

    零分布来源优先级：``null_sampler`` > ``frozen_null_samples`` >
    ``shift_evaluator``（仅择时线，按 A.2 循环平移逐次复算）。任何一项不可
    估计都写 ``missing`` 原因并保持 None，禁止用 0 或经验值补齐。
    """
    if isinstance(n_trials, bool) or not isinstance(n_trials, int) or n_trials < 1:
        raise StatisticsError(f'n_trials 必须是正整数，实际 {n_trials!r}')
    if v_rule not in ('V1', 'V3'):
        raise StatisticsError(f'v_rule 必须是 V1 或 V3，实际 {v_rule!r}')
    if seed is None:
        if spec_hash is not None and data_end is not None:
            seed = derive_seed(spec_hash, data_end)
        elif null_sampler is not None or shift_evaluator is not None:
            raise StatisticsError('缺少种子：需显式 seed 或 spec_hash+data_end')
    base = _assemble_windows(windows, execution)
    h = base['h']
    stat = _summary_stats(base['net_returns'], h)
    missing: dict[str, str] = {}
    warnings: dict[str, str] = {}

    bootstrap = (v3_variance_bootstrap(
        base['net_returns'], n_boot=n_boot,
        seed=_bootstrap_seed(seed or 0, spec_hash, data_end))
        if stat['n_windows'] >= 3 else
        {'v_boot': None, 'p05': None, 'p95': None, 'n_boot': 0,
         'status': 'unestimable', 'reason': '有效窗口少于 3'})
    if bootstrap['status'] != 'ok':
        warnings['bootstrap'] = bootstrap.get('reason', '不可估计')

    dsr = None
    dsr_reason = None
    variance = None
    if not base['data_sufficient']:
        dsr_reason = ('数据不足：' + ';'.join(
            base['data_insufficient_reasons']
            or [f'data_state={base["data_state"]}']))
    elif stat['n_windows'] < 3:
        dsr_reason = '有效窗口少于 3，DSR 不可估计'
    elif stat['sharpe'] is None:
        dsr_reason = '窗口净收益波动为 0 或不足 2 个，Sharpe 不可估计'
    elif stat['skew'] is None or stat['kurtosis'] is None:
        dsr_reason = '偏度或峰度不可估计'
    elif v_rule == 'V1':
        variance = h / base['T_eff'] if base['T_eff'] else None
        if variance is None:
            dsr_reason = 'T_eff=0，无法计算 V1 方差'
    else:
        variance = bootstrap.get('v_boot')
        if variance is None:
            dsr_reason = 'V3 bootstrap 不可估计，无法得到跨试验方差'
    if dsr_reason is None:
        from src.backtest.performance.benchmark_eval import (
            l3_deflated_sharpe_ratio,
        )

        value = l3_deflated_sharpe_ratio(
            stat['sharpe'], stat['skew'], stat['kurtosis'],
            stat['n_windows'], n_trials, float(variance))
        if np.isfinite(value):
            dsr = float(value)
        else:
            dsr_reason = 'DSR 函数返回非有限值（分母非正或样本不足）'
    if dsr is None:
        missing['DSR'] = dsr_reason or 'DSR 不可估计'

    sampler = null_sampler
    dedupe_keys = None
    p_reason = None
    if sampler is None and frozen_null_samples is not None:
        sampler = _frozen_sampler(frozen_null_samples)
    if sampler is None and shift_evaluator is not None:
        if base['line'] != 'ts_long_flat':
            raise StatisticsError('shift_evaluator 仅适用于择时线')
        plan = ts_null_shifts(base['T_eff'], h, int(seed or 0))
        if not plan['shifts']:
            p_reason = plan['reason']
        else:
            sampler = ts_shift_sampler(plan['shifts'], shift_evaluator)
            shifts = list(plan['shifts'])
            # A.2 第 2 款：择时零分布按平移量去重，dup 固定 0。
            dedupe_keys = lambda size, values=shifts: values[:min(  # noqa: E731
                int(size), len(values))]
    p_block = None
    if dsr is None:
        p_reason = '实际 DSR 不可估计，经验 p 无定义'
    elif sampler is None:
        p_reason = ('未提供零分布（frozen_null_samples / null_sampler / '
                    'shift_evaluator 均缺失）')
    else:
        # B<500 不再阻断出 p：按实际可用样本判决，受限标记与人工复核
        # 触发由 statistics_evidence/契约层处理。
        p_block = two_stage_empirical_p(
            dsr, sampler, seed=int(seed or 0), dedupe_keys=dedupe_keys)
        if p_block['p_empirical'] is None:
            p_reason = '零分布不可计算'
    if p_reason is not None:
        missing['p_empirical'] = p_reason

    if base['line'] == 'cs_top_decile_long':
        if cross_section is None:
            cs_block = {'status': 'unestimable', 'p_empirical': None,
                        'reason': '未提供横截面 signal/forward_returns 面板',
                        'B': 0}
        else:
            cs_block = cross_section_null_rank_ic(
                cross_section['signal'], cross_section['forward_returns'],
                n_perm=n_perm_cross_section, seed=int(seed or 0))
        if cs_block.get('status') != 'ok':
            warnings['cross_section'] = cs_block.get('reason', '不可估计')
        elif dsr is not None:
            # A.2 第 1 款：同日独立置换的横截面经验 p 即横截面线的主 p 值。
            unique = int(cs_block['B']) - int(
                cs_block.get('n_duplicate_null_samples') or 0)
            p_block = {
                'p_empirical': float(cs_block['p_empirical']),
                'p_first': float(cs_block['p_empirical']),
                'stage': 'cross_section_permutation',
                'expanded': False,
                'B': int(cs_block['B']),
                'B_final': int(cs_block['B']),
                'n_duplicate_null_samples': int(
                    cs_block.get('n_duplicate_null_samples') or 0),
                'unique_null_samples': unique,
                'p_expand_blocked': False,
                'rng_seed': int(seed or 0),
                'rng_bit_generator': PHILOX_VERSION,
            }
            missing.pop('p_empirical', None)
            p_reason = None
    else:
        cs_block = {'status': 'not_applicable', 'p_empirical': None,
                    'reason': '择时线零分布为循环平移，不适用横截面置换'}

    status = 'ok'
    if not base['data_sufficient']:
        status = 'data_insufficient'
    elif dsr is None or p_block is None:
        status = 'partial'
    elif missing:
        status = 'partial'

    return {
        'line': base['line'],
        'h': h,
        'n_trials': int(n_trials),
        'seed': int(seed) if seed is not None else None,
        'rng_algorithm': RNG_ALGORITHM,
        'rng_version': RNG_VERSION,
        'resample_version': RESAMPLE_VERSION,
        'samples': {key: base[key] for key in SAMPLE_FIELDS},
        'data_state': base['data_state'],
        'data_sufficient': base['data_sufficient'],
        'data_insufficient_reasons': base['data_insufficient_reasons'],
        'stat': stat,
        'DSR': dsr,
        'DSR_missing_reason': dsr_reason,
        'v_rule': v_rule,
        'effective_variance': variance,
        'bootstrap': bootstrap,
        'p': p_block,
        'p_missing_reason': p_reason,
        'cross_section': cs_block,
        'status': status,
        'missing': missing,
        'warnings': warnings,
    }


def statistics_evidence(result: Mapping[str, Any]) -> dict[str, Any]:
    """把统计结果映射到契约 evidence 键；不可估计时抛错，不补齐。"""
    missing = dict(result.get('missing') or {})
    if result.get('status') != 'ok' or missing:
        reasons = [f'{key}: {value}' for key, value in missing.items()]
        raise StatisticsUnavailable(
            '统计段不满足 evidence 条件：' + ('; '.join(reasons) or 'unknown'),
            reasons)
    p_block = result['p']
    samples = result['samples']
    limited = (int(p_block['B']) < MIN_NULL_SAMPLES
               or int(p_block['B_final']) < MIN_NULL_SAMPLES)
    evidence = {
        'DSR': float(result['DSR']),
        'stat': dict(result['stat']),
        'p_empirical': float(p_block['p_empirical']),
        'p_stage': {
            'stage': p_block['stage'],
            'p_first': p_block['p_first'],
            'expanded': bool(p_block['expanded']),
            'p_expand_blocked': bool(p_block['p_expand_blocked']),
        },
        'B': int(p_block['B']),
        'B_final': int(p_block['B_final']),
        'rng_algorithm': RNG_ALGORITHM,
        'rng_version': RNG_VERSION,
        'rng_seed': int(result['seed']),
        'resample_version': RESAMPLE_VERSION,
        'n_unique_null_samples': int(p_block['unique_null_samples']),
        'n_duplicate_null_samples': int(p_block['n_duplicate_null_samples']),
        'p_expand_blocked': bool(p_block['p_expand_blocked']),
        **{key: samples[key] for key in SAMPLE_FIELDS},
    }
    if limited:
        evidence['sample_limited'] = True
    return evidence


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
