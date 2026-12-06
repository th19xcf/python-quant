#!/usr/bin/env python3
# [LEGACY] P2-1 登记：内部第二实现模块，无命令行入口，不单独对外提供入口。
"""L3 第二实现（S9）：独立复算窗口、DSR、经验 p、诊断与判定状态。

A 侧实现分别是 ``tools/l3_windows.py``、``src/backtest/performance/
benchmark_eval.l3_deflated_sharpe_ratio``、``tools/l3_stats.py``、
``tools/l3_diagnostics.py`` 与 ``tools/l3_judge_model.classify``。本模块按
同一份标准独立重写这些算法，**禁止 import 上述模块的任何函数或常量**；
``tools/l3_crosscheck.py`` 用固定输入逐字段比较两者，并对本文件做静态
import 断言。

口径来源：``docs/回测验收阶梯_L3_单信号检验标准.md``、``docs/L3契约与产物
骨架_2026-12-06.md`` 第五节 S9。成交与成本属 S4，本模块不重复实现，待该段
落地后再追加对拍。

本模块只做纯计算：不取数、不写产物、不做编排。
"""
from __future__ import annotations

import math
from datetime import date, datetime
from typing import Any, Mapping, Sequence

import numpy as np

ANALYSIS_START = date(2010, 1, 1)
DEFAULT_BOUNDARIES = (date(2015, 12, 31), date(2020, 12, 31))
SEGMENT_RULES = ('default_three', 'alternative_three')
LINES = ('ts_long_flat', 'cs_top_decile_long')
MIN_SEGMENT_WINDOWS = 30
MAX_VOID_RATIO = 0.30
MIN_EFFECTIVE_DAYS_PER_HOLD = 90
MAX_CONSECUTIVE_SUSPEND = 5
DEFAULT_MIN_VALID_STOCKS = 100
TRADING_DAYS = 252
EULER_GAMMA = 0.5772156649015329

WINDOW_EVIDENCE_KEYS = (
    'K', 'K_full', 'K_void', 'K_void_ratio', 'K_seg', 'K_void_seg',
    'T_eff', 'tail_days', 'h', 'shift_count', 'segment_rule',
    'segment_boundaries', 'segment_actual', 'data_state',
)


class SecondImplError(ValueError):
    """第二实现的输入非法或无法复算。"""


# ---------------- 窗口 ----------------

def _to_date(value: Any, where: str) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value.strip()[:10])
        except ValueError as exc:
            raise SecondImplError(f'{where}: 非法日期 {value!r}') from exc
    raise SecondImplError(f'{where}: 非法日期 {value!r}')


def _frame_dates(code: str, frame: Any, start: date,
                 end: date) -> list[date]:
    if frame is None or not hasattr(frame, 'columns') or 'date' not in frame.columns:
        raise SecondImplError(f'{code}: 行情缺 date 列')
    column = frame['date']
    values = column.to_list() if hasattr(column, 'to_list') else list(column)
    if not values:
        raise SecondImplError(f'{code}: 冻结样本内无行情行')
    dates = [_to_date(value, f'{code}.date') for value in values]
    if len(set(dates)) != len(dates):
        raise SecondImplError(f'{code}: 行情日期重复')
    dates.sort()
    if dates[0] < start or dates[-1] > end:
        raise SecondImplError(
            f'{code}: 行情日期 {dates[0]}~{dates[-1]} 越出冻结区间 '
            f'{start}~{end}')
    return dates


def _segment_boundaries(rule: str, custom: Sequence[Any] | None,
                        analysis_start: date,
                        data_end: date) -> list[date]:
    if rule not in SEGMENT_RULES:
        raise SecondImplError(f'未知 segment_rule：{rule!r}')
    if rule == 'default_three':
        if custom is not None:
            raise SecondImplError('default_three 不接受自定义分界日')
        return list(DEFAULT_BOUNDARIES)
    if custom is None or len(custom) != 2:
        raise SecondImplError('alternative_three 必须给出两个内部分界日')
    first = _to_date(custom[0], 'segment_boundaries[0]')
    second = _to_date(custom[1], 'segment_boundaries[1]')
    if not first < second:
        raise SecondImplError('alternative_three 分界日必须严格递增')
    if first < analysis_start or second > data_end:
        raise SecondImplError('替代三段分界日越出分析样本')
    return [first, second]


def _segment_index(day: date, boundaries: Sequence[date]) -> int:
    if day <= boundaries[0]:
        return 0
    return 1 if day <= boundaries[1] else 2


def _longest_missing_run(days: Sequence[date], present: set[date]) -> int:
    longest = current = 0
    for day in days:
        if day in present:
            current = 0
            continue
        current += 1
        longest = max(longest, current)
    return longest


def _void_ts(days: Sequence[date], primary_dates: set[date],
             primary_last: date | None) -> tuple[bool, str]:
    if primary_last is None or primary_last < days[-1]:
        return True, 'delisted_in_window'
    if _longest_missing_run(days, primary_dates) > MAX_CONSECUTIVE_SUSPEND:
        return True, 'suspended_over_5d'
    return False, ''


def recompute_windows(  # noqa: C901
    frozen: dict[str, Any],
    frames: Mapping[str, Any],
    *,
    h: int,
    line: str = 'ts_long_flat',
    analysis_start: Any = None,
    segment_rule: str = 'default_three',
    segment_boundaries: Sequence[Any] | None = None,
    min_valid_stocks: int = DEFAULT_MIN_VALID_STOCKS,
    primary_symbol: str | None = None,
) -> dict[str, Any]:
    """独立切分持有窗口，返回契约样本键与逐窗切片。"""
    if line not in LINES:
        raise SecondImplError(f'未知 L 线：{line!r}')
    if isinstance(h, bool) or not isinstance(h, int) or h < 1:
        raise SecondImplError(f'h 必须是正整数，实际 {h!r}')
    if isinstance(min_valid_stocks, bool) or not isinstance(
            min_valid_stocks, int) or min_valid_stocks < 1:
        raise SecondImplError('min_valid_stocks 必须是正整数')
    if not isinstance(frozen, Mapping):
        raise SecondImplError('frozen 必须是映射')
    if not isinstance(frames, Mapping):
        raise SecondImplError('frames 必须是 {ts_code: DataFrame} 映射')

    sample_start = _to_date(frozen['sample_start'], 'frozen.sample_start')
    data_end = _to_date(frozen['data_end'], 'frozen.data_end')
    universe = list(frozen['universe'])
    missing = [code for code in universe if code not in frames]
    if missing:
        raise SecondImplError(f'冻结样本标的缺行情：{missing}')
    extra = sorted(set(frames) - set(universe))
    if extra:
        raise SecondImplError(f'frames 含冻结样本外标的：{extra}')

    symbol_dates = {
        code: _frame_dates(code, frames[code], sample_start, data_end)
        for code in universe
    }
    calendar = sorted({day for dates in symbol_dates.values() for day in dates})
    if not calendar:
        raise SecondImplError('冻结区间内交易日历为空')

    start = (_to_date(analysis_start, 'analysis_start')
             if analysis_start is not None
             else max(sample_start, ANALYSIS_START))
    if start > data_end:
        raise SecondImplError('分析样本起点晚于 data_end')
    boundaries = _segment_boundaries(
        segment_rule, segment_boundaries, start, data_end)

    analysis_days = [day for day in calendar if day >= start]
    total = len(analysis_days)
    if total == 0:
        raise SecondImplError('分析样本内无交易日')
    if h > total // 30:
        raise SecondImplError(
            f'持有期 h={h} 超过 T_total//30={total // 30}')

    if line == 'ts_long_flat':
        primary = primary_symbol or universe[0]
        if primary not in symbol_dates:
            raise SecondImplError(f'择时主标的 {primary} 不在冻结样本内')
        primary_dates = set(symbol_dates[primary])
        primary_last = max(primary_dates) if primary_dates else None
    else:
        primary = ''
        primary_dates = set()
        primary_last = None

    full_windows = total // h
    tail_days = total - full_windows * h
    if full_windows == 0:
        raise SecondImplError('分析样本不足一个持有期')
    analysis_offset = calendar.index(start)

    windows: list[dict[str, Any]] = []
    for index in range(full_windows):
        days = analysis_days[index * h:(index + 1) * h]
        if line == 'ts_long_flat':
            void, reason = _void_ts(days, primary_dates, primary_last)
        else:
            covered = [sum(1 for code in universe if day in symbol_dates[code])
                       for day in days]
            void = any(count < min_valid_stocks for count in covered)
            reason = 'valid_stocks_below_min' if void else ''
        signal_pos = analysis_offset + index * h - 1
        signal_date = calendar[signal_pos] if signal_pos >= 0 else None
        windows.append({
            'window_id': f'{line}#{index:04d}',
            'index': index,
            'line': line,
            'segment': _segment_index(days[0], boundaries),
            'start': days[0].isoformat(),
            'end': days[-1].isoformat(),
            'days': [day.isoformat() for day in days],
            'signal_date': signal_date.isoformat() if signal_date else None,
            'void': void,
            'void_reason': reason,
        })

    valid = [item for item in windows if not item['void']]
    k_full = len(windows)
    k_void = k_full - len(valid)
    if not valid:
        raise SecondImplError('全部窗口作废，无可用窗口')
    k = len(valid)
    k_seg = [0, 0, 0]
    k_void_seg = [0, 0, 0]
    for item in windows:
        target = k_void_seg if item['void'] else k_seg
        target[item['segment']] += 1
    k_full_seg = [k_seg[i] + k_void_seg[i] for i in range(3)]

    segment_days = [0, 0, 0]
    for day in analysis_days:
        segment_days[_segment_index(day, boundaries)] += 1

    t_eff = k * h
    shift_count = max(t_eff - 2 * h + 1, 0) if line == 'ts_long_flat' else 0
    ratio = k_void / k_full
    data_state, reasons, unfreeze = _data_state(
        k, k_seg, ratio, t_eff, h, shift_count, line)
    return {
        'line': line,
        'h': h,
        'primary_symbol': primary,
        'analysis_start': start.isoformat(),
        'data_end': data_end.isoformat(),
        'T_total': total,
        'K_full': k_full,
        'K_void': k_void,
        'K': k,
        'K_void_ratio': ratio,
        'K_seg': k_seg,
        'K_void_seg': k_void_seg,
        'T_eff': t_eff,
        'tail_days': tail_days,
        'shift_count': shift_count,
        'segment_rule': segment_rule,
        'segment_boundaries': [day.isoformat() for day in boundaries],
        'segment_actual': {
            'T': total,
            'segment_days': segment_days,
            'K_full_seg': k_full_seg,
            'K_seg': k_seg,
            'K_void_seg': k_void_seg,
            'tail_days': tail_days,
        },
        'data_state': data_state,
        'data_sufficient': not reasons,
        'data_insufficient_reasons': reasons,
        'unfreeze': unfreeze,
        'windows': windows,
    }


def _data_state(k: int, k_seg: Sequence[int], ratio: float, t_eff: int,
                h: int, shift_count: int,
                line: str) -> tuple[str, list[str], str]:
    reasons: list[str] = []
    if min(k_seg) < MIN_SEGMENT_WINDOWS:
        reasons.append('segment_windows_lt_30')
    if ratio > MAX_VOID_RATIO:
        reasons.append('void_ratio_gt_30pct')
    if t_eff < MIN_EFFECTIVE_DAYS_PER_HOLD * h:
        reasons.append('effective_days_lt_90h')
    if line == 'ts_long_flat' and shift_count < 1:
        reasons.append('shift_count_lt_1')
    if not reasons:
        return '数据充分', reasons, 'none'
    if k < MIN_SEGMENT_WINDOWS or min(k_seg) < MIN_SEGMENT_WINDOWS:
        return '数据不足', reasons, 'extend_K30_judge2'
    return '数据不足', reasons, 'extend_data'


# ---------------- DSR 与经验 p ----------------

def recompute_dsr(sharpe: float, skew: float, kurtosis: float,
                  n_windows: int, n_trials: int,
                  effective_variance: float) -> float:
    """L3 V1 口径 DSR 的独立复算；非法输入返回 NaN。"""
    from scipy.stats import norm

    denom = 1.0 - skew * sharpe + (kurtosis - 1.0) / 4.0 * sharpe * sharpe
    if denom <= 0 or n_windows < 3:
        return float('nan')
    if n_trials <= 1:
        sr0 = 0.0
    else:
        tail = ((1.0 - EULER_GAMMA)
                * norm.ppf(1.0 - 1.0 / n_trials)
                + EULER_GAMMA * norm.ppf(1.0 - 1.0 / (n_trials * math.e)))
        sr0 = math.sqrt(effective_variance) * tail
    z = (sharpe - sr0) * math.sqrt(n_windows - 1) / math.sqrt(denom)
    return float(norm.cdf(z))


def _p_from_nulls(actual: float,
                  nulls: Any) -> tuple[float | None, int, int]:
    x = np.asarray(nulls, dtype=float)
    x = x[np.isfinite(x)]
    unique = np.unique(x)
    if unique.size == 0:
        return None, 0, 0
    hits = int(np.count_nonzero(unique >= actual))
    return (1 + hits) / (1 + unique.size), int(unique.size), int(
        x.size - unique.size)


def recompute_two_stage_p(actual: float, null_samples: Any, *,
                          n_first: int = 500, n_final: int = 5000,
                          expand_min_p: float = 0.03,
                          expand_max_p: float = 0.07) -> dict[str, Any]:
    """在给定冻结零分布样本上独立复算两阶段经验 p。

    §2.2：仅当第一阶段 p 落在 ``[expand_min_p, expand_max_p]`` 才扩样；
    可用样本不足请求档位时按实际数量判决并置 ``p_expand_blocked``。
    """
    if n_first <= 0 or n_final < n_first:
        raise SecondImplError('档位必须满足 0 < n_first <= n_final')
    values = np.asarray(null_samples, dtype=float)
    if values.size < n_first:
        raise SecondImplError(
            f'冻结零分布样本不足：{values.size} < {n_first}')
    p_first, unique_first, dup_first = _p_from_nulls(actual,
                                                     values[:n_first])
    if p_first is None:
        return {'p_empirical': None, 'stage': 'uncomputable',
                'B': int(values[:n_first].size),
                'B_final': int(values[:n_first].size),
                'n_duplicate_null_samples': dup_first,
                'p_first': None, 'expanded': False,
                'p_expand_blocked': False}
    expanded = expand_min_p <= p_first <= expand_max_p
    if expanded:
        total = values[:n_final]
        p, unique, dup = _p_from_nulls(actual, total)
        b_final = int(total.size)
        blocked = b_final < n_final
    else:
        p, unique, dup = p_first, unique_first, dup_first
        b_final = int(values[:n_first].size)
        blocked = False
    return {'p_empirical': float(p), 'p_first': float(p_first),
            'stage': 'expanded' if expanded else 'first',
            'B': int(values[:n_first].size), 'B_final': int(b_final),
            'n_duplicate_null_samples': int(dup),
            'unique_null_samples': int(unique),
            'expanded': expanded, 'p_expand_blocked': bool(blocked)}


# ---------------- 统计汇总（S5 对拍） ----------------

PHILOX_VERSION = 'philox-mt-64-v1'


def recompute_statistics(  # noqa: C901
        window_returns: Any, *, h: int, n_trials: int,
        effective_variance: float | None = None,
        v_rule: str = 'V1', n_boot: int = 1000,
        bootstrap_seed: int | None = None) -> dict[str, Any]:
    """独立复算窗口净收益的典型统计量与 DSR，供 S5 对拍。

    不可估计项保持 ``None`` 并给出原因，不填 0 或经验值。
    """
    if isinstance(h, bool) or not isinstance(h, int) or h < 1:
        raise SecondImplError(f'h 必须是正整数，实际 {h!r}')
    if isinstance(n_trials, bool) or not isinstance(n_trials, int) or n_trials < 1:
        raise SecondImplError('n_trials 必须是正整数')
    x = np.asarray(list(window_returns), dtype=float)
    x = x[np.isfinite(x)]
    n = int(x.size)
    stat: dict[str, Any] = {
        'n_windows': n, 'mean': None, 'std': None, 'sharpe': None,
        'annualized_net_sharpe': None, 'skew': None, 'kurtosis': None,
        'win_rate': None,
    }
    if n:
        stat['mean'] = float(x.mean())
        stat['win_rate'] = float(np.count_nonzero(x > 0) / n)
    if n >= 2:
        sd = float(x.std(ddof=1))
        stat['std'] = sd
        if sd > 0:
            sharpe = float(x.mean() / sd)
            stat['sharpe'] = sharpe
            stat['annualized_net_sharpe'] = (
                sharpe * math.sqrt(TRADING_DAYS / h))
    if n >= 3:
        from scipy.stats import kurtosis, skew

        g3 = float(skew(x, bias=False))
        g4 = float(kurtosis(x, fisher=False, bias=False))
        stat['skew'] = g3 if np.isfinite(g3) else None
        stat['kurtosis'] = g4 if np.isfinite(g4) else None
    dsr = None
    reason = None
    variance = None
    if n < 3:
        reason = '有效窗口少于 3，DSR 不可估计'
    elif stat['sharpe'] is None:
        reason = '窗口净收益波动为 0 或不足 2 个，Sharpe 不可估计'
    elif stat['skew'] is None or stat['kurtosis'] is None:
        reason = '偏度或峰度不可估计'
    elif v_rule == 'V1':
        variance = effective_variance
        if variance is None:
            reason = 'V1 需要 effective_variance'
    elif v_rule == 'V3':
        boot = recompute_v3_bootstrap(
            x, n_boot=n_boot,
            seed=int(bootstrap_seed if bootstrap_seed is not None else 0))
        variance = boot['v_boot']
        if variance is None:
            reason = 'V3 bootstrap 不可估计'
    else:
        reason = f'v_rule={v_rule} 未实现'
    if reason is None:
        value = recompute_dsr(
            stat['sharpe'], stat['skew'], stat['kurtosis'], n, n_trials,
            float(variance))
        if np.isfinite(value):
            dsr = float(value)
        else:
            reason = 'DSR 返回非有限值'
    return {'stat': stat, 'DSR': dsr, 'DSR_missing_reason': reason,
            'v_rule': v_rule, 'effective_variance': variance}


def recompute_v3_bootstrap(window_returns: Any, *, n_boot: int = 1000,
                           seed: int) -> dict[str, Any]:
    """独立复算 A.1 V3 方差 bootstrap（同种子逐位可比）。"""
    x = np.asarray(list(window_returns), dtype=float)
    x = x[np.isfinite(x)]
    if x.size < 3:
        return {'v_boot': None, 'p05': None, 'p95': None, 'n_boot': 0,
                'status': 'unestimable', 'reason': '有效窗口少于 3'}
    rng = np.random.Generator(np.random.Philox(key=int(seed)))
    idx = rng.integers(0, x.size, size=(int(n_boot), x.size))
    samples = x[idx]
    sd = samples.std(axis=1, ddof=1)
    with np.errstate(divide='ignore', invalid='ignore'):
        sharpe = np.where(sd > 0, samples.mean(axis=1) / sd, np.nan)
    sharpe = sharpe[np.isfinite(sharpe)]
    if sharpe.size < 3:
        return {'v_boot': None, 'p05': None, 'p95': None,
                'n_boot': int(n_boot), 'status': 'unestimable',
                'reason': '有效重采样少于 3'}
    return {'v_boot': float(np.var(sharpe, ddof=1)),
            'p05': float(np.percentile(sharpe, 5)),
            'p95': float(np.percentile(sharpe, 95)),
            'n_boot': int(n_boot), 'status': 'ok',
            'rng_seed': int(seed), 'rng_bit_generator': PHILOX_VERSION,
            'resample_version': 'L3-VRULE-BOOT-v1'}


def _row_rank_ic(signal: np.ndarray, forward: np.ndarray) -> np.ndarray:
    """逐行 RankIC；独立于 A 侧实现，行内有效样本少于 3 返回 NaN。"""
    from scipy.stats import rankdata

    out = np.full(signal.shape[0], np.nan)
    for index in range(signal.shape[0]):
        left = signal[index]
        right = forward[index]
        mask = np.isfinite(left) & np.isfinite(right)
        if int(mask.sum()) < 3:
            continue
        a = rankdata(left[mask])
        b = rankdata(right[mask])
        if a.std() == 0 or b.std() == 0:
            continue
        out[index] = float(np.corrcoef(a, b)[0, 1])
    return out


def recompute_cross_section_null(signal: Any, forward_returns: Any, *,
                                 n_perm: int = 500,
                                 seed: int) -> dict[str, Any]:
    """独立复算 A.2 第 1 款横截面同日独立置换零分布。"""
    s = np.asarray(signal, dtype=float)
    f = np.asarray(forward_returns, dtype=float)
    if s.shape != f.shape or s.ndim != 2:
        raise SecondImplError('signal 与 forward_returns 必须是同形状二维数组')
    actual_rows = _row_rank_ic(s, f)
    actual = (float(np.nanmean(actual_rows))
              if np.isfinite(actual_rows).any() else None)
    if actual is None:
        return {'p_empirical': None, 'status': 'unestimable',
                'reason': '实际 RankIC 不可计算', 'B': 0}
    rng = np.random.Generator(np.random.Philox(key=int(seed)))
    n_dates, n_stocks = s.shape
    base = np.tile(np.arange(n_stocks), (n_dates, 1))
    null_means = np.empty(int(n_perm), dtype=float)
    for index in range(int(n_perm)):
        perm = rng.permuted(base, axis=1)
        shuffled = np.take_along_axis(s, perm, axis=1)
        rows = _row_rank_ic(shuffled, f)
        null_means[index] = (float(np.nanmean(rows))
                             if np.isfinite(rows).any() else np.nan)
    valid = null_means[np.isfinite(null_means)]
    if valid.size == 0:
        return {'p_empirical': None, 'status': 'unestimable',
                'reason': '零分布为空', 'B': 0}
    unique = np.unique(valid)
    p = (1 + int(np.count_nonzero(unique >= actual))) / (1 + unique.size)
    return {'p_empirical': float(p), 'actual': float(actual),
            'null_mean': float(valid.mean()),
            'null_p95': float(np.percentile(valid, 95)),
            'B': int(valid.size),
            'n_duplicate_null_samples': int(valid.size - unique.size),
            'status': 'ok', 'rng_seed': int(seed),
            'rng_bit_generator': PHILOX_VERSION,
            'null_distribution': 'cross_section_independent_permutation'}


# ---------------- 诊断 ----------------

def _finite(values: Any) -> np.ndarray:
    x = np.asarray(list(values), dtype=float)
    return x[np.isfinite(x)]


def _ok(value: Any, **extra: Any) -> dict[str, Any]:
    row = {'value': float(value), 'status': 'ok'}
    row.update(extra)
    return row


def _unestimable(reason: str) -> dict[str, Any]:
    return {'value': None, 'status': 'unestimable', 'reason': reason}


def _sign(values: Any) -> int:
    x = _finite(values)
    if x.size == 0:
        return 0
    mean = float(x.mean())
    return 0 if mean == 0 else (1 if mean > 0 else -1)


def _opposite(values: Any, direction: int) -> bool:
    sign = _sign(values)
    return sign != 0 and sign != direction


def _nw_t(values: Any) -> tuple[float | None, int | None]:
    """均值的新息加权 t；与 A 侧同一 Bartlett 核。"""
    x = _finite(values)
    n = x.size
    if n < 3:
        return None, None
    lag = max(0, int(math.floor(4.0 * (n / 100.0) ** (2.0 / 9.0))))
    residual = x - x.mean()
    long_run = 0.0
    for k in range(lag + 1):
        weight = 1.0 - k / (lag + 1.0)
        gamma = float(np.dot(residual[k:], residual[:n - k]) / n)
        long_run += weight * gamma if k == 0 else 2.0 * weight * gamma
    if long_run <= 0:
        return None, lag
    return float(x.mean() / math.sqrt(long_run / n)), lag


def _annualized(daily: Any) -> float | None:
    x = _finite(daily)
    if x.size == 0:
        return None
    return float(np.prod(1.0 + x) ** (TRADING_DAYS / x.size) - 1.0)


def _drawdown(daily: Any) -> tuple[float | None, int | None]:
    x = _finite(daily)
    if x.size == 0:
        return None, None
    nav = np.cumprod(1.0 + x)
    peak = np.maximum.accumulate(nav)
    depth = nav / peak - 1.0
    trough = int(np.argmin(depth))
    peak_idx = int(np.argmax(nav[:trough + 1]))
    recovery = None
    for i in range(trough + 1, nav.size):
        if nav[i] >= nav[peak_idx]:
            recovery = i - trough
            break
    return float(depth[trough]), recovery


def _year_positive(dates: Sequence[Any], returns: Any) -> float | None:
    if not dates:
        return None
    buckets: dict[str, list[float]] = {}
    for day, value in zip(dates, returns, strict=False):
        if np.isfinite(value):
            buckets.setdefault(str(day)[:4], []).append(float(value))
    if not buckets:
        return None
    positive = sum(1 for values in buckets.values()
                   if np.prod(1.0 + np.asarray(values)) - 1.0 > 0)
    return positive / len(buckets)


def _max_abs_corr(series: Any, others: Sequence[Any]) -> float | None:
    x = _finite(series)
    best = None
    for other in others:
        y = _finite(other)
        n = min(x.size, y.size)
        if n < 3:
            continue
        a, b = x[-n:], y[-n:]
        if a.std() == 0 or b.std() == 0:
            continue
        rho = abs(float(np.corrcoef(a, b)[0, 1]))
        best = rho if best is None else max(best, rho)
    return best


def recompute_ts_diagnostics(*, daily_net_returns, position, dates=None,
                             n_years=None, turnover_events=0,
                             one_way_cost=0.0, segments=(),
                             accepted_net_returns=(), n_windows=None,
                             n_void_windows=0, shift_count=None):
    """择时线十项诊断的独立复算。"""
    r = _finite(daily_net_returns)
    pos = np.asarray(list(position), dtype=float)
    out: dict[str, Any] = {}
    annual = _annualized(r)
    out['1_annualized_net_return'] = (
        _ok(annual) if annual is not None else _unestimable('样本为空'))
    if n_years is None and r.size:
        n_years = r.size / TRADING_DAYS
    if n_years and n_years > 0:
        turnover = turnover_events / n_years
        out['2_breakeven_annual_return'] = _ok(turnover * one_way_cost)
        out['7_annual_one_way_turnover'] = _ok(turnover)
    else:
        out['2_breakeven_annual_return'] = _unestimable('样本年数为空')
        out['7_annual_one_way_turnover'] = _unestimable('样本年数为空')

    if r.size:
        wins = r[r > 0]
        losses = r[r < 0]
        ratio = (float(wins.mean() / abs(losses.mean()))
                 if wins.size and losses.size and losses.mean() != 0 else None)
        out['3_win_rate_profit_loss'] = _ok(
            wins.size / r.size, profit_loss_ratio=ratio,
            profit_loss_status='ok' if ratio is not None else 'unestimable')
    else:
        out['3_win_rate_profit_loss'] = _unestimable('样本为空')

    if r.size >= 50:
        t, lag = _nw_t(r)
        out['4_nw_t'] = (_ok(t, lag=lag) if t is not None
                         else _unestimable('长期方差非正'))
    else:
        out['4_nw_t'] = _unestimable('有效日少于 50')

    signs = [_sign(seg) for seg in segments]
    short = [i for i, seg in enumerate(segments)
             if _finite(seg).size < MIN_SEGMENT_WINDOWS]
    if not segments:
        out['5_segment_signs'] = _unestimable('未提供分段')
    elif short:
        out['5_segment_signs'] = {
            'value': None, 'status': 'data_insufficient',
            'reason': f'段 {short} 窗口少于 {MIN_SEGMENT_WINDOWS}',
            'signs': signs,
        }
    else:
        out['5_segment_signs'] = _ok(0, signs=signs)

    year_ratio = _year_positive(dates, r)
    out['6_year_positive_ratio'] = (
        _ok(year_ratio) if year_ratio is not None else _unestimable('缺少日期'))

    depth, recovery = _drawdown(r)
    out['8_max_drawdown_recovery'] = (
        _ok(depth, recovery_days=recovery) if depth is not None
        else _unestimable('样本为空'))

    if accepted_net_returns:
        rho = _max_abs_corr(r, accepted_net_returns)
        out['9_max_abs_corr'] = (
            _ok(rho) if rho is not None else _unestimable('相关系数不可计算'))
    else:
        out['9_max_abs_corr'] = {'value': None, 'status': 'no_control',
                                 'reason': '已接受清单为空'}

    hold = float((pos > 0).mean()) if pos.size else None
    out['10_holding_days_windows'] = (
        _ok(hold or 0.0, n_windows=n_windows,
            n_void_windows=n_void_windows, shift_count=shift_count)
        if hold is not None else _unestimable('仓位序列为空'))
    return out


def _block_icir(rank_ic: Any) -> dict[str, Any] | None:
    x = _finite(rank_ic)
    if x.size < 12:
        return None
    blocks = np.array_split(x, 12)
    means = np.array([block.mean() for block in blocks])
    sd = float(means.std(ddof=1))
    if sd == 0:
        return None
    point = float(means.mean() / sd)
    ci = 1.96 * sd / math.sqrt(len(means))
    return {'blocks': [float(v) for v in means], 'icir': point,
            'ci95': [float(means.mean() - ci), float(means.mean() + ci)]}


def _breakeven_ic(rank_ic: Any, long_excess: Any, cost: Any):
    x = _finite(rank_ic)
    if x.size < 30:
        return _unestimable('有效调仓日少于 30')
    y = np.asarray(list(long_excess), dtype=float)
    c = np.asarray(list(cost), dtype=float)
    mask = np.isfinite(y) & np.isfinite(c)
    if mask.sum() < 30:
        return _unestimable('有效调仓日少于 30')
    slope, intercept = np.polyfit(x[mask], y[mask], 1)
    if slope <= 0:
        return _unestimable('斜率不为正')
    return _ok((float(c[mask].mean()) - float(intercept)) / float(slope))


def _half_life(ic_by_lag: Any):
    values = np.asarray(list(ic_by_lag), dtype=float)
    if values.size < 2 or not np.all(np.isfinite(values)):
        return _unestimable('滞后序列不足')
    if np.any(values <= 0):
        return _unestimable('IC 非正，无法对数拟合')
    lags = np.arange(values.size)
    slope = float(np.polyfit(lags, np.log(values), 1)[0])
    if slope >= 0:
        return _unestimable('拟合不收敛')
    return _ok(-math.log(2.0) / slope)


def recompute_cs_diagnostics(*, rank_ic, long_excess, cost,
                             decile_annual_net_excess,
                             year_net_excess=None, segment_rank_ic=(),
                             ic_by_lag=None, accepted_rank_ic=(),
                             stock_counts, weights=(), n_windows=None,
                             n_void_windows=0):
    """横截面线十项诊断的独立复算。"""
    r = _finite(rank_ic)
    out: dict[str, Any] = {}
    mean_ic = float(r.mean()) if r.size else None
    out['1_rank_ic_mean'] = (
        _ok(mean_ic, breakeven_ic=_breakeven_ic(r, long_excess, cost))
        if mean_ic is not None else _unestimable('RankIC 为空'))

    block = _block_icir(r)
    if block is None:
        out['2_icir_nw_t'] = _unestimable('有效 RankIC 少于 12 或方差为 0')
    else:
        t, lag = _nw_t(r)
        out['2_icir_nw_t'] = _ok(block['icir'], blocks=block['blocks'],
                                 ci95=block['ci95'], nw_t=t, lag=lag)

    deciles = np.asarray(list(decile_annual_net_excess), dtype=float)
    if deciles.size != 10:
        out['3_monotonicity'] = _unestimable('十组收益不完整')
    else:
        from scipy.stats import spearmanr

        rho = spearmanr(np.arange(1, 11), deciles).statistic
        out['3_monotonicity'] = _ok(
            float(rho), deciles=[float(v) for v in deciles])

    if year_net_excess:
        positive = sum(1 for value in year_net_excess if value > 0)
        out['4_year_positive_ratio'] = _ok(positive / len(year_net_excess))
    else:
        out['4_year_positive_ratio'] = _unestimable('缺少分年收益')

    signs = [_sign(seg) for seg in segment_rank_ic]
    short = [i for i, seg in enumerate(segment_rank_ic)
             if _finite(seg).size < MIN_SEGMENT_WINDOWS]
    if not segment_rank_ic:
        out['5_segment_signs'] = _unestimable('未提供分段')
    elif short:
        out['5_segment_signs'] = {
            'value': None, 'status': 'data_insufficient',
            'reason': f'段 {short} 窗口少于 {MIN_SEGMENT_WINDOWS}',
            'signs': signs,
        }
    else:
        out['5_segment_signs'] = _ok(0, signs=signs)

    out['6_ic_half_life'] = (
        _unestimable('未提供滞后 IC') if ic_by_lag is None
        else _half_life(ic_by_lag))

    if accepted_rank_ic:
        rho = _max_abs_corr(r, accepted_rank_ic)
        out['7_max_abs_corr'] = (
            _ok(rho) if rho is not None else _unestimable('相关系数不可计算'))
    else:
        out['7_max_abs_corr'] = {'value': None, 'status': 'no_control',
                                 'reason': '已接受清单为空'}

    counts = _finite(stock_counts)
    if counts.size:
        pct = np.percentile(counts, [5, 25, 50, 75, 95])
        out['8_count_percentiles'] = _ok(
            float(pct[2]), percentiles=[float(v) for v in pct])
    else:
        out['8_count_percentiles'] = _unestimable('截面股票数为空')

    out['9_windows'] = _ok(n_windows or 0, n_windows=n_windows,
                           n_void_windows=n_void_windows)

    flat = (np.concatenate([np.asarray(list(w), dtype=float) for w in weights])
            if len(weights) else np.array([]))
    flat = flat[np.isfinite(flat)]
    out['10_weight_p95'] = (_ok(float(np.percentile(flat, 95)))
                            if flat.size else _unestimable('权重为空'))
    return out


JUDGE_ITEMS = {
    'ts_long_flat': ('1_annualized_net_return', '2_breakeven_annual_return',
                     '3_win_rate_profit_loss', '6_year_positive_ratio',
                     '7_annual_one_way_turnover', '8_max_drawdown_recovery',
                     '9_max_abs_corr', '10_holding_days_windows'),
    'cs_top_decile_long': ('1_rank_ic_mean', '3_monotonicity',
                           '4_year_positive_ratio', '7_max_abs_corr',
                           '8_count_percentiles', '9_windows',
                           '10_weight_p95'),
}


def _missing_judge(line: str, diag: Mapping[str, Any]) -> list[str]:
    missing = []
    for key in JUDGE_ITEMS[line]:
        if diag.get(key, {}).get('value') is None:
            missing.append(key)
    return missing


def recompute_diagnose(line: str, **kwargs: Any) -> dict[str, Any]:
    """两条线诊断与硬否决的独立复算，返回与 A 同形状的字典。"""
    if line == 'ts_long_flat':
        diag = recompute_ts_diagnostics(**kwargs)
        veto = _ts_veto(
            diag, kwargs.get('daily_net_returns', ()),
            kwargs.get('segments', ()),
            kwargs.get('accepted_net_returns', ()),
            kwargs.get('locked_direction', 1),
            kwargs.get('no_control_valid', True))
    elif line == 'cs_top_decile_long':
        diag = recompute_cs_diagnostics(**kwargs)
        veto = _cs_veto(
            diag, kwargs.get('rank_ic', ()),
            kwargs.get('segment_rank_ic', ()),
            kwargs.get('accepted_rank_ic', ()),
            kwargs.get('locked_direction', 1),
            kwargs.get('no_control_valid', True))
    else:
        raise SecondImplError(f'未知 L3 线：{line!r}')
    return {'line': line, 'diag_values': diag, 'veto': veto,
            'diag_missing': _missing_judge(line, diag)}


def _segment_reverse(segments: Sequence[Any], direction: int,
                     abs_floor: float) -> bool:
    for seg in segments:
        x = _finite(seg)
        if x.size < MIN_SEGMENT_WINDOWS:
            continue
        mean = float(x.mean())
        if not _opposite(x, direction) or abs(mean) < abs_floor:
            continue
        t, _ = _nw_t(x)
        se = abs(mean) / abs(t) if t else float('inf')
        if abs(mean) > 2.0 * se:
            return True
    return False


def _ts_veto(diag, daily_net_returns, segments, accepted_net_returns,
             direction, no_control_valid) -> list[str]:
    codes = []
    if _opposite(daily_net_returns, direction):
        codes.append('DIRECTION_FLIP')
    if _segment_reverse(segments, direction, 1e-4):
        codes.append('SEGMENT_REVERSE')
    item9 = diag.get('9_max_abs_corr', {})
    if item9.get('value') is not None and abs(item9['value']) > 0.7:
        codes.append('CORR_LIMIT')
    if not accepted_net_returns and not no_control_valid:
        codes.append('NO_CONTROL_INVALID')
    return codes


def _cs_veto(diag, rank_ic, segment_rank_ic, accepted_rank_ic,
             direction, no_control_valid) -> list[str]:
    codes = []
    if _opposite(rank_ic, direction):
        codes.append('DIRECTION_FLIP')
    if _segment_reverse(segment_rank_ic, direction, 0.02):
        codes.append('SEGMENT_REVERSE')
    item7 = diag.get('7_max_abs_corr', {})
    if item7.get('value') is not None and abs(item7['value']) > 0.7:
        codes.append('CORR_LIMIT')
    if not accepted_rank_ic and not no_control_valid:
        codes.append('NO_CONTROL_INVALID')
    return codes


# ---------------- 判定状态 ----------------

def recompute_classify(dsr, p, rejudged: bool = False,
                       reopen_first: bool = False,
                       data_insufficient: bool = False) -> str:
    """九状态判定中统计结论的独立复算。"""
    if data_insufficient:
        return 'DATA_INSUFFICIENT'
    if dsr is None:
        return 'ELIMINATED'
    if dsr >= 0.85 and p <= 0.05:
        return 'STATISTICAL_PASS'
    if reopen_first:
        return 'ELIMINATED'
    if rejudged:
        return 'ELIMINATED'
    if dsr >= 0.80:
        return 'SUSPENDED'
    return 'ELIMINATED'


__all__ = [
    'SecondImplError',
    'recompute_windows',
    'recompute_dsr',
    'recompute_two_stage_p',
    'recompute_ts_diagnostics',
    'recompute_cs_diagnostics',
    'recompute_diagnose',
    'recompute_classify',
]
