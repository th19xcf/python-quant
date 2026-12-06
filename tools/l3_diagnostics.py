#!/usr/bin/env python3
# [LEGACY] P2-1 登记：内部诊断模块，无命令行入口，不单独对外提供入口。
"""L3 两条线的十项诊断、硬否决与诊断缺项判定。

标准来源：docs/回测验收阶梯_L3_单信号检验标准.md §2.4（横截面十项）、
§2.5（一票否决）、附录 B.2/B.3（择时十项与否决）。
阈值只从 ``l3_thresholds_ts`` / ``l3_thresholds_cs`` 读取，本模块不写死数值；
两条线的阈值模块互不 import，保证物理隔离。

只做纯计算：输入为已按标准口径算好的日/期序列，不读数据、不改状态。
"""
from __future__ import annotations

import math

import numpy as np
from scipy.stats import spearmanr

from tools import l3_thresholds_cs as cs
from tools import l3_thresholds_ts as ts

TRADING_DAYS = 252


def _clean(values):
    x = np.asarray(list(values), dtype=float)
    return x[np.isfinite(x)]


def _ok(value, **extra):
    row = {"value": float(value), "status": "ok"}
    row.update(extra)
    return row


def _unest(reason):
    return {"value": None, "status": "unestimable", "reason": reason}


def _symbols(values):
    x = _clean(values)
    if x.size == 0:
        return 0
    m = float(x.mean())
    return 0 if m == 0 else (1 if m > 0 else -1)


def _opposite(values, direction):
    """均值为零不算方向相反。"""
    s = _symbols(values)
    return s != 0 and s != direction


def nw_t(values, lag=None):
    """均值的 Newey-West t 与所用滞后；样本不足返回 ``(None, lag)``。"""
    x = _clean(values)
    n = x.size
    if n < 3:
        return None, None
    if lag is None:
        lag = max(0, int(math.floor(4.0 * (n / 100.0) ** (2.0 / 9.0))))
    e = x - x.mean()
    lrv = 0.0
    for k in range(lag + 1):
        w = 1.0 - k / (lag + 1.0)
        g = float(np.dot(e[k:], e[:n - k]) / n)
        lrv += w * g if k == 0 else 2.0 * w * g
    if lrv <= 0:
        return None, lag
    return float(x.mean() / math.sqrt(lrv / n)), lag


def annualized_return(daily_returns):
    """把「以初始资金为分母」的日净收益算术累加后年化。

    该序列不是权益相对收益（``net=(PnL−成本)/初始资金``），跨日不可再用
    ``Π(1+x)`` 复利，否则会多出二阶交叉项；正确累计是 ``1+Σx``。
    """
    x = _clean(daily_returns)
    if x.size == 0:
        return None
    total = 1.0 + float(x.sum())
    if total <= 0:
        return -1.0
    return float(total ** (TRADING_DAYS / x.size) - 1.0)


def max_drawdown(daily_returns):
    """按算术累加净值计算最大回撤与恢复天数。

    输入为「以初始资金为分母」的日净收益，净值应为 ``1+Σx``（不是
    ``Π(1+x)``）；后者是错误复利，会把回撤系统性做浅。
    """
    x = _clean(daily_returns)
    if x.size == 0:
        return None, None
    nav = 1.0 + np.cumsum(x)
    peak = np.maximum.accumulate(nav)
    dd = nav / peak - 1.0
    trough = int(np.argmin(dd))
    peak_idx = int(np.argmax(nav[:trough + 1]))
    recovery = None
    for i in range(trough + 1, nav.size):
        if nav[i] >= nav[peak_idx]:
            recovery = i - trough
            break
    return float(dd[trough]), recovery


def _year_positive_ratio(dates, returns):
    if not dates:
        return None
    buckets: dict[str, list[float]] = {}
    for d, r in zip(dates, returns, strict=False):
        if np.isfinite(r):
            buckets.setdefault(str(d)[:4], []).append(float(r))
    if not buckets:
        return None
    positive = sum(1 for v in buckets.values()
                   if float(np.asarray(v).sum()) > 0)
    return positive / len(buckets)


def _max_abs_corr(series, others):
    x = _clean(series)
    best = None
    for other in others:
        y = _clean(other)
        n = min(x.size, y.size)
        if n < 3:
            continue
        a, b = x[-n:], y[-n:]
        if a.std() == 0 or b.std() == 0:
            continue
        rho = abs(float(np.corrcoef(a, b)[0, 1]))
        best = rho if best is None else max(best, rho)
    return best


# ---------------- 择时线 ----------------

def ts_diagnostics(*, daily_net_returns, position, dates=None, n_years=None,
                   turnover_events=0, one_way_cost=0.0, segments=(),
                   accepted_net_returns=(), n_windows=None,
                   n_void_windows=0, shift_count=None):
    """返回附录 B.2 的十项诊断；报类不可估计时带原因。"""
    r = _clean(daily_net_returns)
    pos = np.asarray(list(position), dtype=float)
    out = {}
    ann = annualized_return(r)
    out["1_annualized_net_return"] = (
        _ok(ann) if ann is not None else _unest("样本为空"))
    if n_years is None and r.size:
        n_years = r.size / TRADING_DAYS
    if n_years and n_years > 0:
        turnover = turnover_events / n_years
        out["2_breakeven_annual_return"] = _ok(turnover * one_way_cost)
        out["7_annual_one_way_turnover"] = _ok(turnover)
    else:
        out["2_breakeven_annual_return"] = _unest("样本年数为空")
        out["7_annual_one_way_turnover"] = _unest("样本年数为空")

    if r.size:
        wins = r[r > 0]
        losses = r[r < 0]
        ratio = (float(wins.mean() / abs(losses.mean()))
                 if wins.size and losses.size and losses.mean() != 0 else None)
        out["3_win_rate_profit_loss"] = _ok(
            wins.size / r.size,
            profit_loss_ratio=ratio,
            profit_loss_status="ok" if ratio is not None else "unestimable",
        )
    else:
        out["3_win_rate_profit_loss"] = _unest("样本为空")

    if r.size >= ts.MIN_NW_DAYS:
        t, lag = nw_t(r)
        out["4_nw_t"] = (_ok(t, lag=lag) if t is not None
                         else _unest("长期方差非正"))
    else:
        out["4_nw_t"] = _unest(f"有效日少于 {ts.MIN_NW_DAYS}")

    signs = [_symbols(seg) for seg in segments]
    short = [i for i, seg in enumerate(segments)
             if _clean(seg).size < ts.MIN_SEGMENT_WINDOWS]
    if not segments:
        out["5_segment_signs"] = _unest("未提供分段")
    elif short:
        out["5_segment_signs"] = {
            "value": None, "status": "data_insufficient",
            "reason": f"段 {short} 窗口少于 {ts.MIN_SEGMENT_WINDOWS}",
            "signs": signs,
        }
    else:
        out["5_segment_signs"] = _ok(0, signs=signs)

    year_ratio = _year_positive_ratio(dates, r)
    out["6_year_positive_ratio"] = (
        _ok(year_ratio) if year_ratio is not None else _unest("缺少日期"))

    mdd, recovery = max_drawdown(r)
    out["8_max_drawdown_recovery"] = (
        _ok(mdd, recovery_days=recovery) if mdd is not None
        else _unest("样本为空"))

    if accepted_net_returns:
        rho = _max_abs_corr(r, accepted_net_returns)
        out["9_max_abs_corr"] = (
            _ok(rho) if rho is not None else _unest("相关系数不可计算"))
    else:
        out["9_max_abs_corr"] = {"value": None, "status": "no_control",
                                 "reason": "已接受清单为空"}

    hold = float((pos > 0).mean()) if pos.size else None
    out["10_holding_days_windows"] = (
        _ok(hold or 0.0, n_windows=n_windows, n_void_windows=n_void_windows,
            shift_count=shift_count)
        if hold is not None else _unest("仓位序列为空"))
    return out


def ts_hard_veto(*, diag, daily_net_returns, segments=(), locked_direction=1,
                 accepted_net_returns=(), no_control_valid=True):
    """附录 B.3：方向翻转、分段反向、相关性超限、无效「无对照」。"""
    codes = []
    if _opposite(daily_net_returns, locked_direction):
        codes.append("DIRECTION_FLIP")
    for seg in segments:
        x = _clean(seg)
        if x.size < ts.MIN_SEGMENT_WINDOWS:
            continue
        mean = float(x.mean())
        if _opposite(x, locked_direction) and abs(mean) >= ts.SEGMENT_MIN_ABS_DAILY_EXCESS:
            t, _ = nw_t(x)
            se = abs(mean) / abs(t) if t else float("inf")
            if abs(mean) > ts.SEGMENT_NW_MULT * se:
                codes.append("SEGMENT_REVERSE")
                break
    item9 = diag.get("9_max_abs_corr", {})
    if item9.get("value") is not None and abs(item9["value"]) > ts.CORR_MAX:
        codes.append("CORR_LIMIT")
    if not accepted_net_returns and not no_control_valid:
        codes.append("NO_CONTROL_INVALID")
    return codes


# ---------------- 横截面线 ----------------

def _block_icir(rank_ic):
    x = _clean(rank_ic)
    if x.size < cs.MIN_IC_WINDOWS:
        return None
    blocks = np.array_split(x, 12)
    means = np.array([b.mean() for b in blocks])
    sd = float(means.std(ddof=1))
    if sd == 0:
        return None
    point = float(means.mean() / sd)
    ci = 1.96 * sd / math.sqrt(len(means))
    return {"blocks": [float(v) for v in means], "icir": point,
            "ci95": [float(means.mean() - ci), float(means.mean() + ci)]}


def _breakeven_ic(rank_ic, long_excess, cost):
    x = _clean(rank_ic)
    if x.size < cs.MIN_REBALANCE_DAYS:
        return _unest(f"有效调仓日少于 {cs.MIN_REBALANCE_DAYS}")
    y = np.asarray(list(long_excess), dtype=float)
    c = np.asarray(list(cost), dtype=float)
    mask = np.isfinite(y) & np.isfinite(c)
    if mask.sum() < cs.MIN_REBALANCE_DAYS:
        return _unest(f"有效调仓日少于 {cs.MIN_REBALANCE_DAYS}")
    slope, intercept = np.polyfit(x[mask], y[mask], 1)
    if slope <= 0:
        return _unest("斜率不为正")
    return _ok((float(c[mask].mean()) - float(intercept)) / float(slope))


def _half_life(ic_by_lag):
    values = np.asarray(list(ic_by_lag), dtype=float)
    if values.size < 2 or not np.all(np.isfinite(values)):
        return _unest("滞后序列不足")
    if np.any(values <= 0):
        return _unest("IC 非正，无法对数拟合")
    lags = np.arange(values.size)
    slope = float(np.polyfit(lags, np.log(values), 1)[0])
    if slope >= 0:
        return _unest("拟合不收敛")
    return _ok(-math.log(2.0) / slope)


def cs_diagnostics(*, rank_ic, long_excess, cost, decile_annual_net_excess,
                   year_net_excess=None, segment_rank_ic=(),
                   ic_by_lag=None, accepted_rank_ic=(), stock_counts,
                   weights=(), n_windows=None, n_void_windows=0):
    """返回 §2.4.1 的十项诊断。"""
    r = _clean(rank_ic)
    out = {}
    mean_ic = float(r.mean()) if r.size else None
    out["1_rank_ic_mean"] = (
        _ok(mean_ic, breakeven_ic=_breakeven_ic(r, long_excess, cost))
        if mean_ic is not None else _unest("RankIC 为空"))

    block = _block_icir(r)
    if block is None:
        out["2_icir_nw_t"] = _unest(f"有效 RankIC 少于 {cs.MIN_IC_WINDOWS} 或方差为 0")
    else:
        t, lag = nw_t(r)
        out["2_icir_nw_t"] = _ok(block["icir"], blocks=block["blocks"],
                                 ci95=block["ci95"], nw_t=t, lag=lag)

    deciles = np.asarray(list(decile_annual_net_excess), dtype=float)
    if deciles.size != 10:
        out["3_monotonicity"] = _unest("十组收益不完整")
    else:
        rho = spearmanr(np.arange(1, 11), deciles).statistic
        out["3_monotonicity"] = _ok(float(rho), deciles=[float(v) for v in deciles])

    if year_net_excess:
        positive = sum(1 for v in year_net_excess if v > 0)
        out["4_year_positive_ratio"] = _ok(positive / len(year_net_excess))
    else:
        out["4_year_positive_ratio"] = _unest("缺少分年收益")

    signs = [_symbols(seg) for seg in segment_rank_ic]
    short = [i for i, seg in enumerate(segment_rank_ic)
             if _clean(seg).size < cs.MIN_SEGMENT_WINDOWS]
    if not segment_rank_ic:
        out["5_segment_signs"] = _unest("未提供分段")
    elif short:
        out["5_segment_signs"] = {
            "value": None, "status": "data_insufficient",
            "reason": f"段 {short} 窗口少于 {cs.MIN_SEGMENT_WINDOWS}",
            "signs": signs,
        }
    else:
        out["5_segment_signs"] = _ok(0, signs=signs)

    if ic_by_lag is None:
        out["6_ic_half_life"] = _unest("未提供滞后 IC")
    else:
        out["6_ic_half_life"] = _half_life(ic_by_lag)

    if accepted_rank_ic:
        rho = _max_abs_corr(r, accepted_rank_ic)
        out["7_max_abs_corr"] = (
            _ok(rho) if rho is not None else _unest("相关系数不可计算"))
    else:
        out["7_max_abs_corr"] = {"value": None, "status": "no_control",
                                 "reason": "已接受清单为空"}

    counts = _clean(stock_counts)
    if counts.size:
        pct = np.percentile(counts, [5, 25, 50, 75, 95])
        out["8_count_percentiles"] = _ok(
            float(pct[2]), percentiles=[float(v) for v in pct])
    else:
        out["8_count_percentiles"] = _unest("截面股票数为空")

    out["9_windows"] = _ok(n_windows or 0, n_windows=n_windows,
                           n_void_windows=n_void_windows)

    flat = np.concatenate([np.asarray(list(w), dtype=float) for w in weights]) \
        if len(weights) else np.array([])
    flat = flat[np.isfinite(flat)]
    out["10_weight_p95"] = (_ok(float(np.percentile(flat, 95)))
                            if flat.size else _unest("权重为空"))
    return out


def cs_hard_veto(*, diag, rank_ic, segment_rank_ic=(), locked_direction=1,
                 accepted_rank_ic=(), no_control_valid=True):
    """§2.5：方向翻转、分段反向显著、相关性超限、无效「无对照」。"""
    codes = []
    if _opposite(rank_ic, locked_direction):
        codes.append("DIRECTION_FLIP")
    for seg in segment_rank_ic:
        x = _clean(seg)
        if x.size < cs.MIN_SEGMENT_WINDOWS:
            continue
        mean = float(x.mean())
        if (_opposite(x, locked_direction)
                and abs(mean) >= cs.SEGMENT_MIN_ABS_RANK_IC):
            t, _ = nw_t(x)
            se = abs(mean) / abs(t) if t else float("inf")
            if abs(mean) > cs.SEGMENT_NW_MULT * se:
                codes.append("SEGMENT_REVERSE")
                break
    item7 = diag.get("7_max_abs_corr", {})
    if item7.get("value") is not None and abs(item7["value"]) > cs.CORR_MAX:
        codes.append("CORR_LIMIT")
    if not accepted_rank_ic and not no_control_valid:
        codes.append("NO_CONTROL_INVALID")
    return codes


#: 判类诊断（缺项即淘汰）；其余为报类，允许「不可估计 + 原因」。
JUDGE_ITEMS = {
    "ts_long_flat": ("1_annualized_net_return", "2_breakeven_annual_return",
                     "3_win_rate_profit_loss", "6_year_positive_ratio",
                     "7_annual_one_way_turnover", "8_max_drawdown_recovery",
                     "9_max_abs_corr", "10_holding_days_windows"),
    "cs_top_decile_long": ("1_rank_ic_mean", "3_monotonicity",
                           "4_year_positive_ratio", "7_max_abs_corr",
                           "8_count_percentiles", "9_windows",
                           "10_weight_p95"),
}


def missing_judge_items(line, diag):
    """返回判类诊断中缺失或无数值的项；报类不可估计不算缺项。"""
    missing = []
    for key in JUDGE_ITEMS[line]:
        row = diag.get(key, {})
        if row.get("value") is None:
            missing.append(key)
    return missing


def diagnose(line, **kwargs):
    # 控制参数只服务否决判定，不能透传给十项诊断函数（签名不含这两项）。
    locked_direction = kwargs.pop("locked_direction", 1)
    no_control_valid = kwargs.pop("no_control_valid", True)
    if line == ts.LINE:
        diag = ts_diagnostics(**kwargs)
        veto = ts_hard_veto(
            diag=diag,
            daily_net_returns=kwargs.get("daily_net_returns", ()),
            segments=kwargs.get("segments", ()),
            accepted_net_returns=kwargs.get("accepted_net_returns", ()),
            locked_direction=locked_direction,
            no_control_valid=no_control_valid)
    elif line == cs.LINE:
        diag = cs_diagnostics(**kwargs)
        veto = cs_hard_veto(
            diag=diag,
            rank_ic=kwargs.get("rank_ic", ()),
            segment_rank_ic=kwargs.get("segment_rank_ic", ()),
            accepted_rank_ic=kwargs.get("accepted_rank_ic", ()),
            locked_direction=locked_direction,
            no_control_valid=no_control_valid)
    else:
        raise ValueError(f"未知 L3 线: {line}")
    return {"line": line, "diag_values": diag, "veto": veto,
            "diag_missing": missing_judge_items(line, diag)}
