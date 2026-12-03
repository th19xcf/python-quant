#!/usr/bin/env python3
"""L3 单信号检验影子试运行（真实数据，择时线，单族单试验）。

标的：510050.SH（上证50ETF），数据 data/local_store/quotes/fund/sh/510050.SH.parquet
信号：日频 MA200 趋势，close_adj = close * hfq_factor；close_adj_t > MA200_t -> 1，否则 0；
      t 日收盘产生，t+1 日生效。
判定：全部阈值与状态迁移调用 tools/l3_judge_model.py，不另写判定逻辑。
本脚本只读数据，产物写在本目录。
"""
from __future__ import annotations

import hashlib
import json
import math
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import polars as pl
from scipy.stats import kurtosis, norm, skew

_p = Path(__file__).resolve()
while not (_p / "tools" / "l3_judge_model.py").exists():
    _p = _p.parent
ROOT = _p
sys.path.insert(0, str(ROOT))
from tools.l3_judge_model import (  # noqa: E402
    FamilyTable, LineageJudge, classify, mk,
)

OUT = Path(__file__).resolve().parent
ETF_CODE = sys.argv[1] if len(sys.argv) > 1 else "510050.SH"
MA_N = int(sys.argv[2]) if len(sys.argv) > 2 else 200
_sub = "sh" if ETF_CODE.endswith("SH") else "sz"
_cands = [ROOT / f"data/local_store/quotes/stock/{s}/{ETF_CODE}.parquet"
          for s in ("sh", "sz")]
_cands.append(ROOT / f"data/local_store/quotes/fund/{_sub}/{ETF_CODE}.parquet")
ETF = next(p for p in _cands if p.exists())

H = 21
COST_SIDE = 8.25e-4          # 单边 8.25bp
ANALYSIS_START = "2010-01-01"
SEG_BOUNDS = ("2015-12-31", "2020-12-31")
RESAMPLE_VERSION = "L3-RESAMPLE-v1"
EULER = 0.5772156649015329


# ---------------- 规范序列化 ----------------
def norm_floats(o):
    if isinstance(o, float):
        return float(f"{o:.12g}")
    if isinstance(o, dict):
        return {k: norm_floats(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [norm_floats(v) for v in o]
    return o


def canonical(o) -> str:
    return json.dumps(norm_floats(o), sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False)


def digest(o) -> str:
    return hashlib.sha256(canonical(o).encode("utf-8")).hexdigest()


# ---------------- DSR 核心（V1） ----------------
def dsr_core(sr: float, g3: float, g4: float, K: int, N: int, V: float):
    denom = 1.0 - g3 * sr + (g4 - 1.0) / 4.0 * sr * sr
    if denom <= 0 or K < 3:
        return None
    if N == 1:
        sr0 = 0.0
    else:
        sr0 = math.sqrt(V) * (
            (1.0 - EULER) * norm.ppf(1.0 - 1.0 / N)
            + EULER * norm.ppf(1.0 - 1.0 / (N * math.e)))
    z = (sr - sr0) * math.sqrt(K - 1) / math.sqrt(denom)
    return float(norm.cdf(z))


def dsr_from_windows(w: np.ndarray, N: int, V: float):
    w = w[np.isfinite(w)]
    K = w.size
    if K < 3:
        return None, None, None, K
    sd = float(np.std(w, ddof=1))
    if sd == 0:
        return None, None, None, K
    sr = float(np.mean(w) / sd)
    g3 = float(skew(w, bias=False))
    g4 = float(kurtosis(w, fisher=False, bias=False))
    return dsr_core(sr, g3, g4, K, N, V), sr, (g3, g4), K


def gate():
    """2.1 四行对拍 + N=1 零基准样例，容差 0.005。"""
    rows = [(210, 4, 0.66, 0.950), (210, 4, 0.51, 0.850),
            (210, 10, 0.79, 0.950), (210, 20, 0.87, 0.950)]
    out = []
    for K, N, ann, exp in rows:
        sr = ann / math.sqrt(252.0 / H)
        got = dsr_core(sr, 0.0, 3.0, K, N, 0.00509)
        out.append({"case": f"K={K},N={N},ann={ann}", "expected": exp,
                    "got": round(got, 6), "diff": round(abs(got - exp), 6),
                    "pass": abs(got - exp) <= 0.005})
    sr1 = 0.60 / math.sqrt(252.0 / H)
    got1 = dsr_core(sr1, 0.0, 3.0, 90, 1, 0.0)
    out.append({"case": "N=1,K=90,ann=0.60", "expected": 0.947587,
                "got": round(got1, 6), "diff": round(abs(got1 - 0.947587), 6),
                "pass": abs(got1 - 0.947587) <= 0.005})
    return out


# ---------------- 数据与信号 ----------------
def load_and_build():
    df = (pl.read_parquet(ETF).select(["date", "open", "close", "hfq_factor"])
          .sort("date"))
    df = df.with_columns(
        (pl.col("close") * pl.col("hfq_factor")).alias("close_adj"),
        (pl.col("open") * pl.col("hfq_factor")).alias("open_adj"))
    dates = [str(x) for x in df["date"].to_list()]
    close_adj = np.asarray(df["close_adj"], dtype=float)
    open_adj = np.asarray(df["open_adj"], dtype=float)
    # 原始数据校验：日期唯一、开盘价可用
    assert len(dates) == len(set(dates))
    assert np.all(np.isfinite(open_adj)) and np.all(open_adj > 0)
    ma = pl.Series("ma", close_adj).rolling_mean(window_size=MA_N).to_numpy()
    sig_all = np.where(np.isnan(ma), 0, (close_adj > ma).astype(int))
    # 分析样本起点（区间起点 open）
    i0 = next(i for i, d in enumerate(dates) if d >= ANALYSIS_START)
    n_int = len(dates) - 1 - i0            # 区间 j=[open j, open j+1]
    d = dates[i0:i0 + n_int]
    # 持仓区间收益：r[j] = open_adj[j+1]/open_adj[j]-1（t+1 开盘成交）
    r = open_adj[i0 + 1:i0 + 1 + n_int] / open_adj[i0:i0 + n_int] - 1.0
    # 区间 j 的持仓 = 前一交易日收盘信号 sig[j-1]
    p = np.empty(n_int, dtype=int)
    p[0] = int(sig_all[i0 - 1])
    p[1:] = sig_all[i0:i0 + n_int - 1]
    return d, r, p, dates[-1]


def net_daily(p, r):
    cost = np.zeros(len(p))
    cost[1:] = COST_SIDE * np.abs(np.diff(p))
    return p * r - cost, cost


def window_returns(net, h=H):
    K = len(net) // h
    wr = np.empty(K)
    for k in range(K):
        wr[k] = np.prod(1.0 + net[k * h:(k + 1) * h]) - 1.0
    return wr, K, len(net) - K * h


def assign_segments(start_dates, bounds=SEG_BOUNDS):
    seg = np.empty(len(start_dates), dtype=int)
    for i, d0 in enumerate(start_dates):
        seg[i] = 0 if d0 <= bounds[0] else (1 if d0 <= bounds[1] else 2)
    return seg


def nw_lag(K):
    if K < 50:
        return 1
    if K < 100:
        return 2
    if K < 200:
        return 3
    if K < 400:
        return 5
    if K < 1000:
        return 10
    return 20


def nw_se_mean(x, lag):
    x = np.asarray(x, float)
    x = x[np.isfinite(x)]
    n = x.size
    if n < 2:
        return float("nan")
    xc = x - x.mean()
    v = float(np.dot(xc, xc) / n)
    for l in range(1, lag + 1):
        if l >= n:
            break
        cov = float(np.dot(xc[l:], xc[:-l]) / n)
        v += 2.0 * (1.0 - l / (lag + 1.0)) * cov
    return math.sqrt(max(v, 0.0) / n)


# ---------------- 主流程 ----------------
def main():
    result = {"generated_at": datetime.now(timezone.utc).isoformat(),
              "etf": ETF_CODE, "ma_window": MA_N}

    gate_rows = gate()
    result["gate"] = gate_rows
    assert all(g["pass"] for g in gate_rows), "DSR 门禁未通过"

    dates, r, p, data_end = load_and_build()
    T_eff = len(dates)
    net, cost = net_daily(p, r)
    wr, K_full, tail_days = window_returns(net)
    win_start = [dates[k * H] for k in range(K_full)]
    seg = assign_segments(win_start)

    # 预注册
    formula_expr = (f"sma(close*hfq_factor,{MA_N});"
                    f"signal=(close*hfq_factor>sma)?1:0")
    formula_digest = hashlib.sha256(
        formula_expr.replace(" ", "").replace("\n", "").encode()).hexdigest()
    signal_definition = {
        "input_fields": ["close", "hfq_factor"],
        "lookback": MA_N, "lookback_unit": "trade_day",
        "lag": 1, "lag_unit": "trade_day",
        "transform_params": {
            "winsorize": "none", "winsorize_threshold": None,
            "standardize": "none", "missing": "drop",
            "formula_digest": formula_digest,
            "formula_canonicalizer_version": "L3-FORMULA-CANON-v1",
            "formula_digest_algorithm": "sha256",
            "formula_registry_version": "L3-FORMULA-REG-v1",
        },
    }
    spec = {
        "hold_period_h": H,
        "signal_definition": signal_definition,
        "ic_definition": (f"signal=1 当收盘后复权价高于最近{MA_N}日简单移动平均，"
                          "否则0；t日收盘产生，t+1日开盘执行"),
        "stock_universe": ETF_CODE,
        "nw_lag_rule": "A.3 按 K 查表",
        "n_groups": 1,
        "segment_splits": {"segment_rule": "default_three",
                           "boundary_1": SEG_BOUNDS[0],
                           "boundary_2": SEG_BOUNDS[1]},
        "nominal_portfolio": f"信号1满仓{ETF_CODE}，信号0空仓；不加杠杆不做空",
        "null_distribution": "A.2-2 择时循环平移，shift in [h, T_eff-h]",
        "exit_rules": "无退市；若退市按A.4.7",
        "etf_round_trip_bp": 16.5,
        "direction": "signal_1_long_positive",
        "v_rule": "V1 持有期/有效交易日数",
        "benchmark_definition": {
            "benchmark_code": "cash_0", "benchmark_return_type": "zero",
            "benchmark_weighting": "none", "benchmark_rebalance": "none",
            "benchmark_dividend": "none",
        },
    }
    spec_hash = digest(spec)
    family_fields = {"hypothesis_code": f"H-TREND-MA{MA_N}-{ETF_CODE}",
                     "signal_class": "择时", "asset_scope": ETF_CODE,
                     "horizon_bucket": "月频"}
    family_id = digest(family_fields)
    root = spec_hash[:12]
    lineage = hashlib.sha256(f"{root}|open-0".encode()).hexdigest()[:12]
    prereg = {"spec": spec, "spec_hash": spec_hash,
              "family_fields": family_fields, "family_id": family_id,
              "root_lineage_id": root, "lineage_id": lineage,
              "family_epoch": "epoch-1",
              "segment_snapshot": {
                  "T": T_eff, "segment_rule": "default_three",
                  "boundaries": list(SEG_BOUNDS)},
              "data_end": data_end}
    tag = f"{ETF_CODE}_MA{MA_N}"
    (OUT / f"preregistration_{tag}.json").write_text(
        json.dumps(prereg, ensure_ascii=False, indent=2), encoding="utf-8")

    # 族表：一条 ACTIVE trial，快照取 n_trials
    rec_at = "2026-12-03T09:00:00Z"
    snap_at = "2026-12-03T10:00:00Z"
    ft = FamilyTable(family_id, epoch="epoch-1",
                     records=[mk("trial", "t-001", family_id, "epoch-1",
                                 rec_at, spec=spec_hash, root=root,
                                 lin=lineage, status="ACTIVE")])
    snap = ft.snapshot(snap_at)
    n_trials = snap["n_trials"]

    # 实际 DSR（N=1，V1 未用）
    V1 = H / T_eff
    dsr, sr_w, (g3, g4), K = dsr_from_windows(wr, n_trials, V1)
    annual_sr = sr_w * math.sqrt(252.0 / H)
    # 分段
    K_seg = [int((seg == s).sum()) for s in range(3)]
    seg_ann = []
    for s in range(3):
        idx = np.where(seg == s)[0]
        ann = float(np.prod(1.0 + net[[i * H + j for i in idx
                                       for j in range(H)]]) ** (252.0 / (idx.size * H)) - 1) \
            if idx.size else float("nan")
        seg_ann.append(ann)

    # 经验 p：循环平移
    shifts_lo, shifts_hi = H, T_eff - H
    M = shifts_hi - shifts_lo + 1
    seed_hex = hashlib.sha256(
        f"{spec_hash}|{data_end}|{RESAMPLE_VERSION}".encode()).hexdigest()[:16]
    seed = int(seed_hex, 16)
    rng = np.random.Generator(np.random.Philox(key=seed))
    n_draw = 500 if M >= 500 else M
    chosen = rng.choice(M, size=n_draw, replace=False)
    shift_vals = [int(shifts_lo + x) for x in chosen]
    dsr_null = []
    for s in shift_vals:
        pp = np.roll(p, s)
        nn, _ = net_daily(pp, r)
        ww, _, _ = window_returns(nn)
        d, _, _, _ = dsr_from_windows(ww, n_trials, V1)
        dsr_null.append(d)
    dsr_null = np.array([x for x in dsr_null if x is not None])
    n_unique = int(dsr_null.size)
    n_beat = int((dsr_null >= dsr).sum())
    p_emp = (n_beat + 1) / (n_unique + 1)
    p_stage = "stage1-500"
    if 0.03 <= p_emp <= 0.07 and M > 500:
        extra = min(5000, M) - n_draw
        if extra > 0:
            chosen2 = rng.choice(np.setdiff1d(np.arange(M),
                                              chosen), size=extra,
                                 replace=False)
            for x in chosen2:
                s = int(shifts_lo + x)
                pp = np.roll(p, s)
                nn, _ = net_daily(pp, r)
                ww, _, _ = window_returns(nn)
                d, _, _, _ = dsr_from_windows(ww, n_trials, V1)
                if d is not None:
                    dsr_null = np.append(dsr_null, d)
            n_unique = int(dsr_null.size)
            n_beat = int((dsr_null >= dsr).sum())
            p_emp = (n_beat + 1) / (n_unique + 1)
            p_stage = "stage2-expanded"

    # 诊断 B.2
    equity = np.cumprod(1.0 + net)
    ann_net = float(equity[-1] ** (252.0 / T_eff) - 1.0)
    n_trans = int((np.abs(np.diff(p))).sum())
    years = T_eff / 252.0
    turnover_ann = n_trans / years
    breakeven = turnover_ann * COST_SIDE
    pos_days = net > 0
    win_rate = float(pos_days.mean())
    pl_ratio = float(net[pos_days].mean() / abs(net[~pos_days].mean())) \
        if (~pos_days).any() and net[~pos_days].mean() != 0 else float("nan")
    lag = nw_lag(K)
    se_mean = nw_se_mean(net, lag)
    nw_t = float(net.mean() / se_mean) if se_mean and se_mean > 0 else float("nan")
    peak = np.maximum.accumulate(equity)
    dd = equity / peak - 1.0
    max_dd = float(dd.min())
    trough = int(dd.argmin())
    recov = None
    for i in range(trough, T_eff):
        if equity[i] >= peak[trough]:
            recov = i - trough
            break
    years_pos = {}
    yr = np.array([int(d[:4]) for d in dates])
    for y in sorted(set(yr.tolist())):
        idx = np.where(yr == y)[0]
        years_pos[y] = float(np.prod(1.0 + net[idx]) - 1.0)
    pos_year_ratio = sum(1 for v in years_pos.values() if v > 0) / len(years_pos)
    hold_ratio = float(p.mean())

    # 硬否决
    mean_ret = float(net.mean())
    seg_daily = []
    for s in range(3):
        idx = np.where(seg == s)[0]
        seg_daily.append(np.array([net[i * H + j] for i in idx
                                   for j in range(H)])
                         if idx.size else np.array([]))
    seg_mean = [float(x.mean()) if x.size else float("nan") for x in seg_daily]
    seg_reverse = []
    for s in range(3):
        dd_seg = seg_daily[s]
        if K_seg[s] < 30 or dd_seg.size < 2:
            continue
        m = seg_mean[s]
        se_s = nw_se_mean(dd_seg, nw_lag(K_seg[s]))
        hit = (m < 0 and abs(m) >= 1e-4 and abs(m) > 2 * se_s)
        if hit:
            seg_reverse.append(s)
    veto = {"direction_flip": bool(mean_ret < 0),
            "segment_reverse": seg_reverse,
            "correlation": "无对照（已接受清单为空，判定时点前无已接受信号）",
            "invalid_no_control": False}

    # 数据充足性
    void_ratio = 0.0
    data_state = "充足" if (min(K_seg) >= 30 and void_ratio <= 0.30
                          and T_eff >= 90 * H and M >= 1) else "数据不足"

    diag = {
        "annualized_net_return": ann_net,
        "cost_breakeven_annual": breakeven,
        "win_rate": win_rate,
        "profit_loss_ratio": pl_ratio,
        "nw_t_daily_mean": nw_t,
        "nw_lag": lag,
        "segment_annualized_net_return": seg_ann,
        "positive_year_ratio": pos_year_ratio,
        "annualized_side_turnover": turnover_ann,
        "max_drawdown": max_dd,
        "max_drawdown_recovery_days": recov,
        "correlation_max_abs": "无对照",
        "holding_day_ratio": hold_ratio,
        "K": K, "K_void": 0, "M": M,
    }
    diag_missing = []

    # 判定（用 l3_judge_model）
    if data_state != "充足":
        outcome = "DATA_INSUFFICIENT"
    elif veto["direction_flip"] or veto["segment_reverse"] or veto["invalid_no_control"]:
        outcome = "ELIMINATED"
    else:
        outcome = classify(dsr, p_emp)

    judge = LineageJudge(root, spec_hash, lineage, start_seq=0)
    t1 = "2026-12-03T10:05:00Z"
    judge.first(outcome, t1)
    chain = [dict(judge.view(snap))]
    rejudged = False
    if outcome == "STATISTICAL_PASS":
        judge.move("PENDING_REVIEW", "await_manual_review", "2026-12-03T10:06:00Z")
        chain.append(dict(judge.view(snap)))
    elif outcome == "SUSPENDED":
        out2 = classify(dsr, p_emp, rejudged=True)
        judge.rejudge(out2, "2026-12-03T10:07:00Z")
        chain.append(dict(judge.view(snap)))
        rejudged = True

    evidence = {
        "root_lineage_id": root, "lineage_id": lineage,
        "parent_lineage_id": "", "family_id": family_id,
        "family_epoch": "epoch-1",
        "epoch_membership": snap["epoch_membership"],
        "epoch_membership_hash": snap["epoch_membership_hash"],
        "family_snapshot_hash": snap["family_snapshot_hash"],
        "family_snapshot_at": snap["family_snapshot_at"],
        "family_snapshot_head": snap["family_snapshot_head"],
        "judge_seq": judge.seq, "rerun_index": judge.rerun,
        "state": judge.state,
        "state_change": judge.changes,
        "spec_hash": spec_hash, "threshold_version": "L3-2026-12-03",
        "DSR": dsr, "n_trials": n_trials, "stat": "DSR",
        "p_empirical": p_emp, "p_stage": p_stage,
        "B": n_draw, "B_final": n_unique,
        "epoch_valid_record_ids": snap["epoch_valid_record_ids"],
        "epoch_excluded_records": snap["epoch_excluded_records"],
        "n_trials_breakdown": snap["n_trials_breakdown"],
        "rng_algorithm": "philox-4x32-10", "rng_version": "v1",
        "rng_seed": seed, "resample_version": RESAMPLE_VERSION,
        "n_unique_null_samples": n_unique, "n_duplicate_null_samples": 0,
        "p_expand_blocked": bool(M < 5000 and p_stage == "stage2-expanded"),
        "data_end": data_end, "segment_rule": "default_three",
        "segment_boundaries": list(SEG_BOUNDS),
        "segment_snapshot": prereg["segment_snapshot"],
        "segment_actual": {"K_seg": K_seg,
                           "segment_annualized_net_return": seg_ann},
        "K": K, "K_full": K_full, "K_void": 0, "K_void_ratio": void_ratio,
        "K_seg": K_seg, "K_void_seg": [0, 0, 0], "T_eff": T_eff,
        "tail_days": tail_days, "h": H, "shift_count": M,
        "signal_definition": signal_definition,
        "formula_canonicalizer_version": "L3-FORMULA-CANON-v1",
        "formula_digest_algorithm": "sha256",
        "formula_registry_version": "L3-FORMULA-REG-v1",
        "direction": "signal_1_long_positive",
        "nw_lag": lag, "v_rule": "V1", "null_distribution":
            "A.2-2 circular shift",
        "execution_rule": "t日收盘信号，t+1日开盘成交；区间收益按open_adj开盘到开盘",
        "cost_model": "ETF单边8.25bp，按实际状态转换逐次扣",
        "turnover_model": "按实际买卖逐次累计",
        "benchmark_definition": spec["benchmark_definition"],
        "benchmark_sensitivity": "未接线",
        "benchmark_cost_treatment": "gross",
        "cash_return_main": 0.0, "cash_return_sensitivity": "未接线",
        "cash_return_sensitivity_source": "未接线",
        "group_boundary_rule": "not_applicable", "target_turnover":
            turnover_ann, "actual_turnover": turnover_ann, "turnover_gap": 0.0,
        "unfilled_orders": 0, "cash_reconciliation": "见 net_daily 逐日记账",
        "price_source": str(ETF.relative_to(ROOT)).replace("\\", "/"),
        "adjustment_audit": "close*hfq_factor 用于信号，open*hfq_factor 用于区间收益；hfq 为点时后复权因子",
        "veto": veto, "diag_missing": diag_missing, "diag_values": diag,
        "accepted_list_hash": "empty:high_watermark=0",
        "dsr_25bp": None, "dsr_zero_recovery": None,
        "dsr_cash_sensitivity": None,
        "delisting_recovery_rule": "A.4.7", "delisting_recovery_basis": "不适用",
        "delisting_price_rule": "不适用", "st_source": "不适用",
        "uncomputable_reason": "", "data_state": data_state,
        "family_status": "OPEN", "approval_id": "", "approval_digest": "",
        "approved_at": "", "manual_review": "影子运行未复核",
        "review_reason_code": "", "review_reason_detail": "",
        "fix_scope": "", "reopen_index": 0,
    }

    result.update({
        "spec_hash": spec_hash, "family_id": family_id,
        "root_lineage_id": root, "lineage_id": lineage,
        "data_end": data_end, "T_eff": T_eff, "K": K,
        "K_full": K_full, "tail_days": tail_days, "K_seg": K_seg,
        "M": M, "V1": V1, "annualized_net_sharpe": annual_sr,
        "DSR": dsr, "p_empirical": p_emp, "p_stage": p_stage,
        "n_unique_null_samples": n_unique, "rng_seed": seed_hex,
        "diag": diag, "veto": veto, "data_state": data_state,
        "first_outcome": outcome, "rejudged": rejudged,
        "judge_chain": chain, "evidence": evidence,
    })
    (OUT / f"run_result_{tag}.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8")

    print(json.dumps({
        "gate_pass": all(g["pass"] for g in gate_rows),
        "data_end": data_end, "T_eff": T_eff, "K": K, "K_seg": K_seg,
        "tail_days": tail_days, "M": M, "V1": round(V1, 8),
        "annualized_net_sharpe": round(annual_sr, 4),
        "DSR": None if dsr is None else round(dsr, 6),
        "p_empirical": round(p_emp, 6), "p_stage": p_stage,
        "n_unique_null_samples": n_unique,
        "data_state": data_state, "first_outcome": outcome,
        "judge_seq": judge.seq, "rerun_index": judge.rerun,
        "final_state": judge.state,
        "state_change": [(c["from"], c["to"]) for c in judge.changes],
        "n_trials": n_trials,
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
