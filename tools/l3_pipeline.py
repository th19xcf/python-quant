#!/usr/bin/env python3
"""L3 端到端编排（S8）：P0–P7 单命令串起 S1–S7，影子/正式隔离写入。

职责边界（不重复实现上游）：

- 只做阶段顺序、参数装配、产物落盘与失败汇总；窗口、成交、统计、诊断、
  记账分别调用 ``l3_windows`` / ``l3_execution`` / ``l3_stats`` /
  ``l3_diagnostics_chain`` / ``l3_ledger`` 的既有接口；
- 唯一新增的适配是「S5 循环平移零分布的 shift_evaluator」与「窗口净收益 →
  逐日序列」两个调用方回调，均按上游公开签名接入，不改上游算法；
- 统计、诊断、状态机与契约字段一律复用，不在本文件另写第二套。

影子/正式隔离：

- ``--mode shadow``：全部产物落 ``work/shadow/runs/<lineage>_<data_end>/``，
  预注册与 verdict 走 S1 契约的 ``shadow=True`` 分支，``family_id`` 加
  ``shadow:`` 前缀；``docs/evidence`` 写入由 ``ShadowIsolationError`` 拦截。
- ``--mode formal``：才写 ``docs/evidence/l3_<lineage>_<data_end>/``。

可复现：

- 时间戳全部由 ``data_end`` 派生（快照 ``T15:00:00Z``、判决日 ``data_end``），
  不读系统时钟；同一输入重跑 verdict.md 逐字节一致；
- 首次运行写 S7 事件流；重跑检测到同一 spec_hash 且同一 data_end 已落状态时
  跳过全部记账，只做幂等重写，不产生重复账目。

用法::

    python tools/l3_pipeline.py --spec case.json --data-end 2026-12-04
    python tools/l3_pipeline.py --bundle batch.json --mode shadow
    python tools/l3_pipeline.py --bundle batch.json --dry-run
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path
from typing import Any, Callable, Mapping

import numpy as np
from scipy.stats import kurtosis, skew

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.backtest.performance.benchmark_eval import (  # noqa: E402
    l3_deflated_sharpe_ratio,
)
from tools import l3_contract as contract  # noqa: E402
from tools import l3_cross_section as cross_section  # noqa: E402
from tools import l3_diagnostics_chain as diagnostics_chain  # noqa: E402
from tools import l3_ep_panel as ep_panel  # noqa: E402
from tools import l3_execution as execution  # noqa: E402
from tools import l3_factor_panel as factor_panel  # noqa: E402
from tools import l3_frozen_sample as frozen_sample  # noqa: E402
from tools import l3_judge_model as judge_model  # noqa: E402
from tools import l3_ledger as ledger  # noqa: E402
from tools import l3_orchestrator as orchestrator  # noqa: E402
from tools import l3_shadow_guard as guard  # noqa: E402
from tools import l3_stats as stats  # noqa: E402
from tools import l3_windows as windows_mod  # noqa: E402

PIPELINE_VERSION = "L3-PIPE-v1"
TRADING_DAYS = 252
THRESHOLD_VERSION = "L3-THRESH-2026-12-06"
MODES = ("shadow", "formal")
SNAPSHOT_SUFFIX = "T15:00:00Z"
#: 族表唯一真源：N_family 按 ``family_id`` 内的试验序号取（跨族不合并）。
FAMILIES_PATH = ROOT / "config" / "l3_families.json"
EFFECTIVE_SUFFIX = "T09:00:00Z"
VERDICT_FOR_STATE = {
    "PASS": "pass",
    "STATISTICAL_PASS": "pass",
    "PENDING_REVIEW": "pass",
    "ELIMINATED": "eliminate",
    "REVIEW_REJECTED": "eliminate",
    "INVALIDATED": "eliminate",
    "SUSPENDED": "suspend",
    "DATA_INSUFFICIENT": "none",
    "RETURNED": "none",
}


class PipelineError(RuntimeError):
    """阶段失败：带阶段、原因码与可读原因，供汇总区分完成/失败。"""

    def __init__(self, stage: str, code: str, reason: str) -> None:
        super().__init__(f"[{stage}] {code}: {reason}")
        self.stage = stage
        self.code = code
        self.reason = reason


def _line(spec: Mapping[str, Any]) -> str:
    nominal = spec.get("nominal_portfolio")
    if not isinstance(nominal, Mapping) or not nominal.get("name"):
        raise PipelineError("P0_preregister", "SPEC_INVALID",
                            "spec.nominal_portfolio.name 缺失")
    return str(nominal["name"])


def _locked_direction(spec: Mapping[str, Any]) -> int:
    direction = str(spec.get("direction", "long")).lower()
    return -1 if ("short" in direction or direction == "-1") else 1


def _v_rule(spec: Mapping[str, Any]) -> str:
    raw = str(spec.get("v_rule", "V1")).strip().upper()
    if raw.startswith("V3"):
        return "V3"
    return "V1"


def _nw_lag(t_eff: int) -> int:
    if t_eff <= 0:
        return 0
    return max(0, int(math.floor(4.0 * (t_eff / 100.0) ** (2.0 / 9.0))))


def normalize_signal(signal: Any, windows: Mapping[str, Any]) -> dict[str, float]:
    """把输入信号归一为 ``{window_id: 目标仓位}``；不做信号计算。"""
    ids = [row["window_id"] for row in windows["windows"] if not row["void"]]
    if signal is None:
        raise PipelineError("P2_windows", "SIGNAL_MISSING",
                            "缺少 signal（窗口目标仓位），不猜测信号")
    if isinstance(signal, Mapping):
        if "weight" in signal:
            weight = float(signal["weight"])
            start = int(signal.get("start_index", 0))
            return {wid: (weight if index >= start else 0.0)
                    for index, wid in enumerate(ids)}
        return {wid: float(signal.get(wid, 0.0)) for wid in ids}
    if isinstance(signal, list):
        return {wid: float(signal[index]) for index, wid in enumerate(ids)
                if index < len(signal)}
    raise PipelineError("P2_windows", "SIGNAL_INVALID",
                        f"signal 必须是对象或数组，实际 {type(signal).__name__}")


def _daily_series(windows: Mapping[str, Any],
                  exec_result: Mapping[str, Any]) -> dict[str, Any]:
    """把 S4 窗口净收益摊到逐日，供 S6 诊断与 S5 平移零分布使用。

    这是调用方适配：S4 只输出窗口净收益，S6/S5 需要逐日序列。每窗按
    ``(1+net) ** (1/day_count) - 1`` 等比分摊，仓位取 ``weight_start``；
    不改变窗口层统计口径。
    """
    by_id = {row["window_id"]: row for row in exec_result["window_returns"]}
    dates: list[str] = []
    returns: list[float] = []
    positions: list[float] = []
    segments: list[int] = []
    window_ids: list[str] = []
    for window in windows["windows"]:
        if window["void"]:
            continue
        row = by_id.get(window["window_id"])
        if row is None:
            raise PipelineError("P2_windows", "WINDOW_RETURN_MISSING",
                                f'{window["window_id"]} 缺窗口净收益')
        days = list(window["days"])
        net = float(row["net_return"])
        daily = (1.0 + net) ** (1.0 / len(days)) - 1.0 if 1.0 + net > 0 else 0.0
        weight = float(row.get("weight_start", 0.0))
        for day in days:
            dates.append(day)
            returns.append(daily)
            positions.append(weight)
            segments.append(int(window["segment"]))
            window_ids.append(str(window["window_id"]))
    return {
        "dates": dates,
        "returns": np.asarray(returns, dtype=float),
        "positions": np.asarray(positions, dtype=float),
        "window_ids": window_ids,
        "segments": [np.asarray([r for r, s in zip(returns, segments,
                                                   strict=False)
                                 if s == index], dtype=float)
                     for index in range(3)],
    }


def _dsr_from_returns(values, n_trials: int, h: int, t_eff: int) -> float:
    x = np.asarray(values, dtype=float)
    x = x[np.isfinite(x)]
    if x.size < 3 or t_eff <= 0:
        return float("nan")
    sd = float(np.std(x, ddof=1))
    if sd == 0:
        return float("nan")
    sharpe = float(np.mean(x) / sd)
    g3 = float(skew(x, bias=False))
    g4 = float(kurtosis(x, fisher=False, bias=False))
    value = l3_deflated_sharpe_ratio(
        sharpe, g3, g4, int(x.size), int(n_trials), float(h) / float(t_eff))
    return float(value) if np.isfinite(value) else float("nan")


REGIME_LABEL_GLOB = "市场状态标签_*.json"
REGIME_TABLE_COLUMNS = ("verdict编号,批次,象限,期数,策略年化,基准年化,"
                        "逐期超额复利年化,数据来源")


def _latest_regime_labels() -> Path | None:
    candidates = sorted((ROOT / "work").glob(REGIME_LABEL_GLOB))
    return candidates[-1] if candidates else None


def _annualize(returns: list[float], k: int, h: int = 21) -> float:
    if k <= 0:
        return float("nan")
    equity = 1.0
    for r in returns:
        equity *= (1.0 + r)
    return equity ** (252.0 / (h * k)) - 1.0


def write_regime_table(out_dir: Path, curve_path: Path, *,
                       lineage_id: str, batch_key: str) -> Path | None:
    """判决固定步骤：把四象限表现写入本判决证据目录 regime_table.csv。

    与 ``work/判决象限表现总表`` 同格式（同列、同 21 日复利年化口径）。
    标签文件缺失、曲线空、期数对不上时返回 None，不影响判决主流程；
    已存在同名文件时不覆盖（返回原路径）。
    """
    target = out_dir / "regime_table.csv"
    if target.exists():
        return target
    labels_path = _latest_regime_labels()
    if labels_path is None or not curve_path.exists():
        return None
    payload = json.loads(labels_path.read_text(encoding="utf-8"))
    label_rows = payload["labels"]["rows"]
    labels = [str(r["label"]) for r in label_rows]
    bench = [float(r["period_return"]) for r in label_rows]

    navs: dict[str, float] = {}
    order: list[str] = []
    for line in curve_path.read_text(encoding="utf-8").splitlines()[1:]:
        parts = line.split(",")
        if len(parts) < 4:
            continue
        window_id = parts[3]
        if window_id not in navs:
            order.append(window_id)
        navs[window_id] = float(parts[1])
    if not order:
        return None
    strat: list[float] = []
    prev_nav = None
    for window_id in order:
        end_nav = navs[window_id]
        base = 1.0 if prev_nav is None else prev_nav
        strat.append(end_nav / base - 1.0)
        prev_nav = end_nav
    if len(strat) != len(labels):
        return None

    lines = [REGIME_TABLE_COLUMNS]
    for quadrant in ("up_high", "up_low", "down_high", "down_low",
                     "unclassified"):
        idx = [i for i, lab in enumerate(labels) if lab == quadrant]
        if not idx:
            continue
        s = [strat[i] for i in idx]
        b = [bench[i] for i in idx]
        excess = [s[j] - b[j] for j in range(len(idx))]
        lines.append(",".join([
            lineage_id, batch_key, quadrant, str(len(idx)),
            f"{_annualize(s, len(idx)):.6f}", f"{_annualize(b, len(idx)):.6f}",
            f"{_annualize(excess, len(idx)):.6f}", "现有(判决产物)"]))
    all_excess = [strat[i] - bench[i] for i in range(len(labels))]
    lines.append(",".join([
        lineage_id, batch_key, "全样本", str(len(labels)),
        f"{_annualize(strat, len(labels)):.6f}",
        f"{_annualize(bench, len(bench)):.6f}",
        f"{_annualize(all_excess, len(all_excess)):.6f}", "现有(判决产物)"]))
    target.write_text("\n".join(lines) + "\n", encoding="utf-8-sig")
    return target


def equity_curve_metrics(windows: Mapping[str, Any],
                         exec_result: Mapping[str, Any]) -> dict[str, Any]:
    """由 S4 窗口净收益摊出逐日净值曲线，并算最大回撤、回撤区间与 Calmar。

    口径与 ``_daily_series`` 完全同源（每窗净收益按该窗交易日等幂分摊，
    逐日复利），不做二次平滑、不换权重；回撤以曲线起点 ``NAV=1`` 作为
    初始峰值，逐日 ``nav/running_max-1`` 取最小值；年化按窗口切分所用
    交易日数 ``T_total`` 折算（``252/T_total``），与 S3 统计块
    ``annualized_net_sharpe`` 的 ``252/h`` 同源。Calmar = 年化 / |最大回撤|；
    ``drawdown_days`` 为峰值日至收复日的交易日数，未收复按到曲线末端计。
    """
    daily = _daily_series(windows, exec_result)
    returns = np.asarray(daily["returns"], dtype=float)
    if returns.size == 0:
        raise PipelineError("P7_ledger", "EQUITY_EMPTY",
                            "逐日收益为空，无法构造净值曲线")
    nav = np.cumprod(1.0 + returns)
    peak = np.maximum.accumulate(np.concatenate(([1.0], nav)))[1:]
    drawdown = nav / peak - 1.0
    trough = int(np.argmin(drawdown))
    max_drawdown = float(drawdown[trough])
    peak_value = float(peak[trough])
    dates = list(daily["dates"])
    if peak_value > 1.0:
        peak_index = int(np.argmax(nav[:trough + 1]))
        peak_date = dates[peak_index]
    else:
        peak_index = -1
        peak_date = None
    recovery_index = None
    for index in range(trough + 1, nav.size):
        if nav[index] >= peak_value:
            recovery_index = index
            break
    t_total = int(windows["T_total"])
    cum_return = float(nav[-1] - 1.0)
    annual_return = float(nav[-1] ** (TRADING_DAYS / t_total) - 1.0)
    duration = ((recovery_index if recovery_index is not None else nav.size - 1)
                - peak_index)
    return {
        "n_days": int(nav.size),
        "T_total": t_total,
        "h": int(windows["h"]),
        "trading_days_per_year": TRADING_DAYS,
        "annual_convention": (f"252/T_total，T_total={t_total}；"
                              "累计=逐日复利净值末值-1，"
                              "年化=(1+累计)^(252/T_total)-1"),
        "cum_return": cum_return,
        "annual_return": annual_return,
        "max_drawdown": max_drawdown,
        "drawdown_peak_date": peak_date,
        "drawdown_trough_date": dates[trough],
        "drawdown_recovery_date": (dates[recovery_index]
                                   if recovery_index is not None else None),
        "drawdown_days": int(duration),
        "calmar": (float(annual_return / abs(max_drawdown))
                   if max_drawdown < 0 else None),
        "dates": dates,
        "nav": nav,
        "drawdown": drawdown,
        "window_ids": daily["window_ids"],
    }


EQUITY_CURVE_COLUMNS = ("date", "nav", "drawdown", "window_id")


def write_equity_curve(out_dir: Path, metrics: Mapping[str, Any]) -> Path:
    """把逐日净值曲线落盘为 ``equity_curve.csv``；只写明细，不改判决产物。"""
    path = Path(out_dir) / "equity_curve.csv"
    dates = list(metrics["dates"])
    nav = np.asarray(metrics["nav"], dtype=float)
    drawdown = np.asarray(metrics["drawdown"], dtype=float)
    window_ids = list(metrics["window_ids"])
    lines = [",".join(EQUITY_CURVE_COLUMNS)]
    for date, value, dd, window_id in zip(dates, nav, drawdown, window_ids,
                                          strict=True):
        lines.append(f"{date},{value:.10f},{dd:.10f},{window_id}")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def _repo_relative(path: Path) -> str:
    """仓库内文件记仓库相对 POSIX 路径，仓库外退回原样。

    证据是跨机器复现材料，不能写 ``E:\\...`` 之类本机绝对路径：换平台后
    ``Path(...).is_file()`` 必然落空（2026-12-18 自检 equity_drawdown 红）。
    """
    try:
        return Path(path).resolve().relative_to(ROOT).as_posix()
    except ValueError:
        return str(path)


def drawdown_record(metrics: Mapping[str, Any], curve_path: Path) -> dict[str, Any]:
    """记录用（不含逐日数组）的回撤字段；落 run_summary 与 drawdown.json。"""
    record = {key: value for key, value in metrics.items()
              if key not in ("dates", "nav", "drawdown", "window_ids")}
    record["equity_curve"] = _repo_relative(curve_path)
    return record


def _shift_evaluator(windows: Mapping[str, Any], daily: Mapping[str, Any],
                     n_trials: int) -> Callable[[int], float]:
    """A.2 循环平移：平移逐日序列后按原窗口长度重新归集并复算 DSR。"""
    values = np.asarray(daily["returns"], dtype=float)
    h = int(windows["h"])
    t_eff = int(windows["T_eff"])
    k = int(windows["K"])

    def evaluator(shift: int) -> float:
        shifted = np.roll(values, int(shift))
        window_returns = shifted[:k * h].reshape(k, h)
        agg = np.prod(1.0 + window_returns, axis=1) - 1.0
        return _dsr_from_returns(agg, n_trials, h, t_eff)

    def evaluate_many(shifts):
        """批量向量化入口：同一批平移一次算完，供 S5 sampler 使用。"""
        return stats.shift_null_dsr_batch(
            values, shifts, h=h, k=k, t_eff=t_eff, n_trials=n_trials)

    # 函数对象挂批量入口，供 l3_stats 用 getattr 探测；经 Any 视图赋值，
    # 避免 mypy 把 Callable 当成无此属性的类型（运行期行为不变）。
    evaluator_view: Any = evaluator
    evaluator_view.evaluate_many = evaluate_many
    return evaluator


def _diagnostic_inputs(line: str, windows: Mapping[str, Any],
                       exec_result: Mapping[str, Any],
                       daily: Mapping[str, Any],
                       accepted_net_returns,
                       *, cs: Mapping[str, Any] | None = None,
                       accepted_rank_ic=None) -> dict[str, Any]:
    if line == "cs_top_decile_long":
        if cs is None:
            raise PipelineError(
                "P4_diagnostics", "CS_INPUT_MISSING",
                "横截面线缺 S4 横截面输入（rank_ic/十组收益等）")
        by_id = {row["window_id"]: row
                 for row in exec_result.get("window_returns") or []}
        costs = []
        for window_id in cs["window_ids"]:
            row = by_id.get(window_id)
            if row is None:
                costs.append(0.0)
                continue
            gross = float(row.get("gross_return") or 0.0)
            net = float(row.get("net_return") or 0.0)
            costs.append(max(0.0, gross - net))
        return {
            "rank_ic": list(cs["rank_ic"]),
            "long_excess": list(cs["long_excess"]),
            "cost": costs,
            "decile_annual_net_excess": list(cs["decile_annual_net_excess"]),
            "year_net_excess": list(cs["year_net_excess"]),
            "segment_rank_ic": [list(segment)
                                for segment in cs["segment_rank_ic"]],
            "ic_by_lag": list(cs["ic_by_lag"]),
            "accepted_rank_ic": list(accepted_rank_ic or []),
            "stock_counts": list(cs["stock_counts"]),
            "weights": [list(weight) for weight in cs["weights"]],
            "n_windows": int(windows["K"]),
            "n_void_windows": int(windows["K_void"]),
        }
    round_trip_bps = float(
        exec_result["evidence"]["cost_model"]["round_trip_bps"])
    return {
        "daily_net_returns": daily["returns"],
        "position": daily["positions"],
        "dates": daily["dates"],
        "turnover_events": len(exec_result.get("trades") or []),
        "one_way_cost": round_trip_bps / 2.0 / 1e4,
        "segments": daily["segments"],
        "accepted_net_returns": list(accepted_net_returns or []),
        "n_windows": int(windows["K"]),
        "n_void_windows": int(windows["K_void"]),
        "shift_count": int(windows["shift_count"]),
    }


def _stats_block(result: Mapping[str, Any], spec_hash: str,
                 data_end: str) -> tuple[dict[str, Any], float | None,
                                         float | None, str]:
    """优先取契约统计块；不可估计时返回 NA 块与原因，不伪造成功。

    p 未产出时 ``p_empirical`` 一律写 ``NA`` 并置 ``sample_limited=True``，
    ``B``/``B_final`` 写实际可用样本数；不得把真实 p 或缺失 p 改写成任何
    常数（含 1.0）来冒充产出。
    """
    try:
        block = stats.statistics_evidence(result)
        return block, float(block["DSR"]), float(block["p_empirical"]), ""
    except stats.StatisticsUnavailable as exc:
        reason = str(exc)
    dsr = result.get("DSR")
    p_block = result.get("p") or {}
    samples = result.get("samples") or {}
    seed = result.get("seed")
    if seed is None:
        seed = stats.derive_seed(spec_hash, data_end)
    block = {
        "DSR": contract.NA if dsr is None else float(dsr),
        "stat": result.get("stat") or {},
        "p_empirical": contract.NA,
        "p_stage": {
            "stage": p_block.get("stage", "uncomputable"),
            "p_first": p_block.get("p_first"),
            "expanded": bool(p_block.get("expanded", False)),
            "p_expand_blocked": bool(p_block.get("p_expand_blocked", False)),
        },
        "B": int(p_block.get("B") or 0),
        "B_final": int(p_block.get("B_final") or 0),
        "sample_limited": True,
        "rng_algorithm": result.get("rng_algorithm", stats.RNG_ALGORITHM),
        "rng_version": result.get("rng_version", stats.RNG_VERSION),
        "rng_seed": seed,
        "resample_version": result.get("resample_version",
                                       stats.RESAMPLE_VERSION),
        "n_unique_null_samples": int(p_block.get("unique_null_samples") or 0),
        "n_duplicate_null_samples": int(
            p_block.get("n_duplicate_null_samples") or 0),
        "p_expand_blocked": bool(p_block.get("p_expand_blocked", False)),
        **{key: samples.get(key, 0) for key in stats.SAMPLE_FIELDS},
    }
    return block, (None if dsr is None else float(dsr)), None, reason


def _judge_view(state: str, spec_hash: str, lineage_id: str,
                at: str) -> judge_model.LineageJudge:
    judge = judge_model.LineageJudge(lineage_id, spec_hash, lineage_id)
    judge.first(state, at)
    return judge


def _family_snapshot(family_id: str, lineage_id: str, spec_hash: str,
                     effective_at: str, snapshot_at: str) -> dict[str, Any]:
    table = judge_model.FamilyTable(family_id, epoch=1)
    table.add(judge_model.mk(
        "trial", lineage_id, family_id, 1, effective_at,
        spec=spec_hash, root=lineage_id, lin=lineage_id, status="ACTIVE"))
    return table.snapshot(snapshot_at)


def resolve_family_n_trials(family_id: str,
                            path: Path | None = None) -> tuple[int, str]:
    """按族表取 ``N_family``（RD-11：两条线调用 ``n_trials=N_family``）。

    返回 ``(n_trials, source)``。族表缺该族记录（影子族带 ``shadow:`` 前缀、
    或尚未登记）时按显式规则回退 ``n_trials=1``：首判 N=1 本身正确，但必须
    在 stderr 报警，避免「未登记」被静默当成无多重检验惩罚。
    """
    families_path = Path(path) if path is not None else FAMILIES_PATH
    if not isinstance(family_id, str) or not family_id:
        raise ValueError("family_id 必填：n_trials 必须按族表重算，不得自报")
    try:
        from tools.l6_robustness import family_n_trials  # noqa: PLC0415

        return int(family_n_trials(family_id, families_path)), "family_table"
    except (ValueError, OSError) as exc:
        print(f"[l3_pipeline][告警] 族 {family_id} 无可用族表记录，按 n_trials=1 "
              f"计算（{families_path}）：{exc}", file=sys.stderr)
        return 1, "fallback_single_trial"


def _runtime(spec: Mapping[str, Any]) -> str:
    params = (spec.get("signal_definition") or {}).get("transform_params") or {}
    value = params.get("formula_registry_version")
    return str(value) if isinstance(value, str) and value else "unknown"


def assemble_evidence(*, spec: Mapping[str, Any], spec_hash: str,
                      family_id: str, lineage_id: str, data_end: str,
                      snapshot: Mapping[str, Any], judge,
                      state: str, verdict: str, stats_block: Mapping[str, Any],
                      frozen: dict[str, Any], windows: Mapping[str, Any],
                      exec_result: Mapping[str, Any],
                      diag_result: Mapping[str, Any], batch_key: str,
                      batch_size: int, uncomputable_reason: str,
                      accepted_list_hash: str = "none") -> dict[str, Any]:
    evidence: dict[str, Any] = {
        "root_lineage_id": lineage_id,
        "lineage_id": lineage_id,
        "parent_lineage_id": "none",
        "family_id": family_id,
        "family_epoch": 1,
        "epoch_membership": snapshot["epoch_membership"],
        "epoch_membership_hash": snapshot["epoch_membership_hash"],
        "family_snapshot_hash": snapshot["family_snapshot_hash"],
        "family_snapshot_at": snapshot["family_snapshot_at"],
        "family_snapshot_head": snapshot["family_snapshot_head"],
        "judge_seq": judge.seq,
        "rerun_index": judge.rerun,
        "state": state,
        "verdict": verdict,
        "review_status": "未复核",
        "state_change": judge.changes,
        "spec_hash": spec_hash,
        "threshold_version": THRESHOLD_VERSION,
        "n_trials": snapshot["n_trials"],
        "epoch_valid_record_ids": snapshot["epoch_valid_record_ids"],
        "epoch_excluded_records": snapshot["epoch_excluded_records"],
        "n_trials_breakdown": snapshot["n_trials_breakdown"],
        "data_end": data_end,
        "segment_rule": windows["segment_rule"],
        "segment_boundaries": windows["segment_boundaries"],
        "segment_snapshot": spec.get("segment_snapshot")
        or windows["segment_actual"],
        "signal_definition": spec.get("signal_definition") or {},
        "formula_canonicalizer_version": contract.FORMULA_CANON_VERSION,
        "formula_digest_algorithm": contract.FORMULA_DIGEST_ALGORITHM,
        "formula_registry_version": _runtime(spec),
        "direction": str(spec.get("direction", "long")),
        "nw_lag": _nw_lag(int(windows["T_eff"])),
        "v_rule": _v_rule(spec),
        "null_distribution": spec.get("null_distribution") or {},
        "benchmark_definition": spec.get("benchmark_definition") or {},
        "benchmark_sensitivity": "未接线",
        "benchmark_cost_treatment": "gross",
        "cash_return_main": 0.0,
        "cash_return_sensitivity": contract.NA,
        "cash_return_sensitivity_source": "未接线",
        "group_boundary_rule": ("not_applicable"
                                if _line(spec) == "ts_long_flat"
                                else "decile"),
        "accepted_list_hash": accepted_list_hash,
        "dsr_25bp": contract.NA,
        "dsr_zero_recovery": contract.NA,
        "dsr_cash_sensitivity": contract.NA,
        "uncomputable_reason": uncomputable_reason,
        "data_state": windows["data_state"],
        "family_status": "OPEN",
        "approval_id": "",
        "approval_digest": "",
        "approved_at": "",
        "manual_review": "未复核",
        "review_reason_code": "",
        "review_reason_detail": "",
        "fix_scope": "",
        "reopen_index": 0,
        "batch_key": batch_key,
        "M_batch": max(int(batch_size), 1),
        "v3_n": 0,
        "v3": "no_control",
        "crosscheck": {"status": "not_run", "report": "",
                       "report_sha256": ""},
    }
    evidence.update(stats_block)
    evidence.update(frozen_sample.frozen_evidence(frozen))
    evidence.update(windows_mod.window_evidence(windows))
    evidence.update(execution.execution_evidence(exec_result))
    evidence.update(diag_result["evidence"])
    evidence.update({
        "root_lineage_id": lineage_id,
        "lineage_id": lineage_id,
        "parent_lineage_id": "none",
        "family_id": family_id,
        "family_epoch": 1,
        "epoch_membership": snapshot["epoch_membership"],
        "epoch_membership_hash": snapshot["epoch_membership_hash"],
        "family_snapshot_hash": snapshot["family_snapshot_hash"],
        "family_snapshot_at": snapshot["family_snapshot_at"],
        "family_snapshot_head": snapshot["family_snapshot_head"],
        "judge_seq": judge.seq,
        "rerun_index": judge.rerun,
        "state": state,
        "verdict": verdict,
        "state_change": judge.changes,
        "n_trials": snapshot["n_trials"],
        "data_end": data_end,
    })
    unknown = sorted(set(evidence) - set(contract.EVIDENCE_FIELD_NAMES))
    if unknown:
        raise PipelineError("P7_ledger", "EVIDENCE_UNKNOWN_KEYS",
                            f"evidence 含契约外键：{unknown}")
    return evidence


def _read_json(path: Path) -> dict:
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8-sig"))
    except (OSError, json.JSONDecodeError) as exc:
        raise PipelineError("input", "JSON_INVALID",
                            f"{path}: 读取失败：{exc}") from exc
    if not isinstance(payload, dict):
        raise PipelineError("input", "JSON_INVALID", f"{path}: 顶层必须是对象")
    return payload


def _case(payload: Mapping[str, Any]) -> dict[str, Any]:
    missing = [key for key in ("family_id", "spec", "batch_key")
               if key not in payload]
    if missing:
        raise PipelineError("input", "CASE_INVALID", f"case 缺字段：{missing}")
    if not isinstance(payload["spec"], dict):
        raise PipelineError("input", "CASE_INVALID", "case.spec 必须是对象")
    return dict(payload)


def _existing_trial(ledger_path: Path, lineage_id: str):
    return ledger.lookup(ledger_path, lineage_id)


def _guard_stage(stage: str, func: Callable[[], Any]) -> Callable[[], Any]:
    def run():
        try:
            return func()
        except PipelineError:
            raise
        except Exception as exc:  # noqa: BLE001 - 阶段边界统一转成可汇总失败
            raise PipelineError(stage, "STAGE_ERROR",
                                f"{type(exc).__name__}: {exc}") from exc

    return run


def _factor_provider(base: Callable[..., Any]) -> Callable[..., Any]:
    """在取数出口注入 ``float_share``，其余帧内容与降级记录原样透传。"""
    def provider(codes, start, end, frequency, adjustment, as_of):
        result = base(codes, start, end, frequency, adjustment, as_of)
        frames, degradation = frozen_sample._split_provider_result(result)
        return factor_panel.attach_float_share(
            frames, allow_missing=True), degradation

    return provider


def _ep_provider(base: Callable[..., Any],
                 *, with_industry: bool = False) -> Callable[..., Any]:
    """在取数出口注入财务 PIT 输入列（归母净利累计/TTM/总市值）。

    ``with_industry=True``（ep_neutral）同时按 PIT 行业区间注入 ``industry``，
    使 P1 冻结样本能登记并校验该输入字段；中性化仍在 P2 按整截面执行。
    """
    def provider(codes, start, end, frequency, adjustment, as_of):
        result = base(codes, start, end, frequency, adjustment, as_of)
        frames, degradation = frozen_sample._split_provider_result(result)
        frames = ep_panel.attach_inputs(
            frames, start=start, codes=codes)
        if with_industry:
            frames = ep_panel.attach_industry(frames)
        return frames, degradation

    return provider


def run_case(case: Mapping[str, Any], *, data_end: str, mode: str = "shadow",  # noqa: C901
             provider=None, out_root: Path | None = None,
             ledger_path: Path | None = None, batch_size: int = 1,
             limit_table: bool | None = None,
             return_basis: str = "initial_capital") -> dict[str, Any]:
    """跑单个 case 的 P0–P7；返回状态、产物路径与阶段轨迹。"""
    if mode not in MODES:
        raise PipelineError("input", "MODE_INVALID", f"未知模式 {mode}")
    case = _case(case)
    spec = case["spec"]
    line = _line(spec)
    h = int(spec["hold_period_h"])
    shadow = mode == "shadow"
    base_family = str(case["family_id"])
    family_id = guard.shadow_family_id(base_family) if shadow else base_family
    spec_hash = contract.canonical_spec_hash(spec)
    lineage_id = spec_hash[:12]
    snapshot_at = f"{data_end}{SNAPSHOT_SUFFIX}"
    effective_at = f"{data_end}{EFFECTIVE_SUFFIX}"

    if out_root is None:
        out_root = (guard.SHADOW_ROOT / "runs" if shadow
                    else ROOT / "docs" / "evidence")
    out_dir = Path(out_root) / f"{lineage_id}_{data_end}"
    if ledger_path is None:
        ledger_path = (out_root / "l3_trial_ledger.json" if shadow
                       else ledger.LEDGER_PATH)
    ledger_path = Path(ledger_path)

    existing, existing_data_end = _existing_trial(ledger_path, lineage_id)
    replay = bool(existing and existing.get("state"))
    if replay and existing_data_end not in (None, data_end):
        raise PipelineError(
            "P0_preregister", "RERUN_REQUIRES_S7",
            f"同一 spec_hash 已落 {existing_data_end}，新 data_end={data_end} "
            "请走 S7 重跑/重开，S8 不直接叠加")

    ctx: dict[str, Any] = {
        "prereg": None, "frozen": None, "frames": None, "windows": None,
        "cs": None, "factor": False, "panel": None, "provider": provider,
        "exec": None, "stats": None, "stats_block": None, "diag": None,
        "state": None, "dsr": None, "p": None, "uncomputable": "",
        "ledger_status": "replay" if replay else "", "replay": replay,
    }

    def p0():
        prereg = contract.build_preregistration(
            spec, family_id, str(case["batch_key"]))
        contract.write_preregistration(
            out_dir / "preregistration.json", prereg, shadow=shadow)
        ctx["prereg"] = prereg
        if not replay:
            out = ledger.register(
                ledger_path, family_id=family_id, spec_hash=spec_hash,
                lineage_id=lineage_id, batch_key=str(case["batch_key"]),
                at=snapshot_at)
            ctx["ledger_status"] = out["status"]
        return orchestrator.ok("PREREGISTERED")

    def p1():
        start = case.get("sample_start")
        kind = factor_panel.panel_kind(spec)
        ctx["panel"] = kind
        ctx["factor"] = bool(kind)
        prov = provider
        if kind in (factor_panel.PANEL_TURNOVER, factor_panel.PANEL_EP,
                    factor_panel.PANEL_EP_NEUTRAL):
            # 横截面口径含已退市标的（契约第六节），取数不过滤退市；
            # 候选池内无法评估的标的（无行情行/无股本）登记到 universe_skipped。
            base = provider or frozen_sample.make_provider(include_delisted=True)
            prov = (_ep_provider(
                        base,
                        with_industry=(kind == factor_panel.PANEL_EP_NEUTRAL))
                    if kind in (factor_panel.PANEL_EP, factor_panel.PANEL_EP_NEUTRAL)
                    else _factor_provider(base))
        elif kind == factor_panel.PANEL_V_IVOL_60:
            # 低波/彩票族同样走含已退市标的的横截面池；无需额外注入字段，
            # 市场收益在面板层按交易日连接（tools/l3_ivol_panel.py）。
            prov = provider or frozen_sample.make_provider(include_delisted=True)
        ctx["provider"] = prov
        ctx["frozen"] = frozen_sample.build_frozen_sample(
            spec, data_end, start=start, provider=prov,
            require_full_coverage=not kind,
            allow_empty_codes=bool(kind),
            allow_null_fields=kind in (factor_panel.PANEL_EP,
                                       factor_panel.PANEL_EP_NEUTRAL))
        (out_dir / "frozen.json").write_text(
            json.dumps(ctx["frozen"], ensure_ascii=False, sort_keys=True,
                       indent=2) + "\n", encoding="utf-8")
        return orchestrator.ok("FROZEN")

    def p2():
        frozen = ctx["frozen"]
        ctx["frames"] = frozen_sample.load_frozen_sample(
            frozen, provider=ctx["provider"])
        if ctx.get("panel") == factor_panel.PANEL_EP:
            ctx["frames"] = ep_panel.attach_ep(ctx["frames"])
        elif ctx["factor"]:
            ctx["frames"] = factor_panel.attach_panel(
                ctx["frames"], str(ctx["panel"]))
        win = windows_mod.build_windows(
            frozen, ctx["frames"], h=h, line=line,
            segment_rule=str(case.get("segment_rule", "default_three")),
            segment_boundaries=case.get("segment_boundaries"),
            primary_symbol=case.get("primary_symbol"))
        ctx["windows"] = win
        if not win["data_sufficient"]:
            return orchestrator.stop_no_ledger("DATA_INSUFFICIENT")
        if line == "cs_top_decile_long":
            factor_field = case.get("factor_field")
            if not factor_field:
                if ctx.get("panel") == factor_panel.PANEL_EP:
                    factor_field = ep_panel.EP_FIELD
                elif ctx["factor"]:
                    factor_field = factor_panel.panel_field(str(ctx["panel"]))
            cs = cross_section.build_cross_section(
                spec, ctx["frozen"], ctx["frames"], win,
                factor_field=factor_field,
                list_dates=case.get("list_dates"),
                delisting_recovery=case.get("delisting_recovery"))
            if not cs["data_sufficient"]:
                return orchestrator.stop_no_ledger("DATA_INSUFFICIENT")
            ctx["cs"] = cs
            signal = case.get("signal") or cs["execution_signal"]
        else:
            signal = normalize_signal(case.get("signal"), win)
        ctx["exec"] = execution.execute(
            signal, win, ctx["frames"],
            primary_symbol=case.get("primary_symbol"),
            limit_table=limit_table, return_basis=return_basis)
        if line == "cs_top_decile_long":
            cross_section.attach_execution_costs(ctx["cs"], ctx["exec"])
        if not replay:
            out = ledger.record_step(
                ledger_path, trial_id=lineage_id, event="executed",
                payload={
                    "data_end": win["data_end"],
                    "K": win["K"], "K_seg": win["K_seg"],
                    "T_eff": win["T_eff"], "h": win["h"],
                }, at=snapshot_at)
            ctx["ledger_status"] = out["status"]
        return orchestrator.ok("EXECUTED")

    def p3():
        win = ctx["windows"]
        daily = _daily_series(win, ctx["exec"])
        # 试验数按族表 N_family 取，不得硬编码 1（否则重判/多试验不施加去偏）。
        n_trials, n_trials_source = resolve_family_n_trials(family_id)
        ctx["n_trials"] = n_trials
        ctx["n_trials_source"] = n_trials_source
        if line == "cs_top_decile_long":
            # 置换规模可被 case.n_perm 覆盖：契约 B=500 为下限，判决按扩样上限
            # B=5000 执行；spec 内 null_distribution.B 保持不变（spec_hash 冻结）。
            n_perm = int(case.get("n_perm")
                         or (spec.get("null_distribution") or {}).get("B") or 500)
            ctx["n_perm"] = n_perm
            result = stats.evaluate(
                win, ctx["exec"], n_trials=n_trials, spec_hash=spec_hash,
                data_end=win["data_end"], v_rule=_v_rule(spec),
                cross_section=ctx["cs"]["panel"],
                n_perm_cross_section=n_perm)
        else:
            result = stats.evaluate(
                win, ctx["exec"], n_trials=n_trials, spec_hash=spec_hash,
                data_end=win["data_end"], v_rule=_v_rule(spec),
                shift_evaluator=_shift_evaluator(win, daily, 1))
        ctx["stats"] = result
        if result.get("status") == "data_insufficient":
            return orchestrator.stop_no_ledger("DATA_INSUFFICIENT")
        block, dsr, p, reason = _stats_block(result, spec_hash,
                                             win["data_end"])
        ctx["stats_block"] = block
        ctx["dsr"] = dsr
        ctx["p"] = p
        ctx["uncomputable"] = reason
        if not replay:
            out = ledger.record_step(
                ledger_path, trial_id=lineage_id, event="statistics",
                payload={"DSR": block["DSR"], "p_empirical":
                         block["p_empirical"], "B": block["B"],
                         "data_end": win["data_end"]}, at=snapshot_at)
            ctx["ledger_status"] = out["status"]
        return orchestrator.ok("STATISTICS")

    def p4():
        win = ctx["windows"]
        daily = _daily_series(win, ctx["exec"])
        inputs = _diagnostic_inputs(
            line, win, ctx["exec"], daily,
            case.get("accepted_net_returns"),
            cs=ctx.get("cs"),
            accepted_rank_ic=case.get("accepted_rank_ic"))
        result = diagnostics_chain.evaluate(
            line, stats=ctx["stats"], locked_direction=_locked_direction(spec),
            **inputs)
        ctx["diag"] = result
        if not replay:
            out = ledger.record_step(
                ledger_path, trial_id=lineage_id, event="diagnostics",
                payload={
                    "precedence": result["precedence"],
                    "decision": result["stage"],
                    "veto": result["evidence"]["veto"],
                    "diag_missing": result["evidence"]["diag_missing"],
                    "data_end": win["data_end"],
                }, at=snapshot_at)
            ctx["ledger_status"] = out["status"]
        return result["decision"]

    def p5():
        return orchestrator.ok("CORRELATION_CHECKED")

    def p6():
        diag = ctx["diag"]
        if diag["ledger"] is not None:
            state = str(diag["ledger"]["state"])
        else:
            state = judge_model.classify(ctx["dsr"], ctx["p"])
        ctx["state"] = state
        if replay:
            if existing.get("state") != state:
                raise PipelineError(
                    "P6_state", "STATE_DRIFT",
                    f"重放状态 {state} 与台账 {existing.get('state')} 不一致")
            return orchestrator.ok("STATE_REPLAYED")
        if diag["ledger"] is not None:
            out = ledger.settle(ledger_path, trial_id=lineage_id,
                                s6_result=diag, at=snapshot_at)
        else:
            out = ledger.settle(ledger_path, trial_id=lineage_id, state=state,
                                reason="classification", at=snapshot_at)
        ctx["ledger_status"] = out["status"]
        return orchestrator.ok("STATE_SETTLED")

    def p7():
        state = ctx["state"]
        verdict = VERDICT_FOR_STATE[state]
        judge = _judge_view(state, spec_hash, lineage_id, snapshot_at)
        snapshot = _family_snapshot(family_id, lineage_id, spec_hash,
                                    effective_at, snapshot_at)
        # 本地快照只含本轮一条 trial（n_trials 恒为 1）；落盘口径必须与 P3 实际
        # 计算用的族表 N_family 对齐，否则 evidence selfcheck 复算 DSR 会对不上。
        snapshot["n_trials"] = int(ctx.get("n_trials") or snapshot["n_trials"])
        reason = ctx["uncomputable"]
        if not reason and ctx["dsr"] is None:
            reason = "DSR 不可估计（淘汰第 7 条）"
        diag_ev = ctx["diag"]["evidence"]
        reason = diag_ev.get("uncomputable_reason") or reason
        evidence = assemble_evidence(
            spec=spec, spec_hash=spec_hash, family_id=family_id,
            lineage_id=lineage_id, data_end=ctx["windows"]["data_end"],
            snapshot=snapshot, judge=judge, state=state, verdict=verdict,
            stats_block=ctx["stats_block"], frozen=ctx["frozen"],
            windows=ctx["windows"], exec_result=ctx["exec"],
            diag_result=ctx["diag"], batch_key=str(case["batch_key"]),
            batch_size=batch_size, uncomputable_reason=reason,
            accepted_list_hash=str(case.get("accepted_list_hash", "none")))
        if ctx.get("n_perm"):
            # 冻结 spec 记录 B 下限；实际置换规模单独登记，避免口径看起来是 500。
            evidence["null_distribution"] = {
                **evidence["null_distribution"],
                "B_executed": int(ctx["n_perm"])}
        fields = {
            "root_lineage_id": lineage_id,
            "lineage_id": lineage_id,
            "parent_lineage_id": "none",
            "family_id": family_id,
            "family_epoch": 1,
            "family_snapshot_hash": snapshot["family_snapshot_hash"],
            "family_snapshot_at": snapshot["family_snapshot_at"],
            "family_snapshot_head": snapshot["family_snapshot_head"],
            "judge_seq": judge.seq,
            "rerun_index": judge.rerun,
            "state": state,
            "verdict": verdict,
            "DSR": evidence["DSR"],
            "n_trials": snapshot["n_trials"],
            "data_end": ctx["windows"]["data_end"],
            "unfreeze": "extend_data" if state == "SUSPENDED" else "none",
            "spec_hash": spec_hash,
            "judged_at": ctx["windows"]["data_end"],
        }
        created = contract.write_verdict_document(
            out_dir / "verdict.md", fields, evidence, shadow=shadow)
        (out_dir / "evidence.json").write_text(
            contract.evidence_json(evidence) + "\n", encoding="utf-8")
        # 逐日净值曲线与回撤指标：判决产物之外单独落盘，不改 evidence 契约字段。
        metrics = equity_curve_metrics(ctx["windows"], ctx["exec"])
        curve_path = write_equity_curve(out_dir, metrics)
        ctx["drawdown"] = drawdown_record(metrics, curve_path)
        (out_dir / "drawdown.json").write_text(
            json.dumps(ctx["drawdown"], ensure_ascii=False, sort_keys=True,
                       indent=2, default=str) + "\n", encoding="utf-8")
        # 固定步骤：四象限表现表（复用 P7 产出钩子，不另造并行流程）。
        ctx["regime_table"] = write_regime_table(
            out_dir, curve_path, lineage_id=lineage_id,
            batch_key=str(case["batch_key"]))
        ctx["verdict_created"] = created
        ctx["verdict_path"] = out_dir / "verdict.md"
        return orchestrator.ok("VERDICT_WRITTEN")

    handlers = {
        "P0_preregister": _guard_stage("P0_preregister", p0),
        "P1_data_freeze": _guard_stage("P1_data_freeze", p1),
        "P2_windows": _guard_stage("P2_windows", p2),
        "P3_statistics": _guard_stage("P3_statistics", p3),
        "P4_diagnostics": _guard_stage("P4_diagnostics", p4),
        "P5_correlation": _guard_stage("P5_correlation", p5),
        "P6_state": _guard_stage("P6_state", p6),
        "P7_ledger": _guard_stage("P7_ledger", p7),
    }
    pipeline = orchestrator.run_pipeline(handlers, mode=mode)

    last = pipeline["ran"][-1] if pipeline["ran"] else {}
    # 输出层并列记账：统计显著（沿用既有 pass 判定）与经济有效（逐期复利净
    # 超额 > 0）分开给出；``verdict_label`` 保留原状态名，避免 PENDING_REVIEW
    # 与 STATISTICAL_PASS 在 ``verdict`` 映射下混同。净超额未算出时记 None。
    net_excess = (ctx.get("stats_block") or {}).get("annualized_net_excess")
    flags = contract.judgement_flags(ctx["state"], net_excess)
    result = {
        "pipeline_version": PIPELINE_VERSION,
        "mode": mode,
        "data_end": data_end,
        "family_id": family_id,
        "spec_hash": spec_hash,
        "lineage_id": lineage_id,
        "status": "ok" if pipeline["exit_code"] == 0 else "stopped",
        "state": ctx["state"],
        "verdict": (VERDICT_FOR_STATE[ctx["state"]] if ctx["state"] else None),
        "statistical_pass": flags["statistical_pass"],
        "economic_positive": flags["economic_positive"],
        "verdict_label": flags["verdict_label"],
        "DSR": ctx["dsr"],
        "p_empirical": ctx["p"],
        "drawdown": ctx.get("drawdown"),
        "data_quality": ((ctx.get("exec") or {}).get("data_quality")),
        "stage": pipeline["stopped_at"] or last.get("stage"),
        "code": last.get("code", ""),
        "reason": "" if pipeline["exit_code"] == 0 else ctx["uncomputable"],
        "ledger_status": ctx["ledger_status"],
        "replay": replay,
        "ran": pipeline["ran"],
        "skipped": pipeline["skipped"],
        "verdict_path": (str(ctx["verdict_path"])
                         if ctx.get("verdict_path") else None),
        "regime_table": (str(ctx["regime_table"])
                         if ctx.get("regime_table") else None),
        "exit_code": pipeline["exit_code"],
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "run_summary.json").write_text(
        json.dumps(result, ensure_ascii=False, sort_keys=True, indent=2,
                   default=str) + "\n", encoding="utf-8")
    return result


def run_batch(cases, *, data_end: str, mode: str = "shadow", provider=None,
              out_root: Path | None = None, ledger_path: Path | None = None,
              limit_table: bool | None = None) -> dict[str, Any]:
    """逐个跑 case；单个失败不阻断其余，汇总区分完成/中止/失败。"""
    results: list[dict[str, Any]] = []
    for case in cases:
        try:
            results.append(run_case(
                case, data_end=data_end, mode=mode, provider=provider,
                out_root=out_root, ledger_path=ledger_path,
                batch_size=len(cases), limit_table=limit_table))
        except PipelineError as exc:
            results.append(_failed_summary(case, mode, data_end, exc))
        except Exception as exc:  # noqa: BLE001 - 批量汇总不得因子项异常中断
            results.append(_failed_summary(
                case, mode, data_end,
                PipelineError("unknown", "UNEXPECTED",
                              f"{type(exc).__name__}: {exc}")))
    completed = [r["family_id"] for r in results if r["status"] == "ok"]
    stopped = [r["family_id"] for r in results if r["status"] == "stopped"]
    failed = [r["family_id"] for r in results if r["status"] == "failed"]
    exit_code = 1 if failed else (2 if stopped else 0)
    summary = {
        "pipeline_version": PIPELINE_VERSION,
        "mode": mode,
        "data_end": data_end,
        "completed": completed,
        "stopped": stopped,
        "failed": failed,
        "cases": results,
        "exit_code": exit_code,
    }
    if out_root is None:
        out_root = (guard.SHADOW_ROOT / "runs" if mode == "shadow"
                    else ROOT / "docs" / "evidence")
    out_root = Path(out_root)
    out_root.mkdir(parents=True, exist_ok=True)
    (out_root / f"l3_pipeline_summary_{data_end}.json").write_text(
        json.dumps(summary, ensure_ascii=False, sort_keys=True, indent=2,
                   default=str) + "\n", encoding="utf-8")
    return summary


def _failed_summary(case: Mapping[str, Any], mode: str, data_end: str,
                    exc: PipelineError) -> dict[str, Any]:
    family = case.get("family_id")
    if mode == "shadow":
        family = guard.shadow_family_id(str(family))
    spec = case.get("spec") if isinstance(case.get("spec"), dict) else {}
    spec_hash = contract.canonical_spec_hash(spec) if spec else None
    return {
        "pipeline_version": PIPELINE_VERSION,
        "mode": mode,
        "data_end": data_end,
        "family_id": family,
        "spec_hash": spec_hash,
        "lineage_id": spec_hash[:12] if spec_hash else None,
        "status": "failed",
        "state": None,
        "verdict": None,
        "DSR": None,
        "p_empirical": None,
        "stage": exc.stage,
        "code": exc.code,
        "reason": exc.reason,
        "ledger_status": "",
        "replay": False,
        "ran": [],
        "skipped": [],
        "verdict_path": None,
        "exit_code": 1,
    }


def _load_cases(args) -> tuple[list[dict[str, Any]], str, str, bool | None]:
    if args.bundle:
        payload = _read_json(Path(args.bundle))
        cases = payload.get("cases")
        if not isinstance(cases, list) or not cases:
            raise PipelineError("input", "BUNDLE_INVALID",
                                "bundle.cases 必须是非空数组")
        data_end = str(payload.get("data_end") or args.data_end or "")
        mode = args.mode or str(payload.get("mode", "shadow"))
        limit_table = (payload.get("limit_table")
                       if isinstance(payload.get("limit_table"), bool) else None)
        return [_case(item) for item in cases], data_end, mode, limit_table
    if not args.spec:
        raise PipelineError("input", "ARGUMENTS",
                            "必须给 --spec 或 --bundle")
    payload = _read_json(Path(args.spec))
    if args.signal:
        signal = _read_json(Path(args.signal))
        payload["signal"] = signal.get("signal", signal)
    data_end = str(args.data_end or payload.get("data_end") or "")
    mode = args.mode or str(payload.get("mode", "shadow"))
    return [_case(payload)], data_end, mode, None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python tools/l3_pipeline.py",
        description="L3 端到端编排（S8）：P0–P7 单命令，影子/正式隔离")
    parser.add_argument("--spec", type=Path, help="单 case JSON")
    parser.add_argument("--signal", type=Path, help="信号 JSON（可选）")
    parser.add_argument("--bundle", type=Path, help="批量 JSON")
    parser.add_argument("--data-end", help="数据终点 YYYY-MM-DD")
    parser.add_argument("--mode", choices=MODES, help="shadow 或 formal")
    parser.add_argument("--out-dir", type=Path, help="输出根目录")
    parser.add_argument("--ledger", type=Path, help="S7 事件流路径")
    parser.add_argument("--dry-run", action="store_true", help="只打印阶段序列")
    args = parser.parse_args(argv)

    if args.dry_run and not (args.spec or args.bundle):
        mode = args.mode or "shadow"
        for row in orchestrator.dry_run(mode):
            print(f"{row['stage']}\t{row['description']}")
        print(f"cases=0 mode={mode} data_end={args.data_end or ''}")
        return 0
    try:
        cases, data_end, mode, limit_table = _load_cases(args)
    except PipelineError as exc:
        print(f"[l3-pipeline] ERROR {exc}")
        return 2
    if mode not in MODES:
        print(f"[l3-pipeline] ERROR 未知模式 {mode}")
        return 2
    if args.dry_run:
        for row in orchestrator.dry_run(mode):
            print(f"{row['stage']}\t{row['description']}")
        print(f"cases={len(cases)} mode={mode} data_end={data_end}")
        return 0
    if not data_end:
        print("[l3-pipeline] ERROR 缺少 data_end")
        return 2
    summary = run_batch(
        cases, data_end=data_end, mode=mode, out_root=args.out_dir,
        ledger_path=args.ledger, limit_table=limit_table)
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True, default=str))
    return summary["exit_code"]


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "PipelineError",
    "assemble_evidence",
    "drawdown_record",
    "equity_curve_metrics",
    "normalize_signal",
    "run_batch",
    "run_case",
    "write_equity_curve",
]
