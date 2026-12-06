#!/usr/bin/env python3
# 入口登记见 config/tools_entrypoints.json 与
# docs/tools正式入口与legacy清单_2026-12-05.md
"""L3 诊断链（S6）：统计产出 → 诊断 → 否决/放行，并给出 S7 落账计划。

复用边界（不重复实现）：

- 十项诊断与四项硬否决：直接调用 ``tools.l3_diagnostics.diagnose``，本模块
  不重算诊断数值、不改任何阈值；
- 命中即停：直接返回 ``tools.l3_orchestrator`` 的 ``StageResult``（CONTINUE /
  SETTLE / STOP_NO_LEDGER），阶段顺序仍由 ``run_pipeline`` 负责；
- 判决状态机：只给出 ``ELIMINATED`` / ``DATA_INSUFFICIENT`` / ``RETURNED``
  的落账计划，不修改 ``tools.l3_judge_model`` 的迁移实现。

口径（《标准》§0.2）：数据不足 > 硬否决 > 判类诊断缺项 > 显著性。硬否决为
方向翻转、分段反向显著、相关性超限、无效「无对照」四项，命中即淘汰；判类
诊断缺项同样淘汰。报类诊断写「不可估计」属软告警，记录后继续。

evidence 只写 S1 契约既有键：``veto`` / ``diag_missing`` / ``diag_values`` /
``data_state`` / ``uncomputable_reason``。触发项、数值与阈值放在
``diag_values`` 内的 ``_veto_triggers`` 与 ``_soft_warnings``，不新造顶层字段。

用法::

    python tools/l3_diagnostics_chain.py --input bundle.json
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Mapping

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools import l3_diagnostics as diagnostics  # noqa: E402
from tools import l3_orchestrator as orchestrator  # noqa: E402
from tools import l3_thresholds_cs as cs  # noqa: E402
from tools import l3_thresholds_ts as ts  # noqa: E402

#: §2.5 硬否决固定顺序：同时命中时以靠前者为 primary。
HARD_VETO_ORDER = (
    "DIRECTION_FLIP", "SEGMENT_REVERSE", "CORR_LIMIT", "NO_CONTROL_INVALID",
)
#: 契约 ``veto`` 取值：none / V1 / V2 / V3 / uncomputable。
VETO_CODE = {
    "DIRECTION_FLIP": "V1",
    "SEGMENT_REVERSE": "V2",
    "CORR_LIMIT": "V3",
    "NO_CONTROL_INVALID": "uncomputable",
}

#: S7 落账调用契约：状态、verdict 与是否占 judge_seq。
LEDGER_PLAN = {
    "ELIMINATED": {
        "state": "ELIMINATED", "verdict": "eliminate",
        "consumes_seq": True, "judge_effect": "next_seq",
    },
    "DATA_INSUFFICIENT": {
        "state": "DATA_INSUFFICIENT", "verdict": "none",
        "consumes_seq": False, "judge_effect": "no_seq",
    },
    "RETURNED": {
        "state": "RETURNED", "verdict": "none",
        "consumes_seq": False, "judge_effect": "no_seq",
    },
}


def ledger_plan(state: str) -> dict[str, Any]:
    """返回 S7 状态机的落账计划；不改状态机实现，只做调用契约。"""
    if state not in LEDGER_PLAN:
        raise ValueError(f"未知判决状态: {state}")
    return dict(LEDGER_PLAN[state])


def _thresholds(line: str):
    if line == ts.LINE:
        return ts
    if line == cs.LINE:
        return cs
    raise ValueError(f"未知 L3 线: {line}")


def _corr_item(line: str) -> str:
    return "9_max_abs_corr" if line == ts.LINE else "7_max_abs_corr"


def _mean(values) -> float | None:
    array = np.asarray(list(values), dtype=float)
    array = array[np.isfinite(array)]
    return float(array.mean()) if array.size else None


def _direction_detail(line: str, inputs: Mapping[str, Any],
                      locked_direction: int) -> dict[str, Any]:
    key = "daily_net_returns" if line == ts.LINE else "rank_ic"
    raw = inputs.get(key)
    return {
        "code": "DIRECTION_FLIP",
        "veto": VETO_CODE["DIRECTION_FLIP"],
        "item": key,
        "value": _mean(raw) if raw is not None else None,
        "threshold": {
            "locked_direction": locked_direction,
            "rule": "sign(mean) != locked_direction",
        },
    }


def _segment_detail(line: str, inputs: Mapping[str, Any],
                    locked_direction: int) -> dict[str, Any]:
    key = "segments" if line == ts.LINE else "segment_rank_ic"
    limits = _thresholds(line)
    min_abs = (ts.SEGMENT_MIN_ABS_DAILY_EXCESS if line == ts.LINE
               else cs.SEGMENT_MIN_ABS_RANK_IC)
    threshold = {
        "min_abs": min_abs,
        "nw_mult": limits.SEGMENT_NW_MULT,
        "min_windows": limits.MIN_SEGMENT_WINDOWS,
    }
    for index, segment in enumerate(inputs.get(key) or ()):
        values = np.asarray(list(segment), dtype=float)
        values = values[np.isfinite(values)]
        if values.size < limits.MIN_SEGMENT_WINDOWS:
            continue
        mean = float(values.mean())
        if mean == 0 or (mean > 0) == (locked_direction > 0):
            continue
        if abs(mean) < min_abs:
            continue
        nw_t, _ = diagnostics.nw_t(values)
        return {
            "code": "SEGMENT_REVERSE",
            "veto": VETO_CODE["SEGMENT_REVERSE"],
            "item": f"{key}[{index}]",
            "value": mean,
            "nw_t": nw_t,
            "threshold": threshold,
        }
    return {
        "code": "SEGMENT_REVERSE",
        "veto": VETO_CODE["SEGMENT_REVERSE"],
        "item": key,
        "value": None,
        "threshold": threshold,
    }


def _corr_detail(line: str, diag_values: Mapping[str, Any]) -> dict[str, Any]:
    item = _corr_item(line)
    row = diag_values.get(item, {})
    return {
        "code": "CORR_LIMIT",
        "veto": VETO_CODE["CORR_LIMIT"],
        "item": item,
        "value": row.get("value"),
        "threshold": _thresholds(line).CORR_MAX,
    }


def _no_control_detail(line: str) -> dict[str, Any]:
    return {
        "code": "NO_CONTROL_INVALID",
        "veto": VETO_CODE["NO_CONTROL_INVALID"],
        "item": _corr_item(line),
        "value": None,
        "threshold": {"rule": "清单非空时必须有对照"},
    }


def _trigger_details(line: str, codes, diag_values: Mapping[str, Any],
                     inputs: Mapping[str, Any],
                     locked_direction: int) -> list[dict[str, Any]]:
    details = []
    for code in codes:
        if code == "DIRECTION_FLIP":
            details.append(_direction_detail(line, inputs, locked_direction))
        elif code == "SEGMENT_REVERSE":
            details.append(_segment_detail(line, inputs, locked_direction))
        elif code == "CORR_LIMIT":
            details.append(_corr_detail(line, diag_values))
        elif code == "NO_CONTROL_INVALID":
            details.append(_no_control_detail(line))
    return details


def _data_insufficient_reasons(
        stats: Mapping[str, Any] | None,
        diag_values: Mapping[str, Any]) -> list[str]:
    reasons: list[str] = []
    if stats and (stats.get("status") == "data_insufficient"
                  or stats.get("data_sufficient") is False):
        reasons.extend(
            stats.get("data_insufficient_reasons")
            or [f"stats.status={stats.get('status')}"])
    for name, row in diag_values.items():
        if isinstance(row, dict) and row.get("status") == "data_insufficient":
            reasons.append(f"{name}: {row.get('reason', '窗口不足')}")
    return reasons


def _soft_warnings(line: str, diag_values: Mapping[str, Any],
                   stats: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    judged = set(diagnostics.JUDGE_ITEMS[line])
    warnings: list[dict[str, Any]] = []
    for name, row in diag_values.items():
        if name in judged or not isinstance(row, dict):
            continue
        if row.get("status") == "unestimable":
            warnings.append({
                "item": name,
                "value": row.get("value"),
                "reason": row.get("reason", ""),
            })
    for key, reason in ((stats or {}).get("warnings") or {}).items():
        warnings.append({
            "item": f"stats.{key}", "value": None, "reason": str(reason),
        })
    return warnings


def _missing_items(line: str, diag_result: Mapping[str, Any],
                   no_control_valid: bool) -> list[str]:
    missing = list(diag_result.get("diag_missing") or [])
    item = _corr_item(line)
    if item in missing:
        row = diag_result["diag_values"].get(item, {})
        if row.get("status") == "no_control" and no_control_valid:
            missing.remove(item)
    return missing


def evaluate(line: str, *, stats: Mapping[str, Any] | None = None,
             no_control_valid: bool = True, locked_direction: int = 1,
             **diagnostic_inputs: Any) -> dict[str, Any]:
    """跑两线诊断，给出否决/放行、evidence 片段与 S7 落账计划。"""
    result = diagnostics.diagnose(
        line, no_control_valid=no_control_valid,
        locked_direction=locked_direction, **diagnostic_inputs)
    diag_values = dict(result["diag_values"])
    present = set(result["veto"])
    hard_codes = [code for code in HARD_VETO_ORDER if code in present]
    triggers = _trigger_details(
        line, hard_codes, diag_values, diagnostic_inputs, locked_direction)
    missing = _missing_items(line, result, no_control_valid)
    data_reasons = _data_insufficient_reasons(stats, diag_values)
    soft = _soft_warnings(line, diag_values, stats)

    if data_reasons:
        # 数据不足优先于硬否决：不产生否决结论，也不占 judge_seq。
        decision = orchestrator.stop_no_ledger("DATA_INSUFFICIENT")
        precedence = "data_insufficient"
        ledger = ledger_plan("DATA_INSUFFICIENT")
        veto_code = "none"
        for trigger in triggers:
            trigger["suppressed_by"] = "data_insufficient"
    elif hard_codes:
        primary = hard_codes[0]
        decision = orchestrator.settle(primary)
        precedence = "hard_veto"
        ledger = ledger_plan("ELIMINATED")
        veto_code = VETO_CODE[primary]
    elif missing:
        decision = orchestrator.settle("DIAG_MISSING:" + ",".join(missing))
        precedence = "diag_missing"
        ledger = ledger_plan("ELIMINATED")
        veto_code = "none"
    else:
        decision = orchestrator.ok("DIAGNOSTICS_PASS")
        precedence = "significance"
        ledger = None
        veto_code = "none"

    if data_reasons:
        uncomputable_reason = "; ".join(data_reasons)
    elif missing:
        uncomputable_reason = "判类诊断缺项：" + ",".join(missing)
    else:
        uncomputable_reason = ""

    diag_values["_veto_triggers"] = triggers
    diag_values["_soft_warnings"] = soft
    diag_values["_diag_missing_items"] = missing
    evidence = {
        "veto": veto_code,
        "diag_missing": len(missing),
        "diag_values": diag_values,
        "data_state": "数据不足" if data_reasons else "数据充分",
        "uncomputable_reason": uncomputable_reason,
    }
    return {
        "line": line,
        "precedence": precedence,
        "decision": decision,
        "stage": {
            "stage": "P4_diagnostics",
            "decision": decision.decision,
            "code": decision.code,
        },
        "hard_veto": {
            "codes": hard_codes,
            "primary": hard_codes[0] if hard_codes else None,
            "triggers": triggers,
        },
        "soft_warnings": soft,
        "diag_missing": missing,
        "data_insufficient_reasons": data_reasons,
        "evidence": evidence,
        "ledger": ledger,
        "diagnostics": result,
    }


def _load_input(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"{path}: 读取失败：{exc}") from exc
    if not isinstance(payload, dict):
        raise TypeError(f"{path}: 顶层必须是 JSON 对象")
    return payload


def _run_evaluate(args: argparse.Namespace) -> int:
    payload = _load_input(Path(args.input))
    line = payload.get("line")
    if not line:
        raise ValueError("输入缺 line")
    inputs = payload.get("diagnostic_inputs") or {}
    if not isinstance(inputs, dict):
        raise TypeError("diagnostic_inputs 必须是对象")
    result = evaluate(
        line, stats=payload.get("stats"),
        no_control_valid=payload.get("no_control_valid", True),
        locked_direction=payload.get("locked_direction", 1), **inputs)
    summary = {
        "line": result["line"],
        "precedence": result["precedence"],
        "stage": result["stage"],
        "evidence": result["evidence"],
        "ledger": result["ledger"],
        "hard_veto": result["hard_veto"],
        "soft_warnings": result["soft_warnings"],
        "diag_missing": result["diag_missing"],
    }
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True, indent=2))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python tools/l3_diagnostics_chain.py",
        description="L3 诊断链（S6）：十项诊断、硬否决、软告警与 S7 落账计划")
    parser.add_argument(
        "--input", type=Path,
        help="输入 JSON：line / stats / diagnostic_inputs / no_control_valid")
    args = parser.parse_args(argv)
    if args.input is None:
        parser.error("必须提供 --input")
    try:
        return _run_evaluate(args)
    except (TypeError, ValueError) as exc:
        print(f"[l3-diagnostics-chain] ERROR {exc}")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
