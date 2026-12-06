#!/usr/bin/env python3
"""L3 试验生命周期记账（S7）：注册 → 执行 → 统计 → 诊断 → 落状态。

复用边界（不重写状态机）：
- 状态迁移、judge_seq 与父指针：直接调用 ``tools.l3_judge_model`` 的
  ``LineageJudge``（``first`` / ``retry`` / ``move`` / ``reopen_child``），本模块
  只把调用结果落成 append-only 事件，不重算九状态、不改迁移表；
- S6 落账输入：直接消费 ``tools.l3_diagnostics_chain.ledger_plan`` 契约
  （state / verdict / consumes_seq），否决与数据不足不另起判定；
- 契约常量：``JUDGE_STATES`` 取自 ``l3_judge_model``；非统计状态取自
  ``tools.l3_contract.NONSTATISTICAL_STATES``。

新增边界：
- append-only 试验事件流（默认 ``config/l3_trial_ledger.json``）与重放函数，
  每步一条事件（registered / executed / statistics / diagnostics / settled /
  reopened），带 payload_sha256 与时间戳，可按 trial 重建注册到终态的全过程；
- 幂等与续账：注册按 spec_hash 去重；步骤事件按 (trial_id, attempt, event)
  去重且内容不一致即冲突；落状态按「上次 settle 后是否已有新步骤」判定新一
  轮，重复落同一状态直接幂等返回，不重复占 judge_seq；重入只补缺失步骤。

用法::

    python tools/l3_ledger.py register --input register.json
    python tools/l3_ledger.py step --input step.json
    python tools/l3_ledger.py settle --input settle.json
    python tools/l3_ledger.py reopen --input reopen.json
    python tools/l3_ledger.py status --trial <lineage_id>
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools import l3_contract as contract  # noqa: E402
from tools.l3_diagnostics_chain import ledger_plan as s6_ledger_plan  # noqa: E402
from tools.l3_judge_model import (  # noqa: E402
    JUDGE_STATES,
    LineageJudge,
    Reject,
)

LEDGER_PATH = ROOT / "config" / "l3_trial_ledger.json"
STEP_EVENTS = ("executed", "statistics", "diagnostics")
LEDGER_EVENTS = ("registered", "reopened", *STEP_EVENTS, "settled")
HEX64 = re.compile(r"^[0-9a-f]{64}$")
HEX12_16 = re.compile(r"^(?:[0-9a-f]{12}|[0-9a-f]{16})$")
LEDGER_DESC = (
    "L3 试验生命周期台账（append-only 事件流）。每步一条事件，供 S7 状态机"
    "落账与重放；按 spec_hash 幂等，不手工改写历史。"
)


class LedgerError(ValueError):
    """字段缺失、状态非法或状态机拒绝。"""


class LedgerConflict(LedgerError):
    """同一幂等键已存在且内容不同；禁止静默覆盖。"""


def _now(at: str | None = None) -> str:
    if at:
        return at
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _jsonable(payload):
    return json.loads(json.dumps(payload, ensure_ascii=False, default=str))


def _digest(payload) -> str:
    text = json.dumps(_jsonable(payload), sort_keys=True, ensure_ascii=False,
                      separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def load_events(path=LEDGER_PATH) -> list[dict]:
    path = Path(path)
    if not path.exists():
        return []
    try:
        payload = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, json.JSONDecodeError) as exc:
        raise LedgerError(f"{path}: 台账不可读：{exc}") from exc
    events = payload.get("events")
    if not isinstance(events, list):
        raise LedgerError(f"{path}: events 必须是数组")
    for event in events:
        if not isinstance(event, dict) or event.get("event") not in LEDGER_EVENTS:
            raise LedgerError(f"{path}: 未知事件类型：{event!r}")
        if not event.get("trial_id"):
            raise LedgerError(f"{path}: 事件缺 trial_id")
    return events


def _save_events(path, events) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    body = {"schema_version": 1, "description": LEDGER_DESC, "events": events}
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(body, ensure_ascii=False, indent=2) + "\n",
                   encoding="utf-8")
    os.replace(tmp, path)


def replay(events) -> dict[str, dict]:
    """按事件顺序重建每个 trial 的当前状态、序号与全过程轨迹。"""
    trials: dict[str, dict] = {}
    for event in events:
        trial_id = event["trial_id"]
        base_seq = event.get("base_seq", 0)
        trial = trials.setdefault(trial_id, {
            "trial_id": trial_id,
            "lineage_id": event.get("lineage_id", trial_id),
            "root_lineage_id": event.get("root_lineage_id", trial_id),
            "parent_lineage_id": event.get("parent_lineage_id", "none"),
            "family_id": event.get("family_id"),
            "spec_hash": event.get("spec_hash"),
            "kind": event.get("kind", "trial"),
            "base_seq": base_seq,
            "state": None,
            "judge_seq": base_seq,
            "rerun_index": 0,
            "rejudge_used": False,
            "attempt": 0,
            "state_change": [],
            "steps": [],
            "children": [],
        })
        trial["steps"].append({
            "event": event["event"],
            "attempt": event.get("attempt"),
            "at": event.get("at"),
            "payload_sha256": event.get("payload_sha256"),
        })
        if event["event"] == "settled":
            trial["state"] = event["state"]
            trial["judge_seq"] = event["judge_seq"]
            trial["rerun_index"] = event["rerun_index"]
            trial["rejudge_used"] = event.get("rejudge_used", False)
            trial["attempt"] = event.get("attempt", trial["attempt"])
            trial["state_change"].append({
                "from": event["from"], "to": event["state"],
                "reason": event.get("reason", ""), "at": event.get("at"),
            })
        elif event["event"] == "reopened":
            child = event.get("child_lineage_id")
            if child:
                trial["children"].append(child)
    return trials


def _judge_from(trial: dict) -> LineageJudge:
    parent = trial["parent_lineage_id"]
    judge = LineageJudge(
        trial["root_lineage_id"], trial["spec_hash"], trial["lineage_id"],
        start_seq=trial["base_seq"],
        parent_lineage_id=None if parent == "none" else parent,
        kind=trial["kind"],
    )
    judge.state = trial["state"]
    judge.seq = trial["judge_seq"]
    judge.rerun = trial["rerun_index"]
    judge.rejudge_used = trial["rejudge_used"]
    return judge


def _trial_events(events, trial_id: str) -> list[dict]:
    return [event for event in events if event["trial_id"] == trial_id]


def _settle_count(trial_events) -> int:
    return sum(1 for event in trial_events if event["event"] == "settled")


def status(path=LEDGER_PATH, trial_id: str = "") -> dict:
    """返回单个 trial 的状态、序号与从注册到当前的轨迹。"""
    trials = replay(load_events(path))
    if trial_id not in trials:
        raise LedgerError(f"trial {trial_id} 不在台账")
    return trials[trial_id]


def register(path=LEDGER_PATH, *, family_id: str, spec_hash: str,
             lineage_id: str | None = None, root_lineage_id: str | None = None,
             parent_lineage_id: str = "none", kind: str = "trial",
             batch_key: str = "", base_seq: int = 0,
             at: str | None = None) -> dict:
    """登记一次试验；同一 spec_hash 重复登记直接幂等返回。"""
    spec_hash = str(spec_hash).lower()
    if not HEX64.match(spec_hash):
        raise LedgerError("spec_hash 必须是 64 位十六进制")
    if not isinstance(family_id, str) or not family_id:
        raise LedgerError("family_id 必须非空")
    lineage_id = lineage_id or spec_hash[:12]
    if not HEX12_16.match(lineage_id):
        raise LedgerError("lineage_id 必须是 12/16 位十六进制")
    root = root_lineage_id or lineage_id
    if not HEX12_16.match(root):
        raise LedgerError("root_lineage_id 必须是 12/16 位十六进制")

    events = load_events(path)
    for event in events:
        if (event["event"] == "registered"
                and event.get("kind", "trial") == "trial"
                and event.get("spec_hash") == spec_hash):
            if event["trial_id"] == lineage_id:
                return {"status": "duplicate", "trial": replay(events)[lineage_id]}
            raise LedgerConflict(
                f"spec_hash {spec_hash} 已登记为 {event['trial_id']}，"
                "禁止重复预注册；重开请走 reopen")

    record = {
        "event": "registered",
        "trial_id": lineage_id,
        "lineage_id": lineage_id,
        "root_lineage_id": root,
        "parent_lineage_id": parent_lineage_id,
        "family_id": family_id,
        "spec_hash": spec_hash,
        "kind": kind,
        "batch_key": batch_key,
        "base_seq": base_seq,
        "attempt": 1,
        "payload_sha256": _digest({
            "family_id": family_id, "spec_hash": spec_hash,
            "lineage_id": lineage_id, "parent_lineage_id": parent_lineage_id}),
        "at": _now(at),
    }
    events.append(record)
    _save_events(path, events)
    return {"status": "registered", "trial": replay(events)[lineage_id]}


def record_step(path=LEDGER_PATH, *, trial_id: str, event: str,
                payload=None, at: str | None = None) -> dict:
    """记录执行 / 统计 / 诊断一步；同一轮同一步重复写入幂等。"""
    if event not in STEP_EVENTS:
        raise LedgerError(f"步骤事件必须是 {STEP_EVENTS} 之一")
    events = load_events(path)
    trials = replay(events)
    if trial_id not in trials:
        raise LedgerError(f"trial {trial_id} 未注册")
    trial_events = _trial_events(events, trial_id)
    attempt = _settle_count(trial_events) + 1
    digest = _digest(payload or {})

    if event in ("statistics", "diagnostics") and not any(
            item["event"] == "executed" and item.get("attempt") == attempt
            for item in trial_events):
        raise LedgerError(f"第 {attempt} 轮 {event} 之前缺少 executed 步骤")

    for item in trial_events:
        if (item["event"] == event and item.get("attempt") == attempt):
            if item.get("payload_sha256") == digest:
                return {"status": "duplicate", "trial": trials[trial_id]}
            raise LedgerConflict(
                f"trial {trial_id} 第 {attempt} 轮 {event} 已存在且内容不同；"
                "不得覆盖，请先落状态再开新一轮")

    record = {
        "event": event,
        "trial_id": trial_id,
        "attempt": attempt,
        "payload": _jsonable(payload or {}),
        "payload_sha256": digest,
        "at": _now(at),
    }
    events.append(record)
    _save_events(path, events)
    return {"status": "recorded", "trial": replay(events)[trial_id]}


#: S6 ``ledger_plan`` 覆盖的否决/数据不足三状态；其余六状态由统计判决输入。
S6_PLAN_STATES = frozenset({"ELIMINATED", "DATA_INSUFFICIENT", "RETURNED"})


def _transition_plan(state: str) -> dict:
    return {"state": state, "verdict": "none",
            "consumes_seq": None, "judge_effect": "transition"}


def _resolve_plan(state: str | None, plan: dict | None,
                  s6_result: dict | None) -> tuple[str, dict]:
    if s6_result is not None:
        plan = s6_result.get("ledger")
        if not isinstance(plan, dict):
            raise LedgerError(
                "S6 未给出落账计划（放行到显著性），S7 不落判决状态")
    if isinstance(plan, dict):
        state = plan.get("state")
    if not state:
        raise LedgerError("缺少 state 或 S6 落账计划")
    if state not in JUDGE_STATES:
        raise LedgerError(f"未知判决状态: {state}")
    if state not in S6_PLAN_STATES:
        return state, _transition_plan(state)
    expected = s6_ledger_plan(state)
    if isinstance(plan, dict):
        for key in ("state", "verdict", "consumes_seq"):
            if plan.get(key) != expected[key]:
                raise LedgerError(f"S6 落账计划与状态机契约不一致：{key}")
    return state, expected


def settle(path=LEDGER_PATH, *, trial_id: str, state: str | None = None,
           reason: str = "", plan: dict | None = None,
           s6_result: dict | None = None, at: str | None = None) -> dict:
    """把 S6 否决/数据不足或统计结论落成状态迁移，更新序号与父指针。"""
    state, expected_plan = _resolve_plan(state, plan, s6_result)
    if s6_result is not None and not reason:
        reason = str(s6_result.get("precedence") or "")
    at = _now(at)

    events = load_events(path)
    trials = replay(events)
    if trial_id not in trials:
        raise LedgerError(f"trial {trial_id} 未注册")
    trial = trials[trial_id]
    trial_events = _trial_events(events, trial_id)
    settled_indexes = [i for i, item in enumerate(trial_events)
                       if item["event"] == "settled"]
    if settled_indexes:
        last = trial_events[settled_indexes[-1]]
        new_steps = any(item["event"] in STEP_EVENTS
                        for item in trial_events[settled_indexes[-1] + 1:])
        if not new_steps:
            if last["state"] == state:
                return {"status": "duplicate", "trial": trial}
            raise LedgerConflict(
                f"trial {trial_id} 已落 {last['state']}，新一轮需先记录步骤事件")

    attempt = len(settled_indexes) + 1
    before = trial["state"]
    judge = _judge_from(trial)
    try:
        if trial["state"] is None:
            judge.first(state, at)
        elif trial["state"] in contract.NONSTATISTICAL_STATES:
            judge.retry(state, at)
        else:
            judge.move(state, reason or "settle", at)
    except Reject as exc:
        raise LedgerError(f"状态迁移被拒绝：{exc.code}") from exc

    record = {
        "event": "settled",
        "trial_id": trial_id,
        "attempt": attempt,
        "from": before,
        "state": judge.state,
        "reason": reason,
        "judge_seq": judge.seq,
        "rerun_index": judge.rerun,
        "rejudge_used": judge.rejudge_used,
        "root_lineage_id": trial["root_lineage_id"],
        "parent_lineage_id": trial["parent_lineage_id"],
        "plan": expected_plan,
        "payload_sha256": _digest({
            "state": judge.state, "reason": reason, "judge_seq": judge.seq,
            "attempt": attempt}),
        "at": at,
    }
    events.append(record)
    _save_events(path, events)
    return {"status": "settled", "trial": replay(events)[trial_id]}


def reopen(path=LEDGER_PATH, *, parent_trial_id: str,
           child_lineage_id: str | None = None, spec_hash: str | None = None,
           at: str | None = None) -> dict:
    """淘汰后同根重开：新建子血脉，父指针回指，序号续接父血脉。"""
    events = load_events(path)
    trials = replay(events)
    if parent_trial_id not in trials:
        raise LedgerError(f"trial {parent_trial_id} 未注册")
    parent = trials[parent_trial_id]
    parent_events = _trial_events(events, parent_trial_id)
    if child_lineage_id is not None and child_lineage_id in trials:
        return {"status": "duplicate", "trial": trials[child_lineage_id],
                "parent": parent_trial_id}
    for item in parent_events:
        if item["event"] != "reopened":
            continue
        existing = trials.get(item["child_lineage_id"], {})
        if existing.get("base_seq") == parent["judge_seq"]:
            return {"status": "duplicate", "trial": existing,
                    "parent": parent_trial_id}
    index = 1 + sum(1 for item in parent_events if item["event"] == "reopened")
    if child_lineage_id is None:
        seed = f"{parent['lineage_id']}|reopen|{index}"
        child_lineage_id = hashlib.sha256(
            seed.encode("utf-8")).hexdigest()[:12]
    if not HEX12_16.match(child_lineage_id):
        raise LedgerError("child_lineage_id 必须是 12/16 位十六进制")
    if child_lineage_id in trials:
        return {"status": "duplicate", "trial": trials[child_lineage_id],
                "parent": parent_trial_id}

    judge = _judge_from(parent)
    try:
        child = judge.reopen_child(child_lineage_id, spec_hash)
    except Reject as exc:
        raise LedgerError(f"重开被拒绝：{exc.code}") from exc

    at = _now(at)
    events.append({
        "event": "reopened",
        "trial_id": parent_trial_id,
        "child_lineage_id": child_lineage_id,
        "attempt": parent["attempt"] + 1,
        "at": at,
    })
    events.append({
        "event": "registered",
        "trial_id": child_lineage_id,
        "lineage_id": child_lineage_id,
        "root_lineage_id": parent["root_lineage_id"],
        "parent_lineage_id": parent["lineage_id"],
        "family_id": parent["family_id"],
        "spec_hash": child.spec_hash,
        "kind": "reopen",
        "batch_key": "",
        "base_seq": child.seq,
        "attempt": 1,
        "payload_sha256": _digest({
            "parent_lineage_id": parent["lineage_id"],
            "child_lineage_id": child_lineage_id,
            "base_seq": child.seq}),
        "at": at,
    })
    _save_events(path, events)
    return {"status": "reopened", "trial": replay(events)[child_lineage_id],
            "parent": parent_trial_id}


def _read_input(path) -> dict:
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8-sig"))
    except (OSError, json.JSONDecodeError) as exc:
        raise LedgerError(f"{path}: 读取失败：{exc}") from exc
    if not isinstance(payload, dict):
        raise LedgerError(f"{path}: 顶层必须是 JSON 对象")
    return payload


def _require(payload: dict, keys: set[str]) -> None:
    missing = sorted(keys - set(payload))
    if missing:
        raise LedgerError(f"输入缺字段：{missing}")


def _run_register(args) -> int:
    payload = _read_input(args.input)
    _require(payload, {"family_id", "spec_hash"})
    result = register(
        args.ledger, family_id=payload["family_id"],
        spec_hash=payload["spec_hash"], lineage_id=payload.get("lineage_id"),
        root_lineage_id=payload.get("root_lineage_id"),
        parent_lineage_id=payload.get("parent_lineage_id", "none"),
        batch_key=payload.get("batch_key", ""), at=payload.get("at"))
    print(json.dumps({"status": result["status"],
                      "trial": _summary(result["trial"])},
                     ensure_ascii=False, sort_keys=True))
    return 0


def _run_step(args) -> int:
    payload = _read_input(args.input)
    _require(payload, {"trial_id", "event"})
    result = record_step(
        args.ledger, trial_id=payload["trial_id"], event=payload["event"],
        payload=payload.get("payload"), at=payload.get("at"))
    print(json.dumps({"status": result["status"],
                      "trial": _summary(result["trial"])},
                     ensure_ascii=False, sort_keys=True))
    return 0


def _run_settle(args) -> int:
    payload = _read_input(args.input)
    _require(payload, {"trial_id"})
    result = settle(
        args.ledger, trial_id=payload["trial_id"], state=payload.get("state"),
        reason=payload.get("reason", ""), plan=payload.get("ledger_plan"),
        s6_result=payload.get("s6_result"), at=payload.get("at"))
    print(json.dumps({"status": result["status"],
                      "trial": _summary(result["trial"])},
                     ensure_ascii=False, sort_keys=True))
    return 0


def _run_reopen(args) -> int:
    payload = _read_input(args.input)
    _require(payload, {"parent_trial_id"})
    result = reopen(
        args.ledger, parent_trial_id=payload["parent_trial_id"],
        child_lineage_id=payload.get("child_lineage_id"),
        spec_hash=payload.get("spec_hash"), at=payload.get("at"))
    print(json.dumps({"status": result["status"], "parent": result["parent"],
                      "trial": _summary(result["trial"])},
                     ensure_ascii=False, sort_keys=True))
    return 0


def _run_status(args) -> int:
    if not args.trial:
        raise LedgerError("status 必须给 --trial")
    print(json.dumps(_summary(status(args.ledger, args.trial)),
                     ensure_ascii=False, sort_keys=True))
    return 0


def _summary(trial: dict) -> dict:
    keys = ("trial_id", "lineage_id", "root_lineage_id", "parent_lineage_id",
            "family_id", "kind", "state", "judge_seq", "rerun_index",
            "attempt", "state_change", "steps", "children")
    return {key: trial[key] for key in keys}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python tools/l3_ledger.py",
        description="L3 试验生命周期记账（S7）：注册/执行/统计/诊断/落状态")
    parser.add_argument("--ledger", type=Path, default=LEDGER_PATH,
                        help="台账 JSON 路径")
    sub = parser.add_subparsers(dest="command", required=True)

    register_parser = sub.add_parser("register", help="登记一次试验（按 spec_hash 幂等）")
    register_parser.add_argument("--input", type=Path, required=True)

    step_parser = sub.add_parser("step", help="记录执行/统计/诊断一步")
    step_parser.add_argument("--input", type=Path, required=True)

    settle_parser = sub.add_parser("settle", help="落判决状态并更新序号/父指针")
    settle_parser.add_argument("--input", type=Path, required=True)

    reopen_parser = sub.add_parser("reopen", help="淘汰后重开，新建子血脉")
    reopen_parser.add_argument("--input", type=Path, required=True)

    status_parser = sub.add_parser("status", help="查看单次试验的全过程")
    status_parser.add_argument("--trial", required=True)

    args = parser.parse_args(argv)
    handlers = {
        "register": _run_register,
        "step": _run_step,
        "settle": _run_settle,
        "reopen": _run_reopen,
        "status": _run_status,
    }
    try:
        return handlers[args.command](args)
    except LedgerConflict as exc:
        print(f"[l3-ledger] CONFLICT {exc}")
        return 2
    except LedgerError as exc:
        print(f"[l3-ledger] ERROR {exc}")
        return 2
    except OSError as exc:
        print(f"[l3-ledger] IO ERROR {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
