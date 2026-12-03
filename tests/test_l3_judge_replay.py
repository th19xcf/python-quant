"""L3 单信号检验判定模型的回归测试。

判定逻辑见 ``tools/l3_judge_model.py``；案例输入与 117 项期望值见
``tests/fixtures/l3_judge_replay/cases.json``（源自 2026-12-03 对
《回测验收阶梯 L3 单信号检验标准》的逐项对拍）。任何一项与期望不符即失败。
"""

import json
from pathlib import Path

import pytest

from tools import l3_judge_model as l3

FIXTURE = (Path(__file__).resolve().parent / "fixtures" / "l3_judge_replay"
           / "cases.json")
CASES = json.loads(FIXTURE.read_text(encoding="utf-8"))

RECORD_KEYS = {"record_type", "record_id", "family_epoch", "effective_at",
               "spec", "root", "lineage", "status", "correction_target"}


def _canon(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False,
                      separators=(",", ":"))


def _record(raw, specs, family_id, patch=None):
    body = dict(raw)
    if patch:
        body.update(patch)
    extra = {k: v for k, v in body.items() if k not in RECORD_KEYS}
    spec = body.get("spec", "")
    return l3.mk(
        body["record_type"], body["record_id"], family_id,
        body["family_epoch"], body["effective_at"],
        spec=specs.get(spec, spec),
        root=body.get("root", ""), lin=body.get("lineage", ""),
        status=body.get("status", ""),
        target=body.get("correction_target", ""), **extra,
    )


def _outcome(op):
    outcome = op["outcome"]
    if isinstance(outcome, list):
        return l3.classify(*outcome, rejudged=op.get("rejudged", False),
                           reopen_first=op.get("reopen_first", False))
    return outcome


def _h_family_new(state, op):
    state["families"][op["as"]] = l3.FamilyTable(op["family_id"],
                                                 epoch=op["epoch"])


def _h_seed(state, op):
    table = state["families"][op["family"]]
    for name in op["records"]:
        rec = _record(state["records"][name], state["specs"], table.family_id)
        table.records.append(rec)
        table.by_id[rec["record_id"]] = rec


def _h_add(state, op):
    table = state["families"][op["family"]]
    rec = _record(state["records"][op["record"]], state["specs"],
                  table.family_id, op.get("patch"))
    try:
        table.add(rec)
    except l3.Reject as exc:
        state["results"][op["as"]] = {"rejected": exc.code}
        return
    state["results"][op["as"]] = {"accepted": True,
                                  "record_id": rec["record_id"]}


def _h_add_many(state, op):
    table = state["families"][op["family"]]
    for name in op["records"]:
        table.add(_record(state["records"][name], state["specs"],
                          table.family_id))


def _h_snapshot(state, op):
    table = state["families"][op["family"]]
    state["results"][op["as"]] = table.snapshot(op["at"])


def _h_snapshot_hash(state, op):
    table = state["families"][op["family"]]
    records = [table.by_id[rid] for rid in op["ids"]]
    state["results"][op["as"]] = l3.snapshot_hash(records)


def _h_records_hash(state, op):
    table = state["families"][op["family"]]
    state["results"][op["as"]] = l3.snapshot_hash(table.records)


def _h_observe(state, op):
    table = state["families"][op["family"]]
    state["results"][op["as"]] = {
        "frozen": table.frozen,
        "epoch": table.epoch,
        "record_count": len(table.records),
    }


def _h_has_record(state, op):
    table = state["families"][op["family"]]
    state["results"][op["as"]] = op["record_id"] in table.by_id


def _h_auto_freeze(state, op):
    table = state["families"][op["family"]]
    rec = table.auto_freeze_if_needed(op["at"], op["record_id"])
    state["results"][op["as"]] = ({"none": True} if rec is None
                                  else {"status": rec["status"]})


def _h_set_frozen(state, op):
    state["families"][op["family"]].frozen = op["frozen"]


def _h_count_view(state, op):
    table = state["families"][op["family"]]
    view = l3.count_view(table.records, op["epoch"])
    state["results"][op["as"]] = view["n_trials"]


def _h_digest_membership(state, op):
    records = []
    for name in op["records"]:
        rec = _record(state["records"][name], state["specs"], name)
        if op.get("override_epoch"):
            rec = dict(rec)
            rec["family_epoch"] = op["override_epoch"]
        records.append(rec)
    state["results"][op["as"]] = l3.digest(l3.membership(records))


def _h_judge_new(state, op):
    state["judges"][op["as"]] = l3.LineageJudge(
        op["root"], state["specs"][op["spec"]], op["lineage"],
        start_seq=op.get("start_seq", 0))


def _h_first(state, op):
    judge = state["judges"][op["judge"]]
    judge.first(_outcome(op), op["at"], reopen=op.get("reopen", False))
    if "as" in op:
        state["results"][op["as"]] = {"state": judge.state}


def _h_move(state, op):
    judge = state["judges"][op["judge"]]
    try:
        judge.move(op["to"], op["reason"], op["at"])
    except l3.Reject as exc:
        state["results"][op["as"]] = {"outcome": exc.code}
        return
    state["results"][op["as"]] = {"outcome": "ACCEPTED"}


def _h_rejudge(state, op):
    state["judges"][op["judge"]].rejudge(_outcome(op), op["at"])


def _h_rerun(state, op):
    state["judges"][op["judge"]].rerun_after_invalidated(_outcome(op),
                                                         op["at"])


def _h_view(state, op):
    judge = state["judges"][op["judge"]]
    snap = state["results"][op["snapshot"]] if "snapshot" in op else None
    state["results"][op["as"]] = judge.view(snap)


def _h_observe_judge(state, op):
    judge = state["judges"][op["judge"]]
    state["results"][op["as"]] = {"state": judge.state, "rerun": judge.rerun,
                                  "judge_seq": judge.seq}


def _h_classify(state, op):
    state["results"][op["as"]] = l3.classify(
        *op["args"], rejudged=op.get("rejudged", False),
        reopen_first=op.get("reopen_first", False))


HANDLERS = {
    "family_new": _h_family_new, "seed": _h_seed, "add": _h_add,
    "add_many": _h_add_many, "snapshot": _h_snapshot,
    "snapshot_hash": _h_snapshot_hash, "records_hash": _h_records_hash,
    "observe": _h_observe, "has_record": _h_has_record,
    "auto_freeze": _h_auto_freeze, "set_frozen": _h_set_frozen,
    "count_view": _h_count_view, "digest_membership": _h_digest_membership,
    "judge_new": _h_judge_new, "first": _h_first, "move": _h_move,
    "rejudge": _h_rejudge, "rerun": _h_rerun, "view": _h_view,
    "observe_judge": _h_observe_judge, "classify": _h_classify,
}


def _execute(cases):
    state = {"specs": cases["specs"], "records": cases["records"],
             "families": {}, "judges": {}, "results": {}}
    for scenario in cases["scenarios"]:
        for op in scenario["ops"]:
            HANDLERS[op["op"]](state, op)
    return state["results"]


RESULTS = _execute(CASES)
CHECK_IDS = [f"{index:03d}-{check['case']}-{check['field']}"
             for index, check in enumerate(CASES["checks"])]


def _resolve(spec):
    if not isinstance(spec, dict):
        return spec
    if spec.get("kind") == "membership_has":
        snap = RESULTS[spec["ref"]]
        return any(item["record_id"] == spec["record_id"]
                   for item in snap["epoch_membership"])
    if "ref" in spec:
        value = RESULTS[spec["ref"]]
        field = spec.get("field")
        if field is None:
            return value
        for key in ([field] if isinstance(field, str) else field):
            value = value[key]
        return value
    if "list" in spec:
        return [_resolve(item) for item in spec["list"]]
    if "compare" in spec:
        left = _resolve(spec["left"])
        right = _resolve(spec["right"])
        return left == right if spec["compare"] == "eq" else left != right
    raise AssertionError(f"无法解析的 actual 描述: {spec}")


@pytest.mark.parametrize("check", CASES["checks"], ids=CHECK_IDS)
def test_l3_judge_replay_matches_standard(check):
    actual = _resolve(check["actual"])
    assert _canon(actual) == _canon(check["expected"]), (
        f"{check['doc']}: expected={check['expected']!r} actual={actual!r}")


def test_fixture_keeps_117_checks():
    assert len(CASES["checks"]) == 117
