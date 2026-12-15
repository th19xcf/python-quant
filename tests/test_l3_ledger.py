"""L3 试验生命周期记账（tools/l3_ledger.py）的回归测试。

覆盖 S7 五类场景：正常一次走完、硬否决中止、数据不足不占号、
重复预注册幂等、失败后重入续账；另加重开父指针与序号上限。
"""

import hashlib
import json
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from tools import l3_diagnostics_chain as chain
from tools import l3_ledger as ledger

SPEC = "a" * 64
LINEAGE = SPEC[:12]
FAMILY = "fam-1"


def _path(tmp_path):
    return tmp_path / "l3_trial_ledger.json"


def _register(path, **overrides):
    body = {"family_id": FAMILY, "spec_hash": SPEC}
    body.update(overrides)
    return ledger.register(path, **body)


def _events(path):
    return ledger.load_events(path)


def _walk(path):
    return [event["event"] for event in _events(path)]


def test_full_lifecycle_records_every_step(tmp_path):
    path = _path(tmp_path)
    assert _register(path)["status"] == "registered"
    ledger.record_step(path, trial_id=LINEAGE, event="executed",
                       payload={"data_end": "2026-09-30"})
    ledger.record_step(path, trial_id=LINEAGE, event="statistics",
                       payload={"DSR": 0.20, "p": 0.40})
    ledger.record_step(path, trial_id=LINEAGE, event="diagnostics",
                       payload={"veto": "none"})
    trial = ledger.settle(path, trial_id=LINEAGE, state="ELIMINATED",
                          reason="dsr")["trial"]

    assert _walk(path) == ["registered", "executed", "statistics",
                           "diagnostics", "settled"]
    assert trial["state"] == "ELIMINATED"
    assert trial["judge_seq"] == 1
    assert len(trial["steps"]) == 5
    assert [(c["from"], c["to"], c["reason"])
            for c in trial["state_change"]] == [
        (None, "ELIMINATED", "dsr")]


def test_hard_veto_settles_without_statistics(tmp_path):
    path = _path(tmp_path)
    _register(path)
    ledger.record_step(path, trial_id=LINEAGE, event="executed", payload={})
    s6_result = {"precedence": "hard_veto",
                 "ledger": chain.ledger_plan("ELIMINATED")}
    trial = ledger.settle(path, trial_id=LINEAGE, s6_result=s6_result)["trial"]

    assert trial["state"] == "ELIMINATED"
    assert trial["judge_seq"] == 1
    assert "statistics" not in _walk(path)
    assert _walk(path).count("settled") == 1


def test_data_insufficient_does_not_consume_seq(tmp_path):
    path = _path(tmp_path)
    _register(path)
    ledger.record_step(path, trial_id=LINEAGE, event="executed", payload={})
    ledger.record_step(path, trial_id=LINEAGE, event="diagnostics",
                       payload={"data_state": "数据不足"})
    first = ledger.settle(path, trial_id=LINEAGE, state="DATA_INSUFFICIENT",
                          reason="K<30")["trial"]
    assert first["state"] == "DATA_INSUFFICIENT"
    assert first["judge_seq"] == 0

    ledger.record_step(path, trial_id=LINEAGE, event="executed",
                       payload={"data_end": "2026-12-31"})
    ledger.record_step(path, trial_id=LINEAGE, event="statistics",
                       payload={"DSR": 0.20})
    ledger.record_step(path, trial_id=LINEAGE, event="diagnostics",
                       payload={"veto": "none"})
    second = ledger.settle(path, trial_id=LINEAGE, state="ELIMINATED",
                           reason="dsr")["trial"]

    assert second["judge_seq"] == 1
    assert second["rerun_index"] == 2
    assert [(c["from"], c["to"]) for c in second["state_change"]] == [
        (None, "DATA_INSUFFICIENT"), ("DATA_INSUFFICIENT", "ELIMINATED")]


def test_duplicate_preregistration_is_idempotent(tmp_path):
    path = _path(tmp_path)
    first = _register(path)
    second = _register(path)

    assert first["status"] == "registered"
    assert second["status"] == "duplicate"
    assert len(_events(path)) == 1
    with pytest.raises(ledger.LedgerConflict):
        _register(path, lineage_id="b" * 12)


def test_reentry_after_failure_resumes_without_new_seq(tmp_path):
    path = _path(tmp_path)
    _register(path)
    ledger.record_step(path, trial_id=LINEAGE, event="executed",
                       payload={"data_end": "2026-09-30"})

    # 模拟中断后重入：注册与执行各重放一次，不得产生重复账目。
    assert _register(path)["status"] == "duplicate"
    replay = ledger.record_step(path, trial_id=LINEAGE, event="executed",
                                payload={"data_end": "2026-09-30"})
    assert replay["status"] == "duplicate"

    ledger.record_step(path, trial_id=LINEAGE, event="statistics",
                       payload={"DSR": 0.10})
    ledger.record_step(path, trial_id=LINEAGE, event="diagnostics",
                       payload={"veto": "none"})
    trial = ledger.settle(path, trial_id=LINEAGE, state="ELIMINATED",
                          reason="dsr")["trial"]

    events = _walk(path)
    assert events.count("registered") == 1
    assert events.count("executed") == 1
    assert events.count("settled") == 1
    assert trial["judge_seq"] == 1


def test_same_step_with_different_payload_conflicts(tmp_path):
    path = _path(tmp_path)
    _register(path)
    ledger.record_step(path, trial_id=LINEAGE, event="executed",
                       payload={"data_end": "2026-09-30"})

    assert ledger.record_step(path, trial_id=LINEAGE, event="executed",
                              payload={"data_end": "2026-09-30"})["status"] == "duplicate"
    with pytest.raises(ledger.LedgerConflict):
        ledger.record_step(path, trial_id=LINEAGE, event="executed",
                           payload={"data_end": "2026-12-04"})
    assert _walk(path) == ["registered", "executed"]


def test_concurrent_writes_keep_every_trial(tmp_path):
    path = _path(tmp_path)
    count = 16

    def write(index: int) -> None:
        spec = hashlib.sha256(f"concurrent-{index}".encode()).hexdigest()
        ledger.register(path, family_id=f"fam-{index}", spec_hash=spec)
        ledger.record_step(path, trial_id=spec[:12], event="executed",
                           payload={"index": index})

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(write, range(count)))

    events = _events(path)
    assert sum(e["event"] == "registered" for e in events) == count
    assert sum(e["event"] == "executed" for e in events) == count
    for index in range(count):
        spec = hashlib.sha256(f"concurrent-{index}".encode()).hexdigest()
        trial = ledger.status(path, spec[:12])
        assert [step["event"] for step in trial["steps"]] == [
            "registered", "executed"]


def test_legacy_whole_table_file_migrates_without_loss(tmp_path):
    path = _path(tmp_path)
    _register(path)
    events = _events(path)
    legacy = tmp_path / "legacy.json"
    legacy.write_text(json.dumps(
        {"schema_version": 1, "description": "旧版整表", "events": events},
        ensure_ascii=False, indent=2), encoding="utf-8")

    ledger.record_step(legacy, trial_id=LINEAGE, event="executed",
                       payload={"data_end": "2026-12-04"})
    assert _walk(legacy) == ["registered", "executed"]
    assert legacy.read_bytes().count(b"\n") == 2  # 一行一个事务批次
    for line in legacy.read_text(encoding="utf-8").splitlines():
        assert isinstance(json.loads(line)["events"], list)


def test_uncommitted_partial_tail_is_ignored_and_repaired(tmp_path):
    path = _path(tmp_path)
    _register(path)
    with path.open("ab") as handle:  # 模拟崩溃留下未提交半行
        handle.write(b'{"schema_version":1,"events":[{"event":"regi')

    assert _walk(path) == ["registered"]
    ledger.record_step(path, trial_id=LINEAGE, event="executed", payload={})
    assert _walk(path) == ["registered", "executed"]
    assert path.read_bytes().endswith(b"\n")


def test_append_cost_does_not_grow_quadratically(tmp_path):
    def measure(n: int) -> float:
        path = tmp_path / f"perf_{n}.json"
        ids = []
        for index in range(n):
            spec = hashlib.sha256(f"perf-{n}-{index}".encode()).hexdigest()
            ledger.register(path, family_id="perf", spec_hash=spec)
            ids.append(spec[:12])
        started = time.perf_counter()
        for index, trial_id in enumerate(ids):
            ledger.record_step(path, trial_id=trial_id, event="executed",
                               payload={"index": index})
        return time.perf_counter() - started

    small = measure(64)
    large = measure(256)  # 4 倍落账次数
    # 线性约 4 倍；旧实现整表重写在此处会接近 16 倍。
    assert large < max(small, 0.02) * 8, f"small={small:.4f}s large={large:.4f}s"


def test_reopen_links_parent_and_continues_seq(tmp_path):
    path = _path(tmp_path)
    _register(path)
    ledger.record_step(path, trial_id=LINEAGE, event="executed", payload={})
    ledger.record_step(path, trial_id=LINEAGE, event="diagnostics", payload={})
    ledger.settle(path, trial_id=LINEAGE, state="ELIMINATED", reason="veto")

    child = ledger.reopen(path, parent_trial_id=LINEAGE)["trial"]
    assert child["parent_lineage_id"] == LINEAGE
    assert child["root_lineage_id"] == LINEAGE
    assert child["kind"] == "reopen"
    assert child["base_seq"] == 1
    assert ledger.reopen(path, parent_trial_id=LINEAGE)["status"] == "duplicate"

    ledger.record_step(path, trial_id=child["trial_id"], event="executed",
                       payload={})
    ledger.record_step(path, trial_id=child["trial_id"], event="diagnostics",
                       payload={})
    second = ledger.settle(path, trial_id=child["trial_id"],
                           state="ELIMINATED", reason="veto")["trial"]
    assert second["judge_seq"] == 2

    grand = ledger.reopen(path, parent_trial_id=child["trial_id"])["trial"]
    assert grand["base_seq"] == 2
    ledger.record_step(path, trial_id=grand["trial_id"], event="executed",
                       payload={})
    ledger.record_step(path, trial_id=grand["trial_id"], event="diagnostics",
                       payload={})
    third = ledger.settle(path, trial_id=grand["trial_id"],
                          state="ELIMINATED", reason="veto")["trial"]
    assert third["judge_seq"] == 3
    with pytest.raises(ledger.LedgerError):
        ledger.reopen(path, parent_trial_id=grand["trial_id"])


def test_note_is_annotation_only(tmp_path):
    path = _path(tmp_path)
    _register(path)
    ledger.record_step(path, trial_id=LINEAGE, event="executed", payload={})
    ledger.record_step(path, trial_id=LINEAGE, event="diagnostics", payload={})
    ledger.settle(path, trial_id=LINEAGE, state="ELIMINATED", reason="veto")
    before = ledger.lookup(path, LINEAGE)[0]

    note = {"conclusion": "统计通过、经济不成立", "action": "不进入组合叠加"}
    assert ledger.note(path, trial_id=LINEAGE, payload=note)["status"] == "recorded"
    assert ledger.note(path, trial_id=LINEAGE, payload=note)["status"] == "duplicate"

    assert _walk(path)[-1] == "noted"
    after = ledger.lookup(path, LINEAGE)[0]
    assert after["state"] == before["state"] == "ELIMINATED"
    assert after["judge_seq"] == before["judge_seq"] == 1
    assert after["state_change"] == before["state_change"]
    with pytest.raises(ledger.LedgerError):
        ledger.note(path, trial_id="ffffffffffff", payload=note)


def test_review_transition_keeps_seq_without_new_steps(tmp_path):
    path = _path(tmp_path)
    _register(path)
    ledger.record_step(path, trial_id=LINEAGE, event="executed", payload={})
    ledger.record_step(path, trial_id=LINEAGE, event="statistics",
                       payload={"DSR": 0.88})
    ledger.record_step(path, trial_id=LINEAGE, event="diagnostics",
                       payload={"veto": "none"})
    ledger.settle(path, trial_id=LINEAGE, state="STATISTICAL_PASS",
                  reason="classification")

    moved = ledger.transition(path, trial_id=LINEAGE, state="PENDING_REVIEW",
                              reason="review_submitted",
                              at="2026-12-15T00:00:00Z")
    trial = moved["trial"]
    assert moved["status"] == "settled"
    assert trial["state"] == "PENDING_REVIEW"
    assert trial["judge_seq"] == 1 and trial["rerun_index"] == 1
    assert [(item["from"], item["to"]) for item in trial["state_change"]] == [
        (None, "STATISTICAL_PASS"), ("STATISTICAL_PASS", "PENDING_REVIEW")]
    assert ledger.transition(path, trial_id=LINEAGE, state="PENDING_REVIEW",
                             reason="review_submitted")["status"] == "duplicate"

    approved = ledger.transition(path, trial_id=LINEAGE, state="PASS",
                                 reason="review_approved")
    assert approved["trial"]["state"] == "PASS"
    assert approved["trial"]["judge_seq"] == 1
    with pytest.raises(ledger.LedgerError):
        ledger.transition(path, trial_id=LINEAGE, state="SUSPENDED",
                          reason="not_review_state")


def test_review_transition_rejects_eliminated_trial(tmp_path):
    path = _path(tmp_path)
    _register(path)
    ledger.record_step(path, trial_id=LINEAGE, event="executed", payload={})
    ledger.settle(path, trial_id=LINEAGE, state="ELIMINATED", reason="veto")
    with pytest.raises(ledger.LedgerError, match="不在复核阶段"):
        ledger.transition(path, trial_id=LINEAGE, state="PENDING_REVIEW",
                          reason="review_submitted")
