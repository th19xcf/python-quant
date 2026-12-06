"""L3 试验生命周期记账（tools/l3_ledger.py）的回归测试。

覆盖 S7 五类场景：正常一次走完、硬否决中止、数据不足不占号、
重复预注册幂等、失败后重入续账；另加重开父指针与序号上限。
"""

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
