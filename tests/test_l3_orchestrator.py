"""L3 P0–P7 编排、命中即停与九状态判定的回归测试（TD-B-04）。"""

import pytest

from tools import l3_judge_model as l3
from tools import l3_orchestrator as orch


def _handlers(overrides=None):
    overrides = overrides or {}
    return {stage: overrides.get(stage, lambda: orch.ok())
            for stage in orch.STAGE_ORDER}


def test_dry_run_lists_all_stages_in_order():
    rows = orch.dry_run("shadow")
    assert [r["stage"] for r in rows] == list(orch.STAGE_ORDER)
    assert rows[0]["stage"] == "P0_preregister"
    assert rows[-1]["stage"] == "P7_ledger"


def test_pipeline_all_continue_runs_every_stage():
    result = orch.run_pipeline(_handlers(), mode="shadow")
    assert [r["stage"] for r in result["ran"]] == list(orch.STAGE_ORDER)
    assert result["skipped"] == []
    assert result["verdict_written"] is True
    assert result["exit_code"] == 0


def test_data_insufficient_stops_before_statistics_and_writes_no_verdict():
    result = orch.run_pipeline(
        _handlers({"P2_windows": lambda: orch.stop_no_ledger("DATA_INSUFFICIENT")}),
        mode="shadow")
    assert [r["stage"] for r in result["ran"]] == ["P0_preregister",
                                                  "P1_data_freeze",
                                                  "P2_windows"]
    assert result["skipped"] == list(orch.STAGE_ORDER[3:])
    assert result["stopped_at"] == "P2_windows"
    assert result["verdict_written"] is False
    assert result["exit_code"] == 2


def test_hard_veto_skips_correlation_but_still_settles():
    result = orch.run_pipeline(
        _handlers({"P4_diagnostics": lambda: orch.settle("DIRECTION_FLIP")}),
        mode="formal")
    ran = [r["stage"] for r in result["ran"]]
    assert ran[:5] == list(orch.STAGE_ORDER[:5])
    assert "P5_correlation" not in ran
    assert ran[-2:] == ["P6_state", "P7_ledger"]
    assert result["skipped"] == ["P5_correlation"]
    assert result["stopped_at"] == "P4_diagnostics"
    assert result["verdict_written"] is True
    assert result["exit_code"] == 0


def test_settle_at_p6_does_not_skip_forward():
    result = orch.run_pipeline(
        _handlers({"P6_state": lambda: orch.settle("ELIMINATED")}),
        mode="shadow")
    assert [r["stage"] for r in result["ran"]] == list(orch.STAGE_ORDER)
    assert result["skipped"] == []


def test_precedence_follows_standard_order():
    assert orch.primary_stop(["significance", "hard_veto"]) == "hard_veto"
    assert orch.primary_stop(["diag_missing", "data_insufficient"]) == \
        "data_insufficient"
    assert orch.primary_stop(["significance"]) == "significance"
    assert orch.primary_stop([]) is None


def test_invalid_stage_result_rejected():
    with pytest.raises(ValueError):
        orch.StageResult("unknown")
    with pytest.raises(ValueError):
        orch.StageResult(orch.STOP_NO_LEDGER, "")


def test_unknown_mode_and_missing_handler_rejected():
    with pytest.raises(ValueError):
        orch.run_pipeline({}, mode="live")
    with pytest.raises(KeyError):
        orch.run_pipeline({}, mode="shadow")


# ---------------- 判定状态机 ----------------

ROOT = "a" * 12
SPEC = "f" * 64


def _judge(start_seq=0):
    return l3.LineageJudge(ROOT, SPEC, "b" * 12, start_seq=start_seq)


def test_nine_states_are_all_reachable():
    seen = {s for pair in l3.ALLOWED_TRANSITIONS for s in pair}
    seen |= set(l3.FIRST_OUTCOMES)
    assert seen == set(l3.JUDGE_STATES)
    assert len(l3.JUDGE_STATES) == 9


def test_data_insufficient_takes_precedence_in_classify():
    assert l3.classify(0.99, 0.001, data_insufficient=True) == \
        "DATA_INSUFFICIENT"
    assert l3.classify(None, 0.5, data_insufficient=True) == "DATA_INSUFFICIENT"


def test_returned_does_not_consume_judge_seq_then_retry_does():
    judge = _judge()
    judge.first("RETURNED", "2026-12-06T00:00:00Z")
    assert judge.seq == 0
    judge.retry("STATISTICAL_PASS", "2026-12-06T01:00:00Z")
    assert judge.seq == 1
    assert judge.state == "STATISTICAL_PASS"


def test_data_insufficient_then_retry_increments_once():
    judge = _judge()
    judge.first("DATA_INSUFFICIENT", "2026-12-06T00:00:00Z")
    assert judge.seq == 0
    judge.retry("ELIMINATED", "2026-12-06T01:00:00Z")
    assert judge.seq == 1


def test_nonstatistical_state_cannot_move_directly():
    judge = _judge()
    judge.first("RETURNED", "2026-12-06T00:00:00Z")
    with pytest.raises(l3.Reject):
        judge.move("STATISTICAL_PASS", "manual", "2026-12-06T01:00:00Z")


def test_reopen_child_links_parent_and_occupies_seq_three():
    parent = _judge(start_seq=1)
    parent.first("ELIMINATED", "2026-12-06T00:00:00Z")
    child = parent.reopen_child("c" * 12)
    assert child.parent_lineage_id == parent.lineage_id
    assert child.kind == "reopen"
    assert child.seq == 2
    child.first("STATISTICAL_PASS", "2026-12-06T01:00:00Z", reopen=True)
    assert child.seq == 3
    assert child.view()["parent_lineage_id"] == parent.lineage_id


def test_reopen_rejects_wrong_seq_and_suspend_and_non_eliminated():
    parent = _judge(start_seq=1)
    parent.first("ELIMINATED", "t")
    with pytest.raises(l3.Reject):
        parent.reopen_child(parent.lineage_id)
    child = parent.reopen_child("c" * 12)
    with pytest.raises(l3.Reject):
        child.first("SUSPENDED", "t", reopen=True)
    with pytest.raises(l3.Reject):
        _judge(start_seq=1).reopen_child("c" * 12)
    exhausted = _judge(start_seq=2)
    exhausted.first("ELIMINATED", "t")
    with pytest.raises(l3.Reject):
        exhausted.reopen_child("c" * 12)
