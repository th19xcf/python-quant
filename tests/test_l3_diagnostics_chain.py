"""L3 诊断链（S6）回归测试：硬否决、软告警、优先级与 S7 落账状态。"""

import numpy as np
import pytest

from tools import l3_diagnostics_chain as chain
from tools import l3_judge_model as judge_model
from tools import l3_orchestrator as orch
from tools import l3_thresholds_cs as cs
from tools import l3_thresholds_ts as ts

ROOT = "a" * 12
SPEC = "f" * 64
LINEAGE = "b" * 12


def _rng(seed=7):
    return np.random.default_rng(seed)


def _ts_inputs(seed=7):
    rng = _rng(seed)
    ret = rng.normal(0.0005, 0.01, 300)
    dates = [f"2024-{1 + i // 28:02d}-{1 + i % 28:02d}" for i in range(300)]
    return {
        "daily_net_returns": ret, "position": np.ones(300), "dates": dates,
        "turnover_events": 10, "one_way_cost": 0.0005,
        "segments": [ret[:100], ret[100:200], ret[200:]],
        "accepted_net_returns": [rng.normal(0.0002, 0.01, 300)],
        "n_windows": 14, "n_void_windows": 1, "shift_count": 40,
    }


def _cs_inputs(seed=11):
    rng = _rng(seed)
    n = 90
    rank_ic = rng.normal(0.08, 0.02, n)
    long_excess = 0.004 + 0.15 * rank_ic + rng.normal(0, 0.002, n)
    return {
        "rank_ic": rank_ic, "long_excess": long_excess,
        "cost": np.full(n, 0.0012),
        "decile_annual_net_excess": [-0.02 + 0.004 * i for i in range(10)],
        "year_net_excess": [0.10, 0.04, 0.02],
        "segment_rank_ic": [rank_ic[:30], rank_ic[30:60], rank_ic[60:90]],
        "ic_by_lag": [0.08 * 0.9 ** k for k in range(7)],
        "accepted_rank_ic": [rng.normal(0.01, 0.02, n)],
        "stock_counts": [800 + i for i in range(n)],
        "weights": [np.full(100, 0.01) for _ in range(n)],
        "n_windows": n, "n_void_windows": 2,
    }


def _negative_ts(seed=7):
    inputs = _ts_inputs(seed)
    ret = inputs["daily_net_returns"]
    inputs["daily_net_returns"] = -np.abs(ret) - 0.001
    return inputs


def _pipeline(result, mode="shadow"):
    handlers = {
        stage: (lambda: result["decision"]) if stage == "P4_diagnostics"
        else (lambda: orch.ok())
        for stage in orch.STAGE_ORDER
    }
    return orch.run_pipeline(handlers, mode=mode)


def test_hard_veto_stops_before_correlation_and_settles_eliminated():
    inputs = _negative_ts()
    ret = inputs["daily_net_returns"]
    inputs["accepted_net_returns"] = [ret]
    out = chain.evaluate(ts.LINE, **inputs)

    assert out["precedence"] == "hard_veto"
    assert out["decision"].decision == orch.SETTLE
    assert out["decision"].code == "DIRECTION_FLIP"
    assert out["evidence"]["veto"] == "V1"
    assert out["ledger"] == chain.ledger_plan("ELIMINATED")
    assert out["ledger"]["consumes_seq"] is True

    corr = next(t for t in out["hard_veto"]["triggers"]
                if t["code"] == "CORR_LIMIT")
    assert corr["value"] == pytest.approx(1.0)
    assert corr["threshold"] == ts.CORR_MAX

    piped = _pipeline(out)
    assert piped["stopped_at"] == "P4_diagnostics"
    assert piped["skipped"] == ["P5_correlation"]
    assert [row["stage"] for row in piped["ran"]][-2:] == [
        "P6_state", "P7_ledger"]
    assert piped["verdict_written"] is True


def test_soft_warning_is_recorded_but_does_not_terminate():
    inputs = _cs_inputs()
    inputs["ic_by_lag"] = [0.1, -0.05]
    out = chain.evaluate(cs.LINE, **inputs)

    assert out["decision"].decision == orch.CONTINUE
    assert out["precedence"] == "significance"
    assert out["ledger"] is None
    assert out["evidence"]["veto"] == "none"
    assert out["evidence"]["diag_missing"] == 0
    items = [w["item"] for w in out["soft_warnings"]]
    assert "6_ic_half_life" in items
    assert out["evidence"]["diag_values"]["_soft_warnings"]

    piped = _pipeline(out)
    assert piped["skipped"] == []
    assert piped["verdict_written"] is True


def test_multiple_triggers_follow_standard_precedence():
    # 数据不足 > 硬否决 > 判类诊断缺项：三者同时命中时取数据不足。
    inputs = _negative_ts()
    ret = inputs["daily_net_returns"]
    inputs["segments"] = [ret[:20], ret[20:40], ret[40:60]]
    inputs["position"] = np.array([])
    out = chain.evaluate(ts.LINE, **inputs)
    assert out["precedence"] == "data_insufficient"
    assert out["decision"].decision == orch.STOP_NO_LEDGER
    assert out["decision"].code == "DATA_INSUFFICIENT"
    assert out["evidence"]["veto"] == "none"
    assert out["ledger"] == chain.ledger_plan("DATA_INSUFFICIENT")
    assert out["ledger"]["consumes_seq"] is False

    # 去掉数据不足后，硬否决优先于判类诊断缺项。
    inputs = _negative_ts()
    inputs["position"] = np.array([])
    out = chain.evaluate(ts.LINE, **inputs)
    assert out["precedence"] == "hard_veto"
    assert out["decision"].code == "DIRECTION_FLIP"
    assert out["diag_missing"] == ["10_holding_days_windows"]

    # 多项硬否决同时命中时按 §2.5 固定顺序取 primary。
    inputs = _negative_ts()
    ret = inputs["daily_net_returns"]
    inputs["accepted_net_returns"] = [ret]
    out = chain.evaluate(ts.LINE, **inputs)
    assert set(out["hard_veto"]["codes"]) == {"DIRECTION_FLIP", "CORR_LIMIT"}
    assert out["hard_veto"]["primary"] == "DIRECTION_FLIP"
    assert out["evidence"]["veto"] == "V1"


def test_ledger_state_matches_s7_state_machine_contract():
    plans = {
        ("ELIMINATED", 1, True),
        ("DATA_INSUFFICIENT", 0, False),
        ("RETURNED", 0, False),
    }
    for state, expected_seq, consumes in plans:
        plan = chain.ledger_plan(state)
        assert plan["consumes_seq"] is consumes
        judge = judge_model.LineageJudge(ROOT, SPEC, LINEAGE)
        judge.first(plan["state"], "2026-12-06T00:00:00Z")
        assert judge.seq == expected_seq
        assert judge.state == state
        assert judge.view()["state_change"][-1][1] == state

    with pytest.raises(ValueError):
        chain.ledger_plan("PASS")
