"""L3 端到端编排（S8）回归测试：单标的全链、批量部分失败、影子隔离与重跑幂等。"""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from tools import l3_contract as contract
from tools import l3_ledger as ledger
from tools import l3_pipeline as pipeline
from tools import l3_shadow_guard as guard

DATA_END = "2026-12-04"
SAMPLE_START = "2009-01-05"


def _weekdays(start: str, end: str) -> list[date]:
    day = date.fromisoformat(start)
    stop = date.fromisoformat(end)
    out = []
    while day <= stop:
        if day.weekday() < 5:
            out.append(day)
        day += timedelta(days=1)
    return out


def _frame(seed: int) -> pl.DataFrame:
    days = _weekdays(SAMPLE_START, DATA_END)
    rng = np.random.default_rng(seed)
    noise = rng.normal(0.0, 0.004, len(days))
    close = 100.0 * np.cumprod(1.0 + 0.00025 + noise)
    open_ = close * (1.0 + rng.normal(0.0, 0.0004, len(days)))
    return pl.DataFrame({
        "date": days,
        "open": open_,
        "high": np.maximum(open_, close) * 1.002,
        "low": np.minimum(open_, close) * 0.998,
        "close": close,
        "volume": np.full(len(days), 1_000_000.0),
    })


def _provider(frames: dict[str, pl.DataFrame], missing: set[str] = frozenset()):
    def provider(codes, start, end, frequency, adjustment, as_of):
        out = {}
        for code in codes:
            if code in missing:
                raise RuntimeError(f"{code}: SIMULATED_MISSING")
            out[code] = frames[code]
        return out

    return provider


def _spec(code: str) -> dict:
    return {
        "hold_period_h": 21,
        "signal_definition": {
            "input_fields": ["close", "high", "low", "open", "volume"],
            "lookback": 20,
            "lag": 1,
            "transform_params": {
                "winsorize": "none",
                "winsorize_threshold": None,
                "standardize": "zscore",
                "missing": "drop",
                "formula_digest": "a" * 64,
                "formula_canonicalizer_version": contract.FORMULA_CANON_VERSION,
                "formula_digest_algorithm": contract.FORMULA_DIGEST_ALGORITHM,
                "formula_registry_version": "L3-FORMULA-REG-v1",
            },
        },
        "ic_definition": {"method": "spearman"},
        "stock_universe": {"codes": [code]},
        "nw_lag_rule": contract.NW_LAG_RULE,
        "n_groups": 10,
        "segment_splits": list(contract.SEGMENT_SPLITS),
        "nominal_portfolio": {
            "name": "ts_long_flat", "etf_code": code,
            "etf_round_trip_bp": 16.5,
        },
        "null_distribution": {
            "method": "circular_shift", "B": 500, "block_len": 21,
            "batch_key": "b-s8",
        },
        "exit_rules": dict(contract.EXIT_RULES),
        "etf_round_trip_bp": 16.5,
        "direction": "long",
        "v_rule": "V1",
        "benchmark_definition": dict(contract.BENCHMARK_FIXED["ts_long_flat"]),
    }


def _case(code: str, family: str) -> dict:
    return {
        "family_id": family,
        "batch_key": "b-s8",
        "spec": _spec(code),
        "signal": {"weight": 1.0, "start_index": 0},
        "sample_start": SAMPLE_START,
    }


@pytest.fixture
def shadow_env(tmp_path, monkeypatch):
    monkeypatch.setattr(guard, "SHADOW_ROOT", tmp_path / "shadow")
    monkeypatch.setattr(contract, "SHADOW_ROOT", tmp_path / "shadow")
    monkeypatch.setattr(guard, "EVIDENCE_DIR", tmp_path / "docs" / "evidence")
    return tmp_path


def _run(case, tmp_path, provider):
    return pipeline.run_batch(
        [case], data_end=DATA_END, mode="shadow", provider=provider,
        out_root=tmp_path / "shadow" / "runs",
        ledger_path=tmp_path / "shadow" / "runs" / "ledger.json",
        limit_table=False)


def test_single_symbol_end_to_end_shadow(shadow_env):
    tmp_path = shadow_env
    provider = _provider({"510050.SH": _frame(7)})
    summary = _run(_case("510050.SH", "fam-ts"), tmp_path, provider)

    assert summary["exit_code"] == 0
    assert summary["completed"] == ["shadow:fam-ts"]
    case = summary["cases"][0]
    assert case["status"] == "ok"
    assert case["state"] in contract.STATES
    assert case["verdict"] == pipeline.VERDICT_FOR_STATE[case["state"]]

    verdict = Path(case["verdict_path"])
    fields, evidence = contract.load_verdict_document(verdict)
    assert fields["family_id"].startswith(guard.SHADOW_PREFIX)
    assert evidence["family_id"].startswith(guard.SHADOW_PREFIX)
    assert fields["state"] == case["state"]
    assert evidence["K"] == evidence["T_eff"] // evidence["h"]

    prereg = json.loads(
        (verdict.parent / "preregistration.json").read_text(encoding="utf-8"))
    assert prereg["shadow_only"] is True
    assert prereg["family_id"].startswith(guard.SHADOW_PREFIX)

    # 影子写入不得触碰正式证据目录。
    assert not (tmp_path / "docs" / "evidence").exists()


def test_batch_partial_failure_is_summarised(shadow_env):
    tmp_path = shadow_env
    provider = _provider(
        {"510050.SH": _frame(7)}, missing={"999999.SH"})
    summary = pipeline.run_batch(
        [_case("510050.SH", "fam-ok"), _case("999999.SH", "fam-bad")],
        data_end=DATA_END, mode="shadow", provider=provider,
        out_root=tmp_path / "shadow" / "runs",
        ledger_path=tmp_path / "shadow" / "runs" / "ledger.json",
        limit_table=False)

    assert summary["completed"] == ["shadow:fam-ok"]
    assert summary["failed"] == ["shadow:fam-bad"]
    assert summary["exit_code"] == 1
    failed = next(c for c in summary["cases"] if c["family_id"] == "shadow:fam-bad")
    assert failed["status"] == "failed"
    assert failed["stage"] == "P1_data_freeze"
    assert "SIMULATED_MISSING" in failed["reason"]


def test_rerun_is_byte_stable_and_ledger_idempotent(shadow_env):
    tmp_path = shadow_env
    provider = _provider({"510050.SH": _frame(7)})
    case = _case("510050.SH", "fam-ts")
    ledger_path = tmp_path / "shadow" / "runs" / "ledger.json"

    first = pipeline.run_case(
        case, data_end=DATA_END, mode="shadow", provider=provider,
        out_root=tmp_path / "shadow" / "runs", ledger_path=ledger_path,
        limit_table=False)
    first_bytes = Path(first["verdict_path"]).read_bytes()
    first_events = len(ledger.load_events(ledger_path))

    second = pipeline.run_case(
        case, data_end=DATA_END, mode="shadow", provider=provider,
        out_root=tmp_path / "shadow" / "runs", ledger_path=ledger_path,
        limit_table=False)

    assert second["status"] == "ok"
    assert second["replay"] is True
    assert Path(second["verdict_path"]).read_bytes() == first_bytes
    assert len(ledger.load_events(ledger_path)) == first_events
