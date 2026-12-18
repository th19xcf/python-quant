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


def test_m399_stats_block_keeps_real_p_with_limited_marker():
    """M=399 按实际样本出证据：保留真实 p，并标 sample_limited。"""
    result = {
        "DSR": 0.9123,
        "stat": {"n_windows": 400},
        "p": {"p_empirical": 0.0196, "p_first": 0.0196, "stage": "first",
              "expanded": False, "p_expand_blocked": False,
              "B": 399, "B_final": 399, "unique_null_samples": 399,
              "n_duplicate_null_samples": 0, "rng_seed": 11},
        "samples": dict.fromkeys(pipeline.stats.SAMPLE_FIELDS, 0),
        "seed": 11,
        "status": "ok",
        "missing": {},
    }
    block, dsr, p_value, reason = pipeline._stats_block(
        result, "a" * 64, DATA_END)
    assert block["p_empirical"] == pytest.approx(0.0196)
    assert block["sample_limited"] is True
    assert block["B"] == 399 and block["B_final"] == 399
    assert p_value == pytest.approx(0.0196) and dsr == 0.9123
    assert reason == ""


def test_equity_curve_metrics_reports_drawdown_and_calmar(tmp_path):
    """逐日净值曲线：回撤取曲线起点 NAV=1 为初始峰值，回撤区间与 Calmar 可复核。"""
    days = [day.isoformat() for day in _weekdays("2020-01-06", "2020-02-14")]
    assert len(days) == 30
    nets = [0.05, -0.10, 0.02]
    windows = {
        "h": 10, "T_total": 30,
        "windows": [
            {"window_id": f"w{index}", "void": False, "segment": 0,
             "days": days[index * 10:(index + 1) * 10]}
            for index in range(3)
        ],
    }
    execution = {"window_returns": [
        {"window_id": f"w{index}", "net_return": net}
        for index, net in enumerate(nets)]}
    metrics = pipeline.equity_curve_metrics(windows, execution)

    cum = 1.05 * 0.90 * 1.02 - 1.0
    assert metrics["n_days"] == 30
    assert metrics["cum_return"] == pytest.approx(cum, abs=1e-12)
    assert metrics["max_drawdown"] == pytest.approx(-0.10, abs=1e-12)
    assert metrics["drawdown_peak_date"] == days[9]
    assert metrics["drawdown_trough_date"] == days[19]
    assert metrics["drawdown_recovery_date"] is None
    assert metrics["drawdown_days"] == 20
    annual = (1.0 + cum) ** (252 / 30) - 1.0
    assert metrics["annual_return"] == pytest.approx(annual, abs=1e-12)
    assert metrics["calmar"] == pytest.approx(annual / 0.10, abs=1e-12)

    out = pipeline.write_equity_curve(tmp_path, metrics)
    lines = out.read_text(encoding="utf-8").splitlines()
    assert lines[0] == "date,nav,drawdown,window_id"
    assert len(lines) == 31 and lines[1].startswith(days[0] + ",")
    record = pipeline.drawdown_record(metrics, out)
    assert "nav" not in record and record["equity_curve"] == str(out)


def test_evaluate_m399_produces_evidence_not_data_insufficient():
    """统计层 M=399 按实际样本出 p，不得降级成 DATA_INSUFFICIENT。"""
    k, h = 400, 1
    returns = np.random.default_rng(20261206).normal(0.004, 0.03, k)
    windows = {
        "line": "ts_long_flat", "h": h, "K": k, "K_full": k, "K_void": 0,
        "K_void_ratio": 0.0, "K_seg": [k, 0, 0], "K_void_seg": [0, 0, 0],
        "T_eff": k * h, "tail_days": 0, "shift_count": k * h - 2 * h + 1,
        "data_state": "数据充分", "data_sufficient": True,
        "data_insufficient_reasons": [],
    }
    execution = {"window_returns": [
        {"window_id": f"ts_long_flat#{index:04d}", "index": index,
         "segment": 0, "net_return": float(value)}
        for index, value in enumerate(returns)]}
    out = pipeline.stats.evaluate(
        windows, execution, n_trials=1, seed=11,
        spec_hash="a" * 64, data_end=DATA_END,
        frozen_null_samples=np.linspace(0.01, 0.99, 399))
    assert out["status"] == "ok"
    assert out["data_sufficient"] is True
    assert out["p"]["B"] == 399
    assert out["p"]["p_empirical"] is not None
    assert out["p"]["p_empirical"] != 1.0
    assert "p_empirical" not in out["missing"]
    evidence = pipeline.stats.statistics_evidence(out)
    assert evidence["sample_limited"] is True
    assert evidence["p_empirical"] == pytest.approx(
        out["p"]["p_empirical"])


def _family_table(path: Path) -> Path:
    base = {'lineage_id': 'a' * 12, 'at': '2026-12-01', 'spec_hash': 'b' * 64,
            'batch_key': 'batch-x'}
    events = [
        {'event': 'preregister', 'family_id': 'fam-a', 'n_seq': 1, **base},
        {'event': 'verdict', 'family_id': 'fam-a', 'n_seq': 2,
         'judge_seq': 2, 'verdict': 'suspend', 'n_trials': 2, **base},
    ]
    path.write_text(json.dumps({'schema_version': 1, 'events': events}),
                    encoding='utf-8')
    return path


def test_resolve_family_n_trials_reads_table_and_warns_on_missing(tmp_path, capsys):
    """P3 试验数来自族表：有记录取最大 n_seq，缺记录回退 1 并在 stderr 报警。"""
    path = _family_table(tmp_path / 'l3_families.json')
    assert pipeline.resolve_family_n_trials('fam-a', path) == (2, 'family_table')
    capsys.readouterr()

    assert pipeline.resolve_family_n_trials('fam-missing', path) == (
        1, 'fallback_single_trial')
    err = capsys.readouterr().err
    assert '告警' in err and 'n_trials=1' in err


def test_p3_passes_family_n_trials_to_stats(shadow_env, monkeypatch):
    """p3 不得再把 n_trials 硬编码为 1：统计调用须收到族表解析出的值。"""
    tmp_path = shadow_env
    seen: list[int] = []
    real_evaluate = pipeline.stats.evaluate

    def spy(*args, **kwargs):
        seen.append(kwargs.get('n_trials'))
        return real_evaluate(*args, **kwargs)

    monkeypatch.setattr(pipeline.stats, 'evaluate', spy)
    monkeypatch.setattr(pipeline, 'resolve_family_n_trials',
                        lambda family_id, path=None: (3, 'family_table'))
    provider = _provider({"510050.SH": _frame(7)})
    pipeline.run_case(
        _case("510050.SH", "fam-ts"), data_end=DATA_END, mode="shadow",
        provider=provider, out_root=tmp_path / "shadow" / "runs",
        ledger_path=tmp_path / "shadow" / "runs" / "ledger.json",
        limit_table=False)
    assert seen == [3]
