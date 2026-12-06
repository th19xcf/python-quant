"""L3 两线十项诊断、硬否决与阈值物理隔离的回归测试（TD-B-05）。"""

import ast
from pathlib import Path

import numpy as np
import pytest

from tools import l3_diagnostics as diag
from tools import l3_thresholds_cs as cs
from tools import l3_thresholds_ts as ts

ROOT = Path(__file__).resolve().parents[1]


def _rng(seed=7):
    return np.random.default_rng(seed)


def _ts_inputs(seed=7):
    rng = _rng(seed)
    ret = rng.normal(0.0005, 0.01, 300)
    dates = [f"2024-{1 + i // 28:02d}-{1 + i % 28:02d}" for i in range(300)]
    segs = [ret[:100], ret[100:200], ret[200:]]
    accepted = [rng.normal(0.0002, 0.01, 300)]
    return {"daily_net_returns": ret, "position": np.ones(300),
            "dates": dates, "turnover_events": 10, "one_way_cost": 0.0005,
            "segments": segs, "accepted_net_returns": accepted,
            "n_windows": 14, "n_void_windows": 1, "shift_count": 40}


def _cs_inputs(seed=11):
    rng = _rng(seed)
    n = 90
    rank_ic = rng.normal(0.08, 0.02, n)
    long_excess = 0.004 + 0.15 * rank_ic + rng.normal(0, 0.002, n)
    cost = np.full(n, 0.0012)
    return {
        "rank_ic": rank_ic, "long_excess": long_excess, "cost": cost,
        "decile_annual_net_excess": [-0.02 + 0.004 * i for i in range(10)],
        "year_net_excess": [0.10, 0.04, 0.02],
        "segment_rank_ic": [rank_ic[:30], rank_ic[30:60], rank_ic[60:90]],
        "ic_by_lag": [0.08 * 0.9 ** k for k in range(7)],
        "accepted_rank_ic": [rng.normal(0.01, 0.02, n)],
        "stock_counts": [800 + i for i in range(n)],
        "weights": [np.full(100, 0.01) for _ in range(n)],
        "n_windows": n, "n_void_windows": 2,
    }


def _imported_modules(path):
    tree = ast.parse(path.read_text(encoding="utf-8"))
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.add(node.module or "")
    return names


def test_threshold_modules_are_physically_isolated():
    ts_mods = _imported_modules(ROOT / "tools" / "l3_thresholds_ts.py")
    cs_mods = _imported_modules(ROOT / "tools" / "l3_thresholds_cs.py")
    assert not any("l3_thresholds_cs" in m for m in ts_mods)
    assert not any("l3_thresholds_ts" in m for m in cs_mods)
    assert ts.SEGMENT_MIN_ABS_DAILY_EXCESS == 1e-4
    assert cs.SEGMENT_MIN_ABS_RANK_IC == 0.02


def test_two_lines_report_ten_items_each():
    t = diag.diagnose(ts.LINE, **_ts_inputs())
    c = diag.diagnose(cs.LINE, **_cs_inputs())
    assert len(t["diag_values"]) == 10
    assert len(c["diag_values"]) == 10
    assert t["diag_missing"] == []
    assert c["diag_missing"] == []


def test_ts_values_are_numeric():
    d = diag.ts_diagnostics(**_ts_inputs())
    assert d["1_annualized_net_return"]["status"] == "ok"
    assert d["3_win_rate_profit_loss"]["value"] == pytest.approx(0.5, abs=0.15)
    assert d["7_annual_one_way_turnover"]["value"] == pytest.approx(
        10 / (300 / 252))
    assert d["10_holding_days_windows"]["value"] == 1.0
    assert d["9_max_abs_corr"]["status"] == "ok"


def test_ts_veto_direction_flip_and_corr_limit():
    inputs = _ts_inputs()
    inputs["daily_net_returns"] = -np.abs(inputs["daily_net_returns"])
    flip = diag.diagnose(ts.LINE, **inputs)
    assert "DIRECTION_FLIP" in flip["veto"]
    inputs = _ts_inputs()
    ret = inputs["daily_net_returns"]
    inputs["accepted_net_returns"] = [ret]
    corr = diag.diagnose(ts.LINE, **inputs)
    assert "CORR_LIMIT" in corr["veto"]


def test_ts_veto_segment_reverse_requires_economic_and_statistical_threshold():
    inputs = _ts_inputs()
    bad = np.full(100, -0.001)
    bad[::2] += 0.0001
    inputs["segments"] = [inputs["daily_net_returns"][:100], bad,
                          inputs["daily_net_returns"][200:]]
    result = diag.diagnose(ts.LINE, **inputs)
    assert "SEGMENT_REVERSE" in result["veto"]


def test_ts_missing_judge_item_when_position_empty():
    inputs = _ts_inputs()
    inputs["position"] = np.array([])
    result = diag.diagnose(ts.LINE, **inputs)
    assert "10_holding_days_windows" in result["diag_missing"]


def test_cs_values_and_breakeven():
    d = diag.cs_diagnostics(**_cs_inputs())
    assert d["1_rank_ic_mean"]["status"] == "ok"
    assert d["1_rank_ic_mean"]["breakeven_ic"]["status"] == "ok"
    assert d["2_icir_nw_t"]["status"] == "ok"
    assert d["3_monotonicity"]["value"] == pytest.approx(1.0)
    assert d["4_year_positive_ratio"]["value"] == pytest.approx(1.0)
    assert d["10_weight_p95"]["value"] == pytest.approx(0.01)


def test_cs_segment_short_marks_data_insufficient():
    inputs = _cs_inputs()
    inputs["segment_rank_ic"] = [inputs["rank_ic"][:29]]
    d = diag.cs_diagnostics(**inputs)
    assert d["5_segment_signs"]["status"] == "data_insufficient"


def test_cs_veto_direction_flip_and_segment_reverse():
    inputs = _cs_inputs()
    inputs["rank_ic"] = -np.abs(inputs["rank_ic"])
    assert "DIRECTION_FLIP" in diag.diagnose(cs.LINE, **inputs)["veto"]
    inputs = _cs_inputs()
    bad = np.full(30, -0.03)
    bad[::2] += 0.0005
    inputs["segment_rank_ic"] = [bad, inputs["rank_ic"][30:60],
                                 inputs["rank_ic"][60:90]]
    assert "SEGMENT_REVERSE" in diag.diagnose(cs.LINE, **inputs)["veto"]


def test_cs_missing_judge_item_when_deciles_incomplete():
    inputs = _cs_inputs()
    inputs["decile_annual_net_excess"] = [0.01] * 9
    result = diag.diagnose(cs.LINE, **inputs)
    assert "3_monotonicity" in result["diag_missing"]


def test_no_accepted_list_is_no_control_not_corr():
    inputs = _ts_inputs()
    inputs["accepted_net_returns"] = []
    result = diag.diagnose(ts.LINE, **inputs)
    assert result["diag_values"]["9_max_abs_corr"]["status"] == "no_control"
    assert "NO_CONTROL_INVALID" not in result["veto"]


def test_unknown_line_rejected():
    with pytest.raises(ValueError):
        diag.diagnose("cs_short_leg", **_cs_inputs())


def test_max_drawdown_uses_arithmetic_not_cumprod():
    """构造能区分两种聚合的数据：算术净值 1.5→1.0，复利净值 1.5→0.75。"""
    mdd, recovery = diag.max_drawdown([0.5, -0.5])
    assert mdd == pytest.approx(-1.0 / 3.0, abs=1e-12)
    assert recovery is None
    # 第二实现必须同口径，否则 A/B 对拍会分叉
    from tools import l3_second_impl as second
    depth, recovery_b = second._drawdown([0.5, -0.5])
    assert depth == pytest.approx(-1.0 / 3.0, abs=1e-12)
    assert recovery_b is None


def test_annualized_and_year_positive_use_arithmetic():
    """0.5 与 -0.45：算术累计 +0.05 为正，Π 复利 0.825 为负。"""
    expected = 1.05 ** (diag.TRADING_DAYS / 2) - 1.0
    assert diag.annualized_return([0.5, -0.45]) == pytest.approx(
        expected, rel=1e-12)
    assert diag._year_positive_ratio(
        ['2024-01-02', '2024-01-03'], [0.5, -0.45]) == 1.0
    from tools import l3_second_impl as second
    assert second._annualized([0.5, -0.45]) == pytest.approx(expected, rel=1e-12)
    assert second._year_positive(
        ['2024-01-02', '2024-01-03'], [0.5, -0.45]) == 1.0
