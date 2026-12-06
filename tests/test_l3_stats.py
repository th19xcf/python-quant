"""L3 统计引擎的回归测试：两阶段 p、V3 bootstrap、横截面零分布（TD-B-08）。"""

import numpy as np

from tools import l3_stats as st


def test_philox_is_reproducible_and_seed_sensitive():
    a = st.philox(123).normal(size=5)
    b = st.philox(123).normal(size=5)
    c = st.philox(124).normal(size=5)
    assert np.array_equal(a, b)
    assert not np.array_equal(a, c)


def test_two_stage_expands_when_first_stage_is_promising():
    out = st.two_stage_empirical_p(
        10.0, lambda rng, n: rng.normal(0.0, 1.0, n), seed=7)
    assert out["expanded"] is True
    assert out["stage"] == "expanded"
    assert out["B_final"] == st.N_FINAL
    assert out["p_empirical"] <= 0.01
    assert out["rng_seed"] == 7
    assert out["rng_bit_generator"] == st.PHILOX_VERSION


def test_two_stage_stays_at_first_stage_when_not_significant():
    out = st.two_stage_empirical_p(
        0.0, lambda rng, n: rng.normal(0.0, 1.0, n), seed=7)
    assert out["expanded"] is False
    assert out["B_final"] == st.N_FIRST
    assert 0.3 < out["p_empirical"] < 0.7


def test_two_stage_deduplicates_null_samples():
    out = st.two_stage_empirical_p(
        0.0, lambda rng, n: np.zeros(n), seed=7)
    assert out["n_duplicate_null_samples"] == st.N_FIRST - 1
    assert out["unique_null_samples"] == 1
    # 唯一伪样本与 actual 相等时按「≥ actual」计数，p=(1+1)/(1+1)=1。
    assert out["p_empirical"] == 1.0


def test_v3_bootstrap_reproducible_and_variance_positive():
    rng = np.random.default_rng(3)
    windows = rng.normal(0.004, 0.03, 210)
    a = st.v3_variance_bootstrap(windows, n_boot=500, seed=9)
    b = st.v3_variance_bootstrap(windows, n_boot=500, seed=9)
    assert a["v_boot"] == b["v_boot"]
    assert a["v_boot"] > 0
    assert a["p05"] < a["p95"]
    assert a["resample_version"] == "L3-VRULE-BOOT-v1"


def test_v3_bootstrap_unestimable_on_short_series():
    out = st.v3_variance_bootstrap([0.01, 0.02], n_boot=100, seed=1)
    assert out["status"] == "unestimable"


def test_cross_section_null_detects_strong_signal():
    rng = np.random.default_rng(5)
    signal = rng.normal(size=(20, 100))
    forward = 0.20 * signal + rng.normal(size=(20, 100))
    out = st.cross_section_null_rank_ic(signal, forward, n_perm=199, seed=11)
    assert out["status"] == "ok"
    assert out["p_empirical"] <= 0.05
    assert out["null_distribution"] == "cross_section_independent_permutation"


def test_cross_section_null_keeps_noise_in_range():
    rng = np.random.default_rng(6)
    signal = rng.normal(size=(20, 100))
    forward = rng.normal(size=(20, 100))
    out = st.cross_section_null_rank_ic(signal, forward, n_perm=199, seed=12)
    assert 0.05 < out["p_empirical"] <= 1.0


def test_cross_section_null_rejects_bad_shapes():
    try:
        st.cross_section_null_rank_ic(np.zeros((3, 5)), np.zeros((3, 4)),
                                      n_perm=10, seed=1)
    except ValueError:
        pass
    else:
        raise AssertionError("shape mismatch must raise")


def test_perf_report_shape_and_nonnegative():
    out = st.perf_report(n_perm=100, n_dates=10, n_stocks=60)
    for key in ("seconds_two_stage_p", "seconds_v3_bootstrap",
                "seconds_cross_section_null", "seconds_total"):
        assert out[key] >= 0
    assert out["n_perm"] == 100
    assert out["seconds_total"] >= out["seconds_cross_section_null"]
