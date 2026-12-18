"""L3 统计引擎的回归测试：两阶段 p、V3 bootstrap、横截面零分布与 S5 汇总。"""

import hashlib

import numpy as np
import pytest

from tools import l3_contract as contract
from tools import l3_stats as st


def _windows_and_execution(returns, *, h=21, data_sufficient=True):
    k = len(returns)
    windows = {
        'line': 'ts_long_flat', 'h': h, 'K': k, 'K_full': k, 'K_void': 0,
        'K_void_ratio': 0.0, 'K_seg': [k, 0, 0], 'K_void_seg': [0, 0, 0],
        'T_eff': k * h, 'tail_days': 3,
        'shift_count': max(k * h - 2 * h + 1, 0),
        'data_state': '数据充分' if data_sufficient else '数据不足',
        'data_sufficient': data_sufficient,
        'data_insufficient_reasons': ([] if data_sufficient
                                      else ['segment_windows_lt_30']),
    }
    execution = {'window_returns': [
        {'window_id': f'ts_long_flat#{index:04d}', 'index': index,
         'segment': 0, 'net_return': float(value)}
        for index, value in enumerate(returns)]}
    return windows, execution


def test_philox_is_reproducible_and_seed_sensitive():
    a = st.philox(123).normal(size=5)
    b = st.philox(123).normal(size=5)
    c = st.philox(124).normal(size=5)
    assert np.array_equal(a, b)
    assert not np.array_equal(a, c)


def test_two_stage_expands_inside_critical_interval():
    def sampler(_rng, n):
        return np.linspace(0.0, 1.0, n)

    # p_first = 21/501 ≈ 0.0419，落在 §2.2 的 [0.03, 0.07] 临界区间。
    out = st.two_stage_empirical_p(0.96, sampler, seed=7)
    assert out["expanded"] is True
    assert out["stage"] == "expanded"
    assert out["B_final"] == st.N_FINAL
    assert out["p_expand_blocked"] is False
    assert out["rng_seed"] == 7
    assert out["rng_bit_generator"] == st.PHILOX_VERSION


def test_two_stage_does_not_expand_outside_critical_interval():
    out = st.two_stage_empirical_p(
        10.0, lambda rng, n: rng.normal(0.0, 1.0, n), seed=7)
    assert out["expanded"] is False
    assert out["stage"] == "first"
    assert out["B_final"] == st.N_FIRST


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


def test_two_stage_dedupes_by_shift_identity_not_value():
    """A.2：择时零分布按平移量去重，数值相同但平移量不同不算重复。"""
    shifts = [21, 22, 23, 24, 25]

    def sampler(_rng, n):
        return np.full(min(int(n), len(shifts)), 0.5)

    out = st.two_stage_empirical_p(
        0.3, sampler, seed=7, dedupe_keys=lambda n: shifts[:int(n)])
    assert out["B"] == out["B_final"] == 5
    assert out["unique_null_samples"] == 5
    assert out["n_duplicate_null_samples"] == 0
    # 5 个不同平移量的统计量都 ≥ actual：p=(1+5)/(1+5)。
    assert out["p_empirical"] == pytest.approx(1.0)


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


def test_derive_seed_matches_standard_formula():
    text = 'a' * 64 + '|2026-12-04|L3-RESAMPLE-v1'
    expected = int(hashlib.sha256(text.encode('utf-8')).hexdigest()[:16], 16)
    assert st.derive_seed('a' * 64, '2026-12-04') == expected
    assert st.derive_seed('a' * 64, '2026-12-04',
                          salt=st.BOOT_SALT) != expected


def test_ts_null_shifts_unique_and_inside_range():
    plan = st.ts_null_shifts(4410, 21, 3)
    assert plan['M'] == 4410 - 2 * 21 + 1
    assert len(plan['shifts']) == min(st.N_FINAL, plan['M'])
    assert len(set(plan['shifts'])) == len(plan['shifts'])
    assert min(plan['shifts']) >= 21
    assert max(plan['shifts']) <= 4410 - 21


def test_evaluate_normal_sample_produces_contract_fields():
    rng = np.random.default_rng(20261206)
    returns = rng.normal(0.004, 0.03, 210)
    windows, execution = _windows_and_execution(returns.tolist())
    spec_hash, data_end = 'a' * 64, '2026-12-04'
    seed = st.derive_seed(spec_hash, data_end)
    nulls = np.random.default_rng(7).normal(0.0, 1.0, 5000)
    out = st.evaluate(windows, execution, n_trials=4, seed=seed,
                      spec_hash=spec_hash, data_end=data_end,
                      frozen_null_samples=nulls)
    assert out['status'] == 'ok', out['missing']
    assert 0.0 <= out['DSR'] <= 1.0
    assert 0.0 < out['p']['p_empirical'] <= 1.0
    assert out['samples']['K'] == 210
    assert out['samples']['T_eff'] == 210 * 21
    evidence = st.statistics_evidence(out)
    assert set(evidence) <= set(contract.EVIDENCE_FIELDS)
    assert evidence['K'] == evidence['T_eff'] // evidence['h']
    assert evidence['rng_algorithm'] == 'philox-4x32-10'
    assert evidence['B'] >= st.MIN_NULL_SAMPLES


def test_dsr_strictly_decreases_with_more_trials():
    """n_trials 越大去偏门槛越高，DSR 必须严格下降（多重检验惩罚未失效）。"""
    returns = np.random.default_rng(20261218).normal(0.004, 0.03, 210)
    windows, execution = _windows_and_execution(returns.tolist())
    spec_hash, data_end = 'b' * 64, '2026-12-04'
    seed = st.derive_seed(spec_hash, data_end)
    nulls = np.random.default_rng(19).normal(0.0, 1.0, 5000)
    kwargs = {'seed': seed, 'spec_hash': spec_hash, 'data_end': data_end,
              'frozen_null_samples': nulls}
    one = st.evaluate(windows, execution, n_trials=1, **kwargs)
    many = st.evaluate(windows, execution, n_trials=10, **kwargs)
    assert one['status'] == 'ok' and many['status'] == 'ok'
    assert 0.0 <= one['DSR'] <= 1.0 and 0.0 <= many['DSR'] <= 1.0
    assert many['DSR'] < one['DSR']
    assert one['n_trials'] == 1
    assert many['n_trials'] == 10


def test_evaluate_single_window_marks_dsr_unestimable():
    windows, execution = _windows_and_execution([0.01])
    out = st.evaluate(windows, execution, n_trials=1, seed=1)
    assert out['DSR'] is None
    assert out['p'] is None
    assert 'DSR' in out['missing']
    assert out['stat']['mean'] == pytest.approx(0.01)
    assert out['stat']['sharpe'] is None
    with pytest.raises(st.StatisticsUnavailable):
        st.statistics_evidence(out)


def test_evaluate_all_void_windows_flags_data_insufficient():
    windows = {
        'line': 'ts_long_flat', 'h': 21, 'K': 0, 'K_full': 5, 'K_void': 5,
        'K_void_ratio': 1.0, 'K_seg': [0, 0, 0], 'K_void_seg': [2, 2, 1],
        'T_eff': 0, 'tail_days': 0, 'shift_count': 0,
        'data_state': '数据不足', 'data_sufficient': False,
        'data_insufficient_reasons': ['void_ratio_gt_30pct'],
    }
    out = st.evaluate(windows, {'window_returns': []}, n_trials=1, seed=1)
    assert out['status'] == 'data_insufficient'
    assert out['DSR'] is None and out['p'] is None
    assert out['stat']['n_windows'] == 0
    assert out['missing']['DSR'].startswith('数据不足')
    with pytest.raises(st.StatisticsUnavailable):
        st.statistics_evidence(out)


def test_evaluate_short_series_never_fills_defaults():
    windows, execution = _windows_and_execution([0.01, -0.02])
    out = st.evaluate(windows, execution, n_trials=1, seed=1)
    assert out['DSR'] is None and out['p'] is None
    assert out['stat']['sharpe'] is not None
    assert out['bootstrap']['status'] == 'unestimable'
    assert 'DSR' in out['missing']


def test_evaluate_rejects_misaligned_execution():
    windows, execution = _windows_and_execution([0.01, 0.02, 0.03])
    execution['window_returns'] = execution['window_returns'][:2]
    with pytest.raises(st.StatisticsError, match='不一致'):
        st.evaluate(windows, execution, n_trials=1, seed=1)


def _shift_series(n=200):
    index = np.arange(n)
    return (0.0012 * np.sin(index / 7.0)
            + 0.0004 * np.cos(index / 3.0) + 0.0002)


def _scalar_shift_dsr(values, shifts, *, h, k, t_eff, n_trials=1):
    """优化前的单次实现（逐平移 np.roll + 逐窗聚合 + 逐次 DSR），作对拍基准。"""
    from tools import l3_pipeline as pipeline

    values = np.asarray(values, dtype=float)
    out = []
    for shift in shifts:
        shifted = np.roll(values, int(shift))
        aggregated = np.prod(1.0 + shifted[:k * h].reshape(k, h), axis=1) - 1.0
        out.append(pipeline._dsr_from_returns(aggregated, n_trials, h, t_eff))
    return np.asarray(out)


def test_shift_null_dsr_batch_matches_single_shift():
    values = _shift_series(205)
    shifts = [7, 23, 61, 100, 137]
    expected = _scalar_shift_dsr(values, shifts, h=5, k=40, t_eff=200)
    got = st.shift_null_dsr_batch(values, shifts, h=5, k=40, t_eff=200,
                                  n_trials=1)
    # 固定输入的钉值：与优化前单次实现逐位一致
    assert got.tolist() == pytest.approx([
        0.9643961348455115, 0.9658456020042752, 0.9585174112760548,
        0.9580295914417614, 0.9692864208403201], abs=1e-12)
    assert np.array_equal(got, expected)
    # 批次切分不影响结果
    small = st.shift_null_dsr_batch(values, shifts, h=5, k=40, t_eff=200,
                                    n_trials=1, batch_size=2)
    assert np.array_equal(small, got)


def test_ts_shift_sampler_prefers_batch_and_keeps_prefix():
    calls = []

    def evaluate_many(shifts):
        calls.append(list(shifts))
        return np.arange(len(shifts), dtype=float)

    def evaluator(_shift):
        raise AssertionError('提供批量入口时不得逐次调用')

    evaluator.evaluate_many = evaluate_many
    sampler = st.ts_shift_sampler([10, 20, 30, 40], evaluator)
    assert sampler(None, 2).tolist() == [0.0, 1.0]
    assert calls == [[10, 20]]
    # 扩样只补未缓存部分，前 500 个前缀保持不变
    assert sampler(None, 4).tolist() == [0.0, 1.0, 0.0, 1.0]
    assert calls == [[10, 20], [30, 40]]


def test_ts_shift_sampler_falls_back_to_single_calls():
    seen = []

    def evaluator(shift):
        seen.append(shift)
        return float(shift)

    sampler = st.ts_shift_sampler([3, 4], evaluator)
    assert sampler(None, 2).tolist() == [3.0, 4.0]
    assert sampler(None, 2).tolist() == [3.0, 4.0]
    assert seen == [3, 4]


def test_evaluate_m191_shift_produces_limited_evidence():
    """M=191<500：按实际平移量出证据，标 sample_limited，不降级数据不足。"""
    h, k, t_eff = 5, 40, 200
    values = _shift_series(t_eff)
    windows, execution = _windows_and_execution(
        (0.0018 * np.sin(np.arange(k) / 4.0) + 0.0006).tolist(), h=h)
    assert windows['shift_count'] == t_eff - 2 * h + 1 == 191

    def evaluator(shifts):
        return st.shift_null_dsr_batch(
            values, shifts, h=h, k=k, t_eff=t_eff, n_trials=1)

    evaluator.evaluate_many = evaluator
    out = st.evaluate(windows, execution, n_trials=1, seed=99,
                      shift_evaluator=evaluator)
    assert out['status'] == 'ok'
    assert out['data_sufficient'] is True
    assert out['p']['B'] == out['p']['B_final'] == 191
    assert out['p']['unique_null_samples'] == 191
    assert out['p']['n_duplicate_null_samples'] == 0
    assert 'p_empirical' not in out['missing']
    evidence = st.statistics_evidence(out)
    assert evidence['sample_limited'] is True
    assert evidence['B'] == 191


def test_evaluate_shift_batch_matches_scalar_semantics():
    h, k, t_eff = 5, 40, 200
    values = _shift_series(t_eff)
    windows = {
        'line': 'ts_long_flat', 'h': h, 'K': k, 'K_full': k, 'K_void': 0,
        'K_void_ratio': 0.0, 'K_seg': [k, 0, 0], 'K_void_seg': [0, 0, 0],
        'T_eff': t_eff, 'tail_days': 0, 'shift_count': t_eff - 2 * h + 1,
        'data_state': '数据充分', 'data_sufficient': True,
        'data_insufficient_reasons': [],
    }
    returns = 0.0018 * np.sin(np.arange(k) / 4.0) + 0.0006
    execution = {'window_returns': [
        {'window_id': f'ts_long_flat#{index:04d}', 'index': index,
         'segment': 0, 'net_return': float(value)}
        for index, value in enumerate(returns)]}

    def make_evaluator(use_batch):
        def evaluator(shift):
            return float(_scalar_shift_dsr(
                values, [shift], h=h, k=k, t_eff=t_eff)[0])

        if use_batch:
            evaluator.evaluate_many = lambda shifts: st.shift_null_dsr_batch(
                values, shifts, h=h, k=k, t_eff=t_eff, n_trials=1)
        return evaluator

    scalar = st.evaluate(windows, execution, n_trials=1, seed=99,
                         shift_evaluator=make_evaluator(False))
    batch = st.evaluate(windows, execution, n_trials=1, seed=99,
                        shift_evaluator=make_evaluator(True))
    # 钉值：优化前单次实现的实际结果
    assert batch['DSR'] == pytest.approx(0.9999702510375841, abs=1e-12)
    # M=191 按平移量去重：p=(1+0)/(1+191)，不再按 29 个不同 DSR 数值计算。
    assert batch['p']['p_empirical'] == pytest.approx(
        1.0 / 192.0, abs=1e-15)
    assert batch['p']['unique_null_samples'] == 191
    assert batch['p']['n_duplicate_null_samples'] == 0
    assert batch['p']['stage'] == 'first'
    assert batch['p'] == scalar['p']
    assert batch['DSR'] == scalar['DSR']
    assert batch['bootstrap']['v_boot'] == scalar['bootstrap']['v_boot']
