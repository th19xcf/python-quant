"""L3 第二实现与对拍（TD-B-06 / S9）的定向测试。"""

import re
from pathlib import Path

import numpy as np
import pytest

from tools import l3_crosscheck as cross
from tools import l3_second_impl as second
from tools import l3_windows as windows_a


def test_self_check_all_sections_zero_difference(tmp_path):
    report = cross.run_self_check(shadow_root=tmp_path)
    assert report['status'] == 'ok', report
    assert report['failed_sections'] == []
    assert report['independence']['ok'] is True
    for name in ('windows', 'statistics', 'statistics_engine', 'diagnostics',
                 'state', 'cost', 'full_chain'):
        assert report['sections'][name]['ok'] is True, name
    for name in ('windows', 'statistics', 'statistics_engine', 'diagnostics',
                 'state'):
        assert report['sections'][name]['difference_count'] == 0


def test_statistics_engine_matches_second_impl():
    payload = cross.fixture_statistics_engine()
    section = cross._summarise_statistics_engine(payload)
    assert section['ok'] is True, section['differences'][:5]
    assert section['difference_count'] == 0


def test_window_implementation_matches_a_and_uses_contract_keys():
    payload = cross.fixture_windows()
    assert payload['contract_invalid_keys'] == []
    assert payload['a'] == payload['b']
    assert payload['b']['T_eff'] == payload['b']['K'] * payload['b']['h']
    assert sum(payload['b']['K_seg']) == payload['b']['K']
    assert payload['b']['K_full'] == payload['b']['K'] + payload['b']['K_void']


def test_window_implementation_detects_delisting_void():
    from datetime import date

    days = cross._weekdays(date(2024, 1, 2), 120)
    series = {'510050.SH': days, '510300.SH': days}
    frozen, _ = cross._frozen_and_frames(series)
    frames = {
        '510050.SH': cross.pl.DataFrame({'date': days[:100]}),
        '510300.SH': cross.pl.DataFrame({'date': days}),
    }
    kwargs = {'h': 2, 'line': 'ts_long_flat', 'primary_symbol': '510050.SH'}
    a_result = windows_a.build_windows(frozen, frames, **kwargs)
    b_result = second.recompute_windows(frozen, frames, **kwargs)
    assert a_result['K_void'] == b_result['K_void'] > 0
    assert a_result['K_seg'] == b_result['K_seg']
    assert {item['void_reason'] for item in b_result['windows'] if item['void']} \
        == {'delisted_in_window'}


def test_frozen_resampling_set_yields_same_empirical_p():
    rng = np.random.default_rng(7)
    nulls = rng.normal(0.0, 1.0, 5000)
    for actual in (4.0, 0.0):
        a_out = cross.stats_a.two_stage_empirical_p(
            actual, lambda _rng, n: nulls[:n], seed=7)
        b_out = second.recompute_two_stage_p(actual, nulls)
        for key in cross.P_STAGE_KEYS:
            assert a_out[key] == b_out[key], (actual, key)
    with pytest.raises(second.SecondImplError, match='样本不足'):
        second.recompute_two_stage_p(0.0, nulls[:100])


def test_second_impl_does_not_import_a_statistics_modules():
    report = cross.independence_report()
    assert report['ok'] is True, report['violations']
    for module in cross.FORBIDDEN_IMPORTS:
        assert module not in report['b_imports']


def test_independence_check_blocks_simulated_a_import(tmp_path):
    bad = Path(tmp_path) / 'bad_second_impl.py'
    bad.write_text('from tools import l3_stats\n', encoding='utf-8')
    report = cross.independence_report(bad)
    assert report['ok'] is False
    assert any('tools.l3_stats' in item for item in report['violations'])


def test_mismatch_is_reported_with_path():
    section = cross.compare_section(
        'probe', {'value': 1.0, 'nested': {'x': 2}}, {'value': 1.5,
                                                     'nested': {'x': 2}})
    assert section['ok'] is False
    assert section['difference_count'] == 1
    assert section['differences'][0]['path'] == 'probe.value'


def test_cost_crosscheck_matches_and_flags_tamper():
    payload = cross.fixture_cost()
    section = cross._summarise_cost(payload)
    assert section['ok'] is True, section['failed_parts']
    assert payload['trades']['trade_count'] > 1
    assert payload['trades']['fee_difference_count'] == 0

    tampered = [dict(row) for row in payload['b']['trades']]
    tampered[0]['cost'] += 1e-6
    broken = cross.compare_costs(payload['a']['trades'], tampered)
    assert broken['ok'] is False
    assert broken['differences'][0]['path'].startswith('cost.trades[0]')


def test_full_chain_matches_pipeline(tmp_path):
    report = cross.run_full_chain(shadow_root=tmp_path)
    assert report['ok'] is True, report.get('failed_sections')
    assert report['a_state'] == report['b_state']
    for name in ('windows', 'execution', 'cost', 'statistics',
                 'pipeline_consistency', 'statistics_availability',
                 'diagnostics', 'veto', 'state', 'verdict'):
        assert report['sections'][name]['ok'] is True, name


def test_bundle_runner_crosschecks_windows_and_statistics():
    window_fixture = cross.fixture_windows()
    from datetime import date

    days = cross._weekdays(date(2024, 1, 2), 240)
    frozen, _ = cross._frozen_and_frames({'510050.SH': days})
    bundle = {
        'windows': {
            'frozen': frozen,
            'frames': {'510050.SH': [day.isoformat() for day in days]},
            'h': 6,
            'line': 'ts_long_flat',
        },
        'statistics': {
            'sharpe': 0.6 / np.sqrt(252 / 21),
            'skew': 0.0,
            'kurtosis': 3.0,
            'n_windows': 210,
            'n_trials': 4,
            'effective_variance': 0.00509,
        },
    }
    report = cross.run_bundle(bundle)
    assert report['status'] == 'ok', report
    assert window_fixture['a'] == window_fixture['b']


def test_cli_self_check_returns_zero(capsys, tmp_path):
    assert cross.main([
        '--self-check', '--json', '--no-report',
        '--shadow-root', str(tmp_path),
    ]) == 0
    out = capsys.readouterr().out
    assert '"status": "ok"' in out


def _limited_stats(p_value=0.0196, b=399, *, missing=True):
    return {
        'DSR': 0.9,
        'p': {'p_empirical': p_value, 'p_first': p_value, 'stage': 'first',
              'B': b, 'B_final': b, 'unique_null_samples': b,
              'n_duplicate_null_samples': 0, 'expanded': False,
              'p_expand_blocked': False},
        'missing': ({'p_empirical': '样本不足'} if missing else {}),
    }


def test_p_availability_checks_missing_state_not_numbers():
    """M=399：两侧都不产出 p 即一致；任一侧产出数值必须报差异。"""
    a_stats = _limited_stats()
    b_stats = _limited_stats()
    a_view = cross._p_availability(a_stats)
    b_view = cross._p_availability(b_stats)
    assert a_view['p_produced'] is False
    assert b_view['p_produced'] is False
    section = cross.compare_section(
        'availability', a_view, b_view, tolerance=0.0)
    assert section['ok'] is True, section['differences']

    b_produced = _limited_stats(b=500, missing=False)
    tampered = cross.compare_section(
        'availability', a_view, cross._p_availability(b_produced),
        tolerance=0.0)
    assert tampered['ok'] is False
    assert any(item['path'].endswith('p_produced')
               for item in tampered['differences'])


def test_no_fabricated_p_fallback_in_sources():
    """静态防回归：A 侧与对拍脚本不得再出现 p=1.0 兜底。"""
    patterns = (r'"p_empirical"\s*:\s*1\.0', r'p_ok\s+else\s+1\.0')
    paths = (cross.PIPELINE_A, cross.ROOT / 'tools' / 'l3_crosscheck.py')
    for path in paths:
        text = path.read_text(encoding='utf-8')
        for pattern in patterns:
            assert re.search(pattern, text) is None, (path.name, pattern)
