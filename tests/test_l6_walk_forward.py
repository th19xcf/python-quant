"""L6 滚动 walk-forward 诊断回归用例（只作诊断、不作去留依据）。"""
from __future__ import annotations

from tools import l6_walk_forward as wf


def test_selfcheck_all_pass():
    rows = wf.selfcheck()
    assert len(rows) >= 6
    assert all(r['pass'] for r in rows), rows


def test_rolling_windows_are_train_plus_test():
    windows = wf.rolling_windows(60, 36, 6, 6)
    assert all(b - a == 36 and c - b == 6 for a, b, c in windows)
    assert wf.rolling_windows(10, 36, 6) == []


def test_window_metrics_no_finite_pairs_is_empty():
    m = wf.window_metrics(['2023-01'], [float('nan')], [0.01])
    assert m['months'] == 0
    assert m['cum_excess'] is None


def test_walk_forward_is_diagnostic_only():
    months = [f'{2020 + i // 12}-{i % 12 + 1:02d}' for i in range(60)]
    report = wf.walk_forward(months, [0.01] * 60, [0.0] * 60)
    assert report['state'] == 'diagnostic_only'
    assert report['used_for_decision'] is False
    assert 'pass' not in report
    assert report['window_count'] == 4
    assert set(report['annual_excess']) == {'2020', '2021', '2022', '2023', '2024'}


def test_real_report_has_diagnostic_shape():
    """需要 data/local_store 与引擎的真实诊断跑（仅校验形态，不产出判决）。"""
    report = wf.build_report()
    assert report['state'] == 'diagnostic_only'
    assert report['used_for_decision'] is False
    assert report['benchmark'] == '510300.SH'
    assert report['window_count'] >= 1
    assert all(w['months'] == wf.TEST_MONTHS for w in report['windows'])
    assert report['annual_excess']
