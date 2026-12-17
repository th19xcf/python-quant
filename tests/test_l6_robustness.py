"""L6 稳健性判据真实跑通回归用例（施工图 v2 L6）。

覆盖：自检、月度聚合、基准对齐、真实 DSR/PBO 出数、以及判据不编造
（DSR 未达标如实记 false，不调数字凑过）。
"""
from __future__ import annotations

import math
from datetime import date

import pytest

from tools import l6_robustness as l6

FAMILY = 'l3-formal-ts-510050-v1'


def _family_file(tmp_path):
    import json

    path = tmp_path / 'l3_families.json'
    path.write_text(json.dumps({'events': [
        {'event': 'preregister', 'family_id': 'fam-a',
         'lineage_id': 'a' * 12, 'n_seq': 1, 'spec_hash': 'x' * 64,
         'batch_key': 'b1', 'at': '2026-12-15'},
        {'event': 'preregister', 'family_id': 'fam-a',
         'lineage_id': 'b' * 12, 'n_seq': 2, 'spec_hash': 'y' * 64,
         'batch_key': 'b1', 'at': '2026-12-15'},
    ]}, ensure_ascii=False), encoding='utf-8')
    return path


def test_selfcheck_all_pass():
    rows = l6.selfcheck()
    assert all(r['pass'] for r in rows), rows


def test_monthly_returns_uses_month_end():
    months, rets = l6._monthly_returns([
        {'date': date(2023, 1, 3), 'equity': 100.0},
        {'date': date(2023, 1, 20), 'equity': 105.0},
        {'date': date(2023, 1, 31), 'equity': 110.0},
        {'date': date(2023, 2, 28), 'equity': 121.0},
    ])
    assert months == ['2023-02']
    assert len(rets) == 1 and abs(rets[0] - 0.10) < 1e-9


def test_benchmark_monthly_finite_after_first():
    r = l6._bench_monthly('510300.SH', ['2023-01', '2023-02', '2023-03'])
    assert len(r) == 3
    assert math.isnan(r[0])  # 起点无前值
    assert all(math.isfinite(x) for x in r[1:])


def test_real_report_has_dsr_and_pbo():
    report = l6.build_report(n_trials=1, family_id=FAMILY)
    assert report['state'] == 'executed'
    assert report['family_id'] == FAMILY
    assert report['n_trials_source'] == 'family_table'
    assert report['aligned_months'] >= 24
    assert report['excess_dsr'] is not None  # 真实出数，不是 not_executed
    assert report['pbo'] is not None
    assert 0.0 <= report['pbo'] <= 1.0
    # 判据只引用 RD-11；不自带 0.95/0.2，PBO 仅诊断不作通过门槛。
    assert report['criteria']['source'] == 'RD-11'
    assert report['acceptance']['excess_dsr']['threshold'] == 0.85
    assert report['acceptance']['excess_dsr']['pass'] == (
        report['excess_dsr'] >= 0.85)
    assert report['acceptance']['pbo']['threshold'] is None
    assert report['acceptance']['pbo']['pass'] is None
    assert report['pass'] is False
    assert set(report['not_evaluated']) == {'p_empirical', 'K', 'K_seg'}


def test_n_trials_invalid_or_missing_family_rejected():
    with pytest.raises(TypeError):
        l6.build_report()  # type: ignore[call-arg]
    with pytest.raises(ValueError):
        l6.build_report(n_trials=0, family_id=FAMILY)


def test_n_trials_defaults_to_family_table(tmp_path):
    """省略 n_trials 时按族表取值；显式不一致仍拒绝（修复前只能自报 N）。"""
    path = _family_file(tmp_path)
    assert l6._resolve_n_trials(None, 'fam-a', path) == 2
    assert l6._resolve_n_trials(2, 'fam-a', path) == 2
    with pytest.raises(ValueError, match='不一致'):
        l6._resolve_n_trials(1, 'fam-a', path)


def test_family_n_trials_uses_family_scoped_max_seq(tmp_path):
    path = _family_file(tmp_path)
    assert l6.family_n_trials('fam-a', path) == 2
    with pytest.raises(ValueError, match='未在族表'):
        l6.family_n_trials('fam-missing', path)


def test_n_trials_must_reconcile_with_family_table(tmp_path):
    """族表 N_family=2 时自报 n_trials=1 必须拒绝（修复前会照常出报告）。"""
    path = _family_file(tmp_path)
    with pytest.raises(ValueError, match='不一致'):
        l6.build_report(n_trials=1, family_id='fam-a', families_path=path)


def test_cli_requires_family_id_for_verdict(capsys):
    with pytest.raises(SystemExit) as exc:
        l6.main(['--json'])
    assert exc.value.code == 2
    assert '--family-id' in capsys.readouterr().err


def test_cli_selfcheck_does_not_require_n_trials():
    assert l6.main(['--selfcheck']) == 0
