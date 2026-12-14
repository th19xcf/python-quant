"""L0 ETF 复权/分红核对与 P1 run_id 四要素抽查回归用例。"""
from __future__ import annotations

from tools import etf_basis_check as eb


def test_selfcheck_all_pass():
    rows = eb.selfcheck()
    assert len(rows) >= 4
    assert all(r['pass'] for r in rows), rows


def test_run_fields_ok_requires_four_elements():
    good = {
        'code_head': 'fbc2959',
        'data_version_sha256': 'a' * eb.HEX64_LEN,
        'spec_sha256': 'b' * eb.HEX64_LEN,
        'period': {'start': '2010-01-04', 'end': '2026-11-13'},
    }
    assert eb._run_fields_ok(good) == []
    assert 'code_head' in eb._run_fields_ok(
        {k: v for k, v in good.items() if k != 'code_head'})
    assert 'period.start/end' in eb._run_fields_ok(
        dict(good, period={'start': '2010-01-04'}))
    assert any('非法哈希' in x for x in eb._run_fields_ok(
        dict(good, spec_sha256='short')))


def test_etf_codes_cover_base_and_dividend():
    assert eb.ETF_CODES[:3] == ('510300.SH', '511010.SH', '518880.SH')
    assert '510880.SH' in eb.ETF_CODES


def test_check_etf_basis_and_run_ids_pass():
    """需要 data/local_store 的实跑验收：四只 ETF 覆盖 + 10/10 四要素可追溯。"""
    report = eb.build_report()
    assert report['state'] == 'executed'
    assert report['etf_basis']['ok']
    assert report['etf_basis']['dividend_coverage']['checked'] == 4
    assert report['run_id_audit']['sampled'] == 10
    assert report['run_id_audit']['ok']
    assert report['all_pass']
