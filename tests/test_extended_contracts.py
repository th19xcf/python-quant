#!/usr/bin/env python3

"""P2：外部依赖数据契约占位的只读巡检回归测试。"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import polars as pl

from src.data.quality.extended_contracts import (
    CONTRACTS,
    check_contracts,
    load_exemptions,
    main,
    summarize,
)

AS_OF = date(2026, 11, 6)


def _suspension_path(root: Path) -> Path:
    return root / 'meta' / 'suspension' / 'suspension_daily.parquet'


def _sw_path(root: Path) -> Path:
    return root / 'meta' / 'industry_pit' / 'industry_pit_sw.parquet'


def _write_sw_fixture(root: Path, *, complete: bool) -> None:
    """申万区间表夹具 + 覆盖声明（行业契约已改挂该表）。"""
    path = _sw_path(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            'ts_code': ['000001.SZ', '000001.SZ'],
            'industry_l1': ['480000', '480000'],
            'in_date': [date(2014, 2, 21), date(2021, 7, 30)],
            'out_date': [date(2021, 7, 29), None],
        },
        schema={'ts_code': pl.String, 'industry_l1': pl.String,
                'in_date': pl.Date, 'out_date': pl.Date},
    ).write_parquet(path)
    (path.parent / 'industry_pit_sw_coverage.json').write_text(
        json.dumps({'dataset': 'industry_pit_sw', 'start': '1990-01-01',
                    'end': '2026-11-02', 'complete': complete}),
        encoding='utf-8')


def test_empty_root_reports_all_missing(tmp_path: Path) -> None:
    results = check_contracts(tmp_path, as_of=AS_OF)
    assert len(results) == len(CONTRACTS)
    assert {item['status'] for item in results} == {'missing'}
    assert summarize(results)['missing'] == len(CONTRACTS)
    for item in results:
        assert item['blockers']
        assert item['impact_if_missing']
        assert item['exists'] is False


def test_file_without_required_columns_is_partial(tmp_path: Path) -> None:
    path = _suspension_path(tmp_path)
    path.parent.mkdir(parents=True)
    pl.DataFrame({'ts_code': ['600000.SH'],
                  'trade_date': [date(2026, 11, 5)]}).write_parquet(path)

    results = {item['key']: item for item in check_contracts(tmp_path, as_of=AS_OF)}
    assert results['suspension']['status'] == 'partial'
    assert any('缺少必需列' in b for b in results['suspension']['blockers'])


def test_ready_requires_complete_declaration(tmp_path: Path) -> None:
    path = _suspension_path(tmp_path)
    path.parent.mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['600000.SH'],
        'trade_date': [date(2026, 11, 5)],
        'is_suspended': [False],
    }).write_parquet(path)

    before = {item['key']: item for item in check_contracts(tmp_path, as_of=AS_OF)}
    assert before['suspension']['status'] == 'partial'
    assert any('覆盖声明' in b for b in before['suspension']['blockers'])

    coverage = path.parent / 'coverage.json'
    coverage.write_text(json.dumps({'start': '2026-01-01',
                                    'end': '2026-11-05',
                                    'complete': False}), encoding='utf-8')
    assert {item['key']: item for item in check_contracts(tmp_path, as_of=AS_OF)}[
        'suspension']['status'] == 'partial'

    coverage.write_text(json.dumps({'start': '2026-01-01',
                                    'end': '2026-11-05',
                                    'complete': True}), encoding='utf-8')
    after = {item['key']: item for item in check_contracts(tmp_path, as_of=AS_OF)}
    assert after['suspension']['status'] == 'ready'
    assert after['suspension']['rows'] == 1
    assert after['suspension']['blockers'] == []


def test_fail_on_gap_exit_code(tmp_path: Path) -> None:
    assert main(['--root', str(tmp_path), '--fail-on-gap', '--json']) == 1
    # 不加门禁时是只读巡检，不抛错也不写 data/**
    assert main(['--root', str(tmp_path), '--json']) == 0
    assert not (tmp_path / 'meta').exists()


def _suspension_fixture(root: Path, *, end: str = '2026-11-05',
                        complete: bool = False) -> None:
    path = _suspension_path(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': ['600000.SH'],
        'trade_date': [date(2026, 11, 5)],
        'is_suspended': [False],
    }).write_parquet(path)
    (path.parent / 'coverage.json').write_text(
        json.dumps({'start': '2026-01-01', 'end': end, 'complete': complete}),
        encoding='utf-8')


_EXEMPTION = {
    'gap_id': 'G-TEST',
    'blockers': ['coverage_complete'],
    'reason': '源端本身无法 complete（测试）',
    'review_by': '2027-01-01',
}


def test_registered_exemption_downgrades_completeness(tmp_path: Path) -> None:
    """已登记且未过期的完整性豁免：状态 ready，但豁免原因必须随结果输出。"""
    _suspension_fixture(tmp_path)
    results = {item['key']: item for item in check_contracts(
        tmp_path, as_of=AS_OF, exemptions={'suspension': dict(_EXEMPTION)})}
    item = results['suspension']
    assert item['status'] == 'ready'
    assert item['blockers'] == []
    assert item['exemptions'] and 'G-TEST' in item['exemptions'][0]
    assert summarize(list(results.values()))['exempted'] == 1


def test_expired_exemption_keeps_warning(tmp_path: Path) -> None:
    """豁免过期即恢复 partial，不允许一劳永逸。"""
    _suspension_fixture(tmp_path)
    expired = dict(_EXEMPTION, review_by='2026-11-05')
    item = {i['key']: i for i in check_contracts(
        tmp_path, as_of=AS_OF, exemptions={'suspension': expired})}['suspension']
    assert item['status'] == 'partial'
    assert any('complete=false' in b for b in item['blockers'])
    assert item['exemptions'] == []


def test_exemption_only_covers_declared_blockers(tmp_path: Path) -> None:
    """豁免按阻塞码精确匹配：只登记 max_lag 时，完整性阻塞仍判 partial。"""
    _suspension_fixture(tmp_path)
    lag_only = dict(_EXEMPTION, blockers=['max_lag'])
    item = {i['key']: i for i in check_contracts(
        tmp_path, as_of=AS_OF, exemptions={'suspension': lag_only})}['suspension']
    assert item['status'] == 'partial'
    assert any('complete=false' in b for b in item['blockers'])

    lag_only = dict(_EXEMPTION, blockers=['max_lag'])
    _suspension_fixture(tmp_path, end='2026-01-01', complete=True)
    item = {i['key']: i for i in check_contracts(
        tmp_path, as_of=AS_OF, exemptions={'suspension': lag_only})}['suspension']
    assert item['status'] == 'ready'
    assert item['blockers'] == []
    assert item['exemptions']


def test_load_exemptions_reads_registry(tmp_path: Path) -> None:
    path = tmp_path / 'registry.json'
    path.write_text(json.dumps({'exemptions': [dict(_EXEMPTION, key='suspension')]}),
                    encoding='utf-8')
    registry = load_exemptions(path)
    assert registry['suspension']['gap_id'] == 'G-TEST'
    assert load_exemptions(tmp_path / 'missing.json') == {}


def test_industry_contract_uses_sw_table(tmp_path: Path) -> None:
    """行业契约必须读申万区间表；通达信近期快照视图不能冒充可回溯 PIT。"""
    tdx = tmp_path / 'meta' / 'industry_pit' / 'industry_pit.parquet'
    tdx.parent.mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ'],
        'effective_date': [date(2026, 11, 3)],
        'industry_code': ['T10'],
        'level': ['L1'],
    }).write_parquet(tdx)
    item = {i['key']: i for i in check_contracts(tmp_path, as_of=AS_OF)}[
        'industry_pit']
    assert item['status'] == 'missing'
    assert item['path'].endswith('industry_pit_sw.parquet')

    _write_sw_fixture(tmp_path, complete=False)
    item = {i['key']: i for i in check_contracts(tmp_path, as_of=AS_OF)}[
        'industry_pit']
    assert item['status'] == 'partial'
    assert item['rows'] == 2
    assert any('complete=false' in b for b in item['blockers'])

    _write_sw_fixture(tmp_path, complete=True)
    item = {i['key']: i for i in check_contracts(tmp_path, as_of=AS_OF)}[
        'industry_pit']
    assert item['status'] == 'ready'
    assert item['blockers'] == []
