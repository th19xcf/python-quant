"""无分红台账：个股取证在重建中复用、未验证与已取证可区分、证据文案逐字保留。"""
from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

import tools.build_no_dividend_ledger as bnl


def _setup_store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    store = tmp_path / 'store'
    (store / 'meta' / 'factors').mkdir(parents=True)
    (store / 'factors').mkdir(parents=True)
    (store / 'quotes' / 'stock').mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['512880.SH'], 'name': ['测试ETF'], 'fund_type': ['ETF'],
    }).write_parquet(store / 'meta' / 'fund_basic.parquet')
    codes = ['000002.SZ', '000003.SZ', '000004.SZ', '000005.SZ', '000006.SZ']
    pl.DataFrame({
        'ts_code': codes,
        'name': ['已取证', '未取证', '退市股', '区间外', '本地缺行'],
        'status': ['L', 'L', 'D', 'L', 'L'],
        'delist_date': [None, None, '2025-03-05', None, None],
    }).write_parquet(store / 'meta' / 'stock_basic.parquet')
    pl.DataFrame({'ts_code': ['512880.SH'], 'qfq_factor': [1.0]}).write_parquet(
        store / 'factors' / 'fund_adj_factor.parquet')
    pl.DataFrame({'ts_code': codes, 'qfq_factor': [1.0] * len(codes)}).write_parquet(
        store / 'factors' / 'stock_adj_factor.parquet')
    # 唯一一只基金已有分红记录 → 不进入台账；个股分红表为空
    pl.DataFrame({'ts_code': ['512880.SH']}).write_parquet(
        store / 'factors' / 'fund_dividend.parquet')
    pl.DataFrame(schema={'ts_code': pl.Utf8}).write_parquet(
        store / 'factors' / 'stock_dividend.parquet')
    pl.DataFrame(schema={
        'ts_code': pl.Utf8, 'effective_date': pl.Date,
        'total_share': pl.Float64, 'change_reason': pl.Utf8,
    }).write_parquet(store / 'meta' / 'factors' / 'stock_shares.parquet')

    monkeypatch.setattr(bnl, 'STORE', store)
    monkeypatch.setattr(bnl, 'OUT_DIR', store / 'meta' / 'dividend_status')
    monkeypatch.setattr(bnl, 'OUT_PATH',
                        store / 'meta' / 'dividend_status' / 'no_dividend_ledger.parquet')
    monkeypatch.setattr(bnl, 'WINDOW_REJECTED_PATH',
                        store / 'meta' / 'dividend_status' / 'window_rejected_stock.csv')
    return store


def _evidence(verdict: str, seq: list[str], rows: int = 0, **extra) -> dict:
    return {
        'source': 'em:RPT_SHAREBONUS_DET+akshare:stock_dividend_cninfo',
        'date': '2026-12-07', 'attempts': len(seq), 'seq': seq,
        'verdict': verdict, 'error': '', 'rows': rows,
        'basis_override': '', 'final_status': '', 'evidence_kind': '', **extra,
    }


def _by_code(frame: pl.DataFrame) -> dict[str, dict]:
    return {rec['ts_code']: rec for rec in frame.to_dicts()}


def _src(source: str, rows: int, period_first: str, period_last: str,
         last_date: str | None = None, post: int = 0,
         cash: float = 0.0, share: float = 0.0) -> dict:
    return {
        'source': source, 'rows': rows, 'cash_div_max': cash,
        'share_div_max': share, 'period_first': period_first,
        'period_last': period_last, 'last_date': last_date,
        'post_delist_rows': post,
    }


def test_rebuild_reuses_evidence_and_does_not_regress(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _setup_store(tmp_path, monkeypatch)
    evidence = {'000002.SZ': _evidence('stable_empty', ['em:empty', 'cninfo:empty'])}
    first = _by_code(bnl.build([], 0.0, evidence=evidence))['000002.SZ']
    second = _by_code(bnl.build([], 0.0, evidence=evidence))['000002.SZ']

    assert first['status'] == second['status'] == 'confirmed_no_dividend'
    assert first['evidence_kind'] == 'probe_stable_empty'
    assert first['evidence_date'] == '2026-12-07'
    assert first['probe_result_seq'] == 'em:empty/cninfo:empty'
    # 第二次重建逐字保留同一判定依据，不回退成通用未确认文案
    assert first['judgement_basis'] == second['judgement_basis']
    assert '正常返回 0 行' in second['judgement_basis']


def test_no_evidence_stays_unconfirmed_and_marked_unverified(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _setup_store(tmp_path, monkeypatch)
    row = _by_code(bnl.build([], 0.0, evidence={}))['000003.SZ']

    assert row['status'] == 'unconfirmed_coverage'
    assert row['evidence_kind'] == 'no_evidence'
    assert '未验证' in row['judgement_basis']
    assert row['probe_attempts'] is None


def test_delisted_evidence_basis_kept_verbatim_after_rebuild(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _setup_store(tmp_path, monkeypatch)
    basis = '退市股需原始件：本地公告库 21 条、行情与股本表均存在，分红表完全无痕。'
    evidence = {'000004.SZ': _evidence(
        'stable_empty', ['em:empty', 'cninfo:empty'],
        basis_override=basis, final_status='unconfirmed_coverage',
        evidence_kind='delisted_pending_original',
        source='em+cninfo（稳定空返）+本地公告库核查')}

    first = _by_code(bnl.build([], 0.0, evidence=evidence))['000004.SZ']
    second = _by_code(bnl.build([], 0.0, evidence=evidence))['000004.SZ']

    assert first['status'] == second['status'] == 'unconfirmed_coverage'
    assert first['judgement_basis'] == second['judgement_basis'] == basis
    assert first['evidence_kind'] == 'delisted_pending_original'
    assert first['evidence_source'].startswith('em+cninfo')


def test_delisted_multi_source_no_dividend_confirms(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _setup_store(tmp_path, monkeypatch)
    sources = [
        _src('akshare:stock_history_dividend_detail(新浪)', 17,
             '2005-04-05', '2024-04-30', '2024-04-30'),
        _src('akshare:stock_fhps_detail_ths(同花顺)', 45, '1999中报', '2024中报'),
    ]
    evidence = {'000004.SZ': _evidence(
        'stable_empty', ['em:empty', 'cninfo:empty'],
        no_dividend_sources=sources)}

    row = _by_code(bnl.build([], 0.0, evidence=evidence))['000004.SZ']

    assert row['status'] == 'confirmed_no_dividend'
    assert row['evidence_kind'] == 'delisted_multi_source_no_dividend'
    assert row['rule_version'] == 'delisted-2src-wide-v1'
    assert '多源全历史无分红' in row['judgement_basis']


def test_delisted_multi_source_with_post_delist_rows_not_confirmed(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _setup_store(tmp_path, monkeypatch)
    sources = [
        _src('akshare:stock_history_dividend_detail(新浪)', 20,
             '2005-03-26', '2024-04-30', '2024-04-30'),
        _src('akshare:stock_fhps_detail_ths(同花顺)', 58, '1997年报', '2026中报',
             post=3),
    ]
    evidence = {'000004.SZ': _evidence(
        'stable_empty', ['em:empty', 'cninfo:empty'],
        no_dividend_sources=sources)}

    row = _by_code(bnl.build([], 0.0, evidence=evidence))['000004.SZ']

    assert row['status'] == 'unconfirmed_coverage'
    assert row['evidence_kind'] == 'delisted_pending_original'
    assert '退市后占位行' in row['judgement_basis']


def test_delisted_single_source_not_confirmed(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _setup_store(tmp_path, monkeypatch)
    sources = [_src('akshare:stock_history_dividend_detail(新浪)', 17,
                    '2005-04-05', '2021-04-30', '2021-04-30')]
    evidence = {'000004.SZ': _evidence(
        'stable_empty', ['em:empty', 'cninfo:empty'],
        no_dividend_sources=sources)}

    row = _by_code(bnl.build([], 0.0, evidence=evidence))['000004.SZ']

    assert row['status'] == 'unconfirmed_coverage'
    assert '仅 1 个源' in row['judgement_basis']


def test_window_rejected_marks_confirmed_out_of_window(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _setup_store(tmp_path, monkeypatch)
    evidence = {'000005.SZ': _evidence('rows', ['em:empty', 'cninfo:rows'], rows=1)}
    window = {'000005.SZ': {
        'ts_code': '000005.SZ', 'records': 1,
        'first_ex_date': '2011-03-29', 'last_ex_date': '2011-03-29',
        'reason': '000005.SZ 事件日 2011-03-29 早于本地行情起点 2020-06-08'}}

    row = _by_code(bnl.build([], 0.0, evidence=evidence,
                             window_rejected=window))['000005.SZ']

    assert row['status'] == 'confirmed_no_dividend'
    assert row['evidence_kind'] == 'source_records_out_of_window'
    assert '早于本代码本地行情起点' in row['judgement_basis']


def test_rows_evidence_marks_local_dividend_missing(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _setup_store(tmp_path, monkeypatch)
    evidence = {'000006.SZ': _evidence('rows', ['em:rows', 'em:rows'], rows=3)}

    row = _by_code(bnl.build([], 0.0, evidence=evidence))['000006.SZ']

    assert row['status'] == 'local_dividend_missing'
    assert row['evidence_kind'] == 'probe_rows_local_missing'


def test_load_evidence_json_maps_override_and_seq(tmp_path: Path) -> None:
    payload = {'codes': [{
        'ts_code': '600083.SH', 'name': '*ST博信',
        'em_seq': ['empty', 'empty'], 'cninfo_seq': ['empty', 'empty'],
        'rows_em': 0, 'rows_cninfo': 0, 'verdict': 'stable_empty',
        'probed_at': '2026-11-18T16:29:47',
        'basis': '原始证据文案', 'final_status': 'unconfirmed_coverage',
        'evidence_kind': 'delisted_pending_original', 'evidence_date': '2026-12-07',
    }]}
    path = tmp_path / 'probe_evidence_stock_x.json'
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding='utf-8')

    rec = bnl.load_evidence(str(path))['600083.SH']

    assert rec['seq'] == ['em:empty', 'em:empty', 'cninfo:empty', 'cninfo:empty']
    assert rec['date'] == '2026-12-07'
    assert rec['basis_override'] == '原始证据文案'
    assert rec['final_status'] == 'unconfirmed_coverage'
    assert rec['evidence_kind'] == 'delisted_pending_original'
