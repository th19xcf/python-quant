"""92 开头北交所代码后缀映射与只读一致性校验。"""
from __future__ import annotations

import inspect
from datetime import date

import polars as pl
import pytest

from src.data import st_history
from src.data.quality.code_suffix import scan_store, wrong_suffix_codes


@pytest.mark.parametrize('raw,expect', [
    ('920575', '920575.BJ'),
    ('920001', '920001.BJ'),
    ('430001', '430001.BJ'),
    ('830001', '830001.BJ'),
    ('870001', '870001.BJ'),
    ('600000', '600000.SH'),
    ('900939', '900939.SH'),   # 沪市 B 股仍是 .SH
    ('688001', '688001.SH'),
    ('000001', '000001.SZ'),
    ('300001', '300001.SZ'),
])
def test_code_to_ts_maps_bse_to_bj(raw, expect):
    assert st_history._code_to_ts(raw) == expect


def test_code_to_ts_rejects_non_six_digit():
    assert st_history._code_to_ts('abcdef') == ''
    assert st_history._code_to_ts('92057') == ''


@pytest.mark.parametrize('code,expect', [
    ('920575.SH', True),
    ('920575.SZ', True),
    ('900939.BJ', True),
    ('830001.SZ', True),
    ('920575.BJ', False),
    ('900939.SH', False),
    ('430001.NQ', False),
    ('920575', False),        # 裸代码不判错，由转换层补全
])
def test_wrong_suffix_codes(code, expect):
    assert bool(wrong_suffix_codes([code])) is expect


def _seed_ghost(root):
    path = root / 'meta' / 'st' / 'st_intervals.parquet'
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame([{
        'ts_code': '920575.SH', 'start_date': date(2026, 4, 30),
        'end_date': date(9999, 12, 31), 'flag': '*st',
        'source': 'cninfo_notice', 'precision': 'announcement',
    }]).write_parquet(path)


def test_scan_store_flags_ghost_code(tmp_path):
    _seed_ghost(tmp_path)
    result = scan_store(tmp_path)
    assert result['violation_count'] == 1
    assert result['violations'][0]['codes'] == ['920575.SH']


def test_scan_store_clean_when_bj(tmp_path):
    _seed_ghost(tmp_path)
    path = tmp_path / 'meta' / 'st' / 'st_intervals.parquet'
    frame = pl.read_parquet(path).with_columns(pl.lit('920575.BJ').alias('ts_code'))
    frame.write_parquet(path)
    assert scan_store(tmp_path)['violation_count'] == 0


def test_dataset_health_entry_reports_error(tmp_path):
    from tools import dataset_health_check

    _seed_ghost(tmp_path)
    entry = dataset_health_check._code_suffix_entry(tmp_path)
    assert entry['status'] == 'error'
    assert entry['findings'][0]['kind'] == 'bse_suffix'


def test_dataset_health_entry_is_pseudo_item(tmp_path):
    from tools import dataset_health_check

    entry = dataset_health_check._code_suffix_entry(tmp_path)
    assert entry.get('pseudo') is True


def test_dataset_health_main_calls_suffix_check():
    from tools import dataset_health_check

    assert '_code_suffix_entry(args.root)' in inspect.getsource(
        dataset_health_check.main)
