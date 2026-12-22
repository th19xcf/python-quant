"""行业 PIT 覆盖率只读探针的合成数据测试（不依赖 data/local_store）。"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import polars as pl

from src.data.industry_pit_probe import main, probe


def _write_store(root: Path, *, change: bool = False,
                 null_name: bool = False) -> None:
    meta = root / 'meta'
    pit_dir = meta / 'industry_pit'
    pit_dir.mkdir(parents=True)
    basic = pl.DataFrame({
        'ts_code': ['000001.SZ', '000002.SZ', '000003.SZ', '000004.SZ'],
        'list_date': [date(2009, 1, 1), date(2009, 1, 1),
                      date(2015, 1, 1), date(2009, 1, 1)],
        'delist_date': [None, None, None, date(2012, 12, 31)],
    })
    if null_name:
        basic = pl.concat([basic, pl.DataFrame({
            'ts_code': ['000005.SZ'],
            'list_date': [date(2009, 1, 1)],
            'delist_date': [date(2012, 12, 31)],
        })])
    basic.write_parquet(meta / 'stock_basic.parquet')

    rows: list[tuple[str, str | None, date, date | None]] = [
        ('000001.SZ', '银行', date(2009, 1, 1), date(2014, 12, 31)),
        ('000001.SZ', '电子', date(2015, 1, 1), None),
        ('000002.SZ', '化工', date(2009, 1, 1), None),
        ('000003.SZ', '医药', date(2016, 1, 1), None),
        ('000004.SZ', '地产', date(2009, 1, 1), date(2012, 12, 31)),
    ]
    if null_name:
        rows.append(('000005.SZ', None, date(2009, 1, 1), date(2012, 12, 31)))
    pl.DataFrame(
        rows,
        schema={'ts_code': pl.String, 'industry_l1_name': pl.String,
                'in_date': pl.Date, 'out_date': pl.Date},
        orient='row',
    ).write_parquet(pit_dir / 'industry_pit_sw.parquet')

    if change:
        pl.DataFrame({
            'ts_code': ['000003.SZ'],
            'industry_name': ['医药'],
            'effective_date': [date(2015, 1, 1)],
            'end_date': [date(2015, 12, 31)],
            'standard': ['申银万国'],
        }).write_parquet(pit_dir / 'industry_change_pit.parquet')


def test_requires_data_when_store_empty(tmp_path: Path, capsys) -> None:
    payload = probe(tmp_path, as_of=date(2017, 12, 31))
    assert payload['status'] == 'requires_data'
    assert set(payload['requires_data']) == {
        'meta/industry_pit/industry_pit_sw.parquet',
        'meta/stock_basic.parquet',
    }
    code = main(['--store-root', str(tmp_path), '--json'])
    assert code == 3
    out = json.loads(capsys.readouterr().out)
    assert out['status'] == 'requires_data'


def test_denominator_artifact_and_missing_month(tmp_path: Path, capsys) -> None:
    _write_store(tmp_path)
    payload = probe(tmp_path, as_of=date(2017, 12, 31))
    start = payload['coverage']['start_snapshot']
    assert start['all_codes'] == 4
    assert start['all_codes_covered'] == 3
    assert start['all_codes_ratio'] == 0.75
    assert start['active'] == 3
    assert start['active_covered'] == 3
    assert start['active_ratio'] == 1.0

    assert [row['year'] for row in payload['coverage']['missing_years']] == [2015]
    assert len(payload['coverage']['missing_months']) == 12
    assert payload['gap_reasons']['counts'] == {'before_first_sw_record': 12}
    assert payload['conclusion']['denominator_artifact'] is True
    assert payload['conclusion']['is_data_missing'] is True
    assert payload['conclusion']['is_pipeline_unwired'] is False

    code = main(['--store-root', str(tmp_path), '--as-of', '2017-12-31'])
    assert code == 0
    text = capsys.readouterr().out
    assert '[1] 覆盖率口径' in text
    assert '[5] 无法补齐原因' in text


def test_cninfo_fillable_estimate(tmp_path: Path) -> None:
    _write_store(tmp_path, change=True)
    payload = probe(tmp_path, as_of=date(2017, 12, 31))
    source = {item['key']: item for item in payload['sources']}
    assert source['cninfo_change_pit']['fillable_gap_cells'] == 12
    assert source['cninfo_change_pit']['fillable_codes'] == 1
    assert source['cninfo_change_pit']['can_restore_history'] is True


def test_legacy_reader_boundary_reports_off_by_one(tmp_path: Path) -> None:
    _write_store(tmp_path)
    payload = probe(tmp_path, as_of=date(2017, 12, 31))
    # 000001.SZ 的 2009~2014 段在 2014-12-31 当日仍生效；旧 > 写法的差值仅作度量
    assert payload['coverage']['legacy_reader_boundary'][
        'exclusive_missing_cells'] >= 1


def test_null_label_reason_and_sw2003_hint(tmp_path: Path) -> None:
    _write_store(tmp_path, null_name=True)
    payload = probe(tmp_path, as_of=date(2017, 12, 31))
    assert payload['gap_reasons']['counts']['label_null_in_source'] > 0
    source = {item['key']: item for item in payload['sources']}
    assert source['sw2003_l1_transcript']['rows'] > 0


def test_daily_coverage_uses_trading_calendar(tmp_path: Path) -> None:
    _write_store(tmp_path)
    calendar = tmp_path / 'meta' / 'trading_calendar'
    calendar.mkdir(parents=True)
    pl.DataFrame({
        'date': [date(2010, 1, 4), date(2015, 1, 5)],
        'status': ['session', 'session'],
    }).write_parquet(calendar / 'session_ledger.parquet')
    # 台账只记例外日，不是全量日历；全量交易日必须来自基准指数日历。
    index_dir = tmp_path / 'quotes' / 'index' / 'sh'
    index_dir.mkdir(parents=True)
    pl.DataFrame({'date': [date(2010, 1, 4), date(2015, 1, 5)]}).write_parquet(
        index_dir / '000001.SH.parquet')
    payload = probe(tmp_path, as_of=date(2017, 12, 31), daily=True)
    daily = payload['coverage']['daily']
    assert daily['days'] == 2
    assert daily['missing_days'] == 1
    assert daily['missing_code_days'] == 1
    assert daily['first_missing_day'] == '2015-01-05'


def test_codes_file_restricts_denominator(tmp_path: Path) -> None:
    _write_store(tmp_path)
    payload = probe(
        tmp_path, as_of=date(2017, 12, 31),
        codes={'000001.SZ', '000002.SZ'})
    start = payload['coverage']['start_snapshot']
    assert payload['coverage']['universe_source'] == 'codes_file'
    assert start['all_codes'] == 2
    assert start['all_codes_ratio'] == 1.0
    assert payload['conclusion']['denominator_artifact'] is False
