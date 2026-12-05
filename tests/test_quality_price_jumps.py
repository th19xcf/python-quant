"""单日 ±50% 跳空扫描：命中的每一行都必须能归因，不能只报数量。"""
from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pytest

from src.data.quality.price_jumps import (
    JUMP_THRESHOLD,
    OUTPUT_COLUMNS,
    JumpContext,
    JumpScanReport,
    _event_contexts,
    _quote_files,
    _scan_chunk,
    attribute_jump,
    scan_price_jumps,
    write_report,
)

PREV = date(2024, 5, 31)
DAY = date(2024, 6, 3)


def test_threshold_is_fifty_percent():
    assert JUMP_THRESHOLD == 0.5


def test_ex_rights_takes_precedence():
    ctx = JumpContext(ex_dates=[DAY], suspension_dates=[date(2024, 6, 1)])
    label, evidence = attribute_jump(ctx, PREV, DAY)
    assert label == 'ex_rights'
    assert 'ex_date=2024-06-03' in evidence


def test_ex_date_in_non_trading_day_maps_to_next_session():
    ctx = JumpContext(ex_dates=[date(2024, 6, 1)])  # 周六
    label, _ = attribute_jump(ctx, PREV, DAY)
    assert label == 'ex_rights'


def test_suspension_resume_attributed():
    ctx = JumpContext(suspension_dates=[date(2024, 6, 1), date(2024, 6, 2)])
    label, evidence = attribute_jump(ctx, PREV, DAY)
    assert label == 'suspension_resume'
    assert 'suspension_days=2' in evidence


def test_long_gap_without_record_attributed():
    ctx = JumpContext()
    label, evidence = attribute_jump(ctx, date(2024, 1, 2), date(2024, 3, 1))
    assert label == 'trading_gap'
    assert 'gap_days=59' in evidence


def test_st_change_attributed():
    ctx = JumpContext(st_starts=[DAY])
    label, _ = attribute_jump(ctx, PREV, DAY)
    assert label == 'st_change'


def test_new_listing_unlimited_attributed():
    ctx = JumpContext(unlimited_dates=[DAY])
    label, evidence = attribute_jump(ctx, PREV, DAY)
    assert label == 'new_listing_unlimited'
    assert 'exempt' in evidence


def test_pre_1996_jump_attributed_to_regime():
    """1996-12-16 前无统一涨跌幅制度，该段跳空按制度性原因归因。"""
    ctx = JumpContext()
    label, evidence = attribute_jump(
        ctx, date(1992, 5, 20), date(1992, 5, 21))
    assert label == 'pre_limit_regime'
    assert '1996-12-16' in evidence


def test_1996_early_jump_attributed_to_regime():
    """1996 年内、制度落地(12-16)前的跳空同属制度性无涨跌幅，不应落入 unexplained。"""
    ctx = JumpContext()
    label, _ = attribute_jump(ctx, date(1996, 4, 25), date(1996, 4, 26))
    assert label == 'pre_limit_regime'


def test_delisting_period_first_day_attributed():
    ctx = JumpContext(delisting_dates={DAY: 'XX退'})
    label, evidence = attribute_jump(ctx, PREV, DAY)
    assert label == 'delisting_period_first_day'
    assert 'XX退' in evidence


def test_plain_jump_is_unexplained():
    ctx = JumpContext()
    label, _ = attribute_jump(ctx, PREV, DAY)
    assert label == 'unexplained'


def test_scan_chunk_detects_jump_and_skips_first_row(tmp_path):
    normal = tmp_path / '000001.SZ.parquet'
    jump = tmp_path / '600000.SH.parquet'
    base = date(2024, 6, 3)
    pl.DataFrame({
        'date': [base + timedelta(days=i) for i in range(4)],
        'close': [10.0, 10.1, 10.2, 10.3],
    }).write_parquet(normal)
    pl.DataFrame({
        'date': [base + timedelta(days=i) for i in range(4)],
        'close': [10.0, 10.2, 16.5, 16.6],   # 10.2 -> 16.5 约 +62%
    }).write_parquet(jump)

    found, read_rows = _scan_chunk([normal, jump])
    assert read_rows == 8
    assert found.height == 1
    row = found.row(0, named=True)
    assert row['ts_code'] == '600000.SH'
    assert row['trade_date'] == base + timedelta(days=2)
    assert row['pct_chg'] == pytest.approx(16.5 / 10.2 - 1)


# --------------------------------------------------------------------------
# 事件表读取：只取对应资产/原因，空值与不相关行不能混入
# --------------------------------------------------------------------------

def _write_event_tables(root) -> None:
    (root / 'factors').mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ', '600000.SH'],
        'ex_date': [date(2024, 6, 3), None],
    }).write_parquet(root / 'factors' / 'stock_dividend.parquet')

    (root / 'meta' / 'suspension').mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000001.SZ', '510300.SH'],
        'trade_date': [date(2024, 6, 1), date(2024, 6, 2), date(2024, 6, 1)],
        'asset_class': ['stock', 'stock', 'fund'],
    }).write_parquet(root / 'meta' / 'suspension' / 'implied_suspension.parquet')

    (root / 'meta' / 'st').mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ', '600000.SH'],
        'start_date': [date(2024, 6, 3), None],
    }).write_parquet(root / 'meta' / 'st' / 'st_intervals.parquet')

    pl.DataFrame({
        'ts_code': ['600000.SH', '600000.SH', '000001.SZ'],
        'name': ['XX退', '浦发银行', '平安银行'],
        'start_date': [date(2024, 6, 3), date(2024, 1, 1), date(2024, 1, 1)],
        'change_reason': ['退市整理期', '更名', None],
    }).write_parquet(root / 'meta' / 'name_history.parquet')

    (root / 'meta' / 'limit' / 'daily').mkdir(parents=True)
    pl.DataFrame({
        'trade_date': [date(2024, 6, 3), date(2024, 6, 3)],
        'ts_code': ['000001.SZ', '600000.SH'],
        'limit_basis': ['new_stock_exempt', 'normal'],
    }).write_parquet(root / 'meta' / 'limit' / 'daily' / 'limit_daily_202406.parquet')


def test_event_contexts_reads_only_relevant_rows(tmp_path) -> None:
    _write_event_tables(tmp_path)
    contexts = _event_contexts(tmp_path)

    assert contexts['000001.SZ'].ex_dates == [date(2024, 6, 3)]
    assert contexts['600000.SH'].ex_dates == []          # ex_date 为空必须丢弃
    # 基金停牌不计入个股停复牌缺口
    assert contexts['000001.SZ'].suspension_dates == [date(2024, 6, 1), date(2024, 6, 2)]
    assert '510300.SH' not in contexts
    # start_date 为空不登记
    assert contexts['000001.SZ'].st_starts == [date(2024, 6, 3)]
    assert contexts['600000.SH'].st_starts == []
    # 只有 change_reason=退市整理期 才登记，且带当日简称
    assert contexts['600000.SH'].delisting_dates == {date(2024, 6, 3): 'XX退'}
    assert contexts['000001.SZ'].delisting_dates == {}
    # 只有 new_stock_exempt 才是制度性不限价日
    assert contexts['000001.SZ'].unlimited_dates == [date(2024, 6, 3)]
    assert contexts['600000.SH'].unlimited_dates == []


def test_event_contexts_missing_tables_degrade_to_empty(tmp_path) -> None:
    assert _event_contexts(tmp_path) == {}


def test_quote_files_missing_dir_and_sorted(tmp_path) -> None:
    assert _quote_files(tmp_path) == []
    base = tmp_path / 'quotes' / 'stock' / '2024'
    base.mkdir(parents=True)
    (base / '000001.SZ.parquet').write_bytes(b'x')
    (base / '600000.SH.parquet').write_bytes(b'y')
    assert [p.name for p in _quote_files(tmp_path)] == ['000001.SZ.parquet',
                                                        '600000.SH.parquet']


# --------------------------------------------------------------------------
# 全市场扫描与落盘
# --------------------------------------------------------------------------

def test_scan_chunk_empty_file_returns_empty_schema(tmp_path) -> None:
    empty = tmp_path / '000001.SZ.parquet'
    pl.DataFrame(schema={'date': pl.Date, 'close': pl.Float64}).write_parquet(empty)
    found, read_rows = _scan_chunk([empty])
    assert read_rows == 0
    assert found.height == 0
    assert 'ts_code' in found.columns


def test_scan_price_jumps_end_to_end(tmp_path) -> None:
    _write_event_tables(tmp_path)
    base = date(2024, 6, 3)
    quote_dir = tmp_path / 'quotes' / 'stock' / '2024'
    quote_dir.mkdir(parents=True)
    pl.DataFrame({
        'date': [base + timedelta(days=i) for i in range(4)],
        'close': [10.0, 10.1, 10.2, 10.3],
    }).write_parquet(quote_dir / '000001.SZ.parquet')
    pl.DataFrame({
        'date': [base + timedelta(days=i) for i in range(4)],
        'close': [10.0, 10.2, 16.5, 16.6],
    }).write_parquet(quote_dir / '600000.SH.parquet')

    report = scan_price_jumps(tmp_path)
    assert report.files == 2
    assert report.rows == 8
    assert report.candidates == 1
    assert report.by_attribution == {'unexplained': 1}
    assert report.unexplained.height == 1
    assert list(report.candidates_df.columns) == list(OUTPUT_COLUMNS)
    summary = report.summary()
    assert summary['threshold'] == JUMP_THRESHOLD
    assert summary['unexplained'] == 1
    assert summary['rows'] == 8

    out = tmp_path / 'out'
    files = write_report(report, out, '20240101')
    csv_path = Path(files['jumps_csv'])
    assert csv_path.is_file()
    assert pl.read_csv(csv_path).height == 1


def test_scan_price_jumps_requires_quote_files(tmp_path) -> None:
    with pytest.raises(FileNotFoundError, match='没有行情文件'):
        scan_price_jumps(tmp_path)


def test_report_summary_sorts_attribution() -> None:
    empty = pl.DataFrame({'a': []})
    report = JumpScanReport(files=1, rows=2, candidates=3, elapsed_s=0.12345,
                            by_attribution={'z': 1, 'a': 2},
                            candidates_df=empty, unexplained=empty)
    summary = report.summary()
    assert summary['by_attribution'] == {'a': 2, 'z': 1}
    assert summary['elapsed_s'] == 0.123
    assert summary['candidates'] == 3

