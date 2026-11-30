"""单日 ±50% 跳空扫描：命中的每一行都必须能归因，不能只报数量。"""
from __future__ import annotations

from datetime import date, timedelta

import polars as pl
import pytest

from src.data.quality.price_jumps import (
    JUMP_THRESHOLD,
    JumpContext,
    _scan_chunk,
    attribute_jump,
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
