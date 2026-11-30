#!/usr/bin/env python3

"""区间表「未结束」语义：显式 is_open_ended + 哨兵结束日。

覆盖四件事：
1. 写入侧把 NULL 结束日转成哨兵并写正确标记；
2. 读取侧把哨兵仍当「未结束」（不会被误判为已结束）；
3. 契约拒绝 NULL 结束日；
4. L0 A9 对缺标记 / 结束日 NULL / 哨兵不在白名单报违规。
"""

from __future__ import annotations

from datetime import date, datetime

import polars as pl
import pytest

from src.data.dataset_contracts import (
    ContractViolation,
    contract_for_key,
    validate_frame,
)
from src.data.interval_semantics import (
    OPEN_END_SENTINEL,
    finalize_open_ends,
    open_end_expr,
)
from src.data.quality.l0_health import _check_a9


def test_finalize_open_ends_sets_flag_and_sentinel():
    frame = pl.DataFrame({
        'ts_code': ['600000.SH', '600001.SH'],
        'end_date': [date(2020, 1, 3), None],
    })
    out = finalize_open_ends(frame)
    assert out['is_open_ended'].to_list() == [False, True]
    assert out['end_date'].to_list() == [date(2020, 1, 3), OPEN_END_SENTINEL]


def test_open_end_expr_treats_null_and_sentinel_as_open():
    frame = pl.DataFrame({
        'end_date': [date(2020, 1, 3), None, OPEN_END_SENTINEL],
    })
    assert frame.filter(open_end_expr()).height == 2


def test_contract_rejects_null_end_date():
    contract = contract_for_key('st_intervals')
    frame = pl.DataFrame({
        'ts_code': ['600000.SH'],
        'start_date': [date(2020, 1, 1)],
        'end_date': [None],
        'flag': ['st'],
        'source': ['unit'],
        'precision': ['exact'],
        'fetched_at': [datetime(2024, 1, 1)],
        'evidence': ['unit'],
        'raw_fetched_at': [None],
        'is_open_ended': [True],
    }, schema_overrides={
        'end_date': pl.Date,
        'fetched_at': pl.Datetime('us'),
        'raw_fetched_at': pl.Datetime('us'),
    })
    with pytest.raises(ContractViolation, match='关键列存在空值'):
        validate_frame(contract, frame)


def test_build_st_daily_reader_maps_sentinel_to_open():
    from tools.build_st_daily import _official_evidence  # noqa: PLC0415

    intervals = pl.DataFrame({
        'ts_code': ['600000.SH'],
        'start_date': [date(2020, 1, 1)],
        'end_date': [OPEN_END_SENTINEL],
        'flag': ['st'],
        'source': ['unit'],
    })
    evidence = _official_evidence(intervals)
    assert evidence['end_date'].to_list() == [None]


def _write_store(root, *, st=None, supplement=None, industry=None,
                 membership=None, name=None, listing=None):
    layout = {
        ('meta', 'st', 'st_intervals.parquet'): st,
        ('meta', 'st', 'supplement', 'supplement_intervals.parquet'): supplement,
        ('meta', 'industry_pit', 'industry_pit_sw.parquet'): industry,
        ('meta', 'index_members', 'membership_intervals.parquet'): membership,
        ('meta', 'name_history.parquet'): name,
        ('meta', 'universe', 'listing_intervals.parquet'): listing,
        ('meta', 'st_status', 'st_status_history.parquet'): pl.DataFrame(
            {'as_of': [date(2026, 11, 28)]}),
        ('meta', 'suspension', 'suspension_daily.parquet'): pl.DataFrame(
            {'trade_date': [date(2026, 11, 28)]}),
        ('meta', 'financials', 'valuation_daily.parquet'): pl.DataFrame(
            {'trade_date': [date(2026, 11, 28)]}),
    }
    for parts, frame in layout.items():
        path = root.joinpath(*parts)
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.write_parquet(path)


def _valid_st():
    return pl.DataFrame({
        'ts_code': ['600000.SH', '600001.SH'],
        'end_date': [date(2020, 1, 3), OPEN_END_SENTINEL],
        'is_open_ended': [False, True],
    })


def _valid_industry():
    return pl.DataFrame({
        'ts_code': ['600000.SH'],
        'out_date': [OPEN_END_SENTINEL],
        'is_open_ended': [True],
    })


def _valid_membership():
    return pl.DataFrame({
        'index_code': ['000300'],
        'out_date': [OPEN_END_SENTINEL],
        'out_date_known': [False],
    })


def _valid_name():
    return pl.DataFrame({'end_date': [None]})


def _valid_listing():
    return pl.DataFrame({'last_quote_date': [date(2026, 11, 28)]})


def test_a9_passes_with_sentinel_and_flags(tmp_path):
    _write_store(
        tmp_path, st=_valid_st(), supplement=_valid_st(),
        industry=_valid_industry(), membership=_valid_membership(),
        name=_valid_name(), listing=_valid_listing())
    item = _check_a9(tmp_path, None)
    assert item.status == 'pass', item.detail
    assert '登记为不同类' in item.detail


def test_a9_errors_when_flag_missing(tmp_path):
    st = _valid_st().drop('is_open_ended')
    _write_store(
        tmp_path, st=st, supplement=_valid_st(),
        industry=_valid_industry(), membership=_valid_membership(),
        name=_valid_name(), listing=_valid_listing())
    item = _check_a9(tmp_path, None)
    assert item.status == 'violations'
    assert '缺显式标记' in item.detail


def test_a9_errors_when_end_date_null(tmp_path):
    st = _valid_st().with_columns(
        pl.when(pl.col('is_open_ended')).then(None)
        .otherwise(pl.col('end_date')).alias('end_date'))
    _write_store(
        tmp_path, st=st, supplement=_valid_st(),
        industry=_valid_industry(), membership=_valid_membership(),
        name=_valid_name(), listing=_valid_listing())
    item = _check_a9(tmp_path, None)
    assert item.status == 'violations'
    assert 'NULL' in item.detail


def test_a9_errors_when_sentinel_not_whitelisted(tmp_path):
    st = _valid_st().with_columns(
        pl.when(pl.col('is_open_ended')).then(pl.lit(date(9998, 1, 1)))
        .otherwise(pl.col('end_date')).alias('end_date'))
    _write_store(
        tmp_path, st=st, supplement=_valid_st(),
        industry=_valid_industry(), membership=_valid_membership(),
        name=_valid_name(), listing=_valid_listing())
    item = _check_a9(tmp_path, None)
    assert item.status == 'violations'
    assert '哨兵白名单' in item.detail
