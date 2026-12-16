#!/usr/bin/env python3

"""上市前财务行标记/剔除与「当期已上市」覆盖率口径的单测。"""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from src.data.financials import store


def _income_frame() -> pl.DataFrame:
    return pl.DataFrame({
        'ts_code': ['600001.SH', '600001.SH', '600002.SH', '600002.SH',
                    '600003.SH', '600009.SH'],
        'end_date': [date(2010, 12, 31), date(2015, 12, 31),
                     date(2020, 12, 31), date(2022, 12, 31),
                     date(2017, 12, 31), date(2016, 12, 31)],
        'ann_date': [date(2011, 4, 30), date(2016, 4, 30),
                     date(2021, 4, 30), date(2023, 4, 30),
                     date(2018, 4, 30), date(2017, 4, 30)],
        'revenue': [10.0, 20.0, 30.0, 40.0, 50.0, 60.0],
    })


def _stock_basic() -> pl.DataFrame:
    return pl.DataFrame({
        'ts_code': ['600001.SH', '600002.SH', '600003.SH'],
        'name': ['A', 'B', 'C'],
        'list_date': [date(2015, 1, 5), date(2022, 3, 1), date(2010, 1, 5)],
        'delist_date': [None, None, date(2018, 6, 1)],
        'status': ['L', 'L', 'D'],
    })


@pytest.fixture()
def store_root(tmp_path):
    store.write_table(_income_frame(), 'income', tmp_path)
    meta = tmp_path / 'meta'
    meta.mkdir(parents=True, exist_ok=True)
    _stock_basic().write_parquet(meta / 'stock_basic.parquet')
    return tmp_path


def test_attach_pre_listing_flags_pre_and_unknown(store_root) -> None:
    """报告期早于上市日、或不在名录中的代码，一律标 pre_listing。"""
    frame = store.read_table('income', store_root)
    flagged = store.attach_pre_listing(frame, store_root)
    got = dict(zip(
        [f'{c}@{d}' for c, d in zip(flagged['ts_code'], flagged['end_date'],
                                    strict=True)],
        flagged[store.PRE_LISTING_COLUMN].to_list(), strict=True))
    assert got['600001.SH@2010-12-31'] is True      # 上市前报告期
    assert got['600001.SH@2015-12-31'] is False     # 上市后
    assert got['600002.SH@2020-12-31'] is True      # 2022 上市，2020 为上市前
    assert got['600002.SH@2022-12-31'] is False
    assert got['600003.SH@2017-12-31'] is False     # 2010 上市、2018 退市
    assert got['600009.SH@2016-12-31'] is True      # 名录缺失 → 无法证明已上市


def test_filter_pre_listing_drops_pre_rows(store_root) -> None:
    """剔除后只剩上市后行，且输出不含标记列、其余列不丢。"""
    frame = store.read_table('income', store_root)
    kept = store.filter_pre_listing(frame, store_root)
    assert kept.height == 3
    assert store.PRE_LISTING_COLUMN not in kept.columns
    assert set(kept['ts_code'].to_list()) == {'600001.SH', '600002.SH', '600003.SH'}
    assert 'revenue' in kept.columns


def test_attach_pre_listing_requires_end_date() -> None:
    with pytest.raises(ValueError):
        store.attach_pre_listing(pl.DataFrame({'ts_code': ['600001.SH']}))


def test_coverage_by_period_uses_listed_denominator(store_root) -> None:
    """分母 = 当期已上市；分子剔除上市前行（旧口径用全量 5,925 只当分母）。"""
    cov = store.coverage_by_period('income', store_root)
    by_period = {row['period']: row for row in cov.to_dicts()}

    # 2010：只有 600003 已上市，行属 600001 上市前 → 0/1
    row = by_period[date(2010, 12, 31)]
    assert row['listed_symbols'] == 1
    assert row['pre_listing_rows'] == 1
    assert row['listed_rows'] == 0
    assert row['coverage_pct'] == 0.0

    # 2015：600001 + 600003 已上市；1 行有效 → 1/2
    row = by_period[date(2015, 12, 31)]
    assert row['listed_symbols'] == 2
    assert row['listed_rows'] == 1
    assert row['coverage_pct'] == 50.0

    # 2020：600003 已退市，600002 未上市 → 分母只剩 600001；该行属上市前
    row = by_period[date(2020, 12, 31)]
    assert row['listed_symbols'] == 1
    assert row['pre_listing_rows'] == 1
    assert row['listed_rows'] == 0
    assert row['coverage_pct'] == 0.0

    # 2022：600001 + 600002 已上市；1 行有效 → 1/2
    row = by_period[date(2022, 12, 31)]
    assert row['listed_symbols'] == 2
    assert row['coverage_pct'] == 50.0

    # 名录缺失代码不算有效行
    row = by_period[date(2016, 12, 31)]
    assert row['pre_listing_rows'] == 1
    assert row['listed_rows'] == 0


def test_coverage_by_period_rejects_valuation(store_root) -> None:
    with pytest.raises(ValueError):
        store.coverage_by_period('valuation', store_root)


def test_coverage_by_period_empty_store(tmp_path) -> None:
    empty = store.coverage_by_period('income', tmp_path)
    assert empty.is_empty()
    assert 'coverage_pct' in empty.columns
