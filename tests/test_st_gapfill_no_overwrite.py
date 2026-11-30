#!/usr/bin/env python3
"""st_gapfill 合并逻辑：只补缺失行，不覆盖正式表既有值（防回灌旧值）。"""

from datetime import date

import polars as pl

from tools._oneshot.st_gapfill import merge_gaps


def _frame(rows) -> pl.DataFrame:
    return pl.DataFrame({
        'ts_code': [row[0] for row in rows],
        'start_date': [row[1] for row in rows],
        'end_date': [row[2] for row in rows],
        'source': [row[3] for row in rows],
    })


LOCAL = _frame([
    ('000001.SZ', date(2024, 1, 2), None, 'manual'),
    ('000002.SZ', date(2023, 5, 4), date(2023, 6, 1), 'tushare_namechange'),
])


def test_does_not_overwrite_existing_rows():
    """同 (ts_code, start_date) 已有值必须保留，缺口行才追加。"""
    adds = _frame([
        ('000001.SZ', date(2024, 1, 2), None, 'tushare_namechange_gapfill'),
        ('000003.SZ', date(2022, 3, 1), None, 'tushare_namechange_gapfill'),
    ])
    merged = merge_gaps(LOCAL, adds)
    assert merged.height == 3
    kept = merged.filter(pl.col('ts_code') == '000001.SZ')['source'].to_list()
    assert kept == ['manual']
    assert merged.select(['ts_code', 'start_date']).is_duplicated().sum() == 0


def test_empty_or_fully_overlapping_adds_keep_local_unchanged():
    """无可追加行时返回正式表原样，不产生覆盖写入。"""
    assert merge_gaps(LOCAL, LOCAL.head(0)).equals(LOCAL)
    existing_only = _frame([('000002.SZ', date(2023, 5, 4), date(2023, 6, 1), 'x')])
    assert merge_gaps(LOCAL, existing_only).equals(LOCAL)
