"""stock_dividend 不得保留「同事件已实施行已存在」的冗余空 ex_date 占位行。

2026-12-06 修复：147 行占位行与同 ``ts_code + report_date + cash_div + share_div``
的实施行逐值一致，实施行本身已带除权日；占位行会污染缺 ex_date 统计与事件计数。
本测试同时覆盖判据函数与本地快照，快照缺失时只跑合成用例。
"""
from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

ROOT = Path(__file__).resolve().parents[1]
DIV_PATH = ROOT / 'data' / 'local_store' / 'factors' / 'stock_dividend.parquet'
KEY = ['ts_code', 'report_date', 'cash_div', 'share_div']
TOL = 1e-3


def find_redundant_placeholders(frame: pl.DataFrame) -> pl.DataFrame:
    """返回有空 ex_date、且同键存在唯一实施行的占位行。"""
    placeholders = frame.filter(pl.col('ex_date').is_null()).with_row_index('_rid')
    impl = frame.filter(pl.col('ex_date').is_not_null()).select(
        'ts_code', 'report_date',
        pl.col('cash_div').alias('_ic'), pl.col('share_div').alias('_is'))
    near = placeholders.join(impl, on=['ts_code', 'report_date'], how='inner').filter(
        ((pl.col('cash_div').fill_null(0) - pl.col('_ic').fill_null(0)).abs() <= TOL)
        & ((pl.col('share_div').fill_null(0) - pl.col('_is').fill_null(0)).abs() <= TOL))
    # 每条占位行必须恰有一个不同的实施兄弟（比例相同视为同一事件）
    sibling = near.group_by('_rid').agg(
        pl.struct('_ic', '_is').n_unique().alias('n_sibling'))
    ok = sibling.filter(pl.col('n_sibling') == 1).select('_rid')
    return placeholders.join(ok, on='_rid', how='inner').drop('_rid')


def test_detector_flags_synthetic_placeholder():
    frame = pl.DataFrame({
        'ts_code': ['000001.SZ', '000001.SZ', '000002.SZ'],
        'report_date': ['2026-09-30', '2026-09-30', '2026-09-30'],
        'cash_div': [0.5, 0.5, 0.1],
        'share_div': [0.0, 0.0, 0.0],
        'progress': ['董事会决议通过', '实施分配', '董事会决议通过'],
        'source': ['em_fhps_bulk', 'em_fhps_bulk', 'em_fhps_bulk'],
        'ex_date': [None, pl.date(2026, 11, 20), None],
    })
    hit = find_redundant_placeholders(frame)
    # 000001 占位行有唯一实施兄弟应被标记；000002 无实施行不应标记
    assert hit.height == 1
    assert hit['ts_code'].to_list() == ['000001.SZ']


def test_snapshot_has_no_redundant_placeholder():
    if not DIV_PATH.exists():
        pytest.skip('本地分红快照不存在')
    frame = pl.read_parquet(DIV_PATH)
    hit = find_redundant_placeholders(frame)
    assert hit.is_empty(), (
        f'存在 {hit.height} 行冗余空 ex_date 占位（实施行已存在）：'
        f'{hit.select(["ts_code", "report_date", "progress"]).head(10).to_dicts()}')
