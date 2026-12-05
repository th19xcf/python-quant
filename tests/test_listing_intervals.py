#!/usr/bin/env python3

"""按日在市股票池（PIT universe）的回归测试。"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import polars as pl

from src.data.quality import listing_intervals as li


def _fixture(root: Path) -> None:
    (root / 'meta' / 'universe').mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000005.SZ', '600519.SH'],
        'data_type': ['stock', 'stock', 'stock'],
        'market': ['sz', 'sz', 'sh'],
        'rows': [100, 50, 80],
        'start': [dt.date(1991, 4, 3), dt.date(1991, 1, 2), dt.date(2001, 8, 27)],
        'end': [dt.date(2026, 11, 5), dt.date(2024, 3, 5), dt.date(2026, 11, 5)],
    }).write_parquet(root / 'meta' / 'daily_index.parquet')
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000005.SZ', '600519.SH'],
        'is_stale': [False, True, False],
        'action': ['keep', 'exclude', 'keep'],
        'last_trade_date': [dt.date(2026, 11, 5), dt.date(2024, 3, 5), dt.date(2026, 11, 5)],
    }).write_parquet(root / 'meta' / 'universe' / 'stale_status.parquet')


def test_build_joins_stale_status(tmp_path: Path) -> None:
    _fixture(tmp_path)
    frame = li.build_listing_intervals(tmp_path)
    assert frame.height == 3
    row = frame.filter(pl.col('ts_code') == '000005.SZ').row(0, named=True)
    assert row['listing_status'] == 'delisted_or_stale'
    assert row['last_quote_date'] == dt.date(2024, 3, 5)


def test_listed_codes_is_point_in_time(tmp_path: Path) -> None:
    _fixture(tmp_path)
    assert li.listed_codes('2020-01-02', tmp_path) == {'000001.SZ', '000005.SZ', '600519.SH'}
    assert li.listed_codes('2025-01-02', tmp_path) == {'000001.SZ', '600519.SH'}
    assert li.listed_codes('1995-01-02', tmp_path) == {'000001.SZ', '000005.SZ'}


def test_asset_write_then_read(tmp_path: Path) -> None:
    _fixture(tmp_path)
    path = li.write_listing_intervals(tmp_path)
    assert path.is_file()
    assert pl.read_parquet(path).height == 3
    assert li.listed_codes('2025-01-02', tmp_path) == {'000001.SZ', '600519.SH'}


def test_query_works_without_generated_asset(tmp_path: Path) -> None:
    _fixture(tmp_path)
    assert not (tmp_path / li.OUTPUT_RELATIVE).exists()
    assert li.listed_codes('2020-01-02', tmp_path) == {
        '000001.SZ', '000005.SZ', '600519.SH'}


def test_build_without_stale_status_marks_all_active(tmp_path: Path) -> None:
    """stale_status 缺失时不得把整表标成退市：按 keep/active 兜底。"""
    (tmp_path / 'meta').mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ'],
        'data_type': ['stock'],
        'market': ['sz'],
        'rows': [10],
        'start': [dt.date(1991, 4, 3)],
        'end': [dt.date(2026, 11, 5)],
    }).write_parquet(tmp_path / 'meta' / 'daily_index.parquet')

    frame = li.build_listing_intervals(tmp_path)
    row = frame.row(0, named=True)
    assert row['is_stale'] is False
    assert row['action'] == 'keep'
    assert row['last_trade_date'] == dt.date(2026, 11, 5)
    assert row['listing_status'] == 'active'


def test_coverage_summary_reports_probes_and_status(tmp_path: Path) -> None:
    _fixture(tmp_path)
    summary = li.coverage_summary(tmp_path)
    assert summary['rows'] == 3
    assert summary['by_type'][0]['codes'] == 3
    assert {item['listing_status'] for item in summary['status']} == {
        'active', 'delisted_or_stale'}
    probes = summary['listed_probe']
    assert set(probes) == {'2010-01-04', '2016-01-04', '2020-01-02', '2024-01-02'}
    assert all(isinstance(value, int) for value in probes.values())
    assert probes['2010-01-04'] == 3


def test_main_json_and_commit_outputs(tmp_path: Path, capsys) -> None:
    _fixture(tmp_path)
    assert li.main(['--store-root', str(tmp_path), '--json']) == 0
    assert json.loads(capsys.readouterr().out)['rows'] == 3

    # 只 --commit 时不打印 JSON，但必须真的写出资产
    assert li.main(['--store-root', str(tmp_path), '--commit']) == 0
    assert capsys.readouterr().out == ''
    assert (tmp_path / li.OUTPUT_RELATIVE).is_file()

    # 缺省（既非 --json 也非 --commit）按只读统计输出
    assert li.main(['--store-root', str(tmp_path)]) == 0
    assert json.loads(capsys.readouterr().out)['rows'] == 3

