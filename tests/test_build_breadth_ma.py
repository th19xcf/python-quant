"""build_breadth_ma：不在 stock_basic 的单只标的跳过并告警，基础表整体异常仍失败。"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pytest
from loguru import logger

from tools import build_breadth_ma as mod


def _dates(n: int) -> list[date]:
    return [date(2020, 1, 1) + timedelta(days=i) for i in range(n)]


def _write_quote(path: Path, days: list[date]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'date': days,
        'ts_code': [path.stem] * len(days),
        'close': [10.0] * len(days),
        'volume': [1000] * len(days),
        'hfq_factor': [1.0] * len(days),
    }).write_parquet(path)


def _write_intervals(store: Path) -> None:
    path = store / 'meta' / 'universe' / 'listing_intervals.parquet'
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {'ts_code': [], 'data_type': [], 'first_trade_date': []},
        schema={'ts_code': pl.Utf8, 'data_type': pl.Utf8, 'first_trade_date': pl.Date},
    ).write_parquet(path)


def _write_basic(store: Path, codes: list[str], list_date: date = date(2020, 1, 1)) -> None:
    path = store / 'meta' / 'stock_basic.parquet'
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {'ts_code': codes, 'list_date': [list_date] * len(codes),
         'delist_date': [None] * len(codes)},
        schema={'ts_code': pl.Utf8, 'list_date': pl.Date, 'delist_date': pl.Date},
    ).write_parquet(path)


@pytest.fixture()
def log_records():
    rows: list[str] = []
    handler_id = logger.add(lambda msg: rows.append(str(msg)), level='WARNING')
    yield rows
    logger.remove(handler_id)


def test_single_code_missing_from_basic_is_skipped_with_warning(tmp_path: Path, log_records):
    store = tmp_path
    days = _dates(10)
    for code in ('000001.SZ', '000002.SZ', '301661.SZ'):
        _write_quote(store / 'quotes' / 'stock' / 'sz' / f'{code}.parquet', days)
    _write_intervals(store)
    _write_basic(store, ['000001.SZ', '000002.SZ'])

    meta, skipped = mod.build_code_meta(store, days, ['000001.SZ', '000002.SZ', '301661.SZ'])

    assert skipped == ['301661.SZ']
    assert set(meta['ts_code'].to_list()) == {'000001.SZ', '000002.SZ'}
    warning = '\n'.join(log_records)
    assert '跳过不在 stock_basic 的标的 1 只' in warning
    assert '301661.SZ' in warning


def test_empty_stock_basic_still_fails(tmp_path: Path):
    store = tmp_path
    days = _dates(10)
    _write_quote(store / 'quotes' / 'stock' / 'sz' / '000001.SZ.parquet', days)
    _write_intervals(store)
    _write_basic(store, [])

    with pytest.raises(SystemExit, match='基础表为空'):
        mod.build_code_meta(store, days, ['000001.SZ'])


def test_missing_stock_basic_file_still_fails(tmp_path: Path):
    store = tmp_path
    days = _dates(10)
    _write_quote(store / 'quotes' / 'stock' / 'sz' / '000001.SZ.parquet', days)
    _write_intervals(store)

    with pytest.raises(SystemExit, match='基础表缺失'):
        mod.build_code_meta(store, days, ['000001.SZ'])


def test_main_returns_zero_when_one_code_missing(
    tmp_path: Path, monkeypatch, log_records,
):
    store = tmp_path
    days = _dates(130)
    for code in ('000001.SZ', '000002.SZ', '301661.SZ'):
        _write_quote(store / 'quotes' / 'stock' / 'sz' / f'{code}.parquet', days)
    _write_intervals(store)
    _write_basic(store, ['000001.SZ', '000002.SZ'])
    monkeypatch.setattr(mod, 'staging_dir', lambda day=None: tmp_path / 'stage')

    assert mod.main(['--store-root', str(store)]) == 0
    warning = '\n'.join(log_records)
    assert '301661.SZ' in warning


def test_main_fails_when_stock_basic_empty(tmp_path: Path, monkeypatch):
    store = tmp_path
    _write_quote(store / 'quotes' / 'stock' / 'sz' / '000001.SZ.parquet', _dates(130))
    _write_intervals(store)
    _write_basic(store, [])
    monkeypatch.setattr(mod, 'staging_dir', lambda day=None: tmp_path / 'stage')

    with pytest.raises(SystemExit, match='基础表为空'):
        mod.main(['--store-root', str(store)])
