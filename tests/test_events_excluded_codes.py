"""非正股代码（IPO 申报稿 / 申购幽灵码）默认不进入事件读取。"""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import polars as pl

from src.data.events import events_path, excluded_codes_path, load_events


def _write_events(store: Path) -> None:
    path = events_path(store)
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = pl.DataFrame({
        'event_id': ['e1', 'e2'],
        'ts_code': ['600000.SH', 'A14326.SH'],
        'event_type': ['减持', '减持'],
        'publish_time': [dt.datetime(2020, 1, 2), dt.datetime(2020, 1, 3)],
        'ann_date': [dt.date(2020, 1, 2), dt.date(2020, 1, 3)],
        'report_period': [dt.date(2019, 12, 31), dt.date(2019, 12, 31)],
        'title': ['t1', 't2'],
        'source': ['cninfo', 'cninfo'],
    })
    frame.write_parquet(path)


def test_excluded_codes_filtered_by_default(tmp_path: Path) -> None:
    store = tmp_path / 'store'
    _write_events(store)
    side = excluded_codes_path(store)
    side.parent.mkdir(parents=True, exist_ok=True)
    side.write_text('ts_code,kind\nA14326.SH,申购/配售代码(幽灵码)\n', encoding='utf-8')

    default = load_events(store)
    assert default.height == 1
    assert default['ts_code'].to_list() == ['600000.SH']

    full = load_events(store, include_excluded=True)
    assert sorted(full['ts_code'].to_list()) == ['600000.SH', 'A14326.SH']


def test_missing_exclusion_table_keeps_all(tmp_path: Path) -> None:
    store = tmp_path / 'store'
    _write_events(store)
    assert load_events(store).height == 2
