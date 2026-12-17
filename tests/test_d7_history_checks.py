"""D7 历史一致性判据的可执行测试。

合成小样本锁定判据逻辑；有本地正式数据时再做一次只读冒烟。
"""

from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path

import polars as pl
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools.d7_history_check import (  # noqa: E402
    check_financials_pit,
    check_fund_events,
    check_interval_history,
    check_limit_segments,
    check_name_history,
    check_share_history,
)

DATA_ROOT = ROOT / 'data' / 'local_store'


def _financials(root: Path, income_bad: bool = False) -> None:
    fin = root / 'meta' / 'financials'
    fin.mkdir(parents=True, exist_ok=True)
    for table in ('income', 'balance', 'cashflow'):
        end = [dt.date(2024, 12, 31)]
        ann = [dt.date(2024, 12, 30) if (income_bad and table == 'income')
               else dt.date(2025, 3, 20)]
        fetched = [dt.datetime(2026, 11, 30)]
        pl.DataFrame({
            'ts_code': ['000001.SZ'], 'end_date': end, 'ann_date': ann,
            'fetched_at': fetched,
        }, schema_overrides={'end_date': pl.Date, 'ann_date': pl.Date,
                             'fetched_at': pl.Datetime}).write_parquet(
            fin / f'{table}.parquet')


def test_financials_pit_synthetic(tmp_path: Path):
    _financials(tmp_path)
    result = check_financials_pit(tmp_path)
    assert all(item['status'] == 'pass' for item in result.values()), result

    _financials(tmp_path, income_bad=True)
    result = check_financials_pit(tmp_path)
    assert result['financials_income']['violations'] == 1
    assert result['financials_income']['status'] == 'violations'


def test_limit_segments_synthetic(tmp_path: Path):
    daily = tmp_path / 'meta' / 'limit' / 'daily'
    daily.mkdir(parents=True)

    def write(before_pct: float, after_pct: float) -> None:
        pl.DataFrame({
            'trade_date': [dt.date(2026, 7, 3), dt.date(2026, 7, 6)],
            'board': ['沪市主板', '沪市主板'],
            'st_status': ['st', 'st'],
            'limit_pct': [before_pct, after_pct],
        }).write_parquet(daily / 'limit_daily_202607.parquet')

    write(0.05, 0.10)
    assert check_limit_segments(tmp_path)['limit_daily']['status'] == 'pass'
    write(0.10, 0.05)
    assert check_limit_segments(tmp_path)['limit_daily']['violations'] == 2


def test_name_history_synthetic(tmp_path: Path):
    path = tmp_path / 'meta' / 'name_history.parquet'
    path.parent.mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000001.SZ'],
        'start_date': [dt.date(2020, 1, 1), dt.date(2021, 1, 1)],
        'end_date': [dt.date(2020, 12, 31), dt.date(2022, 1, 1)],
        'ann_date': [dt.date(2019, 12, 20), dt.date(2020, 12, 20)],
    }).write_parquet(path)
    assert check_name_history(tmp_path)['name_history']['status'] == 'pass'

    pl.DataFrame({
        'ts_code': ['000001.SZ', '000001.SZ'],
        'start_date': [dt.date(2020, 1, 1), dt.date(2020, 6, 1)],
        'end_date': [dt.date(2020, 12, 31), dt.date(2021, 1, 1)],
        'ann_date': [dt.date(2019, 12, 20), dt.date(2020, 5, 20)],
    }).write_parquet(path)
    assert check_name_history(tmp_path)['name_history']['violations'] == 1


def test_interval_sentinel_not_overlap(tmp_path: Path):
    path = tmp_path / 'meta' / 'st' / 'st_intervals.parquet'
    path.parent.mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000001.SZ'],
        'start_date': [dt.date(2020, 1, 1), dt.date(2021, 1, 1)],
        'end_date': [dt.date(9999, 12, 31), dt.date(2021, 12, 31)],
        'flag': ['st', 'st'],
        'is_open_ended': [True, False],
    }).write_parquet(path)
    assert check_interval_history(tmp_path)['st_intervals']['status'] == 'pass'


def test_zero_row_file_degraded_not_pass(tmp_path: Path):
    """假绿 H4 回归：文件存在但 0 行不得判 pass（压测用例为改前 pass、改后 degraded）。"""
    fin = tmp_path / 'meta' / 'financials'
    fin.mkdir(parents=True)
    for table in ('income', 'balance', 'cashflow'):
        pl.DataFrame(schema={'ts_code': pl.Utf8, 'end_date': pl.Date,
                             'ann_date': pl.Date,
                             'fetched_at': pl.Datetime}
                     ).write_parquet(fin / f'{table}.parquet')
    result = check_financials_pit(tmp_path)
    assert all(item['status'] == 'degraded' for item in result.values()), result
    assert all(item['rows'] == 0 for item in result.values())


@pytest.mark.skipif(not DATA_ROOT.is_dir(), reason='本地正式数据不存在')
def test_real_data_smoke():
    assert all(i['status'] == 'pass' for i in check_financials_pit(DATA_ROOT).values())
    assert all(i['status'] == 'pass' for i in check_fund_events(DATA_ROOT).values())
    assert all(i['status'] == 'pass' for i in check_share_history(DATA_ROOT).values())
    assert check_limit_segments(DATA_ROOT)['limit_daily']['status'] == 'pass'
