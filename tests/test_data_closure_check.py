"""数据收口核查（tools/data_closure_check.py）测试：正常 / 待补 / requires_data。

全部用 tmp 假表构造，不读真实 ``data/``；断言只依赖核查口径本身。
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from tools.data_closure_check import (
    EXIT_OK,
    EXIT_PENDING,
    EXIT_REQUIRES_DATA,
    FOUR_GROUPS,
    IPO_POSTPONED,
    STATUS_MISSING,
    STATUS_OK,
    STATUS_PENDING,
    SUPERSEDED,
    SUPERSEDED_ROWS,
    industry_coverage,
    main,
    render_report,
    run_check,
)

_ASOF = date(2026, 12, 19)
_DAYS = [date(2020, 1, d) for d in (2, 3, 6, 7, 8, 9, 10)]
_BASIC = (
    ('000738.SZ', date(2000, 1, 4)),
    ('300760.SZ', date(2018, 10, 16)),
    ('600015.SH', date(2003, 9, 1)),
    ('600317.SH', date(2000, 1, 4)),
    ('000809.SZ', date(1998, 1, 4)),
    ('600316.SH', date(2000, 1, 4)),
    ('603050.SH', date(2017, 1, 4)),
    ('300664.SZ', date(2017, 1, 4)),
    ('920433.BJ', date(2021, 1, 4)),
    ('603435.SH', date(2026, 1, 5)),
    ('688835.SH', date(2026, 1, 5)),
)


def _basic_frame(*, uncovered: tuple[str, ...] = ()) -> pl.DataFrame:
    return pl.DataFrame({
        'ts_code': [code for code, _ in _BASIC],
        'list_date': [listed for _, listed in _BASIC],
        'delist_date': [None] * len(_BASIC),
        'status': ['L'] * len(_BASIC),
    }).with_columns(pl.col('list_date').cast(pl.Date),
                    pl.col('delist_date').cast(pl.Date))


def _pit_frame(uncovered: tuple[str, ...] = ()) -> pl.DataFrame:
    return pl.DataFrame({
        'ts_code': [code for code, _ in _BASIC],
        'industry_l1': [None if code in uncovered else '银行'
                        for code, _ in _BASIC],
        'in_date': [date(2019, 1, 1)] * len(_BASIC),
        'out_date': [date(9999, 12, 31)] * len(_BASIC),
        'is_open_ended': [True] * len(_BASIC),
    })


def _dividend_frame(*, merged: bool, marked: bool, extra_missing: int,
                    ex_filled: bool) -> pl.DataFrame:
    rows: list[dict[str, object]] = []
    for code, ex_date, expected in FOUR_GROUPS:
        if merged:
            rows.append({'ts_code': code, 'report_date': date(2020, 1, 2),
                         'ex_date': ex_date, 'cash_div': expected,
                         'share_div': 0.0, 'progress': '实施分配',
                         'source': 'test'})
        else:
            rows.append({'ts_code': code, 'report_date': date(2020, 1, 2),
                         'ex_date': ex_date, 'cash_div': expected - 0.01,
                         'share_div': 0.0, 'progress': '实施分配',
                         'source': 'test'})
            rows.append({'ts_code': code, 'report_date': date(2020, 1, 3),
                         'ex_date': ex_date, 'cash_div': 0.01,
                         'share_div': 0.0, 'progress': '实施分配',
                         'source': 'test'})
    for code, report_date in SUPERSEDED_ROWS:
        rows.append({'ts_code': code, 'report_date': report_date,
                     'ex_date': None, 'cash_div': 0.5,
                     'share_div': 0.0,
                     'progress': SUPERSEDED if marked else '董事会决议通过',
                     'source': 'test'})
    for idx in range(extra_missing):
        rows.append({'ts_code': f'{900000 + idx}.SZ',
                     'report_date': date(2020, 6, 30), 'ex_date': None,
                     'cash_div': 0.1, 'share_div': 0.0,
                     'progress': '董事会决议通过', 'source': 'test'})
    for code, _ in (('603435.SH', None), ('688835.SH', None)):
        rows.append({'ts_code': code, 'report_date': date(2026, 6, 30),
                     'ex_date': date(2026, 8, 3) if ex_filled else None,
                     'cash_div': 0.13, 'share_div': 0.0,
                     'progress': '实施分配' if ex_filled else '董事会决议通过',
                     'source': 'test'})
    return pl.DataFrame(rows).with_columns(
        pl.col('report_date').cast(pl.Date),
        pl.col('ex_date').cast(pl.Date),
        pl.col('cash_div').cast(pl.Float64),
        pl.col('share_div').cast(pl.Float64),
    )


def _write_store(root: Path, *, merged: bool = True, marked: bool = True,
                 extra_missing: int = 0, ex_filled: bool = False,
                 ipo_status: str = IPO_POSTPONED,
                 uncovered: tuple[str, ...] = ()) -> Path:
    (root / 'factors').mkdir(parents=True, exist_ok=True)
    (root / 'meta' / 'industry_pit').mkdir(parents=True, exist_ok=True)
    (root / 'meta' / 'events').mkdir(parents=True, exist_ok=True)
    (root / 'quotes' / 'day' / 'shard').mkdir(parents=True, exist_ok=True)
    _dividend_frame(merged=merged, marked=marked, extra_missing=extra_missing,
                    ex_filled=ex_filled).write_parquet(
        root / 'factors' / 'stock_dividend.parquet')
    _pit_frame(uncovered).write_parquet(
        root / 'meta' / 'industry_pit' / 'industry_pit_sw.parquet')
    _basic_frame().write_parquet(root / 'meta' / 'stock_basic.parquet')
    pl.DataFrame({'date': _DAYS, 'ts_code': '000738.SZ'}).with_columns(
        pl.col('date').cast(pl.Date)).write_parquet(
        root / 'quotes' / 'day' / 'shard' / '000738.parquet')
    (root / 'meta' / 'events' / 'name_list_gap_8.csv').write_text(
        'code,cninfo_name_list,tushare_cache,stock_basic,status,evidence\n'
        f'000022,yes,none,no,caliber_excluded_delisted_old_code,x\n'
        f'001235,yes,none,no,{ipo_status},x\n', encoding='utf-8')
    payload = {'items': {'events_name_list_8': {'code_001235': {
        'status': ipo_status, 'note': 'test'}}}}
    (root / 'meta' / 'unavailable_sources.json').write_text(
        json.dumps(payload, ensure_ascii=False), encoding='utf-8')
    return root


def test_all_normal(tmp_path: Path) -> None:
    """五项规定全部落地时全判「正常」，退出码 0。"""
    store = _write_store(tmp_path / 'store', ex_filled=True)
    report = run_check(store, _ASOF)
    assert not report.requires_data
    assert report.exit_code == EXIT_OK
    assert [item.status for item in report.items] == [STATUS_OK] * 5
    text = render_report(report)
    assert '待补 0 项' in text and '缺件 0 项' in text
    assert 'factors/stock_dividend.parquet' in text


def test_pending_items(tmp_path: Path) -> None:
    """未合并 / 未补标 / 001235 未改判 / 除权日未落地时逐项判「待补」。"""
    store = _write_store(tmp_path / 'store', merged=False, marked=False,
                         extra_missing=140, ex_filled=False,
                         ipo_status='name_list_missed_available_to_fix',
                         uncovered=('300760.SZ',))
    report = run_check(store, _ASOF)
    assert report.exit_code == EXIT_PENDING
    by_key = {item.key: item for item in report.items}
    assert by_key['industry_pit'].status == STATUS_PENDING
    assert by_key['four_groups'].status == STATUS_PENDING
    assert by_key['code_001235'].status == STATUS_PENDING
    assert by_key['dividend_superseded'].status == STATUS_PENDING
    assert by_key['ex_date_watch'].status == STATUS_PENDING
    assert '残留 149 行' in by_key['dividend_superseded'].detail
    assert '7 行点名未标 7 行' in by_key['dividend_superseded'].detail
    assert STATUS_MISSING not in {item.status for item in report.items}


def test_requires_data_when_store_absent(tmp_path: Path) -> None:
    """无 data/local_store 时不产出任何数字，退出码 3。"""
    report = run_check(tmp_path / 'absent', _ASOF)
    assert report.requires_data
    assert report.exit_code == EXIT_REQUIRES_DATA
    assert report.items == []
    text = render_report(report)
    assert 'requires_data' in text
    assert '| # |' not in text


def test_requires_data_when_table_missing(tmp_path: Path) -> None:
    """核心表缺失同样判 requires_data，不把缺表当 0。"""
    store = _write_store(tmp_path / 'store')
    (store / 'meta' / 'industry_pit' / 'industry_pit_sw.parquet').unlink()
    report = run_check(store, _ASOF)
    assert report.requires_data
    assert report.exit_code == EXIT_REQUIRES_DATA
    assert 'meta/industry_pit/industry_pit_sw.parquet' in report.missing_tables


def test_industry_coverage_dimensions(tmp_path: Path) -> None:
    """覆盖率按交易日与标的两个维度算：全覆盖 100%，缺一只即 <100%。"""
    full = industry_coverage(_pit_frame(), _basic_frame(), _DAYS)
    listed_in_window = [code for code, listed in _BASIC if listed <= _DAYS[0]]
    assert full is not None
    assert full.day_weighted == pytest.approx(1.0)
    assert full.worst_day == pytest.approx(1.0)
    assert full.full_share == pytest.approx(1.0)
    assert full.symbols == len(listed_in_window)

    partial = industry_coverage(_pit_frame(('300760.SZ',)), _basic_frame(), _DAYS)
    assert partial is not None
    assert partial.day_weighted < 1.0
    assert partial.below_half == 1
    assert partial.symbol_median == pytest.approx(1.0)


def test_cli_single_line_summary(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """控制台只打一行摘要，报告落盘到 --out。"""
    store = _write_store(tmp_path / 'store', ex_filled=True)
    out = tmp_path / 'reports' / '数据收口核查_2026-12-19.md'
    code = main(['--store', str(store), '--out', str(out),
                 '--asof', '2026-12-19'])
    captured = capsys.readouterr()
    assert code == EXIT_OK
    assert len(captured.out.strip().splitlines()) == 1
    assert captured.out.startswith('数据收口核查：正常 5')
    assert out.is_file() and '数据收口核查' in out.read_text(encoding='utf-8')
