"""号段自动补充 / unknown_board / l0-health 号段不变量。

覆盖：
* 新号段命中号段家族时自动补入；
* 两张表都推不出板块时不静默按 10%，标 unknown_board 并按最保守 5% 计算；
* 既有历史号段（302 等）结果不变；
* l0-health A10 能报出未登记前缀。
"""
from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from src.core.market_rules import ExecutionRules
from src.data.limit_board import _apply_marks, _limit_pct_map, scan_prefixes
from src.data.quality.l0_health import _check_a10

_SCHEMA = {
    'date': pl.Date, 'ts_code': pl.Utf8,
    'open': pl.Float64, 'high': pl.Float64, 'low': pl.Float64,
    'close': pl.Float64, 'pre_close': pl.Float64, 'volume': pl.Float64,
    'board': pl.Utf8, 'list_date': pl.Date, 'listing_days': pl.Int32,
    'issue_price': pl.Float64, 'issue_price_is_zero': pl.Boolean,
    'st_status': pl.Utf8, 'st_rank': pl.Int8, 'era': pl.Int8,
}
_BASE = {
    'date': date(2024, 6, 3), 'ts_code': '600000.SH',
    'open': 10.0, 'high': 10.5, 'low': 9.8, 'close': 10.2,
    'pre_close': 10.0, 'volume': 1_000_000.0,
    'board': '沪市主板', 'list_date': date(2000, 1, 4), 'listing_days': 5000,
    'issue_price': None, 'issue_price_is_zero': None,
    'st_status': 'non_st', 'st_rank': 0, 'era': 1,
}


def _mark(row: dict) -> dict:
    frame = pl.DataFrame([{**_BASE, **row}], schema=_SCHEMA)
    return _apply_marks(frame, {}).row(0, named=True)


def test_new_prefix_auto_registered_by_family():
    # 303 未显式登记，但命中 '30' 家族 → 自动补为创业板
    assert ExecutionRules.resolve_prefix_board('303') == ('创业板', 'family')
    assert ExecutionRules.resolve_board_label('303001.SZ') == '创业板'
    assert ExecutionRules.resolve_limit_pct(
        '303001.SZ', trade_date=date(2021, 1, 4)) == 0.20
    assert ExecutionRules.resolve_limit_pct(
        '303001.SZ', trade_date=date(2019, 1, 4)) == 0.10
    # 已登记号段标记来源为 registry
    assert ExecutionRules.resolve_prefix_board('302') == ('创业板', 'registry')
    assert ExecutionRules.resolve_prefix_board('688') == ('科创板', 'registry')
    # 680 不是科创板（回归用例），也不在家族里 → 推不出板块
    assert ExecutionRules.resolve_prefix_board('680') is None


def test_unmapped_prefix_is_not_silently_ten_percent():
    row = _mark({'ts_code': '777001.SZ', 'board': None})
    assert row['board'] == 'unknown_board'
    assert row['limit_basis'] == 'unknown_board'
    # 最保守 5%：前收 10 → 涨停 10.50 / 跌停 9.50
    assert row['limit_pct'] == pytest.approx(0.05)
    assert row['limit_up_price'] == pytest.approx(10.50)
    assert row['limit_down_price'] == pytest.approx(9.50)


def test_existing_segments_unchanged():
    mapped = _limit_pct_map(['302132.SZ', '300750.SZ', '688981.SH',
                             '920001.BJ', '600000.SH'])
    by_key = {(r['ts_code'], r['era'], r['st_rank']): r['pct']
              for r in mapped.iter_rows(named=True)}
    assert by_key[('302132.SZ', 0, 0)] == 10
    assert by_key[('302132.SZ', 1, 0)] == 20
    assert by_key[('302132.SZ', 1, 1)] == 20
    assert by_key[('300750.SZ', 1, 0)] == 20
    assert by_key[('688981.SH', 0, 0)] == 20
    assert by_key[('920001.BJ', 0, 0)] == 30
    assert by_key[('600000.SH', 0, 0)] == 10


def _write_basic(root: Path, rows: list[tuple[str, str | None]]) -> None:
    (root / 'meta').mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': [code for code, _ in rows],
        'board': [board for _, board in rows],
    }).write_parquet(root / 'meta' / 'stock_basic.parquet')


def test_scan_prefixes_reports_auto_and_unregistered(tmp_path):
    _write_basic(tmp_path, [('303001.SZ', None), ('777001.SZ', None),
                            ('600000.SH', '沪市主板')])
    scan = scan_prefixes(tmp_path)
    assert scan['scanned_prefixes'] == ['303', '600', '777']
    assert scan['registered_prefixes'] == ['600']
    assert [item['prefix'] for item in scan['auto_registered']] == ['303']
    assert scan['auto_registered'][0]['board'] == '创业板'
    assert scan['unregistered_prefixes'] == ['777']
    assert scan['unknown_board_codes'] == ['777001.SZ']


def test_l0_health_reports_unregistered_prefix(tmp_path):
    _write_basic(tmp_path, [('600000.SH', '沪市主板'), ('777001.SZ', '主板')])
    (tmp_path / 'meta' / 'limit').mkdir(parents=True)
    (tmp_path / 'meta' / 'limit' / 'manifest.json').write_text(json.dumps({
        'prefix_scan': {'registered_prefixes': ['600'], 'auto_registered': [],
                        'unknown_board_codes': ['777001.SZ']},
        'counters': {'unknown_board_rows': 10},
    }), encoding='utf-8')
    item = _check_a10(tmp_path, tmp_path / 'work')
    assert item.key == 'A10' and item.status == 'violations'
    assert item.violations == 2  # 1 个未登记前缀 + 1 只 unknown_board 代码
    assert '777' in item.detail and '777001.SZ' in item.detail


def test_l0_health_passes_when_all_prefixes_registered(tmp_path):
    _write_basic(tmp_path, [('600000.SH', '沪市主板'),
                            ('302132.SZ', '创业板')])
    (tmp_path / 'meta' / 'limit').mkdir(parents=True)
    (tmp_path / 'meta' / 'limit' / 'manifest.json').write_text(json.dumps({
        'prefix_scan': {'registered_prefixes': ['600', '302'],
                        'auto_registered': [], 'unknown_board_codes': []},
        'counters': {'unknown_board_rows': 0},
    }), encoding='utf-8')
    item = _check_a10(tmp_path, tmp_path / 'work')
    assert item.status == 'pass'
    assert item.violations == 0
