"""涨跌停表回退量体检（``src.data.quality.limit_table_fallback``）用例。

覆盖两种判定结果：未超阈值（不告警）与超阈值（告警文案含日期 / 笔数 / 占比）。
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import polars as pl

from src.data.quality.limit_table_fallback import audit_limit_table_fallback


def _build_store(tmp_path: Path, n_codes: int, rows_per_day: dict[str, int]) -> Path:
    """造最小库：``meta/stock_basic.parquet`` + 一个月度涨跌停表。"""
    root = tmp_path / 'store'
    (root / 'meta' / 'limit' / 'daily').mkdir(parents=True)
    codes = [f'{i:06d}.SZ' for i in range(n_codes)]
    pl.DataFrame({
        'ts_code': codes,
        'list_date': [dt.date(2020, 1, 1)] * n_codes,
        'delist_date': [None] * n_codes,
    }).write_parquet(root / 'meta' / 'stock_basic.parquet')
    rows = []
    for day, keep in rows_per_day.items():
        rows.extend({'trade_date': dt.date.fromisoformat(day), 'ts_code': code,
                     'can_buy': True, 'can_sell': True, 'suspended': False}
                    for code in codes[:keep])
    month = sorted(rows_per_day)[-1][:7].replace('-', '')
    pl.DataFrame(rows).write_parquet(
        root / 'meta' / 'limit' / 'daily' / f'limit_daily_{month}.parquet')
    return root


def test_no_warning_when_table_covers_universe(tmp_path: Path) -> None:
    root = _build_store(tmp_path, 100, {'2026-12-24': 100, '2026-12-25': 100})
    result = audit_limit_table_fallback(root)
    assert result['lookback'] == 2
    assert result['violations'] == []
    assert result['message'] is None


def test_warning_when_fallback_ratio_exceeds_threshold(tmp_path: Path) -> None:
    root = _build_store(tmp_path, 100, {'2026-12-24': 90, '2026-12-25': 90})
    result = audit_limit_table_fallback(root)
    assert [row['missing'] for row in result['violations']] == [10, 10]
    message = result['message']
    assert message is not None
    assert '2026-12-25' in message
    assert '缺 10 笔' in message and '10.0%' in message
    assert '复跑 limit_daily' in message


def test_warning_when_fallback_count_exceeds_threshold(tmp_path: Path) -> None:
    # 缺 250 笔：占比恰为 5%（不触发占比线），只触发绝对笔数线 >200。
    root = _build_store(tmp_path, 5000, {'2026-12-25': 4750})
    result = audit_limit_table_fallback(root)
    assert result['violations'][0]['ratio'] == 0.05
    assert result['violations'][0]['missing'] == 250
    assert result['message'] is not None
