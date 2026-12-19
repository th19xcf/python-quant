#!/usr/bin/env python3

"""IC 监控标签口径用例：``open[t+1+h]/open[t+1]-1`` 与口径版本字段。"""

from __future__ import annotations

import json
from datetime import date, timedelta

import numpy as np
import polars as pl
import pytest

from src.advice.ic_monitor import (
    LABEL_BASIS,
    LEGACY_LABEL_BASIS,
    _forward_label,
    read_history,
    rolling_ic_series,
    run_ic_monitor,
)


def _panel(days: int = 40, codes: int = 30) -> pl.DataFrame:
    """随机价格面板：open 与 close 同序列，score 与未来收益反向（负 IC）。"""
    rng = np.random.default_rng(11)
    steps = rng.normal(0.0, 0.02, size=(codes, days))
    prices = 10.0 * np.cumprod(1.0 + steps, axis=1)
    forward = np.full((codes, days), np.nan)
    forward[:, :days - 6] = prices[:, 6:] / prices[:, 1:days - 5] - 1.0
    base = date(2025, 1, 2)
    return pl.DataFrame({
        'date': [base + timedelta(days=day) for _code in range(codes)
                 for day in range(days)],
        'ts_code': [f'{code:06d}.SZ' for code in range(codes)
                    for _day in range(days)],
        'open': [float(prices[code, day])
                 for code in range(codes) for day in range(days)],
        'close': [float(prices[code, day])
                  for code in range(codes) for day in range(days)],
        'score': [-float(forward[code, day])
                  for code in range(codes) for day in range(days)],
    })


def test_label_aligns_open_t1_to_open_t1h() -> None:
    """t 日标签必须对齐 open[t+1] 买入、open[t+1+h] 卖出，尾部 h+1 天为 null。"""
    frame = pl.DataFrame({
        'date': [date(2025, 1, 2) + timedelta(days=index) for index in range(6)],
        'ts_code': ['000001.SZ'] * 6,
        'open': [10.0, 11.0, 12.0, 13.0, 14.0, 15.0],
    })
    values = frame.with_columns(_forward_label(2).alias('fwd'))['fwd'].to_list()
    assert values[0] == pytest.approx(13.0 / 11.0 - 1.0)
    assert values[1] == pytest.approx(14.0 / 12.0 - 1.0)
    assert values[2] == pytest.approx(15.0 / 13.0 - 1.0)
    assert values[3:] == [None, None, None]


def test_missing_open_column_raises_instead_of_close_fallback() -> None:
    """缺 open 列必须报错：close→close 与 open 口径的 IC 不可静默混用。"""
    frame = pl.DataFrame({
        'date': [date(2025, 1, 2)],
        'ts_code': ['000001.SZ'],
        'close': [10.0],
        'score': [1.0],
    })
    with pytest.raises(ValueError, match='open'):
        rolling_ic_series(frame, 5)


def test_snapshot_and_history_record_label_basis(tmp_path) -> None:
    """快照与历史行都要带口径版本，既有字段与顺序保持不变（只增不改）。"""
    snapshot = run_ic_monitor(_panel(), 'short', trade_date=date(2025, 5, 20),
                              horizon=5, out_dir=tmp_path)
    assert snapshot['label_basis'] == LABEL_BASIS == 'open_t1'
    legacy_keys = ['trade_date', 'tier', 'horizon_days', 'window_days',
                   'min_window_days', 'threshold', 'consecutive', 'n_windows',
                   'n_usable_windows', 'latest_window_ic', 'recent_ic',
                   'windows', 'status', 'generated_at']
    assert [key for key in snapshot if key != 'label_basis'] == [*legacy_keys, 'path']

    saved = json.loads((tmp_path / '20250520_short.json').read_text(encoding='utf-8'))
    assert saved['label_basis'] == 'open_t1'
    line = json.loads(
        (tmp_path / 'history.jsonl').read_text(encoding='utf-8').splitlines()[0])
    assert line['label_basis'] == 'open_t1'
    assert line['tier'] == 'short'


def test_read_history_annotates_legacy_records_without_rewriting(tmp_path) -> None:
    """旧记录（无 label_basis）读入按 close_t0 标注，文件原样不动、不重算覆盖。"""
    path = tmp_path / 'history.jsonl'
    legacy = {'trade_date': '2026-12-18', 'tier': 'short', 'horizon_days': 5,
              'n_windows': 3, 'n_usable_windows': 3, 'recent_ic': [-0.1],
              'failed': False, 'reason': '近窗IC正常',
              'generated_at': '2026-12-18T16:00:00'}
    current = dict(legacy, trade_date='2026-12-19', label_basis=LABEL_BASIS)
    path.write_text('\n'.join(json.dumps(record, ensure_ascii=False)
                              for record in (legacy, current)) + '\n',
                    encoding='utf-8')
    before = path.read_bytes()

    records = read_history(path)

    assert [record['label_basis'] for record in records] == [
        LEGACY_LABEL_BASIS, LABEL_BASIS]
    assert records[0]['label_basis_inferred'] is True
    assert 'label_basis_inferred' not in records[1]
    # 历史记录只读：读入不得回写、不得用新口径重算覆盖
    assert path.read_bytes() == before


def test_legacy_snapshot_is_not_overwritten_by_new_basis(tmp_path) -> None:
    """同日同档位的旧口径快照必须原样保留，新快照另存带口径后缀的文件。"""
    legacy_path = tmp_path / '20250520_short.json'
    legacy_path.write_text(json.dumps(
        {'trade_date': '2025-05-20', 'tier': 'short', 'horizon_days': 5,
         'n_windows': 1, 'n_usable_windows': 1, 'recent_ic': [-0.2],
         'windows': [], 'status': {'failed': False, 'reason': '近窗IC正常'}},
        ensure_ascii=False), encoding='utf-8')
    before = legacy_path.read_bytes()

    snapshot = run_ic_monitor(_panel(), 'short', trade_date=date(2025, 5, 20),
                              horizon=5, out_dir=tmp_path)

    assert legacy_path.read_bytes() == before
    new_path = tmp_path / f'20250520_short.{LABEL_BASIS}.json'
    assert snapshot['path'] == str(new_path)
    saved = json.loads(new_path.read_text(encoding='utf-8'))
    assert saved['label_basis'] == 'open_t1'
