"""fetch_raw 缓存短页必须向源端确认一次（2026-12-18 修复 `name_history` 漏采）。

背景：``part-0010000.parquet`` 上次抓到 4,280 行（短页）后，缓存命中即 ``break``，
永不再问源端，``name_history`` 因此停在 2026-11-30，而源端当日已有 16 条新记录。
"""
from __future__ import annotations

import sys
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools import build_st_history_from_tushare as mod  # noqa: E402


def _write_part(path: Path, rows: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ'] * rows,
        'name': ['X'] * rows,
        'start_date': ['20260101'] * rows,
        'end_date': [None] * rows,
        'change_reason': ['ST'] * rows,
    }).write_parquet(path)


def test_cached_short_page_queries_source(tmp_path, monkeypatch):
    _write_part(tmp_path / 'part-0000000.parquet', 3)
    calls: list[int] = []

    def fake_fetch(pro, offset, fields):
        calls.append(offset)
        return [{'ts_code': '000002.SZ', 'name': 'Y', 'start_date': '20261218',
                 'end_date': None, 'change_reason': 'ST'}]

    monkeypatch.setattr(mod, '_fetch_page', fake_fetch)
    monkeypatch.setattr(mod, '_pro_api', lambda: object())
    raw = mod.fetch_raw(tmp_path)
    assert calls == [0], '短页缓存必须向源端确认一次'
    assert raw.height == 1, '应以源端最新返回为准'


def test_cached_short_page_offline_uses_cache(tmp_path):
    _write_part(tmp_path / 'part-0000000.parquet', 3)
    raw = mod.fetch_raw(tmp_path, offline=True)
    assert raw.height == 3, '离线模式不得联网，直接用缓存'


def test_cached_full_page_advances_to_next_offset(tmp_path, monkeypatch):
    _write_part(tmp_path / 'part-0000000.parquet', mod.PAGE_LIMIT)
    calls: list[int] = []

    def fake_fetch(pro, offset, fields):
        calls.append(offset)
        return []

    monkeypatch.setattr(mod, '_fetch_page', fake_fetch)
    monkeypatch.setattr(mod, '_pro_api', lambda: object())
    raw = mod.fetch_raw(tmp_path)
    assert calls == [mod.PAGE_LIMIT], '满页缓存应续下一页，而不是停在当前页'
    assert raw.height == mod.PAGE_LIMIT
