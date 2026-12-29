#!/usr/bin/env python3
"""行情扫描面（P5 glob 收口）用例：布局感知路径、下限断言、两段重复计数。

只碰临时目录，不读真实 ``data/``。
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from src.data.local_store.paths import (
    QUOTES_LAYOUT_SHARDED,
    QuoteGlobError,
    quote_kind_files,
    quote_symbol_paths,
    quote_symbols,
    quotes_glob,
    require_quote_rows,
    scan_quotes,
)


def _write_flat(root: Path, kind: str, market: str, code: str,
                rows: list[tuple[str, date, float]]) -> Path:
    path = root / 'quotes' / kind / market / f'{code}.parquet'
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {'ts_code': [r[0] for r in rows],
         'date': [r[1] for r in rows],
         'close': [r[2] for r in rows]}).write_parquet(path)
    return path


def _write_shard(path: Path, rows: list[tuple[str, date, float]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {'ts_code': [r[0] for r in rows],
         'date': [r[1] for r in rows],
         'close': [r[2] for r in rows]}).write_parquet(path)
    return path


def _set_layout(root: Path, value: str) -> None:
    path = root / 'meta' / 'layout.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({'quotes_layout': value}), encoding='utf-8')


def test_glob_depth_follows_layout(tmp_path: Path) -> None:
    """旧布局深度 3、新布局深度 4：glob 串由开关决定，不由调用方写死。"""
    flat = quotes_glob(tmp_path, 'stock')
    assert flat.endswith('/quotes/stock/*/*.parquet')
    _set_layout(tmp_path, QUOTES_LAYOUT_SHARDED)
    assert quotes_glob(tmp_path, 'stock').endswith('/quotes/stock/*/*/*.parquet')


def test_flat_layout_files_and_symbols(tmp_path: Path) -> None:
    day = date(2026, 12, 1)
    _write_flat(tmp_path, 'index', 'sh', '000001.SH', [('000001.SH', day, 1.0)])
    _write_flat(tmp_path, 'index', 'sh', '000300.SH', [('000300.SH', day, 2.0)])
    assert len(quote_kind_files(
        tmp_path, 'index', min_files=2, context='ut')) == 2
    assert quote_symbols(tmp_path, 'index', min_symbols=2) == [
        '000001.SH', '000300.SH']


def test_empty_glob_raises_instead_of_zero(tmp_path: Path) -> None:
    """深度写错 / 目录缺失时必须硬失败（本次改造最大风险项）。"""
    with pytest.raises(QuoteGlobError, match='低于下限'):
        quote_kind_files(tmp_path, 'index', context='ut-empty')
    with pytest.raises(QuoteGlobError, match='低于下限'):
        quote_symbols(tmp_path, 'stock', context='ut-empty')
    assert require_quote_rows(5, 'stock', 'ut', min_rows=1) == 5
    with pytest.raises(QuoteGlobError, match='行情行数 0'):
        require_quote_rows(0, 'stock', 'ut')


def test_sharded_symbols_not_duplicated_by_segments(tmp_path: Path) -> None:
    """``history`` 与 ``current`` 同在时标的仍只算一次，文件名不会被当代码。"""
    _set_layout(tmp_path, QUOTES_LAYOUT_SHARDED)
    code_dir = tmp_path / 'quotes' / 'stock' / 'sz' / '000001.SZ'
    _write_shard(code_dir / 'history.parquet',
                 [('000001.SZ', date(2026, 11, 30), 10.0)])
    _write_shard(code_dir / 'current_20261201.parquet',
                 [('000001.SZ', date(2026, 12, 1), 10.5)])
    assert quote_symbols(tmp_path, 'stock', min_symbols=1) == ['000001.SZ']
    assert len(quote_kind_files(tmp_path, 'stock', min_files=2)) == 2
    assert [p.name for p in quote_symbol_paths(
        tmp_path, 'stock', 'sz', '000001.SZ')] == [
            'history.parquet', 'current_20261201.parquet']


def test_scan_quotes_dedups_overlapping_segments(tmp_path: Path) -> None:
    """压实中断窗口：两段各有同日行，扫描须按 (ts_code,date) 去重取后写者。"""
    _set_layout(tmp_path, QUOTES_LAYOUT_SHARDED)
    code_dir = tmp_path / 'quotes' / 'stock' / 'sz' / '000001.SZ'
    shared = ('000001.SZ', date(2026, 12, 1))
    _write_shard(code_dir / 'history.parquet', [(*shared, 10.0)])
    _write_shard(code_dir / 'current_20261201.parquet',
                 [(*shared, 11.0), ('000001.SZ', date(2026, 12, 2), 12.0)])
    frame = scan_quotes(
        tmp_path, 'stock', context='ut', min_files=2).collect().sort('date')
    assert frame.height == 2
    assert frame['close'].to_list() == [11.0, 12.0]


def test_flat_scan_keeps_all_rows(tmp_path: Path) -> None:
    """旧布局下不做去重（单文件无重复），执行口径与改造前一致。"""
    _write_flat(tmp_path, 'stock', 'sz', '000001.SZ', [
        ('000001.SZ', date(2026, 12, 1), 10.0),
        ('000001.SZ', date(2026, 12, 2), 10.5)])
    frame = scan_quotes(
        tmp_path, 'stock', context='ut', min_files=1).collect()
    assert frame.height == 2
