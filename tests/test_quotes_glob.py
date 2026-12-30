#!/usr/bin/env python3
"""行情扫描面（P5 glob 收口）用例：统一路径、下限断言、flat 扫描口径。

只碰临时目录，不读真实 ``data/``。
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl
import pytest

from src.data.local_store.paths import (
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


def test_flat_scan_keeps_all_rows(tmp_path: Path) -> None:
    """单文件布局下不去重（无重复行），执行口径与改造前一致。"""
    _write_flat(tmp_path, 'stock', 'sz', '000001.SZ', [
        ('000001.SZ', date(2026, 12, 1), 10.0),
        ('000001.SZ', date(2026, 12, 2), 10.5)])
    frame = scan_quotes(
        tmp_path, 'stock', context='ut', min_files=1).collect()
    assert frame.height == 2
