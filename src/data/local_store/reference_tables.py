#!/usr/bin/env python3

"""L3 因子面板参考表的取数层入口。

``tools/l3_*.py`` 受 ``tests/test_l3_frozen_sample.py`` 的直读守卫约束：
除压测标定与回测对拍两个显式豁免外，不得各自调用 ``pl.read_parquet``。
本模块把两张参考表（申万行业 PIT 区间表、基准指数日线）的路径解析、
存在性判定与列裁剪收口到 data 层，内部统一走
:func:`src.data.local_store.store.read_parquet_frame`。

语义与 :func:`src.data.local_store.share_capital.read_shares` 对齐：
文件不存在返回 ``None``，由调用方决定错误信息或降级；读取异常原样抛出，
不把「文件不存在」与「读取失败」混成同一种返回。
"""

from __future__ import annotations

from pathlib import Path
from typing import Iterable

import polars as pl

from src.data.local_store.paths import default_store_root, quote_symbol_paths
from src.data.local_store.store import market_of, read_parquet_frame

INDUSTRY_PIT_FILENAME = 'industry_pit_sw.parquet'
DEFAULT_MARKET_CODE = '000001.SH'


def _root(root: Path | str | None) -> Path:
    return Path(root) if root else default_store_root()


def industry_pit_sw_path(root: Path | str | None = None) -> Path:
    """申万行业 PIT 区间表：``<root>/meta/industry_pit/industry_pit_sw.parquet``。"""
    return _root(root) / 'meta' / 'industry_pit' / INDUSTRY_PIT_FILENAME


def index_daily_path(code: str = DEFAULT_MARKET_CODE,
                     root: Path | str | None = None) -> Path:
    """基准指数日线主文件：旧布局 ``quotes/index/<market>/<code>.parquet``，
    新布局 ``quotes/index/<market>/<code>/history.parquet``（读全部段用
    :func:`_index_daily_paths`）。"""
    return quote_symbol_paths(_root(root), 'index', market_of(code), code)[0]


def _index_daily_paths(code: str, root: Path | str | None = None) -> tuple[Path, ...]:
    """基准指数日线的全部读路径（单标的，深度随布局开关）。"""
    return quote_symbol_paths(_root(root), 'index', market_of(code), code)


def read_industry_pit_sw(root: Path | str | None = None,
                         columns: Iterable[str] | None = None,
                         ) -> pl.DataFrame | None:
    """读取申万行业 PIT 区间表；文件不存在返回 ``None``。"""
    path = industry_pit_sw_path(root)
    if not path.exists():
        return None
    return read_parquet_frame(path, columns=columns)


def read_index_daily(code: str = DEFAULT_MARKET_CODE,
                     root: Path | str | None = None,
                     columns: Iterable[str] | None = None,
                     ) -> pl.DataFrame | None:
    """读取基准指数日线；文件不存在返回 ``None``。

    新布局下同一标的有 ``history`` + 各 ``current`` 分段，按行键去重合并
    （与 :func:`src.data.local_store.paths.scan_quotes` 同口径）；旧布局只有
    一件，行为与改造前逐值一致。
    """
    paths = [path for path in _index_daily_paths(code, root) if path.exists()]
    if not paths:
        return None
    frames = [read_parquet_frame(path, columns=columns) for path in paths]
    if len(frames) == 1:
        return frames[0]
    merged = pl.concat(frames, how='vertical_relaxed')
    keys = [name for name in ('ts_code', 'date') if name in merged.columns]
    return merged.unique(subset=keys, keep='last') if keys else merged


__all__ = [
    'DEFAULT_MARKET_CODE',
    'INDUSTRY_PIT_FILENAME',
    'index_daily_path',
    'industry_pit_sw_path',
    'read_index_daily',
    'read_industry_pit_sw',
]
