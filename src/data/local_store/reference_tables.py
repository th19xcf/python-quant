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

from src.data.local_store.paths import default_store_root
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
    """基准指数日线：``<root>/quotes/index/<market>/<code>.parquet``。"""
    return _root(root) / 'quotes' / 'index' / market_of(code) / f'{code}.parquet'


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
    """读取基准指数日线；文件不存在返回 ``None``。"""
    path = index_daily_path(code, root)
    if not path.exists():
        return None
    return read_parquet_frame(path, columns=columns)


__all__ = [
    'DEFAULT_MARKET_CODE',
    'INDUSTRY_PIT_FILENAME',
    'index_daily_path',
    'industry_pit_sw_path',
    'read_index_daily',
    'read_industry_pit_sw',
]
