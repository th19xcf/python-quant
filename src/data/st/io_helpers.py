"""ST 子包的落盘小工具（读 parquet / 原子写 / 文件摘要）。

从 :mod:`src.data.st_history` 原样切出：采集层（``st.fetch``）与构建/查询层共用
同一份实现，避免两处各写一份 ``_write_parquet_atomic``（裸写审计会因此重复登记）。
语义与搬迁前逐字一致。
"""
from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any

import polars as pl

from src.data.atomic_write import write_parquet_atomic


def _load_frame(path: Path, schema: dict[str, Any]) -> pl.DataFrame:
    if path.is_file():
        return pl.read_parquet(path)
    return pl.DataFrame(schema=schema)


def _write_parquet_atomic(frame: pl.DataFrame, path: Path) -> None:
    """统一走 ``src.data.atomic_write``（临时文件 → fsync → os.replace）。"""
    write_parquet_atomic(frame, path)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, 'rb') as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b''):
            digest.update(chunk)
    return digest.hexdigest()
