"""ST 目录落点计算（纯 ``Path`` 拼接，无 IO、无缓存、无全局可变状态）。

从 :mod:`src.data.st_history` 原样切出：采集层（``st.fetch``）与后续构建/查询层
都要算同一批落点，集中一处避免两边各写一份。``st_history`` 保留门面并
re-export 全部名字，既有 import 路径不变。
"""
from __future__ import annotations

from pathlib import Path

from src.data.staging import staging_dir_for_store


def st_dir(store_root: Path | str) -> Path:
    return Path(store_root) / 'meta' / 'st'


def intervals_path(store_root: Path | str) -> Path:
    return st_dir(store_root) / 'st_intervals.parquet'


def coverage_path(store_root: Path | str) -> Path:
    return st_dir(store_root) / 'st_coverage.parquet'


def reviewed_conflicts_path(store_root: Path | str) -> Path:
    """人工裁定输入：冲突段逐段裁定结论（最高优先级覆盖层）。"""
    return raw_dir(store_root) / 'reviewed_conflicts.parquet'


def reviewed_pending_path(store_root: Path | str) -> Path:
    """人工裁定输入：证据不足、待外部证据的段。"""
    return raw_dir(store_root) / 'reviewed_pending.parquet'


def reviewed_coverage_path(store_root: Path | str) -> Path:
    """人工裁定输入：覆盖窗口逐只结论（最高优先级重放层，可重建、幂等）。"""
    return raw_dir(store_root) / 'reviewed_coverage.parquet'


def pending_review_path(store_root: Path | str) -> Path:
    """「证据不足待复核」诊断副本的落点。

    它只是固定输入 ``raw/reviewed_pending.parquet`` 的只读拷贝，全仓无运行期
    消费者；按 DG-32 不再写入正式层，统一落 ``_staging/st_pending_review_20261112/``
    （2026-11-12 迁出，源 ``raw/reviewed_pending.parquet`` 原地不动）。
    """
    return staging_dir_for_store(store_root, 'st_pending_review_20261112') / 'pending_review.parquet'


def coverage_json_path(store_root: Path | str) -> Path:
    return st_dir(store_root) / 'coverage.json'


def st_manifest_path(store_root: Path | str) -> Path:
    """本目录的 manifest（DG-3 登记载体，files 段由 build_store 落盘后回写）。"""
    return st_dir(store_root) / 'manifest.json'


def raw_dir(store_root: Path | str) -> Path:
    return st_dir(store_root) / 'raw'


def state_path(store_root: Path | str) -> Path:
    """抓取续跑断点。按 DG-7 落仓库根 ``_staging/st_history_fetch/``（稳定任务名，不带运行日）。"""
    return staging_dir_for_store(store_root, 'st_history_fetch') / 'fetch_state.json'
