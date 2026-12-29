#!/usr/bin/env python3

r"""月度压实器：把 ``current`` 分片并入 ``history``（设计 P4）。

压实口径与读侧 :meth:`LocalQuoteStore._read_shards` 完全一致：``history`` 在前、
``current`` 分片按解析出的日期升序在后，``unique(subset=['ts_code','date'],
keep='last')`` 让同日取后写者（``current`` 即源端最新值），再按 ``date`` 升序、
列序取首段。压实的意义是回收读放大，不是修数据——压实失败不等于数据错，
读侧去重始终给出与压实完成态逐值一致的结果。

安全约定（每条都有对应用例）：

- **原子性**：新 ``history`` 先落 ``_staging`` 临时文件、读回自检，再
  ``os.replace`` 到正式路径；写临时文件走 ``write_parquet_atomic``（临时文件 →
  fsync → 替换），中途任一点失败都删临时文件并抛错，旧 ``history`` 与全部分片
  保持原样可读。
- **幂等**：压实成功后删除已并入的 ``current`` 分片；重复压实无分片可并 → 一行
  不写、一个字节不动。上次压实在「已改名、未删分片」处中断时，合并结果与现有
  ``history`` 逐值相等则只清分片、不重写 ``history``。
- **失败可见**：任何失败都抛 :class:`CompactError`，异常对象带
  ``compact_lag_days`` / ``pending_compact_rows`` 两个指标，且不删除 ``current``。
- **不静默跳过**：分片名解析不出日期抛 ``ShardNameError``；``history`` 与
  ``current`` 的列集合 / 列序 / dtype 不一致抛 :class:`CompactSchemaError`，
  不做静默对齐或隐式类型转换。
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Sequence

import polars as pl

from src.data.atomic_write import remember_write_facts, write_parquet_atomic
from src.data.local_store.paths import (
    QUOTES_LAYOUT_SHARDED,
    LayoutConfigError,
    ShardNameError,
)
from src.data.local_store.store import (
    LocalQuoteStore,
    _parquet_date_stats,
    _row_keys,
    _sha256_file,
)

#: 临时文件目录（相对列存根）：不在 ``quotes/**`` 内，写盘不记台账、不进扫描面。
COMPACT_STAGING_DIRNAME = '_staging'


class CompactError(RuntimeError):
    """压实失败（显式抛出，不吞掉）。

    ``metrics`` 固化失败时刻的 ``compact_lag_days`` / ``pending_compact_rows``，
    供调用方在报错里直接看到「还欠多少天、多少行没压实」。
    """

    def __init__(
        self, message: str, *, metrics: dict[str, Any] | None = None,
        failures: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.metrics = dict(metrics or {})
        self.failures = dict(failures or {})


class CompactSchemaError(CompactError):
    """``history`` 与 ``current`` 列集合 / 列序 / dtype 不一致。"""


@dataclass(frozen=True)
class CompactResult:
    """单标的压实结果（含压实前的两个观测指标）。"""

    data_type: str
    ts_code: str
    compacted: bool
    history_rewritten: bool
    history_rows_before: int
    history_rows_after: int
    merged_rows: int
    removed_shards: tuple[str, ...] = ()
    compact_lag_days: int | None = None
    pending_compact_rows: int = 0


def quote_symbols(store: LocalQuoteStore, data_type: str) -> list[str]:
    """列出 ``quotes/<kind>/<market>/<ts_code>/`` 下的全部标的（升序）。"""
    root = store.root / 'quotes' / data_type
    if not root.is_dir():
        return []
    return sorted(path.name for path in root.glob('*/*') if path.is_dir())


def _staging_path(store: LocalQuoteStore, data_type: str, ts_code: str) -> Path:
    """压实临时文件路径：扩展名不是 ``.parquet``，不会被任何 parquet 扫描面命中。"""
    return (store.root / COMPACT_STAGING_DIRNAME / 'compact'
            / f'{data_type}_{ts_code}.parquet.tmp')


def _metrics_or_empty(
    store: LocalQuoteStore, data_type: str, ts_code: str,
) -> dict[str, Any]:
    """失败路径专用：取不到指标也不能盖掉原始异常。"""
    try:
        return store.shard_metrics(data_type, ts_code) or {}
    # 兜底理由：这里只补报错文案里的两个指标，绝不能掩盖真正的失败原因
    except Exception:  # noqa: BLE001
        return {}


def _metric_suffix(metrics: dict[str, Any]) -> str:
    return (f"compact_lag_days={metrics.get('compact_lag_days')} "
            f"pending_compact_rows={metrics.get('pending_compact_rows')}")


def _replace_atomic(tmp: Path, target: Path) -> None:
    """把自检通过的临时文件原子换到正式路径（同卷 ``os.replace``）。

    独立成函数便于用例注入失败，验证「替换前中断不留半成品」。
    """
    os.replace(tmp, target)


def _merged_frame(
    frames: Sequence[pl.DataFrame], names: Sequence[str],
    metrics: dict[str, Any],
) -> pl.DataFrame:
    """按读侧口径合并：同日取后写者、按 ``date`` 升序。

    列集合、列序、dtype 必须逐段完全一致；任何一处不同直接报错，不做静默
    对齐（静默对齐会把「列序错位」伪装成「值变了」）。
    """
    base = frames[0]
    for name, other in zip(names[1:], frames[1:], strict=True):
        if other.columns != base.columns:
            raise CompactSchemaError(
                f'行情分片列不一致: {names[0]} 列={base.columns}，'
                f'{name} 列={other.columns}；不做静默对齐', metrics=metrics)
        if other.schema != base.schema:
            diff = {
                column: (str(base.schema[column]), str(other.schema[column]))
                for column in base.columns
                if base.schema[column] != other.schema[column]}
            raise CompactSchemaError(
                f'行情分片 dtype 不一致: {names[0]} vs {name}: {diff}；'
                '不做隐式类型转换', metrics=metrics)
    keys = _row_keys(base)
    merged = pl.concat(frames, how='vertical').unique(
        subset=keys, keep='last', maintain_order=True).sort('date')
    if merged.height != merged.unique(subset=keys).height:
        raise CompactError(
            f'压实自检失败: 合并结果仍有重复键 {keys}；'
            f'{_metric_suffix(metrics)}', metrics=metrics)
    return merged


def _commit_history(
    store: LocalQuoteStore, data_type: str, ts_code: str,
    merged: pl.DataFrame, history: Path, metrics: dict[str, Any],
) -> str:
    """落临时文件 → 读回自检 → 原子替换；返回新 ``history`` 的 sha256。

    任一步失败都删临时文件、抛 :class:`CompactError`，正式 ``history`` 未被触碰。
    """
    tmp = _staging_path(store, data_type, ts_code)
    tmp.parent.mkdir(parents=True, exist_ok=True)
    try:
        write_parquet_atomic(
            merged, tmp, compression='zstd', compression_level=3,
            statistics=True)
        check = pl.read_parquet(tmp)
        if check.schema != merged.schema or not check.equals(merged):
            raise CompactError(
                f'压实自检失败: 临时文件与内存合并帧不一致（'
                f'临时 {check.height} 行 / 内存 {merged.height} 行）；'
                f'{_metric_suffix(metrics)}', metrics=metrics)
        digest = _sha256_file(tmp)
        _replace_atomic(tmp, history)
    except BaseException as exc:
        tmp.unlink(missing_ok=True)
        if isinstance(exc, CompactError):
            raise
        raise CompactError(
            f'压实写 history 失败: {history}: {exc}；'
            f'{_metric_suffix(metrics)}', metrics=metrics) from exc
    return digest


def compact_symbol(
    store: LocalQuoteStore, data_type: str, ts_code: str,
) -> CompactResult:
    """把该标的全部 ``current`` 分片并入 ``history`` 并清理分片。

    非 ``sharded_v1`` 布局直接抛 :class:`LayoutConfigError`（压实器不适用，
    也不降级成「什么都不做」）；没有 ``current`` 分片按幂等空操作返回。
    """
    layout = store.quotes_layout()
    if layout != QUOTES_LAYOUT_SHARDED:
        raise LayoutConfigError(
            f'压实只适用于 {QUOTES_LAYOUT_SHARDED} 布局：当前 {layout!r}'
            f'（root={store.root}）')
    # 分片名解析不出日期在这里直接抛 ShardNameError（不参与合并、不删除任何文件）
    shards = store.current_shards(data_type, ts_code)
    history = store.history_path(data_type, ts_code)
    metrics = store.shard_metrics(data_type, ts_code) or {}
    history_rows_before, _, _ = _parquet_date_stats(history)
    if not shards:
        return CompactResult(
            data_type=data_type, ts_code=ts_code, compacted=False,
            history_rewritten=False, history_rows_before=history_rows_before,
            history_rows_after=history_rows_before, merged_rows=history_rows_before,
            compact_lag_days=metrics.get('compact_lag_days'),
            pending_compact_rows=int(metrics.get('pending_compact_rows') or 0))

    names: list[str] = []
    frames: list[pl.DataFrame] = []
    if history.is_file():
        names.append(history.name)
        frames.append(pl.read_parquet(history))
    for shard in shards:
        names.append(shard.name)
        frames.append(pl.read_parquet(shard))
    merged = _merged_frame(frames, names, metrics)

    # 上次压实在「已改名、未删分片」处中断：合并结果与现有 history 逐值相等，
    # 只清分片、不重写 history（重写会改字节，破坏幂等）。
    rewritten = True
    if history.is_file() and history_rows_before == merged.height:
        existing = frames[0]
        if existing.schema == merged.schema and existing.sort('date').equals(merged):
            rewritten = False

    digest = None
    if rewritten:
        digest = _commit_history(store, data_type, ts_code, merged, history, metrics)

    removed: list[str] = []
    for shard in shards:
        try:
            shard.unlink()
        # 兜底理由：交出带分片名的显式错误，读侧去重仍给出正确结果
        except OSError as exc:
            raise CompactError(
                f'history 已压实但分片删除失败: {shard}: {exc}；'
                f'读侧去重仍给出正确结果，下次压实会重试清理；'
                f'{_metric_suffix(_metrics_or_empty(store, data_type, ts_code))}',
                metrics=_metrics_or_empty(store, data_type, ts_code)) from exc
        removed.append(shard.name)

    store.rewrite_shard_index(data_type, ts_code)
    store.refresh_coverage_sharded(data_type, ts_code)
    if digest is not None:
        stat = history.stat()
        remember_write_facts(
            history, sha256=digest,
            size_bytes=stat.st_size, mtime_ns=stat.st_mtime_ns)
    history_rows_after, _, _ = _parquet_date_stats(history)
    return CompactResult(
        data_type=data_type, ts_code=ts_code, compacted=True,
        history_rewritten=rewritten,
        history_rows_before=history_rows_before,
        history_rows_after=history_rows_after, merged_rows=merged.height,
        removed_shards=tuple(removed),
        compact_lag_days=metrics.get('compact_lag_days'),
        pending_compact_rows=int(metrics.get('pending_compact_rows') or 0))


def compact_kind(
    store: LocalQuoteStore, data_type: str,
    codes: Iterable[str] | None = None, *, flush_meta: bool = True,
) -> list[CompactResult]:
    """按 kind 批量压实；单只失败不中断其余标的，收尾统一报错。

    ``flush_meta=True`` 时收尾把内存覆盖度落盘一次（逐只只改内存，避免
    9,240 次重写 ``daily_index``）。分片命名错误属系统性配置问题，直接抛
    ``ShardNameError`` 停下，不混进「单只失败」清单。
    """
    targets = list(codes) if codes is not None else quote_symbols(store, data_type)
    results: list[CompactResult] = []
    failures: dict[str, str] = {}
    failed_metrics: list[dict[str, Any]] = []
    for code in targets:
        try:
            results.append(compact_symbol(store, data_type, code))
        except ShardNameError:
            raise
        except CompactError as exc:
            failures[code] = str(exc)
            failed_metrics.append(exc.metrics)
    if results and flush_meta:
        store.flush_meta()
    if failures:
        metrics = [*failed_metrics, *(
            {'compact_lag_days': r.compact_lag_days,
             'pending_compact_rows': r.pending_compact_rows} for r in results)]
        lags = [m['compact_lag_days'] for m in metrics
                if m.get('compact_lag_days') is not None]
        totals = {
            'compact_lag_days': max(lags) if lags else None,
            'pending_compact_rows': sum(
                int(m.get('pending_compact_rows') or 0) for m in metrics),
        }
        detail = '；'.join(f'{code}: {text}' for code, text in failures.items())
        raise CompactError(
            f'压实失败 {len(failures)}/{len(targets)} 只（{data_type}）：{detail}；'
            f'{_metric_suffix(totals)}', metrics=totals, failures=failures)
    return results
