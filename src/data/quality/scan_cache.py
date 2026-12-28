#!/usr/bin/env python3

"""日更一次运行内的共享扫描缓存（只读，按文件签名失效）。

日更里 ``quality_gate`` / ``dataset_health`` / ``gate`` 三段会读同一批 parquet：
个股行情全表、47 张契约表、12 张保鲜登记表。本模块只做**结果复用**，不改任何
判据、阈值与扫描范围：

- 每个缓存项都以「文件集合签名」（相对路径 + 大小 + mtime_ns）为键，任一文件
  被重写即自动失效，不会读到跨步骤的旧结果；
- ``scan_columns`` 只对尚未统计过的列补扫，供「行数 / 空值数 / 日期边界」类
  聚合共用；
- ``frame`` 缓存已加载的整帧，按可用字节预算做 LRU 淘汰，避免整轮常驻；
- ``compute`` 用于任意确定性只读结果（聚合、校验结论）的进程内复用。

只读：本模块不写盘、不改 ``data/**``。``QUANT_SCAN_CACHE=0`` 可整轮关闭，
行为退回各模块自行读取（与改造前逐字一致）。
"""

from __future__ import annotations

import hashlib
import os
import threading
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence

import polars as pl

#: 帧缓存默认预算（MB）。日更全程 30 GB 空闲内存下取 3 GB，超预算按 LRU 淘汰。
DEFAULT_BUDGET_MB = int(os.environ.get('QUANT_SCAN_CACHE_BUDGET_MB', '3072'))


def _enabled() -> bool:
    return os.environ.get('QUANT_SCAN_CACHE', '1') not in {'0', 'false', 'False'}


class ScanCache:
    """进程内只读扫描缓存（线程安全）。"""

    def __init__(self, budget_mb: int | None = None) -> None:
        self.enabled = _enabled()
        self._budget = (budget_mb if budget_mb is not None else DEFAULT_BUDGET_MB) * 1024 * 1024
        self._lock = threading.RLock()
        self._files: dict[Any, tuple[Path, ...]] = {}
        self._signatures: dict[tuple[str, ...], str] = {}
        self._computed: dict[tuple[Any, ...], Any] = {}
        self._frames: OrderedDict[tuple[Any, ...], dict[str, Any]] = OrderedDict()
        self._columns: dict[str, dict[str, Any]] = {}
        self._json: dict[str, tuple[int, int, Any]] = {}
        self._bytes = 0
        self.stats = {'hits': 0, 'misses': 0, 'saved_s': 0.0,
                      'frame_hits': 0, 'frame_misses': 0, 'frame_bytes': 0}

    # ---- 基础：文件清单与签名 -------------------------------------------
    def files(self, key: Any, factory: Callable[[], Sequence[Path]]) -> tuple[Path, ...]:
        """同一 key 的 glob/解析结果只算一次。"""
        if not self.enabled:
            return tuple(factory())
        with self._lock:
            hit = self._files.get(key)
        if hit is not None:
            self.stats['hits'] += 1
            return hit
        value = tuple(factory())
        self.stats['misses'] += 1
        with self._lock:
            self._files[key] = value
        return value

    def signature(self, paths: Iterable[Path]) -> str:
        """文件集合签名：相对路径 + 大小 + mtime_ns 的 sha1（任一项变化即失效）。"""
        entries = []
        for path in paths:
            try:
                stat = path.stat()
            except OSError:
                entries.append((str(path), -1, -1))
                continue
            entries.append((str(path).replace('\\', '/'), stat.st_size, stat.st_mtime_ns))
        entries.sort()
        digest = hashlib.sha1(str(entries).encode('utf-8')).hexdigest()[:20]
        return digest

    # ---- 通用结果复用 ---------------------------------------------------
    def compute(self, namespace: str, signature: str, factory: Callable[[], Any],
                *, extra: tuple[Any, ...] = ()) -> Any:
        """确定性只读结果复用；命中不执行 factory。"""
        if not self.enabled:
            return factory()
        key = (namespace, signature, extra)
        with self._lock:
            if key in self._computed:
                self.stats['hits'] += 1
                self.stats['saved_s'] += float(self._computed[key][1])
                return self._computed[key][0]
        started = time.perf_counter()
        value = factory()
        elapsed = time.perf_counter() - started
        self.stats['misses'] += 1
        with self._lock:
            self._computed[key] = (value, elapsed)
        return value

    # ---- 帧缓存 ---------------------------------------------------------
    def frame(self, namespace: str, files: Sequence[Path], columns: Sequence[str],
              factory: Callable[[], pl.DataFrame]) -> pl.DataFrame:
        """取整帧：同签名下已缓存帧的列集合是所需集合的超集即复用（换命名空间也可复用）。"""
        if not self.enabled:
            return factory()
        signature = self.signature(files)
        needed = tuple(dict.fromkeys(columns))
        found = self._frame_hit(signature, needed)
        if found is not None:
            frame, cached_columns = found
            self.stats['frame_hits'] += 1
            return frame if set(cached_columns) == set(needed) else frame.select(list(needed))
        started = time.perf_counter()
        frame = factory()
        self.stats['frame_misses'] += 1
        self._store_frame(namespace, signature, tuple(frame.columns), frame,
                          time.perf_counter() - started)
        return frame

    def frame_peek(self, files: Sequence[Path], columns: Sequence[str]
                   ) -> pl.DataFrame | None:
        """只查不载：已缓存帧能覆盖所需列时返回（可能做过投影）。"""
        if not self.enabled:
            return None
        found = self._frame_hit(self.signature(files), tuple(dict.fromkeys(columns)))
        if found is None:
            return None
        frame, cached_columns = found
        self.stats['frame_hits'] += 1
        return frame if set(cached_columns) == set(columns) else frame.select(list(columns))

    def _frame_hit(self, signature: str, needed: tuple[str, ...]
                   ) -> tuple[pl.DataFrame, tuple[str, ...]] | None:
        best: tuple[int, tuple[Any, ...]] | None = None
        with self._lock:
            for key, entry in self._frames.items():
                if key[0] != signature:
                    continue
                if set(needed) <= set(entry['columns']):
                    size = len(entry['columns'])
                    if best is None or size < best[0]:
                        best = (size, key)
            if best is None:
                return None
            entry = self._frames[best[1]]
            self._frames.move_to_end(best[1])
        return entry['frame'], entry['columns']

    def _store_frame(self, namespace: str, signature: str, columns: tuple[str, ...],
                     frame: pl.DataFrame, elapsed: float) -> None:
        size = int(frame.estimated_size())
        if size > self._budget:
            return
        key = (signature, columns)
        with self._lock:
            old = self._frames.pop(key, None)
            if old is not None:
                self._bytes -= old['bytes']
            while self._bytes + size > self._budget and self._frames:
                _, dropped = self._frames.popitem(last=False)
                self._bytes -= dropped['bytes']
            self._frames[key] = {'columns': columns, 'frame': frame, 'bytes': size,
                                 'seconds': elapsed, 'namespace': namespace}
            self._bytes += size
            self.stats['frame_bytes'] = max(self.stats['frame_bytes'], self._bytes)

    # ---- 列级聚合共用 ---------------------------------------------------
    def scan_columns(self, files: Sequence[Path], columns: Sequence[str]
                     ) -> dict[str, Any]:
        """行数 + 逐列空值数（日期列另给 min/max），同一文件集合只扫一次。"""
        files = tuple(files)
        if not files:
            raise ValueError('scan_columns 需要非空文件列表')
        wanted = tuple(dict.fromkeys(columns))
        needed = list(wanted)
        for column in ('date', 'trade_date'):
            if column not in needed:
                needed.append(column)
        peek = self.frame_peek(files, needed)
        if peek is not None:
            return self._columns_from_frame(peek, wanted)
        signature = self.signature(files)
        with self._lock:
            record = self._columns.setdefault(signature, {'rows': None, 'cols': {}})
            missing = [c for c in wanted if c not in record['cols']]
        if record['rows'] is not None and not missing:
            self.stats['hits'] += 1
            return {'rows': record['rows'],
                    'cols': {c: dict(record['cols'][c]) for c in wanted}}
        schema = pl.read_parquet_schema(str(files[0]))
        exprs: list[pl.Expr] = []
        if record['rows'] is None:
            exprs.append(pl.len().alias('__rows'))
        for column in missing:
            exprs.append(pl.col(column).null_count().alias(f'__n_{column}'))
            if schema.get(column) in (pl.Date, pl.Datetime):
                exprs.append(pl.col(column).min().alias(f'__min_{column}'))
                exprs.append(pl.col(column).max().alias(f'__max_{column}'))
        self.stats['misses'] += 1
        row = (pl.scan_parquet([str(p) for p in files]).select(exprs)
               .collect().row(0, named=True))
        with self._lock:
            record = self._columns.setdefault(signature, {'rows': None, 'cols': {}})
            if record['rows'] is None:
                record['rows'] = int(row['__rows'])
            for column in missing:
                record['cols'][column] = {
                    'nulls': int(row[f'__n_{column}']),
                    'min': row.get(f'__min_{column}'),
                    'max': row.get(f'__max_{column}'),
                    'dated': f'__max_{column}' in row,
                }
            return {'rows': record['rows'],
                    'cols': {c: dict(record['cols'][c]) for c in wanted}}

    @staticmethod
    def _columns_from_frame(frame: pl.DataFrame, wanted: Sequence[str]) -> dict[str, Any]:
        cols: dict[str, dict[str, Any]] = {}
        rows = frame.height
        for column in wanted:
            series = frame[column]
            dated = series.dtype in (pl.Date, pl.Datetime)
            cols[column] = {
                'nulls': int(series.null_count()),
                'min': series.min() if dated else None,
                'max': series.max() if dated else None,
                'dated': dated,
            }
        return {'rows': rows, 'cols': cols}

    # ---- JSON 快照（登记类文件） ---------------------------------------
    def json_snapshot(self, path: Path) -> Any:
        """按 path + 大小 + mtime 复用 JSON 解析结果（ledger / manifest 等）。"""
        if not self.enabled:
            return None
        try:
            stat = path.stat()
        except OSError:
            return None
        key = str(path)
        with self._lock:
            hit = self._json.get(key)
            if hit is not None and hit[0] == stat.st_size and hit[1] == stat.st_mtime_ns:
                self.stats['hits'] += 1
                return hit[2]
        import json  # noqa: PLC0415 - 仅在用到快照时加载

        payload = json.loads(path.read_text(encoding='utf-8'))
        with self._lock:
            self._json[key] = (stat.st_size, stat.st_mtime_ns, payload)
        return payload

    # ---- 观测 -----------------------------------------------------------
    def report(self) -> dict[str, Any]:
        with self._lock:
            return {**self.stats, 'bytes_resident': self._bytes,
                    'frames': len(self._frames), 'budget_bytes': self._budget,
                    'enabled': self.enabled}

    def reset(self) -> dict[str, Any]:
        """清空并返回本轮统计（收尾或测试用）。"""
        payload = self.report()
        with self._lock:
            self._files.clear()
            self._signatures.clear()
            self._computed.clear()
            self._frames.clear()
            self._columns.clear()
            self._json.clear()
            self._bytes = 0
            for key in self.stats:
                self.stats[key] = 0 if isinstance(self.stats[key], int) else 0.0
        return payload


_DEFAULT = ScanCache()


def current() -> ScanCache:
    """进程内默认缓存实例（各模块共用）。"""
    return _DEFAULT


def report() -> dict[str, Any]:
    return _DEFAULT.report()


def reset() -> dict[str, Any]:
    return _DEFAULT.reset()
