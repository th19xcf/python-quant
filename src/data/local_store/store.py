#!/usr/bin/env python3

"""本地 Parquet 列存的核心读写实现。

目录结构（根目录默认 ``data/local_store``）::

    quotes/stock/{sh,sz,bj}/{ts_code}.parquet
    quotes/index/{sh,sz,bj}/{ts_code}.parquet
    meta/daily_index.parquet        # 每标的一行的覆盖度元数据
    meta/state.json                 # 存储版本与最近一次构建信息
    factors/stock_adj_factor.parquet
    factors/stock_dividend.parquet
    factors/meta.json

读取约定：
- 行情文件按 ``date`` 升序，已含 ``pre_close/change/pct_chg`` 与
  ``qfq_factor/hfq_factor``，列名与 ``DataSourceBase._normalize_kline`` 一致；
- 行情文件里的 ``qfq_factor/hfq_factor`` **只是构建时点的副本**，因子快照
  ``factors/stock_adj_factor.parquet`` 才是唯一可信来源。读出口统一用快照
  覆盖副本（asof 前向填充 + 1.0 兜底），避免因子重建早于/晚于行情构建时
  出现「存的是一套、用的是另一套」；
- ``LocalQuoteStore.read_daily`` 只做区间切片，不做复权计算（复权由
  ``DataFetcher._apply_adjustment`` 在出口统一完成），保证与旧路径逐值一致；
- 覆盖度元数据单独存放，避免每次读单票都要打开 5,800 个文件。
"""

from __future__ import annotations

import functools
import hashlib
import json
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict, Iterable, Mapping

import polars as pl
import psutil
from loguru import logger

from src.data.atomic_write import write_parquet_atomic, write_text_atomic
from src.data.local_store.expectation import check_quote_file
from src.data.local_store.paths import (
    LAYOUT_META_RELPATH,
    QUOTE_HISTORY_NAME,
    QUOTE_INDEX_NAME,
    QUOTES_LAYOUT_SHARDED,
    quote_kind_files,
    quotes_kind_dir,
)
from src.data.local_store.paths import current_shard_date as _current_shard_date
from src.data.local_store.paths import current_shard_name as _current_shard_name
from src.data.local_store.paths import kind_ledger_path as _kind_ledger_path
from src.data.local_store.paths import quotes_layout as _quotes_layout
from src.data.local_store.paths import resolve_store_root as _resolve_store_root
from src.data.quote_schema import (
    QUOTE_COLUMNS,
    assert_formal_quote_glob_schema,
    assert_formal_quote_schema,
)
from src.utils.dates import as_date

STORE_VERSION = 1
# 因子快照单文件可能达到千万行，不能像分红快照那样一次性 partition 进内存。
# 采用「按 ts_code 谓词扫描 + 自适应 LRU」，借助 parquet 行组统计
# （文件按 ts_code 排序）跳过无关数据块。
#
# 容量按**可用内存**自适应，不按标的数固定：
# - 单票因子帧实测约 140 KB（7,006 行 × 3 列）/ 常驻 RSS 约 0.18 MB；
# - 全市场 5,818 只全缓存约 1.05 GB，固定 128 会在全市场遍历时 100% 抖动
#   （实测命中退化为冷缺失，命中 0.185 ms vs 冷缺失 1.76 ms）；
# - 因此预算取可用内存的 10%，再夹在 [128, 8192] 之间：小内存机器退回
#   小容量（宁可抖动也不吃满内存），大内存机器可覆盖全部标的。
_FACTOR_LRU_MIN = 128
_FACTOR_LRU_MAX = 8192
_FACTOR_LRU_BUDGET_RATIO = 0.10
_FACTOR_FRAME_BYTES = 180 * 1024
# mtime 新鲜度检查的最小间隔（秒）：Windows 上单次 stat() 约 0.18 ms，
# 是 LRU 命中总成本（0.185 ms）的 99%，不能每次命中都 stat。
_FACTOR_MTIME_TTL = 2.0


@functools.lru_cache(maxsize=1)
def factor_lru_capacity() -> int:
    """按可用内存自适应计算因子 LRU 容量（进程内只算一次）。

    判定依据是**可用内存**而非标的数：单票帧大小基本恒定，容量直接由
    「可用内存 × 10% ÷ 单帧占用」得出，再用 ``[_FACTOR_LRU_MIN, _FACTOR_LRU_MAX]``
    夹紧。标的数只作为天然上界（槽位多于标的数纯属浪费内存）。
    """
    try:
        available = psutil.virtual_memory().available
    # 兜底理由：容量探测失败时退回保守下限，不应影响读取本身
    except Exception:  # noqa: BLE001
        return _FACTOR_LRU_MIN
    budget = available * _FACTOR_LRU_BUDGET_RATIO
    return max(_FACTOR_LRU_MIN, min(_FACTOR_LRU_MAX, int(budget // _FACTOR_FRAME_BYTES)))


_META_SCHEMA = {
    'ts_code': pl.Utf8,
    'data_type': pl.Utf8,
    'market': pl.Utf8,
    'rows': pl.Int64,
    'start': pl.Date,
    'end': pl.Date,
    'built_at': pl.Datetime,
    'file_size': pl.Int64,
    'version': pl.Int64,
    # 是否由整文件构建（True 表示覆盖该标的在通达信里的全部历史）
    'full': pl.Boolean,
    # 构建时源 .day 文件的 mtime，用于判断源端是否已更新
    'source_mtime_ns': pl.Int64,
    # 源 .day 文件的**首行日期**（TDX 起点）。``start < source_start`` 说明该文件
    # 含早于 TDX 起点的行（一次性外部导入），即混合来源，不能算作纯 TDX 产物。
    # 与 ``source_mtime_ns`` 不同：后者只记源文件 mtime，与行来源无关。
    'source_start': pl.Date,
}

_LOCK = threading.RLock()
_QUOTE_STORE_CACHE: Dict[str, LocalQuoteStore] = {}
_FACTOR_STORE_CACHE: Dict[str, LocalFactorStore] = {}


def _data_settings(config: Any) -> Any:
    return getattr(config, 'data', None)


def local_store_enabled(config: Any) -> bool:
    """配置是否启用本地列存。

    仅接受真正的布尔 True：轻量测试配置（SimpleNamespace/MagicMock）缺省关闭，
    避免测试误读仓库里真实构建的列存。
    """
    return getattr(_data_settings(config), 'local_store_enabled', False) is True


def remote_database_enabled(config: Any) -> bool:
    """是否允许读侧回退远程 MySQL（缺字段即不读库）。

    ``DataSettings`` 默认 False；配置对象缺该字段（轻量测试配置、历史脚本）
    同样按 False 处理——未显式声明就不读库，避免静默回退到停滞的 MySQL 镜像。
    """
    settings = _data_settings(config)
    return getattr(settings, 'remote_database_fallback', False) is True


def resolve_store_root(config: Any) -> Path:
    """解析本地列存根目录（相对路径以项目根为基准）。

    实现已收口到 ``src.data.local_store.paths``；此处保留同名入口以兼容
    ``from src.data.local_store.store import resolve_store_root`` 的既有调用方。
    """
    return _resolve_store_root(config)


def read_parquet_frame(
    path: Path | str, columns: Iterable[str] | None = None,
) -> pl.DataFrame:
    """本地 Parquet 的统一只读入口（越层读取不再各自调 ``pl.read_parquet``）。

    只做路径归一与列裁剪，异常语义与原调用保持一致（OSError / PolarsError
    原样抛出，由调用方决定告警或降级）；缺文件判定也交给调用方，避免这里
    把「文件不存在」与「读取失败」混成同一种返回。
    """
    return pl.read_parquet(
        Path(path), columns=list(columns) if columns is not None else None)


def _as_date(value: Any) -> date | None:
    """委托统一真源 ``src.utils.dates.as_date``（含整数 YYYYMMDD / 斜杠 / NaT 归一）。"""
    return as_date(value)


def market_of(ts_code: str) -> str:
    """从标准 ts_code 取市场目录（sh/sz/bj）。"""
    suffix = ts_code.rsplit('.', 1)[-1].lower() if '.' in ts_code else ''
    return suffix if suffix in {'sh', 'sz', 'bj'} else 'sz'


def _row_keys(frame: pl.DataFrame) -> list[str]:
    """分片合并/去重用的行键：标准行情帧用 ``(ts_code, date)``。

    单标的最小帧（测试夹具、个别导入片段）没有 ``ts_code`` 列时退化为 ``date``，
    与写侧的键保持一致，避免同一份数据在不同环节按不同键去重。
    """
    return ['ts_code', 'date'] if 'ts_code' in frame.columns else ['date']


def _sha256_file(path: Path, chunk: int = 1 << 20) -> str:
    """流式算文件 sha256（侧车登记用；不整文件进内存）。"""
    digest = hashlib.sha256()
    with open(path, 'rb') as handle:
        for block in iter(lambda: handle.read(chunk), b''):
            digest.update(block)
    return digest.hexdigest()


def _parquet_date_stats(path: Path) -> tuple[int, date | None, date | None]:
    """统计单个分片的行数与 ``date`` 列首末值；文件缺失返回 ``(0, None, None)``。

    损坏的 parquet 原样抛 ``PolarsError``（与单文件读取同口径），由调用方
    决定告警或中断，不在这里吞成「没有数据」。
    """
    if not path.is_file():
        return 0, None, None
    agg = pl.scan_parquet(str(path)).select([
        pl.len().alias('rows'),
        pl.col('date').min().alias('start'),
        pl.col('date').max().alias('end'),
    ]).collect()
    rows = int(agg['rows'][0])
    if rows == 0:
        return 0, None, None
    return rows, _as_date(agg['start'][0]), _as_date(agg['end'][0])


@dataclass(frozen=True)
class Coverage:
    """单标的的本地覆盖度。"""

    ts_code: str
    data_type: str
    rows: int
    start: date
    end: date
    built_at: datetime | None
    full: bool = True
    source_mtime_ns: int | None = None
    source_start: date | None = None

    def is_mixed_source(self) -> bool:
        """是否混合来源：本地起点早于源 ``.day`` 首行，说明存在非 TDX 行。"""
        return self.source_start is not None and self.start < self.source_start


class LocalQuoteStore:
    """日线行情本地列存（读写）。"""

    def __init__(self, root: Path | str, enabled: bool = True,
                 factor_store: LocalFactorStore | None = None) -> None:
        self.root = Path(root)
        self.enabled = bool(enabled)
        # 因子快照才是复权口径的唯一可信来源；行情文件里的 qfq/hfq 只是
        # 构建时点的副本。未显式注入时按同一根目录惰性创建。
        self.factor_store = factor_store
        self._meta: Dict[tuple[str, str], dict[str, Any]] = {}
        self._meta_mtime: int | None = None
        self._meta_missing_warned = False
        self._layout_cache: tuple[int | None, str] | None = None
        self._lock = threading.RLock()

    def factor_snapshot_store(self) -> LocalFactorStore:
        """返回因子快照读取器（未注入时按同一根目录惰性创建）。"""
        if self.factor_store is None:
            self.factor_store = LocalFactorStore(self.root, enabled=self.enabled)
        return self.factor_store

    # ------------------------------------------------------------------
    # 路径
    # ------------------------------------------------------------------
    @property
    def meta_path(self) -> Path:
        return self.root / 'meta' / 'daily_index.parquet'

    @property
    def state_path(self) -> Path:
        return self.root / 'meta' / 'state.json'

    def quote_path(self, data_type: str, ts_code: str) -> Path:
        """旧布局（``flat_v1``）单文件路径；新布局读取见 :meth:`read_paths`。"""
        return self.root / 'quotes' / data_type / market_of(ts_code) / f'{ts_code}.parquet'

    def kind_ledger_path(self, data_type: str) -> Path:
        """kind 级台账 ``quotes/<kind>/ledger.json``。"""
        return _kind_ledger_path(self.root, data_type)

    @property
    def layout_meta_path(self) -> Path:
        """布局开关文件 ``meta/layout.json``（缺失即旧布局）。"""
        return self.root / LAYOUT_META_RELPATH

    def quotes_layout(self) -> str:
        """当前行情布局（按开关文件 mtime 缓存；非法取值抛 ``LayoutConfigError``）。"""
        try:
            mtime = self.layout_meta_path.stat().st_mtime_ns
        except OSError:
            mtime = None
        with self._lock:
            if self._layout_cache is not None and self._layout_cache[0] == mtime:
                return self._layout_cache[1]
        layout = _quotes_layout(self.root)
        with self._lock:
            self._layout_cache = (mtime, layout)
        return layout

    def quote_dir(self, data_type: str, ts_code: str) -> Path:
        """新布局（``sharded_v1``）单标的目录：``quotes/<kind>/<market>/<ts_code>/``。"""
        return self.root / 'quotes' / data_type / market_of(ts_code) / ts_code

    def history_path(self, data_type: str, ts_code: str) -> Path:
        """新布局压实段 ``history.parquet``（[首行, compacted_through]）。"""
        return self.quote_dir(data_type, ts_code) / QUOTE_HISTORY_NAME

    def current_shard_path(
        self, data_type: str, ts_code: str, shard_day: date,
    ) -> Path:
        """新布局增量段分片路径 ``current_YYYYMMDD.parquet``（日期 = 分片数据末日）。"""
        return self.quote_dir(data_type, ts_code) / _current_shard_name(shard_day)

    def current_shards(self, data_type: str, ts_code: str) -> tuple[Path, ...]:
        """列出该标的全部 ``current`` 分片，按**解析出的日期**升序。

        命名解析不出日期直接抛 ``ShardNameError``：退回字符串序会在命名变形时
        静默算错同日取值（谁压住谁），比缺数据更难发现。目录里任何
        ``current*.parquet`` 都按分片看待，非 ``current_YYYYMMDD`` 一律报错，
        不会被当成「不存在」而漏读。目录不存在返回空元组。
        """
        directory = self.quote_dir(data_type, ts_code)
        if not directory.is_dir():
            return ()
        found = [
            (_current_shard_date(path.name), path)
            for path in directory.glob('current*.parquet')
        ]
        return tuple(path for _, path in sorted(found, key=lambda item: item[0]))

    def index_path(self, data_type: str, ts_code: str) -> Path:
        """新布局侧车 ``index.json``（两段 rows/bytes/sha256/date_range）。"""
        return self.quote_dir(data_type, ts_code) / QUOTE_INDEX_NAME

    def read_paths(self, data_type: str, ts_code: str) -> tuple[Path, ...]:
        """读侧路径分流：旧布局单个文件，新布局 ``history`` + 若干 ``current`` 分片。

        ``history`` 固定排第一；``current`` 分片按**解析出的日期**升序追加，
        合并时同名日期取排在后面的分片（即更晚写的那一片）。没有分片时只返回
        ``history`` 一段，不伪造带日期的空路径。
        """
        if self.quotes_layout() == QUOTES_LAYOUT_SHARDED:
            return (self.history_path(data_type, ts_code),
                    *self.current_shards(data_type, ts_code))
        return (self.quote_path(data_type, ts_code),)

    def _read_current_shards(
        self, data_type: str, ts_code: str,
    ) -> pl.DataFrame:
        """只读 ``current`` 分片并按日期升序合并（同日 ``keep='last'``）。"""
        paths = self.current_shards(data_type, ts_code)
        frames = [pl.read_parquet(path) for path in paths]
        if not frames:
            return pl.DataFrame()
        frame = frames[0]
        if len(frames) > 1:
            for other in frames[1:]:
                if other.columns != frame.columns:
                    raise ValueError(
                        f'行情分片列不一致: {paths[0]} 列={frame.columns}，'
                        f'另一分片列={other.columns}；不做静默对齐')
            frame = pl.concat(frames, how='vertical').unique(
                subset=_row_keys(frame), keep='last', maintain_order=True)
            frame = frame.sort('date')
        return frame

    def _read_shards(
        self, data_type: str, ts_code: str, start: Any = None, end: Any = None,
    ) -> pl.DataFrame:
        """合并读取 :meth:`read_paths` 的全部分片并按区间裁剪。

        合并口径：``history`` 在前、``current`` 分片按解析出的日期升序在后，
        ``unique(subset=['ts_code','date'], keep='last')`` 让同日取后写者
        （``current`` 即源端最新值）。压实中断（``history`` 已并入某月、
        ``current`` 尚未清理）时两段会有重叠行，去重后结果与压实完成态逐值
        一致，因此读侧不依赖压实是否成功。

        输出与旧单文件读取一致：列顺序取首个分片（各分片列名/顺序不一致直接
        报错，不做静默对齐），行按 ``date`` 升序。缺失文件仍由首个路径的
        ``read_parquet`` 抛错，不在这里改判缺失语义；损坏分片原样抛
        ``PolarsError``；空分片按 0 行参与合并。
        """
        paths = self.read_paths(data_type, ts_code)
        frames = [pl.read_parquet(path) for path in paths if path.is_file()]
        if not frames:
            return pl.read_parquet(paths[0])
        frame = frames[0]
        if len(frames) > 1:
            for other in frames[1:]:
                if other.columns != frame.columns:
                    raise ValueError(
                        f'行情分片列不一致: {paths[0]} 列={frame.columns}，'
                        f'另一分片列={other.columns}；不做静默对齐')
            frame = pl.concat(frames, how='vertical').unique(
                subset=_row_keys(frame), keep='last', maintain_order=True)
            frame = frame.sort('date')
        start_dt = _as_date(start)
        end_dt = _as_date(end)
        if start_dt is not None:
            frame = frame.filter(pl.col('date') >= start_dt)
        if end_dt is not None:
            frame = frame.filter(pl.col('date') <= end_dt)
        return frame

    def shard_metrics(self, data_type: str, ts_code: str) -> dict[str, Any] | None:
        """两段式布局的两个可观测指标；旧布局返回 ``None``。

        - ``compact_lag_days``：``current`` 最新日与 ``history`` 最新日之差
          （天）。正数 = 尚有未压实的天数；任一段为空/缺失为 ``None``。
        - ``pending_compact_rows``：``current`` 中晚于 ``history`` 末日的行数
          （= 相对上次压实新增、待并入 ``history`` 的行）；无 ``history`` 时
          等于 ``current`` 行数。

        另回带 ``history_rows`` / ``current_rows`` / ``history_end`` /
        ``current_end`` 供排障。指标直接扫 parquet 统计，不依赖 ``index.json``
        （侧车只是写侧台账，缺失不影响读与判定）。
        """
        if self.quotes_layout() != QUOTES_LAYOUT_SHARDED:
            return None
        history = self.history_path(data_type, ts_code)
        history_rows, _history_start, history_end = _parquet_date_stats(history)
        current_shards = self.current_shards(data_type, ts_code)
        current_rows = 0
        current_end = None
        for shard in current_shards:
            rows, _start, end = _parquet_date_stats(shard)
            current_rows += rows
            if end is not None and (current_end is None or end > current_end):
                current_end = end
        compact_lag_days = None
        if history_end is not None and current_end is not None:
            compact_lag_days = (current_end - history_end).days
        pending = 0
        if history_end is not None:
            for shard in current_shards:
                pending += int(pl.scan_parquet(str(shard)).filter(
                    pl.col('date') > history_end).select(pl.len()).collect()[0, 0])
        else:
            pending = current_rows
        return {
            'data_type': data_type,
            'ts_code': ts_code,
            'history_rows': history_rows,
            'current_rows': current_rows,
            'history_end': history_end,
            'current_end': current_end,
            'compact_lag_days': compact_lag_days,
            'pending_compact_rows': pending,
        }

    def exists(self) -> bool:
        return self.root.is_dir()

    # ------------------------------------------------------------------
    # 元数据
    # ------------------------------------------------------------------
    def _load_meta(self) -> Dict[tuple[str, str], dict[str, Any]]:
        """加载覆盖度元数据（按 mtime 失效）。"""
        if not self.meta_path.exists():
            # 不能清空内存：write_daily 逐标的调用本函数，元数据文件尚未落盘时
            # 清空会把前几个标的的条目丢掉（首次构建即触发）。
            # 但根目录已存在、元数据却缺席，说明构建未收尾或路径不对，必须留痕。
            if self.root.is_dir() and not self._meta_missing_warned:
                logger.warning(
                    f'[local-store] 覆盖度元数据不存在: {self.meta_path}；'
                    f'根目录 {self.root} 存在但缺少 meta/daily_index.parquet，'
                    '本进程内所有 coverage 判定都会返回 None')
                self._meta_missing_warned = True
            self._meta_mtime = None
            return self._meta
        mtime = self.meta_path.stat().st_mtime_ns
        with self._lock:
            if self._meta_mtime == mtime:
                return self._meta
            frame = pl.read_parquet(self.meta_path)
            self._meta = {
                (row['data_type'], row['ts_code']): row
                for row in frame.to_dicts()
            }
            self._meta_mtime = mtime
            return self._meta

    def coverage(self, data_type: str, ts_code: str) -> Coverage | None:
        """返回单标的覆盖度；未构建返回 None。"""
        if not self.enabled:
            return None
        row = self._load_meta().get((data_type, ts_code))
        if not row:
            return None
        return Coverage(
            ts_code=ts_code,
            data_type=data_type,
            rows=int(row['rows']),
            start=_as_date(row['start']) or date.min,
            end=_as_date(row['end']) or date.min,
            built_at=row.get('built_at'),
            full=bool(row.get('full', True)),
            source_mtime_ns=row.get('source_mtime_ns'),
            source_start=_as_date(row.get('source_start')),
        )

    def covers(self, data_type: str, ts_code: str, start: Any, end: Any) -> bool:
        """判断本地存量是否覆盖请求区间。

        前缀必须完整；尾部允许 ``_GAP_TOLERANCE_DAYS`` 的节假日容差。
        """
        cov = self.coverage(data_type, ts_code)
        if cov is None:
            return False
        start_dt = _as_date(start)
        end_dt = _as_date(end)
        # 请求区间必须与存量有交集
        if start_dt is not None and cov.end < start_dt:
            return False
        if end_dt is not None and cov.start > end_dt:
            return False
        # 只有"整文件构建"过的标的才允许请求早于存量起点；
        # 否则说明该标的由 --since 增量首次写入，前缀缺失，需要回退 TDX。
        return not (not cov.full and start_dt is not None and cov.start > start_dt)

    def is_stale(self, data_type: str, ts_code: str, source_path: Path | None) -> bool:
        """源 ``.day`` 文件内容是否比本地存量更新。

        以**内容级末行日期**为准：只读源文件首尾各 32 字节，末行日期晚于
        本地 ``end`` 即判落后；mtime 仅在源文件无法解析时作兜底。这样即使
        同步工具保留了旧 mtime，也不会静默停在旧日期。
        """
        if source_path is None or not source_path.exists():
            return False
        cov = self.coverage(data_type, ts_code)
        if cov is None:
            return True
        from src.data.tdx_day_parser import read_first_last_trade_date  # noqa: PLC0415

        _, source_last = read_first_last_trade_date(source_path)
        if source_last is not None:
            return source_last > cov.end
        if cov.source_mtime_ns is None:
            return False
        try:
            return source_path.stat().st_mtime_ns > int(cov.source_mtime_ns)
        except OSError:
            return False

    def rescan_meta(self, tdx_path: Path | None = None) -> dict[str, Any]:
        """从 ``quotes/`` 现有 Parquet 重建覆盖度元数据。

        元数据文件被误覆盖/丢失时使用：逐文件读 ``date`` 列的 min/max 与
        行数，不重算行情；给了 ``tdx_path`` 时顺带对比源文件首日，判断
        ``full`` 并记录源 mtime。返回按类型统计的数量。
        """
        from src.data.tdx_day_parser import read_first_last_trade_date  # noqa: PLC0415

        quote_dir = self.root / 'quotes'
        rebuilt: Dict[tuple[str, str], dict[str, Any]] = {}
        by_type: Dict[str, int] = {}
        if not quote_dir.is_dir():
            logger.warning(f'[local-store] 列存目录不存在，无法重建元数据: {quote_dir}')
            return {'total': 0, 'by_type': {}}

        for kind_dir in sorted(p for p in quote_dir.iterdir() if p.is_dir()):
            data_type = kind_dir.name
            for market_dir in sorted(p for p in kind_dir.iterdir() if p.is_dir()):
                market = market_dir.name
                for path in sorted(market_dir.glob('*.parquet')):
                    ts_code = path.stem
                    try:
                        agg = pl.scan_parquet(str(path)).select([
                            pl.len().alias('rows'),
                            pl.col('date').min().alias('start'),
                            pl.col('date').max().alias('end'),
                        ]).collect()
                    except (OSError, pl.exceptions.PolarsError) as exc:
                        logger.warning(f'[local-store] 元数据重建跳过 {path}: {exc}')
                        continue
                    if agg.is_empty() or int(agg['rows'][0]) == 0:
                        continue
                    start = _as_date(agg['start'][0])
                    end = _as_date(agg['end'][0])
                    if start is None or end is None:
                        continue
                    full = True
                    source_mtime_ns = None
                    source_start = None
                    if tdx_path is not None:
                        source = tdx_path / market / 'lday' / f'{market}{ts_code.split(".")[0]}.day'
                        if source.exists():
                            source_mtime_ns = source.stat().st_mtime_ns
                            source_first, _ = read_first_last_trade_date(source)
                            if source_first is not None:
                                source_start = source_first
                                full = start <= source_first
                    rebuilt[(data_type, ts_code)] = {
                        'ts_code': ts_code,
                        'data_type': data_type,
                        'market': market_of(ts_code),
                        'rows': int(agg['rows'][0]),
                        'start': start,
                        'end': end,
                        'built_at': datetime.now(),
                        'file_size': path.stat().st_size,
                        'version': STORE_VERSION,
                        'full': full,
                        'source_mtime_ns': source_mtime_ns,
                        'source_start': source_start,
                    }
                    by_type[data_type] = by_type.get(data_type, 0) + 1

        with self._lock:
            self._meta = rebuilt
            # 让 flush_meta 内的惰性加载认为内存已是磁盘最新版本，避免把重建结果覆盖回旧文件。
            self._meta_mtime = (
                self.meta_path.stat().st_mtime_ns if self.meta_path.exists() else None)
        self.flush_meta()
        logger.info(f'[local-store] 覆盖度元数据重建完成: {len(rebuilt)} 个文件 / {by_type}')
        return {'total': len(rebuilt), 'by_type': by_type}

    def codes(self, data_type: str = 'stock') -> list[str]:
        """返回该资产类型下已构建的全部 ts_code（升序）。"""
        if not self.enabled:
            return []
        return sorted(code for (kind, code) in self._load_meta() if kind == data_type)

    def stats(self) -> dict[str, Any]:
        """汇总列存规模（供 CLI 与可观测性使用）。"""
        meta = self._load_meta()
        quote_dir = self.root / 'quotes'
        # 逐 kind 走布局助手：深度随 meta/layout.json 变化，不再整树 rglob
        # （新布局下同一标的目录内 history 与 current 两个文件，整树递归会把
        # 「两段」误当「两只」，且与标的数口径混在一起）。空库按 0 计。
        files: list[Path] = []
        if quote_dir.is_dir():
            for kind_dir in sorted(p for p in quote_dir.iterdir() if p.is_dir()):
                files.extend(quote_kind_files(
                    self.root, kind_dir.name, min_files=0,
                    context=f'stats quotes/{kind_dir.name}'))
        by_type: Dict[str, int] = {}
        for (data_type, _code) in meta:
            by_type[data_type] = by_type.get(data_type, 0) + 1
        return {
            'root': str(self.root),
            'symbols': len(meta),
            'by_type': by_type,
            'rows': sum(int(r['rows']) for r in meta.values()),
            'files': len(files),
            'disk_bytes': sum(f.stat().st_size for f in files) if files else 0,
            'meta_path': str(self.meta_path),
        }

    # ------------------------------------------------------------------
    # 读取
    # ------------------------------------------------------------------
    def read_daily(self, data_type: str, ts_code: str, start: Any, end: Any,
                   frequency: str = '1d') -> pl.DataFrame | None:
        """按区间读取日线；预期为空返回 None，理应存在却读不到则抛错。

        缺失分级见 :mod:`src.data.local_store.expectation`：未上市 / 已退市 /
        请求区间与已构建覆盖区间无交集 → ``warn`` + ``None``（调用方回退 TDX）；
        上市期内且 ``daily_index`` 声明有覆盖 → 抛 ``MissingLocalDataError``，
        不再让路径写错或搬迁漏改静默变成「该标的没数据」。
        """
        if not self.enabled or frequency != '1d':
            return None
        paths = self.read_paths(data_type, ts_code)
        # 先查文件再查覆盖度：路径整体写错时 daily_index 也读不到，
        # 若先判 covers() 会直接返回 None，把故障伪装成「未构建」。
        # 旧布局只有一个路径，取到的就是它，行为与分流前逐值一致。
        check_quote_file(
            next((p for p in paths if p.is_file()), paths[0]),
            store_root=self.root, data_type=data_type,
            ts_code=ts_code, start=start, end=end)
        if not self.covers(data_type, ts_code, start, end):
            return None

        frame = self._read_shards(data_type, ts_code, start, end)
        if frame.is_empty():
            # 文件在、覆盖度也说得通，但区间内一行没有：只可能是停牌或数据缺口。
            # 停牌不在文件级缺失判定里（停牌期间文件仍在），故此处只告警不抛错。
            logger.warning(
                f"[local-store] 区间内无行情行（停牌或缺口）: {paths[0]} "
                f'{start}~{end}；调用方按空数据处理')
            return None
        return _overlay_factor_snapshot(frame, ts_code, self.factor_snapshot_store())

    def read_file(self, data_type: str, ts_code: str,
                  with_factors: bool = False) -> pl.DataFrame | None:
        """直接读整份存量文件（不做覆盖度判断，供增量合并使用）。

        ``with_factors=True`` 时用因子快照覆盖内嵌副本；纯扫描场景（流动性
        筛选、日期序列、增量合并比对）保持默认 False，避免为每只标的都做
        一次因子查询。

        文件缺失时按 ``daily_index`` / 上市状态分级：预期为空记 ``debug`` 后
        返回 None；``daily_index`` 声明有覆盖却读不到则抛 ``MissingLocalDataError``。
        根目录不存在按「尚未构建」处理（首次构建本就如此），但会留一条 ``warn``，
        避免路径写错时整条采集链路无声跑空。
        """
        paths = self.read_paths(data_type, ts_code)
        primary = next((p for p in paths if p.is_file()), paths[0])
        if not primary.is_file():
            # 批量扫描场景，预期为空的逐票告警会淹没日志，故降为 debug；
            # 「理应存在」仍然抛错。
            check_quote_file(
                primary, store_root=self.root, data_type=data_type,
                ts_code=ts_code, quiet=True, require_root=False)
            return None
        frame = self._read_shards(data_type, ts_code)
        if not with_factors:
            return frame
        return _overlay_factor_snapshot(frame, ts_code, self.factor_snapshot_store())

    def read_daily_batch(self, data_type: str, codes: list[str], start: Any, end: Any,
                         frequency: str = '1d') -> dict[str, pl.DataFrame]:
        """批量读取（一次调用内完成多票切片，供组合回测/横截面使用）。

        缺失标的仍不进返回值，但会汇总成一条 ``warn``，避免横截面样本在
        无声中缩小（此前缺失标的既不进 dict 也不留痕）。
        """
        out: dict[str, pl.DataFrame] = {}
        missing: list[str] = []
        for code in codes:
            frame = self.read_daily(data_type, code, start, end, frequency)
            if frame is not None and not frame.is_empty():
                out[code] = frame
            else:
                missing.append(code)
        if missing:
            logger.warning(
                f'[local-store] {data_type} 批量读取 {len(missing)}/{len(codes)} 只无数据'
                f'（含预期为空；明细见上方的分级日志）: {missing[:5]}')
        return out

    # ------------------------------------------------------------------
    # 写入（构建器调用，原子替换）
    # ------------------------------------------------------------------
    def write_daily(self, data_type: str, ts_code: str, frame: pl.DataFrame,
                    full: bool = True, source_mtime_ns: int | None = None,
                    source_start: date | None = None,
                    allow_extra_columns: bool = False) -> int:
        """写入单标的行情并刷新元数据，返回写入行数。

        ``full=False`` 表示这是增量片段（前缀不完整），此时 ``covers`` 会对
        早于存量起点的请求返回 False，强制回退通达信，避免残缺前缀被当完整数据。

        ``source_start`` 为源 ``.day`` 首行日期；写入值早于它即说明该文件含
        非 TDX 行（混合来源），供下游按 ``Coverage.is_mixed_source`` 判定。

        正式库写入前校验行情 schema（列集合 / 顺序 / dtype）；确需额外列的
        调用点显式传 ``allow_extra_columns=True`` 并在调用处写明理由。

        布局开关为 ``sharded_v1`` 时走 :meth:`_write_daily_sharded`（只写当日
        增量到 ``current`` 分片）；开关缺失（``flat_v1``）时行为与本函数原有实现
        逐值一致：整份重写单文件。
        """
        if frame.is_empty():
            return 0
        if self.quotes_layout() == QUOTES_LAYOUT_SHARDED:
            return self._write_daily_sharded(
                data_type, ts_code, frame, full=full,
                source_mtime_ns=source_mtime_ns, source_start=source_start,
                allow_extra_columns=allow_extra_columns)
        path = self.quote_path(data_type, ts_code)
        assert_formal_quote_schema(
            path, frame, allow_extra_columns=allow_extra_columns)
        write_parquet_atomic(
            frame.sort('date'), path, compression='zstd',
            compression_level=3, statistics=True,
            allow_extra_columns=allow_extra_columns)

        rows = frame.height
        first = frame['date'].min()
        last = frame['date'].max()
        # 必须先加载既有元数据再更新，否则只写本次涉及的标的会把其他条目清空。
        self._load_meta()
        with self._lock:
            self._meta[(data_type, ts_code)] = {
                'ts_code': ts_code,
                'data_type': data_type,
                'market': market_of(ts_code),
                'rows': rows,
                'start': first,
                'end': last,
                'built_at': datetime.now(),
                'file_size': path.stat().st_size,
                'version': STORE_VERSION,
                'full': full,
                'source_mtime_ns': source_mtime_ns,
                'source_start': source_start,
            }
        return rows

    # ------------------------------------------------------------------
    # kind 级台账（每 kind 一份，替代逐件 <ts_code>.manifest.json 的记账）
    # ------------------------------------------------------------------
    def build_kind_ledger(
        self, data_type: str,
        updates: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """构建 kind 级台账载荷（只读，不落盘）：各标的最新日期/行数/sha256/mtime。

        ``updates`` 是调用方已知的写盘事实（``{ts_code: {last_date, rows, bytes,
        sha256, mtime_ns}}``，缺项按磁盘补）；上一版台账条目 ``(bytes, mtime_ns)``
        与磁盘一致时整条复用（与 ``_shard_entry`` 同口径），避免每天全库重哈希。
        台账是派生记账，读侧不依赖它；两段式布局另行接线，这里直接跳过。
        """
        if self.quotes_layout() == QUOTES_LAYOUT_SHARDED:
            return {'schema': 'quote_kind_ledger_v1', 'data_type': data_type,
                    'reason': 'sharded_layout_unsupported', 'symbols': {}}
        updates = updates or {}
        previous = self._read_kind_ledger(self.kind_ledger_path(data_type))
        prev_symbols = previous.get('symbols')
        prev_symbols = prev_symbols if isinstance(prev_symbols, dict) else {}
        base = quotes_kind_dir(self.root, data_type)
        codes = sorted(p.stem for p in base.glob('*/*.parquet')) if base.is_dir() else []
        symbols: dict[str, dict[str, Any]] = {}
        for code in codes:
            entry = self._ledger_symbol_entry(
                data_type, code, prev_symbols.get(code), updates.get(code))
            if entry is not None:
                symbols[code] = entry
        return {'schema': 'quote_kind_ledger_v1', 'data_type': data_type,
                'symbols': symbols}

    def write_kind_ledger(
        self, data_type: str,
        updates: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """写 kind 级台账 ``quotes/<kind>/ledger.json``；内容未变时不重写（幂等）。"""
        payload = self.build_kind_ledger(data_type, updates)
        if payload.get('reason'):
            return {'changed': False, 'reason': payload['reason'], 'symbols': 0}
        path = self.kind_ledger_path(data_type)
        symbols = payload.get('symbols') or {}
        body = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)
        previous = self._read_kind_ledger(path)
        if previous:
            prev_body = json.dumps(
                {k: v for k, v in previous.items() if k != 'generated_at'},
                ensure_ascii=False, indent=2, sort_keys=True)
            if prev_body == body:
                return {'changed': False, 'symbols': len(symbols),
                        'path': path.name}
        payload['generated_at'] = datetime.now().isoformat(timespec='seconds')
        write_text_atomic(
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + '\n',
            path)
        logger.info(
            f'[local-store] kind 台账已写：{path.relative_to(self.root).as_posix()}'
            f'（{len(symbols)} 只）')
        return {'changed': True, 'symbols': len(symbols), 'path': path.name}

    @staticmethod
    def _read_kind_ledger(path: Path) -> dict[str, Any]:
        """读上一版 kind 台账；缺失/损坏按空处理（台账是派生记账，不是数据源）。"""
        try:
            payload = json.loads(path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return {}
        return payload if isinstance(payload, dict) else {}

    def _ledger_symbol_entry(
        self, data_type: str, code: str,
        previous: Any, update: Any,
    ) -> dict[str, Any] | None:
        """单标的台账条目：``(bytes, mtime_ns)`` 命中上一版即整条复用。"""
        path = self.quote_path(data_type, code)
        try:
            stat = path.stat()
        except OSError:
            return None
        base = {'path': path.relative_to(self.root).as_posix(),
                'bytes': stat.st_size, 'mtime_ns': stat.st_mtime_ns}
        if (isinstance(previous, dict) and previous.get('sha256')
                and previous.get('bytes') == stat.st_size
                and previous.get('mtime_ns') == stat.st_mtime_ns):
            return {**previous, **base}
        facts: dict[str, Any] = {}
        if (isinstance(update, dict) and update.get('sha256')
                and int(update.get('bytes') or -1) == stat.st_size):
            facts = {key: update[key] for key in ('rows', 'last_date', 'sha256')
                     if update.get(key) is not None}
        if 'sha256' not in facts:
            rows, _start, end = _parquet_date_stats(path)
            facts = {
                'rows': rows,
                'last_date': None if end is None else end.isoformat(),
                'sha256': _sha256_file(path),
            }
        return {**base, **facts}

    def _write_daily_sharded(
        self, data_type: str, ts_code: str, frame: pl.DataFrame, *,
        full: bool, source_mtime_ns: int | None, source_start: date | None,
        allow_extra_columns: bool,
    ) -> int:
        """两段式布局的当日增量写入：只把新增/变更行写进 ``current`` 分片。

        - ``history`` 只读、永不重写；传入帧里早于 ``history`` 末日的行不写入
          ``current``（改写压实段必须整只重压实，属压实器职责）。
        - 新增行 = 晚于「现有末行」的行；变更行 = 与 ``current`` 同日但逐值不同
          的行，按源为准覆盖（``(ts_code, date)`` 唯一，不产生重复行）。
        - 分片名日期取「本次覆盖末日」与「现有分片名最大日期」中的较大者：
          保证这一片在合并时排在最后，历史区间内的同日修正也能压住旧值。
        - 无新增/变更时一行不写、一个文件不动（幂等）。
        """
        history = self.history_path(data_type, ts_code)
        _history_rows, _history_start, history_end = _parquet_date_stats(history)
        existing_paths = self.current_shards(data_type, ts_code)
        existing = self._read_current_shards(data_type, ts_code)
        if not existing.is_empty():
            existing = existing.select(frame.columns)
        delta = self._delta_rows(frame, existing, history_end)
        if delta.is_empty():
            return 0
        shard_day = _as_date(delta['date'].max())
        name_days = [_current_shard_date(path.name) for path in existing_paths]
        if name_days:
            shard_day = max(shard_day, *name_days)
        target = self.current_shard_path(data_type, ts_code, shard_day)
        parts = [delta]
        if target.is_file():
            # 同名分片只增不丢：已有内容并进来，同日仍取本次（源）的值。
            parts.insert(0, pl.read_parquet(target).select(frame.columns))
        written = pl.concat(parts, how='vertical').unique(
            subset=_row_keys(frame), keep='last', maintain_order=True).sort('date')
        write_parquet_atomic(
            written, target, compression='zstd', compression_level=3,
            statistics=True, allow_extra_columns=allow_extra_columns)
        self._write_shard_index(data_type, ts_code)
        self._update_meta_sharded(
            data_type, ts_code, full=full, source_mtime_ns=source_mtime_ns,
            source_start=source_start)
        return delta.height

    def _delta_rows(
        self, frame: pl.DataFrame, existing: pl.DataFrame,
        history_end: date | None,
    ) -> pl.DataFrame:
        """本次真正要写入 ``current`` 的行：新增行 + 同日变更行（源为准）。

        逐列用 ``!=`` 比较（IEEE 精确，无任何容差），null 与有值互判为变更；
        两行都缺该列时不算变更。
        """
        cutoff = history_end
        if not existing.is_empty():
            current_end = _as_date(existing['date'].max())
            if current_end is not None and (cutoff is None or current_end > cutoff):
                cutoff = current_end
        keys = _row_keys(frame)
        parts: list[pl.DataFrame] = []
        compare = [c for c in frame.columns if c not in keys]
        if not existing.is_empty() and compare:
            joined = frame.join(
                existing, on=keys, how='inner', suffix='__prev')
            differs = pl.any_horizontal([
                (pl.col(c) != pl.col(f'{c}__prev')).fill_null(False)
                | (pl.col(c).is_null() != pl.col(f'{c}__prev').is_null())
                for c in compare])
            parts.append(joined.filter(differs).select(frame.columns))
        parts.append(
            frame if cutoff is None else frame.filter(pl.col('date') > cutoff))
        return pl.concat(parts, how='vertical').unique(
            subset=keys, keep='last', maintain_order=True).sort('date')

    def _update_meta_sharded(
        self, data_type: str, ts_code: str, *, full: bool,
        source_mtime_ns: int | None, source_start: date | None,
    ) -> None:
        """按两段合并结果刷新覆盖度：``rows`` 去重、``file_size`` 为两段之和。

        ``history`` 是连续压实段 ``[首行, history_end]``，因此 ``current`` 中
        落在该区间的行数即重叠行数，减去它得到的去重行数是精确值。
        """
        history = self.history_path(data_type, ts_code)
        history_rows, history_start, history_end = _parquet_date_stats(history)
        shards = self.current_shards(data_type, ts_code)
        current = self._read_current_shards(data_type, ts_code)
        overlap = 0
        if history_end is not None and not current.is_empty():
            overlap = int(current.filter(pl.col('date') <= history_end).height)
        rows = history_rows + current.height - overlap
        starts = [history_start]
        ends = [history_end]
        if not current.is_empty():
            starts.append(_as_date(current['date'].min()))
            ends.append(_as_date(current['date'].max()))
        starts = [d for d in starts if d is not None]
        ends = [d for d in ends if d is not None]
        if not starts or not ends:
            return
        file_size = sum(
            path.stat().st_size for path in (history, *shards) if path.is_file())
        # 必须先加载既有元数据再更新，否则只写本次涉及的标的会把其他条目清空。
        self._load_meta()
        with self._lock:
            self._meta[(data_type, ts_code)] = {
                'ts_code': ts_code,
                'data_type': data_type,
                'market': market_of(ts_code),
                'rows': rows,
                'start': min(starts),
                'end': max(ends),
                'built_at': datetime.now(),
                'file_size': file_size,
                'version': STORE_VERSION,
                'full': full,
                'source_mtime_ns': source_mtime_ns,
                'source_start': source_start,
            }

    def _write_shard_index(self, data_type: str, ts_code: str) -> None:
        """写 ``index.json`` 侧车：与 ``history`` / ``current`` 分片一一对应。

        逐分片登记行数 / 字节 / sha256 / 日期范围 / dtype；文件
        ``(size, mtime_ns)`` 与上一版一致时整条复用，避免压实日把整段
        ``history`` 再哈希一遍。读侧不依赖本文件（缺失不影响读取）。
        """
        index_path = self.index_path(data_type, ts_code)
        previous = self._read_index_sidecar(index_path)
        history = self.history_path(data_type, ts_code)
        shards: dict[str, dict[str, Any]] = {}
        for shard in (history, *self.current_shards(data_type, ts_code)):
            if shard.is_file():
                shards[shard.name] = self._shard_entry(
                    shard, previous.get(shard.name))
        history_entry = shards.get(QUOTE_HISTORY_NAME)
        first = history_entry or next(iter(shards.values()), None)
        ranges = [entry['date_range'] for entry in shards.values()
                  if entry['date_range'][0] is not None]
        payload = {
            'schema': 'quote_shard_index_v1',
            'data_type': data_type,
            'ts_code': ts_code,
            'market': market_of(ts_code),
            'layout': QUOTES_LAYOUT_SHARDED,
            'generated_at': datetime.now().isoformat(timespec='seconds'),
            'compacted_through': (
                history_entry['date_range'][1] if history_entry else None),
            'rows': sum(int(entry['rows']) for entry in shards.values()),
            'date_range': [
                min(r[0] for r in ranges) if ranges else None,
                max(r[1] for r in ranges) if ranges else None,
            ],
            'columns': first['columns'] if first else [],
            'dtypes': first['dtypes'] if first else {},
            'shards': shards,
        }
        write_text_atomic(
            json.dumps(payload, ensure_ascii=False, indent=2), index_path)

    @staticmethod
    def _shard_entry(
        path: Path, previous: dict[str, Any] | None,
    ) -> dict[str, Any]:
        """单分片登记项；``(size, mtime_ns)`` 与上一版一致时整条复用。"""
        stat = path.stat()
        if (isinstance(previous, dict)
                and previous.get('bytes') == stat.st_size
                and previous.get('mtime_ns') == stat.st_mtime_ns
                and previous.get('sha256')
                and 'date_range' in previous):
            entry = dict(previous)
        else:
            rows, start, end = _parquet_date_stats(path)
            schema = pl.scan_parquet(str(path)).collect_schema()
            entry = {
                'rows': rows,
                'bytes': stat.st_size,
                'mtime_ns': stat.st_mtime_ns,
                'sha256': _sha256_file(path),
                'date_range': [
                    None if start is None else start.isoformat(),
                    None if end is None else end.isoformat(),
                ],
                'columns': list(schema.names()),
                'dtypes': {name: str(dtype) for name, dtype in schema.items()},
            }
        entry['role'] = (
            'history' if path.name == QUOTE_HISTORY_NAME else 'current')
        entry['path'] = path.name
        return entry

    @staticmethod
    def _read_index_sidecar(path: Path) -> dict[str, dict[str, Any]]:
        """读上一版 ``index.json`` 的分片登记；缺失/损坏按空处理。"""
        try:
            payload = json.loads(path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return {}
        if not isinstance(payload, dict):
            return {}
        shards = payload.get('shards')
        return shards if isinstance(shards, dict) else {}

    def rewrite_shard_index(self, data_type: str, ts_code: str) -> None:
        """按磁盘现有分片重写 ``index.json`` 侧车（压实器收尾用）。"""
        self._write_shard_index(data_type, ts_code)

    def refresh_coverage_sharded(self, data_type: str, ts_code: str) -> None:
        """按磁盘实况刷新两段合并覆盖度（只改内存，随 ``flush_meta`` 落盘）。

        压实只回收读放大，不改变 ``rows`` / ``start`` / ``end``；需要刷新的是
        ``file_size``（两段之和随分片删除而变小）与 ``built_at``。
        """
        cov = self.coverage(data_type, ts_code)
        self._update_meta_sharded(
            data_type, ts_code,
            full=True if cov is None else cov.full,
            source_mtime_ns=None if cov is None else cov.source_mtime_ns,
            source_start=None if cov is None else cov.source_start)

    def flush_meta(self) -> None:
        """把内存中的覆盖度元数据落盘。"""
        # 只在磁盘已有元数据时合并：文件不存在时 _load_meta 会把内存清空，
        # 导致首次构建（write_daily → flush_meta）写入的条目丢失。
        if self.meta_path.exists():
            self._load_meta()
        with self._lock:
            rows = list(self._meta.values())
        self.meta_path.parent.mkdir(parents=True, exist_ok=True)
        if not rows:
            if self.meta_path.exists():
                self.meta_path.unlink()
            return
        frame = pl.DataFrame(rows, schema_overrides=_META_SCHEMA).sort(
            ['data_type', 'ts_code'])
        write_parquet_atomic(frame, self.meta_path, compression='zstd',
                             statistics=True)
        self._write_meta_manifest(frame)

    def _write_meta_manifest(self, frame: pl.DataFrame) -> None:
        """为 ``meta/daily_index.parquet`` 落 manifest：行数 / 字节 / sha256 / 列。

        覆盖区间不登记 ``date_range``：本表 ``start`` 与 ``end`` 分两列，
        单一日期列表达不了「最早起始 ~ 最晚结束」，改用 ``coverage`` 记录。
        """
        manifest_path = self.meta_path.with_name('daily_index.manifest.json')
        payload = {
            'dataset': 'daily_index',
            'semantics': '逐标的覆盖度索引：行情首末交易日、行数与源 mtime，按 data_type 混装 stock/fund/index',
            'source': '扫 quotes/** 现有 parquet 的首末交易日与行数重建，不重算行情',
            'authority': '覆盖度口径以本表为准；行情本身以 quotes/** parquet 为准',
            'path': 'meta/daily_index.parquet',
            'produced_by': 'src/data/local_store/store.py::LocalQuoteStore.flush_meta',
            'generated_at': datetime.now().isoformat(timespec='seconds'),
            'rows': frame.height,
            'bytes': self.meta_path.stat().st_size,
            'sha256': hashlib.sha256(self.meta_path.read_bytes()).hexdigest(),
            'columns': list(frame.columns),
            'coverage': [str(frame['start'].min()), str(frame['end'].max())],
        }
        write_text_atomic(
            json.dumps(payload, ensure_ascii=False, indent=2), manifest_path)

    def write_state(self, payload: dict[str, Any]) -> None:
        """写构建状态（版本/时间/数据源），供排障与幂等判断。"""
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        payload = dict(payload)
        payload.setdefault('version', STORE_VERSION)
        payload.setdefault('updated_at', datetime.now().isoformat(timespec='seconds'))
        write_text_atomic(
            json.dumps(payload, ensure_ascii=False, indent=2), self.state_path)

    def read_state(self) -> dict[str, Any]:
        """读取构建状态；文件不存在属正常（首次构建），但根目录已存在时留痕。"""
        if not self.state_path.exists():
            if self.root.is_dir():
                logger.debug(
                    f'[local-store] 状态文件不存在: {self.state_path}；'
                    '若是既有列存，说明构建未收尾或路径不对')
            return {}
        try:
            return json.loads(self.state_path.read_text(encoding='utf-8'))
        except (OSError, ValueError) as exc:
            logger.warning(f'[local-store] 状态文件损坏，按空状态处理: {self.state_path}: {exc}')
            return {}


class LocalFactorStore:
    """复权因子与分红本地快照（只读）。

    因子快照按 ``(ts_code, trade_date)`` 升序落盘：读单票时用谓词扫描
    （parquet 行组统计可跳过无关块）+ 按可用内存自适应的 LRU，避免把千万行
    整表 ``partition_by`` 进内存；分红快照只有几万行，仍整表分组常驻。
    """

    _FACTOR_COLUMNS = ('trade_date', 'qfq_factor', 'hfq_factor')

    def __init__(self, root: Path | str, enabled: bool = True) -> None:
        self.root = Path(root)
        self.enabled = bool(enabled)
        self._factor_path = self.root / 'factors' / 'stock_adj_factor.parquet'
        self._dividend_path = self.root / 'factors' / 'stock_dividend.parquet'
        # 基金事件与因子单独成表（语义与个股不同，维护链路也不同）；
        # 读侧按代码回退到这两个文件，避免把基金混入个股 covered_codes 语义。
        self._fund_factor_path = self.root / 'factors' / 'fund_adj_factor.parquet'
        self._fund_dividend_path = self.root / 'factors' / 'fund_dividend.parquet'
        self._factor_cache: OrderedDict[str, pl.DataFrame | None] = OrderedDict()
        self._factor_lazy: pl.LazyFrame | None = None
        self._factor_file_mtime: int | None = None
        self._fund_factor_cache: OrderedDict[str, pl.DataFrame | None] = OrderedDict()
        self._fund_factor_lazy: pl.LazyFrame | None = None
        self._fund_factor_file_mtime: int | None = None
        self._dividend_rows: dict[str, pl.DataFrame] | None = None
        self._dividend_file_mtime: int | None = None
        self._fund_dividend_rows: dict[str, pl.DataFrame] | None = None
        self._fund_dividend_file_mtime: int | None = None
        # 快照文件 mtime 的 TTL 缓存：{路径: (检查时刻, mtime)}，避免每次命中都 stat()
        self._mtime_checks: dict[Path, tuple[float, int | None]] = {}
        self._lock = threading.RLock()

    @property
    def factor_path(self) -> Path:
        """因子快照文件路径（构建器用于原子替换）。"""
        return self._factor_path

    @property
    def dividend_path(self) -> Path:
        """分红快照文件路径。"""
        return self._dividend_path

    @property
    def fund_factor_path(self) -> Path:
        """基金因子快照文件路径（与个股因子分表存放）。"""
        return self._fund_factor_path

    def available(self) -> bool:
        return self.enabled and (
            self._factor_path.exists() or self._dividend_path.exists()
            or self._fund_factor_path.exists() or self._fund_dividend_path.exists())

    def _partition(self, path: Path, key: str) -> dict[str, pl.DataFrame]:
        """把整表按代码分组；文件缺失记 ``warn`` 后返回空表。

        不在这一层抛错：构建流程按「行情 → 分红 → 因子」分批产出，中途调用
        本函数时快照本来就可能尚未生成，抛错会让首次构建整体失败。是否致命
        由消费方判断——``DataManager.get_dividends`` 与回测撮合层在文件缺失
        时会显式抛 ``MissingLocalDataError``。
        """
        if not path.exists():
            logger.warning(
                f'[local-store] 快照文件不存在，按空表返回: {path}；'
                f'根目录 {self.root} 已启用（构建未完成或路径不对）')
            return {}
        frame = pl.read_parquet(path)
        if frame.is_empty() or key not in frame.columns:
            return {}
        return {str(group[key][0]): group for group in frame.partition_by(key, maintain_order=True)}

    def _load_dividends(self) -> dict[str, pl.DataFrame]:
        """个股分红快照按 mtime 失效：跨进程重建后无需调用 ``invalidate``。"""
        path = self._dividend_path
        file_mtime = self._cached_mtime(path)
        with self._lock:
            if (self._dividend_rows is None
                    or self._dividend_file_mtime != file_mtime):
                self._dividend_rows = (self._partition(path, 'ts_code')
                                       if file_mtime is not None else {})
                self._dividend_file_mtime = file_mtime
            return self._dividend_rows

    def _load_fund_dividends(self) -> dict[str, pl.DataFrame]:
        path = self._fund_dividend_path
        file_mtime = self._cached_mtime(path)
        with self._lock:
            if (self._fund_dividend_rows is None
                    or self._fund_dividend_file_mtime != file_mtime):
                self._fund_dividend_rows = (self._partition(path, 'ts_code')
                                            if file_mtime is not None else {})
                self._fund_dividend_file_mtime = file_mtime
            return self._fund_dividend_rows

    def _cached_mtime(self, path: Path) -> int | None:
        """读取快照文件 mtime（同一路径每 ``_FACTOR_MTIME_TTL`` 秒最多 stat 一次）。

        命中路径上的 ``stat()`` 在 Windows 上约 0.18 ms，占单次命中总成本
        （0.185 ms）的 99%；全市场遍历 5,818 只时等于白花 1 s 以上。快照重建
        是低频事件，且同进程重建会在写完时调用 :meth:`invalidate`，这里的
        TTL 只是跨进程重建时的兜底。文件不存在返回 None。
        """
        now = time.monotonic()
        cached = self._mtime_checks.get(path)
        if cached is not None and now - cached[0] < _FACTOR_MTIME_TTL:
            return cached[1]
        try:
            mtime: int | None = path.stat().st_mtime_ns
        except OSError:
            mtime = None
        self._mtime_checks[path] = (now, mtime)
        return mtime

    def invalidate(self) -> None:
        """丢弃全部快照内存视图（快照被同进程重建后立即调用）。

        只清实例内缓存，不动磁盘文件；下次读取会重新 stat 并重建 LazyFrame。
        """
        with self._lock:
            self._mtime_checks.clear()
            self._factor_cache.clear()
            self._factor_lazy = None
            self._factor_file_mtime = None
            self._fund_factor_cache.clear()
            self._fund_factor_lazy = None
            self._fund_factor_file_mtime = None
            self._dividend_rows = None
            self._dividend_file_mtime = None
            self._fund_dividend_rows = None
            self._fund_dividend_file_mtime = None

    def _factor_frame(self, ts_code: str) -> pl.DataFrame | None:
        """按代码读取因子片段（LRU 缓存；快照文件被重建后自动失效）。"""
        file_mtime = self._cached_mtime(self._factor_path)
        if file_mtime is None:
            return None
        with self._lock:
            if self._factor_file_mtime != file_mtime:
                self._factor_cache.clear()
                # 复用同一个 LazyFrame 可省掉每次重复读取 parquet footer 的开销。
                self._factor_lazy = pl.scan_parquet(str(self._factor_path))
                self._factor_file_mtime = file_mtime
            if ts_code in self._factor_cache:
                self._factor_cache.move_to_end(ts_code)
                return self._factor_cache[ts_code]
            lazy = self._factor_lazy

        if lazy is None:
            return None
        frame = lazy.filter(pl.col('ts_code') == ts_code).collect()
        result: pl.DataFrame | None
        if frame.is_empty():
            result = None
        else:
            cols = [c for c in self._FACTOR_COLUMNS if c in frame.columns]
            result = frame.select(cols).sort('trade_date')

        with self._lock:
            self._factor_cache[ts_code] = result
            capacity = factor_lru_capacity()
            while len(self._factor_cache) > capacity:
                self._factor_cache.popitem(last=False)
        return result

    def factors(self, ts_code: str) -> pl.DataFrame | None:
        """返回单标的复权因子（trade_date/qfq_factor/hfq_factor）。

        个股/指数走 ``stock_adj_factor.parquet``；该文件中没有的代码再回退到
        ``fund_adj_factor.parquet``（基金与个股共用同一口径的因子列）。

        快照缺失返回 None 并留痕，不抛错：覆盖层（``_overlay_factor_snapshot``）
        在构建过程中本来就可能尚未产出因子表，抛错会让首次构建整体失败；
        因子缺失的可见性由覆盖层的 ``warn`` 承担。
        """
        if not self.enabled:
            return None
        result = self._factor_frame(ts_code)
        if result is None:
            result = self._fund_factor_frame(ts_code)
        return result

    def _fund_factor_frame(self, ts_code: str) -> pl.DataFrame | None:
        """按代码读取基金因子片段（LRU 缓存；文件重建后自动失效）。"""
        path = self._fund_factor_path
        file_mtime = self._cached_mtime(path)
        if file_mtime is None:
            return None
        with self._lock:
            if self._fund_factor_file_mtime != file_mtime:
                self._fund_factor_cache.clear()
                self._fund_factor_lazy = pl.scan_parquet(str(path))
                self._fund_factor_file_mtime = file_mtime
            if ts_code in self._fund_factor_cache:
                self._fund_factor_cache.move_to_end(ts_code)
                return self._fund_factor_cache[ts_code]
            lazy = self._fund_factor_lazy

        if lazy is None:
            return None
        frame = lazy.filter(pl.col('ts_code') == ts_code).collect()
        result: pl.DataFrame | None
        if frame.is_empty():
            result = None
        else:
            cols = [c for c in self._FACTOR_COLUMNS if c in frame.columns]
            result = frame.select(cols).sort('trade_date')

        with self._lock:
            self._fund_factor_cache[ts_code] = result
            capacity = factor_lru_capacity()
            while len(self._fund_factor_cache) > capacity:
                self._fund_factor_cache.popitem(last=False)
        return result

    def dividends(self, ts_code: str) -> pl.DataFrame | None:
        """返回单标的分红记录（列与 ``stock_dividend`` 表一致）。

        基金代码在个股分红快照中没有记录时，回退到 ``fund_dividend.parquet``。

        某只标的无分红记录是正常语义（本来就没分红），返回 None。
        快照整体缺失同样返回 None，只留 ``warn``——构建流程中途调用本函数时
        分红表可能尚未产出。需要「缺了就不能继续」的消费方（取数入口、回测
        撮合）先查 :meth:`has_dividend_snapshot` 再决定是否抛错。
        """
        if not self.enabled:
            return None
        if not self.has_dividend_snapshot():
            logger.warning(
                f'[local-store] 分红快照均不存在: {self._dividend_path} / '
                f'{self._fund_dividend_path}；按无分红返回 None')
            return None
        frame = self._load_dividends().get(ts_code)
        if (frame is None or frame.is_empty()):
            frame = self._load_fund_dividends().get(ts_code)
        if frame is None or frame.is_empty():
            return None
        return frame

    def has_dividend_snapshot(self) -> bool:
        """个股/基金分红快照是否至少存在一份（消费方据此决定缺失是否致命）。"""
        return self._dividend_path.exists() or self._fund_dividend_path.exists()

    def meta(self) -> dict[str, Any]:
        path = self.root / 'factors' / 'meta.json'
        if not path.exists():
            return {}
        try:
            return json.loads(path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return {}


def _mtime_ns(path: Path) -> int | None:
    try:
        return path.stat().st_mtime_ns
    except OSError:
        return None


_FACTOR_STORE_DISABLED_WARNED = False


def _warn_factor_store_disabled() -> None:
    """因子存储整体未启用时只告警一次，避免逐标的刷屏。"""
    global _FACTOR_STORE_DISABLED_WARNED
    if _FACTOR_STORE_DISABLED_WARNED:
        return
    _FACTOR_STORE_DISABLED_WARNED = True
    logger.warning(
        '[local-store] 因子快照存储未启用，行情内嵌因子副本未经覆盖'
        '（副本可能过期或恒为 1.0，复权结果不可靠）')


def _warn_factor_snapshot_missing(ts_code: str) -> None:
    logger.warning(
        f'[local-store] {ts_code} 因子快照缺失，沿用行情内嵌因子副本'
        '（副本可能过期或恒为 1.0，复权结果不可靠）')


def _overlay_factor_snapshot(
    frame: pl.DataFrame, ts_code: str, factor_store: LocalFactorStore | None,
    *, warn_missing: bool = True,
) -> pl.DataFrame:
    """用因子快照覆盖行情内嵌的 ``qfq_factor/hfq_factor`` 副本。

    口径与 ``build_frame`` 完全一致：按日期左连接快照 → 前向填充 → 1.0 兜底。
    行情副本只是构建时点的快照；因子重建一旦晚于行情构建，副本就会过期，
    直接把副本当复权因子会把未复权价当复权价返回。

    ``warn_missing=False`` 供构建期「先判后读」的纯判定使用：避免同一标的
    在判定与真正对齐两处各打一条缺失告警。
    """
    if frame.is_empty() or 'date' not in frame.columns:
        return frame
    if 'qfq_factor' not in frame.columns and 'hfq_factor' not in frame.columns:
        return frame
    if factor_store is None or not factor_store.enabled:
        _warn_factor_store_disabled()
        return frame
    snapshot = factor_store.factors(ts_code)
    if snapshot is None or snapshot.is_empty():
        # 快照缺票时不能静默沿用行情内嵌副本：副本可能过期甚至恒为 1.0，
        # 复权结果会退化成未复权价，必须让调用方/日志可见。
        if warn_missing:
            _warn_factor_snapshot_missing(ts_code)
        return frame

    snap = snapshot.rename({
        'trade_date': 'date',
        'qfq_factor': '_qfq_snapshot',
        'hfq_factor': '_hfq_snapshot',
    }).select(['date', '_qfq_snapshot', '_hfq_snapshot']).sort('date')
    merged = frame.sort('date').join_asof(snap, on='date', strategy='backward')
    exprs: list[pl.Expr] = []
    if 'qfq_factor' in frame.columns:
        exprs.append(pl.col('_qfq_snapshot').fill_null(1.0)
                     .cast(pl.Float64).alias('qfq_factor'))
    if 'hfq_factor' in frame.columns:
        exprs.append(pl.col('_hfq_snapshot').fill_null(1.0)
                     .cast(pl.Float64).alias('hfq_factor'))
    return merged.with_columns(exprs).select(frame.columns)


def overlay_factor_snapshot(
    frame: pl.DataFrame, ts_code: str, factor_store: LocalFactorStore | None,
) -> pl.DataFrame:
    """公开别名：用本地因子快照覆盖行情/库内内嵌的因子副本。"""
    return _overlay_factor_snapshot(frame, ts_code, factor_store)


def quote_factors_need_alignment(
    frame: pl.DataFrame, ts_code: str, factor_store: LocalFactorStore | None,
) -> bool:
    """判断内存中的行情帧内嵌因子副本是否与因子快照不一致。

    与 :func:`refresh_quote_factor_columns` 的逐列比较完全同口径，但直接用
    构建期已在内存里的帧，不读盘。构建收尾据此「先判后读」：返回 ``False``
    表示对齐是空操作，可直接跳过整份 parquet 重读；返回 ``True`` 或任何
    无法判定（缺快照、缺因子列、存储未启用）都走原路径，不改变最终产物。

    快照缺失时仍按原行为打一条告警（与真正对齐时同一条，不会重复）。
    """
    if frame.is_empty() or 'date' not in frame.columns:
        return False
    if 'qfq_factor' not in frame.columns and 'hfq_factor' not in frame.columns:
        return False
    if factor_store is None or not factor_store.enabled:
        return False
    snapshot = factor_store.factors(ts_code)
    if snapshot is None or snapshot.is_empty():
        _warn_factor_snapshot_missing(ts_code)
        return False
    ordered = frame.sort('date')
    fixed = _overlay_factor_snapshot(
        ordered, ts_code, factor_store, warn_missing=False)
    for column in ('qfq_factor', 'hfq_factor'):
        if column in ordered.columns and column in fixed.columns:
            if int((fixed[column] != ordered[column]).sum()):
                return True
    return False


def _recompute_derived_columns(frame: pl.DataFrame) -> pl.DataFrame:
    """按新 qfq_factor 重算 ``pre_close/change/pct_chg``（与 ``build_frame`` 同式）。

    调用方必须保证 ``frame`` 已按 ``date`` 升序；仅用于整文件重建，
    读取侧切片后的首行没有前一日，重算会把 pre_close 置空，故不在读路径使用。
    """
    if not {'close', 'qfq_factor', 'pre_close', 'change', 'pct_chg'} <= set(frame.columns):
        return frame
    qfq = pl.col('qfq_factor').cast(pl.Float64)
    pre_close = pl.col('close').shift(1) * (qfq.shift(1) / qfq)
    return frame.with_columns([
        pre_close.alias('pre_close'),
        (pl.col('close') - pre_close).alias('change'),
        pl.when(pre_close.is_not_null() & (pre_close != 0))
        .then((pl.col('close') / pre_close - 1) * 100)
        .otherwise(None).alias('pct_chg'),
    ])


def refresh_quote_factor_columns(
    quote_store: LocalQuoteStore,
    factor_store: LocalFactorStore,
    *,
    codes: Iterable[str] | None = None,
    kind: str = 'stock',
    dry_run: bool = False,
) -> dict[str, Any]:
    """把行情 parquet 内嵌的因子副本对齐到因子快照（原子重写单文件）。

    因子快照重建后必须调用本函数，否则行情副本会一直停在旧口径。
    返回统计信息；``dry_run=True`` 只统计需要重写多少只/多少行。
    """
    started = time.perf_counter()
    targets = list(codes) if codes is not None else quote_store.codes(kind)
    watched_paths = (factor_store.factor_path, factor_store.fund_factor_path)
    factor_mtime = tuple(_mtime_ns(path) for path in watched_paths)
    changed_codes: list[str] = []
    changed_rows = 0
    missing = 0
    unchanged = 0
    no_factor_cols = 0

    for code in targets:
        if not code:
            continue
        frame = quote_store.read_file(kind, code)
        if frame is None or frame.is_empty():
            missing += 1
            continue
        if 'qfq_factor' not in frame.columns and 'hfq_factor' not in frame.columns:
            no_factor_cols += 1
            continue
        fixed = _overlay_factor_snapshot(frame, code, factor_store)
        diff_rows = 0
        for col in ('qfq_factor', 'hfq_factor'):
            if col in frame.columns and col in fixed.columns:
                diff_rows += int((fixed[col] != frame[col]).sum())
        if diff_rows == 0:
            unchanged += 1
            continue
        changed_codes.append(code)
        changed_rows += diff_rows
        if dry_run:
            continue
        fixed = _recompute_derived_columns(fixed.sort('date'))
        cov = quote_store.coverage(kind, code)
        quote_store.write_daily(
            kind, code, fixed,
            full=cov.full if cov is not None else True,
            source_mtime_ns=cov.source_mtime_ns if cov is not None else None,
            source_start=cov.source_start if cov is not None else None)

    if not dry_run and changed_codes:
        quote_store.flush_meta()
    current_mtime = tuple(_mtime_ns(path) for path in watched_paths)
    if factor_mtime != current_mtime:
        logger.warning(
            '[local-store] 因子快照在同步过程中被重建，副本可能仍落后，请重跑本步骤')

    stats = {
        'kind': kind,
        'targets': len(targets),
        'changed_codes': len(changed_codes),
        'changed_rows': changed_rows,
        'unchanged_codes': unchanged,
        'missing_codes': missing,
        'no_factor_columns': no_factor_cols,
        'dry_run': dry_run,
        'elapsed_s': round(time.perf_counter() - started, 3),
    }
    logger.info(
        f'[local-store] 行情因子副本同步{"（dry-run）" if dry_run else ""}：'
        f'重写 {stats["changed_codes"]} 只 / {changed_rows:,} 行，'
        f'已一致 {unchanged} 只，耗时 {stats["elapsed_s"]}s')
    return stats


def verify_quote_factor_consistency(
    quote_store: LocalQuoteStore,
    factor_store: LocalFactorStore,
    *,
    kinds: tuple[str, ...] = ('stock', 'index', 'fund'),
    tolerance: float = 1e-12,
) -> dict[str, Any]:
    """全量核对行情副本 vs 因子快照，返回按类型的差异统计。

    以快照为基准做 asof 前向填充 + 1.0 兜底，逐行比对 ``qfq_factor`` 与
    ``hfq_factor``；个股/指数以 ``stock_adj_factor.parquet`` 为基准，基金以
    ``fund_adj_factor.parquet`` 为基准（两表代码不重叠，合并后统一查询）。
    任何一只出现偏差都计入 ``mismatch_codes``。
    """
    factor_path = factor_store.factor_path
    fund_factor_path = factor_store.fund_factor_path
    parts: list[pl.DataFrame] = []
    for path in (factor_path, fund_factor_path):
        if path.exists():
            parts.append(pl.read_parquet(
                path, columns=['ts_code', 'trade_date', 'qfq_factor', 'hfq_factor']))
    if not parts:
        return {'error': f'因子快照不存在: {factor_path} / {fund_factor_path}'}
    snapshot = pl.concat(parts, how='vertical_relaxed').unique(
        subset=['ts_code', 'trade_date'], keep='last').sort(['ts_code', 'trade_date'])

    result: dict[str, Any] = {}
    from src.data.quality.scan_cache import current as _scan_cache  # noqa: PLC0415

    factor_columns = ['ts_code', 'date', 'qfq_factor', 'hfq_factor']
    sharded = quote_store.quotes_layout() == QUOTES_LAYOUT_SHARDED
    for kind in kinds:
        # 布局感知：旧布局单文件、新布局 history + current 分片；目录整体缺失
        # （该库不含这类行情）按 0 计，目录存在却枚举为空则硬失败，不静默放行。
        if not quotes_kind_dir(quote_store.root, kind).is_dir():
            result[kind] = {'files': 0, 'rows': 0, 'mismatch_codes': 0,
                            'mismatch_rows': 0}
            continue
        files = quote_kind_files(
            quote_store.root, kind, min_files=1,
            context=f'因子副本核对 quotes/{kind}')
        # 正式库先断言 schema 与契约一致，再投影到校验所需列
        if kind in QUOTE_COLUMNS:
            assert_formal_quote_glob_schema(
                quote_store.root, kind, [str(p) for p in files])
        columns = factor_columns
        quotes = _scan_cache().frame(
            f'quote_factor_{kind}', files, columns,
            lambda paths=files, cols=factor_columns, dedup=sharded: (
                pl.scan_parquet([str(p) for p in paths]).select(cols)
                .unique(subset=['ts_code', 'date'], keep='last') if dedup else
                pl.scan_parquet([str(p) for p in paths]).select(cols)).collect(),
        ).sort(['ts_code', 'date'])
        joined = quotes.join_asof(
            snapshot, left_on='date', right_on='trade_date',
            by='ts_code', strategy='backward', check_sortedness=False)  # 两侧已按 (by, on) 排序；by 分组下 polars 无法自检，显式关闭告警
        bad_q = (pl.col('qfq_factor') - pl.col('qfq_factor_right').fill_null(1.0)).abs() > (
            tolerance * pl.col('qfq_factor_right').fill_null(1.0).abs().clip(1e-300))
        bad_h = (pl.col('hfq_factor') - pl.col('hfq_factor_right').fill_null(1.0)).abs() > (
            tolerance * pl.col('hfq_factor_right').fill_null(1.0).abs().clip(1e-300))
        agg = joined.group_by('ts_code').agg([
            (bad_q | bad_h).sum().alias('bad_rows'),
            pl.len().alias('rows'),
        ])
        bad = agg.filter(pl.col('bad_rows') > 0)
        result[kind] = {
            'files': len(files),
            'rows': int(quotes.height),
            'codes': int(agg.height),
            'mismatch_codes': int(bad.height),
            'mismatch_rows': int(agg['bad_rows'].sum()),
            'sample_codes': bad.sort('bad_rows', descending=True)['ts_code'].head(20).to_list(),
            # 全量不一致代码：供调用方按快照定向重写行情副本（自愈路径）
            'mismatch_code_list': sorted(bad['ts_code'].to_list()),
        }
    return result


def get_local_quote_store(config: Any) -> LocalQuoteStore:
    """进程内单例：按根目录与开关缓存。"""
    root = resolve_store_root(config)
    key = f'{root}|{local_store_enabled(config)}'
    with _LOCK:
        store = _QUOTE_STORE_CACHE.get(key)
        if store is None:
            store = LocalQuoteStore(
                root, enabled=local_store_enabled(config),
                factor_store=get_local_factor_store(config))
            _QUOTE_STORE_CACHE[key] = store
        return store


def get_local_factor_store(config: Any) -> LocalFactorStore:
    """进程内单例：按根目录与开关缓存。"""
    root = resolve_store_root(config)
    key = f'{root}|{local_store_enabled(config)}'
    with _LOCK:
        store = _FACTOR_STORE_CACHE.get(key)
        if store is None:
            store = LocalFactorStore(root, enabled=local_store_enabled(config))
            _FACTOR_STORE_CACHE[key] = store
        return store


def reset_local_stores() -> None:
    """清空单例缓存（测试用）。"""
    with _LOCK:
        _QUOTE_STORE_CACHE.clear()
        _FACTOR_STORE_CACHE.clear()
