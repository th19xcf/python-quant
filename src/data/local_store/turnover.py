#!/usr/bin/env python3

"""换手率（turn）本地事实表：上游回补、幂等断点续跑与读取。

**单位结论（已实测，勿再换算）**：baostock 日线 ``turn`` 为**百分数**，
``0.1979`` 表示 0.1979%（不是 19.79%）。实测 2026-09-20~2026-11-03：

- 600000.SH：``volume / (turn / 100)`` 连续 26 个交易日稳定在 3.3304e10
  （波动 0.03%），即流通股本 333.0 亿股；
- 300750.SZ：同式稳定在 4.2606e9（波动 0.01%），即流通股本 42.6 亿股，
  与公开流通股本一致。

若把 ``turn`` 当小数解释，反推流通股本会小两个数量级，与公开数据不符。
故本表 ``turn`` 原样存百分数，HSL 直接使用、不再 ×100。

**存储布局**：``data/local_store/factors/stock_turnover.parquet``

- 单文件、按 ``(ts_code, trade_date)`` 升序、zstd(level=3)、
  ``row_group_size=100_000``；``ts_code`` 排序保证读单票时 parquet 行组
  统计可直接跳过无关数据块（与 ``stock_adj_factor`` 同一套读法）。
- 全市场约 2.8 千万行、约 100~200 MB，与因子快照同级；不按年/按市场分区，
  因为读侧是按票查询、写侧是一次性回补+增量，分区只会增加路径复杂度。
- 回补期间先写分块 ``_staging/turnover_parts/part_XXXXX.parquet``（每 200 只
  一个文件，2026-11-12 按 DG-32 由 ``factors/turnover_parts/`` 迁出正式层），
  全部完成后流式合并成单文件；中断后重跑只补未完成分块，
  不会反复重写千万行单文件。

**不写 stock_daily / 不改 MySQL 表结构**：换手率是独立事实表，避免再走一次
Alembic 迁移；行情表保持 13 列契约不变。

**并发（实测结论：默认串行）**：baostock SDK 的 ``context.default_socket`` /
``user_id`` 是模块级全局变量（见 ``baostock/common/context.py``），同进程多线程
共享同一 socket 会互相踩报文，因此只能多进程。但实测同机 8 进程并发登录时
上游直接返回「网络接收错误」，继续加压后账号被拉黑
（``10001011 黑名单用户``），4 进程同样触发。故默认 ``workers=1``：单连接
复用 + 每票 0.15s 节流，牺牲速度换取不被封禁。``workers>1`` 仍保留，但需
自行承担被拉黑的风险。

**首选本地派生（2026-11-06 起）**：``turn`` 可由 ``volume`` 与流通股本直接
算出（``turn = volume × 10000 / float_share``，见 :func:`derive_turnover_local`），
在 99.57 万行可比样本上与上游值中位相对误差 0、p99 = 9e-6，仅 1990 年代初
（股本表缺早期记录）有偏差。因此 **日常增量补数应优先用
``derive-turnover``**：不联网、不覆盖既有行、5 秒级完成；``sync-turnover``
只在上游口径变更或需要交叉验证时使用。
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from collections import OrderedDict
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Iterable

import polars as pl
from loguru import logger

from src.data.atomic_write import write_parquet_atomic, write_text_atomic
from src.data.factors_manifest import write_factors_manifest
from src.data.local_store.paths import (
    default_store_root,
    quotes_glob,
    scan_quotes,
)
from src.data.quote_schema import assert_formal_quote_glob_schema
from src.data.sources import baostock_schema as schema
from src.data.staging import staging_dir_for_store
from src.data.trading_calendar import filter_nontrading_bars
from src.utils.code_converter import to_baostock_code
from src.utils.exception_handler import handle_exception_with_retry
from src.utils.exceptions import DataSourceConnectionError

TURN_FIELDS = 'date,code,turn,tradestatus'
#: 本地派生来源标记。turn 可由行情 volume 与流通股本算出，见
#: :func:`derive_turnover_local`；该口径已实测等价于 baostock 上游值。
TURN_DERIVED_SOURCE = 'derived:quotes_volume+float_share'
#: 行情 ``volume`` 单位为「手」（1 手 = 100 股），``turn`` 存百分数。
VOLUME_LOT_TO_SHARE = 100.0
TURN_PERCENT = 100.0
TURN_SCHEMA = {
    'ts_code': pl.Utf8,
    'trade_date': pl.Date,
    'turn': pl.Float64,
    'source': pl.Utf8,
    'fetched_at': pl.Datetime,
}
_PARTS_GLOB = 'part_*.parquet'
_LRU_MAX = 128
# baostock 日线最早可取日期（早于该日查询会报错）
_BAOSTOCK_MIN_DATE = date(1990, 12, 19)
#: 相邻两条换手率记录的间隔超过该自然日数即视为**中段缺口**候选：停牌日上游
#: ``turn`` 为空会在 ``_frame_to_records`` 里剔除，只有明显长于一般停牌的空白
#: 才值得按窗口回补；尾部缺口由 ``last_date + 1`` 处理。
GAP_MIN_DAYS = 30
#: 缺口窗口尝试回补仍为空时，间隔该天数后再试：既不永久跳过，也不每轮重复请求。
GAP_RETRY_DAYS = 30
#: 缺口尝试台账（与分块缓存同域，跨运行稳定）。
GAP_STATE_FILE = 'gap_attempts.json'

_TURN_CACHE: OrderedDict[tuple[str, tuple[str, ...]], pl.DataFrame | None] = OrderedDict()
_TURN_LAZY: pl.LazyFrame | None = None
_TURN_MTIME: int | None = None
_TURN_PATH: str | None = None


# ----------------------------------------------------------------------
# 路径与读取
# ----------------------------------------------------------------------
# default_store_root() 由 src.data.local_store.paths 统一提供（避免 cwd 依赖）。


def turnover_path(root: Path | str | None = None) -> Path:
    return Path(root or default_store_root()) / 'factors' / 'stock_turnover.parquet'


def read_turnover(ts_code: str, root: Path | str | None = None,
                  columns: Iterable[str] = ('trade_date', 'turn')) -> pl.DataFrame | None:
    """按代码读取换手率片段（LRU 缓存，文件重建后自动失效）。

    缓存键为 ``(ts_code, columns)``：同一标的的不同列集合必须各缓存一份，
    否则先读窄列会污染后续宽列调用（返回缺列帧）。

    Returns:
        pl.DataFrame | None: 列 ``trade_date/turn``（升序）；无记录返回 None。
    """
    path = turnover_path(root)
    if not path.exists():
        return None
    try:
        mtime = path.stat().st_mtime_ns
    except OSError:
        return None

    global _TURN_LAZY, _TURN_MTIME, _TURN_PATH
    path_key = str(path)
    if _TURN_MTIME != mtime or _TURN_PATH != path_key:
        # 测试/多根目录场景下同一进程会读不同 path，缓存必须按 path 失效
        _TURN_CACHE.clear()
        _TURN_LAZY = pl.scan_parquet(path_key)
        _TURN_MTIME = mtime
        _TURN_PATH = path_key

    key = (ts_code, tuple(columns))
    cached = _TURN_CACHE.get(key)
    if cached is not None or key in _TURN_CACHE:
        _TURN_CACHE.move_to_end(key)
        return cached

    lazy = _TURN_LAZY
    if lazy is None:
        return None
    frame = lazy.filter(pl.col('ts_code') == ts_code).select(list(columns)).collect()
    result: pl.DataFrame | None = None if frame.is_empty() else frame.sort('trade_date')
    _TURN_CACHE[key] = result
    while len(_TURN_CACHE) > _LRU_MAX:
        _TURN_CACHE.popitem(last=False)
    return result


def read_float_share_series(ts_code: str, root: Path | str | None = None,
                            ) -> pl.DataFrame | None:
    """读取逐日流通股本区间事实（只读 ``share_capital``，本模块不写该表）。

    Returns:
        pl.DataFrame | None: 列 ``effective_date/float_share``（升序、单位股）；
        模块缺失、文件不存在或无该票记录时返回 None。

    适配 ``share_capital.shares_frame(ts_code, root=None)``（已定稿签名）；
    该签名变化时只需改这一处，不要反向修改 ``share_capital.py``。
    """
    names = _share_module_names()
    if names is None:
        return None
    try:
        frame = names['shares_frame'](ts_code, root)
    except (OSError, ValueError, TypeError, pl.exceptions.PolarsError) as exc:
        logger.debug(f'[turnover] 读取流通股本失败({ts_code}): {exc}')
        return None
    if frame is None or frame.is_empty() or 'float_share' not in frame.columns:
        return None
    out = frame.select([
        pl.col('effective_date').cast(pl.Date),
        pl.col('float_share').cast(pl.Float64),
    ]).filter(
        pl.col('effective_date').is_not_null()
        & pl.col('float_share').is_not_null()
        & (pl.col('float_share') > 0)
    ).sort('effective_date')
    return None if out.is_empty() else out


def _share_module_names() -> dict[str, Any] | None:
    """探测股本模块接口；不存在/签名不符时返回 None（不 import 尚不存在的东西）。"""
    try:
        from src.data.local_store import share_capital
    except ImportError:
        return None
    if not hasattr(share_capital, 'shares_frame'):
        return None
    return {'shares_frame': share_capital.shares_frame}


def _normalize_date_col(lazy: pl.LazyFrame, date_col: str) -> pl.LazyFrame:
    """把日期列统一为 Date，供 join_asof 使用（Datetime/String 均兼容）。"""
    dtype = lazy.collect_schema()[date_col]
    if dtype == pl.Date:
        return lazy
    if isinstance(dtype, pl.Datetime):
        return lazy.with_columns(pl.col(date_col).dt.date().alias(date_col))
    return lazy.with_columns(
        pl.col(date_col).cast(pl.String).str.to_date('%Y-%m-%d', strict=False)
        .alias(date_col))


def attach_turn(
    frame: pl.DataFrame | pl.LazyFrame,
    ts_code: str,
    root: Path | str | None = None,
    *,
    date_col: str = 'date',
    volume_col: str = 'volume',
    keep_float_share: bool = False,
) -> pl.LazyFrame:
    """给行情帧追加换手率列 ``turn``（百分数）与来源列 ``turn_source``。

    数据来源分级（优先级从高到低，逐行决定，缺一档就落到下一档）：

    1. ``float_share`` 逐日：股本事实表有多条区间记录时，按 ``effective_date``
       向后填充到每根 K 线，``turn = volume(手) × 100 / float_share × 100``；
    2. ``float_share_static``：股本事实表只有一条记录时，用当前流通股本近似
       全部历史（精度边界：历史送转/增发期间会有偏差，但比无数据强）；
    3. ``baostock``：已落库的 ``stock_turnover`` 原始 turn（仅覆盖已回补的票）。

    Args:
        frame: 含 ``date`` 与 ``volume``（单位：手）的行情帧
        ts_code: 标准 ts_code
        root: 列存根目录；None 用项目默认目录
        keep_float_share: 为 True 时保留日级 ``float_share`` 列（周/月聚合要用）

    Returns:
        pl.LazyFrame: 追加 ``turn`` / ``turn_source``（无任何来源时两列为 null）
    """
    lazy = frame.lazy() if isinstance(frame, pl.DataFrame) else frame
    names = lazy.collect_schema().names()
    if date_col not in names or volume_col not in names:
        return lazy
    if 'turn' in names:
        return lazy  # 已带真实 turn（例如周/月聚合后的帧），不重复计算

    lazy = _normalize_date_col(lazy, date_col).sort(date_col)
    shares = read_float_share_series(ts_code, root)

    share_turn: pl.Expr | None = None
    share_source: pl.Expr | None = None
    if shares is not None:
        share_count = shares.height
        if share_count >= 2:
            # 逐日：asof 向后填充，早于首个生效日的行保持 null，后续回落到 baostock
            lazy = lazy.join_asof(
                shares.lazy(), left_on=date_col, right_on='effective_date',
                strategy='backward')
            tier = 'float_share'
        else:
            # 仅当前股本：直接取唯一值近似全部历史
            lazy = lazy.with_columns(
                pl.lit(float(shares['float_share'][0]), dtype=pl.Float64)
                .alias('float_share'))
            tier = 'float_share_static'
        valid = (pl.col('float_share').is_not_null() & (pl.col('float_share') > 0))
        # volume 单位是「手」：1 手 = 100 股，故 ×100 换股，再 ×100 得百分数
        share_turn = pl.when(valid).then(
            pl.col(volume_col) * 100.0 * 100.0 / pl.col('float_share')
        ).otherwise(None)
        share_source = pl.when(valid).then(pl.lit(tier)).otherwise(None)

    stored = read_turnover(
        _canonical_code(ts_code), root,
        columns=('trade_date', 'turn', 'source'))
    if stored is not None and not stored.is_empty():
        lazy = lazy.join(
            stored.rename({'trade_date': date_col, 'source': 'stored_source'}).lazy(),
            on=date_col, how='left')
    else:
        lazy = lazy.with_columns([
            pl.lit(None, dtype=pl.Float64).alias('turn'),
            pl.lit(None, dtype=pl.Utf8).alias('stored_source'),
        ])

    if share_turn is not None:
        lazy = lazy.with_columns([
            pl.coalesce(share_turn, pl.col('turn')).alias('turn'),
            pl.coalesce(share_source, pl.col('stored_source')).alias('turn_source'),
        ])
    else:
        lazy = lazy.with_columns(
            pl.col('stored_source').alias('turn_source'))

    drop_cols = ['stored_source', 'effective_date']
    if not keep_float_share:
        drop_cols.append('float_share')
    # join 后行序无保证，指标计算（shift/rolling）依赖日期升序，必须显式排序
    return lazy.drop(
        [c for c in drop_cols if c in lazy.collect_schema().names()]
    ).sort(date_col)


def _canonical_code(ts_code: str) -> str:
    """统一代码格式；无法识别时原样返回。"""
    try:
        from src.utils.code_converter import to_ts_code
        return to_ts_code(str(ts_code))
    except (ImportError, ValueError, TypeError):
        return str(ts_code)


# ----------------------------------------------------------------------
# 上游拉取（进程内）
# ----------------------------------------------------------------------
_SESSION: dict[str, Any] = {'login': False}


def _worker_init() -> None:
    """进程池初始化：每个进程独立登录 baostock（socket 不可跨线程共享）。"""
    import socket  # noqa: PLC0415

    import baostock as bs  # noqa: PLC0415 - 子进程内延迟导入，避免主进程强依赖

    # 上游偶发无响应；不设全局超时会让 login/next() 永久挂起，
    # 进程池整批卡死。20s 后抛 socket.timeout，交给重试装饰器处理。
    socket.setdefaulttimeout(20)
    # 错峰登录：上游对并发登录敏感，同时建立多条连接会返回「网络接收错误」
    time.sleep(0.4 + (os.getpid() % 10) * 0.15)
    lg = bs.login()
    _SESSION['login'] = lg is not None and lg.error_code == '0'
    if not _SESSION['login']:
        logger.warning(f'[turnover] 子进程 baostock 登录失败: {getattr(lg, "error_msg", "")}')


def _ensure_login() -> None:
    import socket  # noqa: PLC0415

    import baostock as bs  # noqa: PLC0415

    if _SESSION.get('login'):
        return
    if _SESSION.get('blocked'):
        raise RuntimeError('baostock 登录连续失败，已熔断；稍后重跑可断点续跑')
    socket.setdefaulttimeout(20)
    lg = bs.login()
    if lg is None or lg.error_code != '0':
        fails = int(_SESSION.get('login_fails', 0)) + 1
        _SESSION['login_fails'] = fails
        if fails >= 3:
            # 账号被拉黑/上游拒绝时，逐票重试只会放大失败量，直接熔断
            _SESSION['blocked'] = True
            logger.error(
                f'[turnover] baostock 连续 {fails} 次登录失败，熔断本次回补: '
                f'{getattr(lg, "error_msg", "")}')
        raise DataSourceConnectionError(
            source='baostock', message=f'登录失败: {getattr(lg, "error_msg", "")}')
    _SESSION['login'] = True
    _SESSION['login_fails'] = 0


@handle_exception_with_retry(max_retries=3, retry_delay=2)
def _query_turn_range(ts_code: str, start: date, end: date) -> pl.DataFrame:
    """查询单票单区间的 turn（百分数）；上游错误转成可重试异常。"""
    import baostock as bs  # noqa: PLC0415

    _ensure_login()
    rs = bs.query_history_k_data_plus(
        to_baostock_code(ts_code), TURN_FIELDS,
        start_date=start.isoformat(), end_date=end.isoformat(),
        frequency='d', adjustflag='3')
    if rs is None:
        raise DataSourceConnectionError(source='baostock', message=f'{ts_code} 返回 None')
    if rs.error_code != '0':
        raise DataSourceConnectionError(
            source='baostock',
            message=f'{ts_code} {start}~{end}: [{rs.error_code}] {rs.error_msg}')
    frame = schema.result_to_frame(rs)
    if rs.error_code != '0':  # 分页中途失败会留下半截数据，必须重试整段
        raise DataSourceConnectionError(
            source='baostock',
            message=f'{ts_code} 分页中断: [{rs.error_code}] {rs.error_msg}')
    return frame


def _frame_to_records(frame: pl.DataFrame | None, ts_code: str,
                      fetched_at: datetime) -> pl.DataFrame:
    """上游 frame -> 落库 frame；空 turn（停牌日）与坏值丢弃。

    两态判据：``frame is None`` 是取数失败（上游根本没返回结果），抛
    ``DataSourceConnectionError``；``frame`` 为空表或 turn 全空是「确实没有该数据」
    （停牌 / 区间内无交易日），返回空表。混为一谈会让失败写成「无数据」入库。
    """
    if frame is None:
        raise DataSourceConnectionError(
            source='baostock',
            message=f'{ts_code} 上游未返回 frame（取数失败，不得当作无数据）')
    df = pl.from_pandas(frame) if not isinstance(frame, pl.DataFrame) else frame
    if df.is_empty():
        return pl.DataFrame(schema=TURN_SCHEMA)
    # 停牌日 turn 为空串，转换后为 null，直接剔除
    out = df.select([
        pl.lit(ts_code).alias('ts_code'),
        pl.col('date').str.to_date('%Y-%m-%d', strict=False).alias('trade_date'),
        pl.col('turn').cast(pl.Float64, strict=False).alias('turn'),
    ]).filter(
        pl.col('trade_date').is_not_null()
        & pl.col('turn').is_not_null()
        & (pl.col('turn') >= 0)
    )
    if out.is_empty():
        return pl.DataFrame(schema=TURN_SCHEMA)
    return out.with_columns([
        pl.lit('baostock').alias('source'),
        pl.lit(fetched_at, dtype=pl.Datetime).alias('fetched_at'),
    ]).select(list(TURN_SCHEMA))


def _fetch_code(ts_code: str, start: date, end: date) -> pl.DataFrame:
    """单票全区间抓取；整段失败/为空时按自然年分段重试合并。"""
    fetched_at = datetime.now()
    try:
        frame = _query_turn_range(ts_code, start, end)
        records = _frame_to_records(frame, ts_code, fetched_at)
        if not records.is_empty():
            return records
    except DataSourceConnectionError as exc:
        # 登录/网络层失败：重试已在装饰器内耗尽，按年分段只会放大失败次数。
        # 取数失败必须冒泡（``_worker_task`` 会 record_data_notice 并回传错误文本），
        # 不能返回空表冒充「确实没有该数据」。
        logger.warning(f'[turnover] {ts_code} 上游连接失败，本票报错退出: {exc}')
        raise
    except (ConnectionError, TimeoutError, OSError) as exc:
        logger.warning(f'[turnover] {ts_code} 整段抓取失败，改按年分段: {exc}')

    # 单次查询过长（或跨页中断）时按自然年分段，逐段累积
    parts: list[pl.DataFrame] = []
    seg_failures: list[str] = []
    cursor = start
    while cursor <= end:
        seg_end = min(date(cursor.year, 12, 31), end)
        try:
            frame = _query_turn_range(ts_code, cursor, seg_end)
            seg = _frame_to_records(frame, ts_code, fetched_at)
            if not seg.is_empty():
                parts.append(seg)
        except DataSourceConnectionError as exc:
            # 连接层错误不再逐段重试，避免 20+ 年 × 3 次重试的雪崩；同样冒泡报错
            logger.warning(f'[turnover] {ts_code} {cursor}~{seg_end} 连接失败，终止本票: {exc}')
            raise
        except (ConnectionError, TimeoutError, OSError) as exc:
            logger.warning(f'[turnover] {ts_code} {cursor}~{seg_end} 抓取失败: {exc}')
            seg_failures.append(f'{cursor}~{seg_end} {type(exc).__name__}: {exc}')
        cursor = seg_end + timedelta(days=1)
    if not parts:
        if seg_failures:
            # 全段失败属取数失败，与「区间内确实无交易日」区分：后者无失败记录
            raise DataSourceConnectionError(
                source='baostock',
                message=(f'{ts_code} {start}~{end} 分段抓取全部失败'
                         f'（{len(seg_failures)} 段）: ' + '; '.join(seg_failures[:3])))
        return pl.DataFrame(schema=TURN_SCHEMA)
    return pl.concat(parts, how='vertical_relaxed').unique(
        subset=['ts_code', 'trade_date'], keep='last').sort('trade_date')


def _worker_task(payload: dict[str, Any]) -> dict[str, Any]:
    """子进程任务：返回 (code, rows, last_date, error)。"""
    code = payload['code']
    start = date.fromisoformat(payload['start'])
    end = date.fromisoformat(payload['end'])
    try:
        records = _fetch_code(code, start, end)
    except Exception as exc:  # noqa: BLE001 - 子进程必须把异常回传主进程，不能中断整批
        from src.data.managers.data_fetcher import record_data_notice  # noqa: PLC0415
        record_data_notice(
            'turnover_worker_fetch', exc,
            '换手率单票抓取异常，该票本次无数据（错误已回传主进程）',
            source='turnover')
        return {'code': code, 'records': None, 'error': f'{type(exc).__name__}: {exc}'}
    if records.is_empty():
        return {'code': code, 'records': None, 'error': 'empty'}
    last = records['trade_date'].max()
    return {
        'code': code, 'records': records, 'error': None,
        'rows': records.height,
        'last_date': last.isoformat() if isinstance(last, date) else None,
    }


# ----------------------------------------------------------------------
# 回补编排
# ----------------------------------------------------------------------
def _parts_dir(root: Path) -> Path:
    """分块缓存目录（断点续跑用）。

    分块只在一次运行结束时才合并进 ``factors/stock_turnover.parquet``，所以这里
    必须是一个**跨运行稳定**的落点：目录名不带运行日，中断后隔天重跑仍能按
    ``manifest.json`` 的 ``completed_parts`` 续跑；带日期会让每次重跑都从零
    重抓（违反 DG-7）。
    2026-11-12 按 DG-32 由 ``factors/turnover_parts/`` 迁出正式层，落仓库根
    ``_staging/turnover_parts/``；代码里只保留任务名，路径由 store_root 运行时推导。
    """
    return staging_dir_for_store(root, 'turnover_parts')


def _write_part(path: Path, frame: pl.DataFrame) -> None:
    write_parquet_atomic(
        frame, path, compression='zstd', compression_level=3,
        statistics=True, row_group_size=100_000)


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    write_text_atomic(json.dumps(payload, ensure_ascii=False, indent=2), path)


def _load_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {}


def _write_progress_csv(path: Path, rows: dict[str, str], failed: list[dict[str, Any]]) -> None:
    """每批刷新进度：已完成票的最新日期 + 失败清单。"""
    lines = ['code,last_date']
    lines += [f'{code},{last}' for code, last in sorted(rows.items())]
    write_text_atomic('\n'.join(lines) + '\n', path)
    _write_failed_csv(path.with_name('failed.csv'), failed)


def _write_failed_csv(path: Path, failed: list[dict[str, Any]]) -> None:
    lines = ['code,start,end,error,retries_used']
    lines += [
        f'{item["code"]},{item.get("start", "")},{item.get("end", "")},'
        f'"{str(item.get("error", "")).replace(chr(34), chr(39))}",{item.get("retries_used", 0)}'
        for item in failed
    ]
    write_text_atomic('\n'.join(lines) + '\n', path)


def _assemble(parts: list[Path], target: Path, touched: set[str]) -> int | None:
    """把分块**增量并入**目标表（流式、原子替换），返回合并后总行数。

    历史实现是「按 ``ts_code`` 整段替换」：分块里出现的标的，目标表中的**全部
    历史行**都会被丢掉。它原本假设分块总是含该标的完整历史，但任务生成是按
    ``last_date + 1`` 增量切窗口的，两者一组合就把历史抹掉了——2026-11-06 那次
    增量重建把 1,780 万行削成 121 万行，正是这个原因。

    现在改为按 ``(ts_code, trade_date)`` 做 upsert：先用分块的键把目标表里
    对应日期的行剔除（anti join），再整体并入分块，同一交易日以新数据为准，
    目标表其余历史原样保留。``touched`` 只用于日志与回滚判断，不参与「是否
    保留底表」的判定——目标表存在就一律走 anti-join 安全路径。

    旧实现在 ``touched`` 为空时（例如续跑状态里 ``completed_parts`` 有、
    ``completed`` 映射缺失）会跳过 anti-join 与底表，直接用分块整体替换正式
    表，等于静默清掉全部历史；该兜底已移除，必须保留底表。
    """
    if not parts:
        return None
    new_lazy = pl.concat([pl.scan_parquet(str(p)) for p in parts],
                         how='diagonal_relaxed')
    if target.exists():
        keys = new_lazy.select(['ts_code', 'trade_date']).unique()
        base = pl.scan_parquet(str(target)).join(
            keys, on=['ts_code', 'trade_date'], how='anti')
        source = pl.concat([base, new_lazy], how='diagonal_relaxed')
    else:
        source = new_lazy
    source = source.sort(['ts_code', 'trade_date'])

    write_parquet_atomic(
        source, target, compression='zstd', compression_level=3,
        statistics=True, row_group_size=100_000)
    # 写盘收尾：正式表已原子替换，目录级 manifest 必须按磁盘实测同步，
    # 否则 rows/bytes/sha256 停在旧值，--check 判不一致。
    write_factors_manifest(target.parent.parent)
    try:
        return int(pl.scan_parquet(str(target)).select(pl.len()).collect().item())
    except (OSError, ValueError, TypeError) as exc:
        logger.warning(f'[turnover] 统计最终行数失败: {exc}')
        return None


def _existing_last_dates(path: Path) -> dict[str, str]:
    """读取现表每个代码的末日期（用于增量起点）。"""
    if not path.exists():
        return {}
    try:
        frame = pl.scan_parquet(str(path)).group_by('ts_code').agg(
            pl.col('trade_date').max().alias('last')).collect()
        out: dict[str, str] = {}
        for row in frame.to_dicts():
            last = row['last']
            if isinstance(last, date):
                out[row['ts_code']] = last.isoformat()
        return out
    except (OSError, ValueError, pl.exceptions.PolarsError) as exc:
        logger.warning(f'[turnover] 读取现表末日期失败，按全历史回补: {exc}')
        return {}


def _interior_gaps(path: Path, *, min_gap_days: int = GAP_MIN_DAYS
                   ) -> dict[str, list[dict[str, str]]]:
    """扫换手率表找出每票中段缺口（相邻记录间隔超过 ``min_gap_days`` 的中间段）。

    只报候选窗口、不判定成因：空白可能是一次中断留下的洞，也可能是长期停牌
    （上游 ``turn`` 为空被剔除）。调用方用 :func:`_pending_gaps` 按时间窗限制
    重试频次，避免把「已确认上游无数据」的窗口当成永久已完成、或每轮重抓。
    """
    if not path.exists():
        return {}
    try:
        frame = (
            pl.scan_parquet(str(path))
            .select(['ts_code', 'trade_date']).unique()
            .sort(['ts_code', 'trade_date'])
            .with_columns(
                pl.col('trade_date').shift(1).over('ts_code').alias('prev_date'))
            .filter(
                pl.col('prev_date').is_not_null()
                & ((pl.col('trade_date') - pl.col('prev_date')).dt.total_days()
                   > min_gap_days))
            .collect()
        )
    except (OSError, ValueError, pl.exceptions.PolarsError) as exc:
        logger.warning(f'[turnover] 中段缺口扫描失败，按无缺口继续: {exc}')
        return {}
    gaps: dict[str, list[dict[str, str]]] = {}
    for row in frame.to_dicts():
        gaps.setdefault(row['ts_code'], []).append({
            'start': (row['prev_date'] + timedelta(days=1)).isoformat(),
            'end': (row['trade_date'] - timedelta(days=1)).isoformat(),
        })
    return gaps


def _load_gap_attempts(path: Path) -> dict[str, list[dict[str, str]]]:
    raw = _load_json(path)
    return {str(code): [dict(item) for item in windows]
            for code, windows in raw.items() if isinstance(windows, list)}


def _pending_gaps(gaps: dict[str, list[dict[str, str]]],
                  attempts: dict[str, list[dict[str, str]]], *,
                  retry_days: int = GAP_RETRY_DAYS,
                  now: datetime | None = None) -> dict[str, list[dict[str, str]]]:
    """过滤掉 ``retry_days`` 内已尝试且仍为空的缺口窗口（过期后自动重试）。"""
    moment = now or datetime.now()
    pending: dict[str, list[dict[str, str]]] = {}
    for code, windows in gaps.items():
        tried = {item.get('start'): item for item in attempts.get(code, [])}
        keep: list[dict[str, str]] = []
        for window in windows:
            previous = tried.get(window['start'])
            if previous:
                stamp = previous.get('attempted_at')
                try:
                    attempted = datetime.fromisoformat(str(stamp))
                except (TypeError, ValueError):
                    attempted = None
                if attempted is not None and (moment - attempted).days < retry_days:
                    continue  # 还在重试窗口内：上一轮已确认上游为空
            keep.append(window)
        if keep:
            pending[code] = keep
    return pending


def _record_gap_attempts(path: Path, tasks: list[dict[str, Any]],
                         completed_codes: dict[str, str],
                         failures: list[dict[str, Any]]) -> int:
    """按本轮结果更新缺口尝试台账：补上的清记录，空结果的记时间戳。

    Returns:
        int: 台账里留存的「上游为空」窗口数（便于日志核对）。
    """
    gap_tasks = [task for task in tasks if task.get('gap')]
    if not gap_tasks:
        return 0
    attempts = _load_gap_attempts(path)
    empty_codes = {item['code'] for item in failures if item.get('error') == 'empty'}
    stamp = datetime.now().isoformat(timespec='seconds')
    for task in gap_tasks:
        code = task['code']
        kept = [item for item in attempts.get(code, [])
                if item.get('start') != task['start']]
        if code not in completed_codes and code in empty_codes:
            kept.append({'start': task['start'], 'end': task['end'],
                         'attempted_at': stamp})
        if kept:
            attempts[code] = kept
        else:
            attempts.pop(code, None)
    _write_json(path, attempts)
    return sum(len(windows) for windows in attempts.values())


def _build_tasks(quote_store: Any, universe: list[str],
                 last_dates: dict[str, str], *,
                 gap_windows: dict[str, list[dict[str, str]]] | None = None
                 ) -> tuple[list[dict[str, Any]], int]:
    """按本地行情覆盖区间生成待抓任务；本地已覆盖到最新则只补中段缺口。

    此前只按 ``last_date + 1`` 补尾：中间缺的日期（例如派生层因缺股本算不出、
    中断留下的洞）永远不会被补。现在额外接收 :func:`_interior_gaps` 给出的
    缺口窗口，逐窗口生成带 ``gap=True`` 的任务，与尾部任务一起排队。
    """
    gaps = gap_windows or {}
    tasks: list[dict[str, Any]] = []
    skipped = 0
    for code in universe:
        cov = quote_store.coverage('stock', code)
        if cov is None or cov.start is None or cov.end is None:
            skipped += 1
            continue
        begin = cov.start
        if begin < _BAOSTOCK_MIN_DATE:
            begin = _BAOSTOCK_MIN_DATE  # 元数据缺起始日时会写成 date.min
        last = date.fromisoformat(last_dates[code]) if code in last_dates else None
        if last is not None and last > cov.end:
            logger.warning(
                f'[turnover] {code} 本地换手率末日 {last} 晚于行情末日 {cov.end}，'
                f'跳过尾部回补（不回删本地行）')
        for window in gaps.get(code, []):
            start = max(date.fromisoformat(window['start']), begin)
            end = min(date.fromisoformat(window['end']), cov.end)
            if last is not None and end >= last:
                end = last - timedelta(days=1)
            if start <= end:
                tasks.append({'code': code, 'start': start.isoformat(),
                              'end': end.isoformat(), 'gap': True})
        if last is not None:
            begin = max(begin, last + timedelta(days=1))
        if begin > cov.end:
            continue  # 尾部已是最新（中段缺口已在上面单独排队）
        tasks.append({'code': code, 'start': begin.isoformat(),
                      'end': cov.end.isoformat()})
    return tasks, skipped


def _run_chunk(chunk: list[dict[str, Any]], workers: int
               ) -> tuple[list[pl.DataFrame], dict[str, str], list[dict[str, Any]]]:
    """跑一批标的；返回 (数据帧, 已完成 code->末日期, 失败项)。"""
    frames: list[pl.DataFrame] = []
    done: dict[str, str] = {}
    failures: list[dict[str, Any]] = []
    with ProcessPoolExecutor(max_workers=workers, initializer=_worker_init) as pool:
        futures = {pool.submit(_worker_task, task): task for task in chunk}
        for future in as_completed(futures):
            task = futures[future]
            try:
                result = future.result()
            except Exception as exc:  # noqa: BLE001 - 子进程崩溃也要记账
                result = {'code': task['code'], 'records': None,
                          'error': f'{type(exc).__name__}: {exc}'}
            if result.get('records') is None:
                failures.append({
                    'code': result['code'], 'start': task['start'],
                    'end': task['end'], 'error': result.get('error'),
                    # 装饰器内部重试耗尽后才会落到这里，故记最大重试次数
                    'retries_used': 3 if result.get('error') != 'empty' else 0,
                })
                continue
            frames.append(result['records'])
            done[result['code']] = result['last_date']
    return frames, done, failures


def _run_chunk_inline(chunk: list[dict[str, Any]]
                      ) -> tuple[list[pl.DataFrame], dict[str, str], list[dict[str, Any]]]:
    """串行跑一批（单连接复用）：上游对并发登录会拉黑账号，默认走这条路径。"""
    if not _SESSION.get('login'):
        _worker_init()
    frames: list[pl.DataFrame] = []
    done: dict[str, str] = {}
    failures: list[dict[str, Any]] = []
    for task in chunk:
        if _SESSION.get('blocked'):
            break  # 熔断：剩余票不记为失败，留给重跑
        result = _worker_task(task)
        if result.get('records') is None:
            failures.append({
                'code': result['code'], 'start': task['start'], 'end': task['end'],
                'error': result.get('error'),
                'retries_used': 3 if result.get('error') != 'empty' else 0,
            })
            continue
        frames.append(result['records'])
        done[result['code']] = result['last_date']
        time.sleep(0.15)  # 轻微节流，避免触发上游限流
    return frames, done, failures


def _select_universe(quote_store: Any, codes: Iterable[str] | None,
                     max_codes: int | None) -> list[str]:
    """按标的白名单与调试上限裁剪待回补的个股列表。"""
    universe = list(quote_store.codes('stock'))
    if codes is not None:
        wanted = {c.strip().upper() for c in codes if c.strip()}
        universe = [c for c in universe if c in wanted]
    if max_codes is not None:
        universe = universe[:max_codes]
    return universe


def _cleanup_stale_parts(parts_dir: Path) -> None:
    """非续跑时清理上次残留分块（这些分块会被重新计算）。"""
    for stale in parts_dir.glob(_PARTS_GLOB):
        try:
            stale.unlink()
        except OSError as exc:
            logger.warning(f'[turnover] 清理残留分块失败，该分块会被重新计算: {stale}: {exc}')


def _load_resume_state(parts_dir: Path, manifest_path: Path, codes_hash: str,
                       resume: bool, total_chunks: int) -> tuple[bool, set[int], dict[str, str],
                                                                 list[dict[str, Any]], dict[str, Any]]:
    """加载断点状态并校正已完成分块；非续跑时清理残留分块。

    Returns:
        (resuming, completed_parts, completed_codes, failed_items, state)
    """
    state = _load_json(manifest_path)
    completed_parts: set[int] = set()
    resuming = (resume and state.get('codes_hash') == codes_hash
                and state.get('status') in {'running', 'failed'})
    completed_codes: dict[str, str] = dict(state.get('completed') or {}) if resuming else {}
    failed_items: list[dict[str, Any]] = list(state.get('failed') or []) if resuming else []
    if resuming:
        completed_parts = {
            int(idx) for idx in state.get('completed_parts', [])
            if (parts_dir / f'part_{int(idx):05d}.parquet').exists()}
        logger.info(f'[turnover] 断点续跑：已完成 {len(completed_parts)}/{total_chunks} 分块，'
                    f'已有 {len(completed_codes)} 只')
    else:
        _cleanup_stale_parts(parts_dir)
    return resuming, completed_parts, completed_codes, failed_items, state


@dataclass
class _TurnoverRun:
    """一次回补的运行态（分块、断点、进度与累计量）。"""

    chunks: list[list[dict[str, Any]]]
    parts_dir: Path
    manifest_path: Path
    progress_path: Path
    codes_hash: str
    chunk_size: int
    total_codes: int
    started: float
    completed_parts: set[int]
    completed_codes: dict[str, str]
    failed_items: list[dict[str, Any]]
    resuming: bool
    state_started_at: Any
    rows_added: int = 0
    written_codes: int = 0


def _run_turnover_chunks(run: _TurnoverRun, workers: int) -> None:
    """逐分块抓取、落盘并写进度；上游熔断时停在当前分块并保留已落盘结果。"""
    for index, chunk in enumerate(run.chunks):
        if index in run.completed_parts:
            continue
        frames, done, failures = (_run_chunk_inline(chunk) if workers <= 1
                                  else _run_chunk(chunk, workers))
        run.completed_codes.update(done)
        run.failed_items.extend(failures)
        run.written_codes += len(done)

        if frames:
            part_frame = pl.concat(frames, how='vertical_relaxed').sort(
                ['ts_code', 'trade_date'])
            _write_part(run.parts_dir / f'part_{index:05d}.parquet', part_frame)
            run.rows_added += part_frame.height
        blocked = bool(_SESSION.get('blocked'))
        # 熔断时本批未跑完，不能标记 complete，否则重跑会跳过未抓的票
        if not blocked:
            run.completed_parts.add(index)

        _write_json(run.manifest_path, {
            'status': 'running',
            'codes_hash': run.codes_hash,
            'chunk_size': run.chunk_size,
            'total_codes': run.total_codes,
            'total_parts': len(run.chunks),
            'completed_parts': sorted(run.completed_parts),
            # 每批落盘一次进度（票 -> 最新日期），中断后可精确续跑
            'completed': run.completed_codes,
            'failed': run.failed_items,
            'started_at': (run.state_started_at if run.resuming
                           else datetime.now().isoformat(timespec='seconds')),
        })
        _write_progress_csv(run.progress_path, run.completed_codes, run.failed_items)
        elapsed = time.perf_counter() - run.started
        logger.info(
            f'[turnover] 进度 {index + 1}/{len(run.chunks)} 分块，'
            f'已完成 {run.written_codes}/{run.total_codes} 只 / {run.rows_added:,} 行，'
            f'失败 {len(run.failed_items)} 只，已用 {elapsed:.1f}s')
        if blocked:
            logger.error(f'[turnover] 上游熔断，停在分块 {index}/{len(run.chunks)}，'
                         f'已落盘 {run.written_codes} 只，重跑将断点续跑')
            break


def backfill_turnover(quote_store: Any, root: Path | str | None = None, *,
                      codes: Iterable[str] | None = None,
                      chunk_size: int = 200,
                      workers: int = 1,
                      resume: bool = True,
                      dry_run: bool = False,
                      max_codes: int | None = None,
                      refresh_gaps: bool = False,
                      gap_retry_days: int = GAP_RETRY_DAYS) -> dict[str, Any]:
    """全市场换手率回补（幂等 + 断点续跑 + 失败清单）。

    除尾部增量外，还会扫表内**中段缺口**（相邻记录间隔 > :data:`GAP_MIN_DAYS`
    自然日）并按窗口回补；已尝试仍为空的窗口按 :data:`GAP_RETRY_DAYS` 天数
    再试，既不永久跳过也不每轮重抓。

    Args:
        quote_store: ``LocalQuoteStore``，用于取每票本地行情起止日，保证
            turn 只覆盖有行情的区间（避免无效抓取）。
        codes: 限定标的；None 表示列存里的全部个股。
        chunk_size: 每批写盘的标的数（= 断点粒度）。
        workers: 并发进程数。默认 1（串行、单连接复用）：实测 >1 会触发
            baostock 账号拉黑（见模块文档），仅在确认上游放开时调大。
        resume: 复用同一批标的的已完成分块。
        max_codes: 只跑前 N 只（调试用）。
        refresh_gaps: 忽略缺口尝试台账，所有缺口窗口本轮都重试。
        gap_retry_days: 缺口窗口重试间隔（天）。
    """
    resolved_root = Path(root) if root else getattr(quote_store, 'root', default_store_root())
    target = turnover_path(resolved_root)
    parts_dir = _parts_dir(resolved_root)
    parts_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = parts_dir / 'manifest.json'
    progress_path = parts_dir / 'progress.csv'
    gap_state_path = parts_dir / GAP_STATE_FILE

    universe = _select_universe(quote_store, codes, max_codes)

    last_dates = _existing_last_dates(target)
    gaps = _interior_gaps(target) if refresh_gaps else _pending_gaps(
        _interior_gaps(target), _load_gap_attempts(gap_state_path),
        retry_days=gap_retry_days)
    tasks, skipped_no_quotes = _build_tasks(
        quote_store, universe, last_dates, gap_windows=gaps)

    if dry_run:
        total_rows = sum(quote_store.coverage('stock', t['code']).rows for t in tasks)
        logger.info(f'[turnover][dry-run] 待回补 {len(tasks)} 只，'
                    f'约 {total_rows:,} 行，跳过无行情 {skipped_no_quotes} 只')
        return {'codes': len(tasks), 'planned_rows': total_rows,
                'skipped_no_quotes': skipped_no_quotes, 'dry_run': True}

    if not tasks:
        logger.info('[turnover] 无待回补标的，表已是最新')
        return {'codes': 0, 'rows': 0, 'failed': 0, 'elapsed_s': 0.0}

    codes_hash = hashlib.sha1(
        '\n'.join(sorted({t['code'] for t in tasks})).encode('utf-8')).hexdigest()
    chunks = [tasks[i:i + chunk_size] for i in range(0, len(tasks), chunk_size)]

    resuming, completed_parts, completed_codes, failed_items, state = _load_resume_state(
        parts_dir, manifest_path, codes_hash, resume, len(chunks))

    run = _TurnoverRun(
        chunks=chunks, parts_dir=parts_dir, manifest_path=manifest_path,
        progress_path=progress_path, codes_hash=codes_hash, chunk_size=chunk_size,
        total_codes=len(tasks), started=time.perf_counter(),
        completed_parts=completed_parts, completed_codes=completed_codes,
        failed_items=failed_items, resuming=resuming,
        state_started_at=state.get('started_at'),
        written_codes=len(completed_codes),
    )
    _run_turnover_chunks(run, workers)
    empty_windows = _record_gap_attempts(
        gap_state_path, tasks, run.completed_codes, run.failed_items)
    if any(task.get('gap') for task in tasks):
        logger.info(f'[turnover] 中段缺口任务 {sum(1 for t in tasks if t.get("gap"))} 个，'
                    f'上游仍为空待重试窗口 {empty_windows} 个（间隔 {gap_retry_days} 天后再试）')

    parts = [parts_dir / f'part_{idx:05d}.parquet' for idx in sorted(run.completed_parts)
             if (parts_dir / f'part_{idx:05d}.parquet').exists()]
    total_rows = _assemble(parts, target, set(run.completed_codes)) if parts else None

    elapsed = time.perf_counter() - run.started
    _write_json(manifest_path, {
        'status': 'completed' if not run.failed_items else 'completed_with_failures',
        'codes_hash': codes_hash,
        'completed_parts': sorted(run.completed_parts),
        'total_parts': len(chunks),
        'completed_codes': len(run.completed_codes),
        'failed_codes': len(run.failed_items),
        'elapsed_s': round(elapsed, 3),
        'updated_at': datetime.now().isoformat(timespec='seconds'),
    })
    # 合并完成后分块可删（进度已由 manifest + progress.csv 保留）
    for part in parts:
        try:
            part.unlink()
        except OSError as exc:
            logger.warning(f'[turnover] 合并后删除分块失败，需人工清理: {part}: {exc}')

    logger.info(
        f'[turnover] 完成：{len(run.completed_codes)} 只 / {run.rows_added:,} 行新增，'
        f'合并后 {total_rows if total_rows is not None else 0:,} 行，'
        f'失败 {len(run.failed_items)} 只，耗时 {elapsed:.1f}s')
    return {
        'codes': len(tasks),
        'codes_written': len(run.completed_codes),
        'rows_added': run.rows_added,
        'total_rows': total_rows,
        'failed': len(run.failed_items),
        'failed_codes': [item['code'] for item in run.failed_items[:20]],
        'skipped_no_quotes': skipped_no_quotes,
        'elapsed_s': round(elapsed, 3),
        'progress_path': str(progress_path),
        'failed_path': str(progress_path.with_name('failed.csv')),
    }


# ----------------------------------------------------------------------
# 本地派生（免上游）
# ----------------------------------------------------------------------
_SHARES_REL = ('meta', 'factors', 'stock_shares.parquet')


def shares_path(root: Path | str | None = None) -> Path:
    """股本快照路径（``meta/factors/stock_shares.parquet``）。"""
    base = Path(root or default_store_root())
    return base.joinpath(*_SHARES_REL)


def derive_turnover_local(root: Path | str | None = None, *,
                          start: date | None = None,
                          end: date | None = None,
                          codes: Iterable[str] | None = None,
                          dry_run: bool = True) -> dict[str, Any]:
    """用本地行情 ``volume`` 与流通股本派生换手率，只补缺失的 (票, 日)。

    口径：``turn(%) = volume(手) × 100 ÷ float_share(股) × 100``。2026-11-06
    实测：与 baostock 上游值在 99.57 万行样本上中位相对误差 0、p99 = 9e-6，
    仅 1990 年代初（股本表缺早期记录）有偏差，因此可作为上游断供时的替代。

    与 :func:`backfill_turnover` 的区别：不联网、不覆盖既有行（按
    ``(ts_code, trade_date)`` anti join 只补缺口）、单进程毫秒级完成，
    适合每日增量收尾。

    Args:
        root: 列存根目录，默认 ``default_store_root()``。
        start: 起始交易日（含），None 表示不限。
        end: 结束交易日（含），None 表示不限。
        codes: 限定标的，None 表示行情目录下全部个股。
        dry_run: 默认 True，只统计不落盘。

    Returns:
        dict: ``gap_rows`` / ``derived_rows`` / ``written`` / ``no_share_rows``
        / ``by_date`` 等统计。
    """
    resolved = Path(root) if root else default_store_root()
    target = turnover_path(resolved)
    shares_file = shares_path(resolved)
    if not shares_file.exists():
        raise FileNotFoundError(f'股本快照缺失，无法本地派生换手率: {shares_file}')

    shares = (pl.read_parquet(shares_file)
              .select(['ts_code', 'effective_date', 'float_share'])
              .filter(pl.col('float_share').is_not_null() & (pl.col('float_share') > 0))
              .sort(['ts_code', 'effective_date']))

    quote_glob = quotes_glob(resolved, 'stock')
    # 正式库先断言 schema 与契约一致，再投影到换手率所需列
    assert_formal_quote_glob_schema(resolved, 'stock', quote_glob)
    # 下限取 1（只拦空 glob / 布局深度写错）：本函数允许子集与临时根
    # （单市场、单 codes、单测夹具只有个位数分片），全表口径的量级下限
    # 由 paths.quote_kind_files 的 kind 缺省在整表扫描处负责。
    quote_lf = (scan_quotes(resolved, 'stock', columns=['ts_code', 'date', 'volume'],
                            min_files=1, context='turnover 本地派生 quotes/stock')
                .select(['ts_code', pl.col('date').alias('trade_date'), 'volume'])
                .filter(pl.col('volume').is_not_null() & (pl.col('volume') > 0)))
    if start is not None:
        quote_lf = quote_lf.filter(pl.col('trade_date') >= start)
    if end is not None:
        quote_lf = quote_lf.filter(pl.col('trade_date') <= end)
    if codes is not None:
        wanted = [str(c).strip().upper() for c in codes if str(c).strip()]
        if not wanted:
            raise ValueError('codes 过滤后为空')
        quote_lf = quote_lf.filter(pl.col('ts_code').is_in(wanted))

    if target.exists():
        exist_lf = pl.scan_parquet(str(target)).select(['ts_code', 'trade_date'])
        gap_lf = quote_lf.join(exist_lf, on=['ts_code', 'trade_date'], how='anti')
    else:
        gap_lf = quote_lf

    # G-112：派生层生成时按日历剔除非交易日 bar（原始 quotes 不动）
    gap = filter_nontrading_bars(gap_lf.collect().sort(['ts_code', 'trade_date']), resolved)
    if gap.height == 0:
        return {'gap_rows': 0, 'derived_rows': 0, 'written': False,
                'target': str(target)}

    # 两侧都已按 ts_code 排序；by 分组下 polars 无法自行校验有序性，显式关闭告警
    merged = gap.join_asof(
        shares, left_on='trade_date', right_on='effective_date', by='ts_code',
        strategy='backward', check_sortedness=False)
    no_share = merged.filter(pl.col('float_share').is_null()).height
    derived = (merged.filter(pl.col('float_share').is_not_null())
               .with_columns((pl.col('volume') * VOLUME_LOT_TO_SHARE * TURN_PERCENT
                              / pl.col('float_share')).alias('turn'))
               .filter(pl.col('turn') > 0))
    stats: dict[str, Any] = {
        'gap_rows': gap.height,
        'derived_rows': derived.height,
        'no_share_rows': no_share,
        'dropped_nonpositive': merged.height - no_share - derived.height,
        'codes': derived['ts_code'].n_unique() if derived.height else 0,
        'target': str(target),
    }
    if derived.height:
        by_date = derived.group_by('trade_date').len().sort('trade_date')
        stats['date_min'] = str(by_date['trade_date'].min())
        stats['date_max'] = str(by_date['trade_date'].max())
        stats['by_date_tail'] = {str(r['trade_date']): r['len']
                                 for r in by_date.tail(5).to_dicts()}
    if dry_run or derived.height == 0:
        stats['written'] = False
        return stats

    before_rows = (pl.scan_parquet(str(target)).select(pl.len()).collect().item()
                   if target.exists() else 0)
    new = derived.select([
        'ts_code', 'trade_date', 'turn',
        pl.lit(TURN_DERIVED_SOURCE).alias('source'),
        pl.lit(datetime.now()).cast(pl.Datetime('us')).alias('fetched_at'),
    ])
    frames = [pl.scan_parquet(str(target))] if target.exists() else []
    frames.append(new.lazy())
    combined = pl.concat(frames, how='vertical_relaxed').sort(['ts_code', 'trade_date'])

    write_parquet_atomic(
        combined, target, compression='zstd', compression_level=3,
        statistics=True, row_group_size=100_000)

    after_rows = pl.scan_parquet(str(target)).select(pl.len()).collect().item()
    expected = before_rows + new.height
    stats.update({
        'written': True,
        'before_rows': before_rows,
        'after_rows': after_rows,
        'rows_added': after_rows - before_rows,
    })
    if after_rows != expected:
        # anti join 已排除既有键，行数不符说明源表存在重复键，必须暴露
        raise RuntimeError(
            f'换手率派生写入行数异常：预期 {expected:,} 实际 {after_rows:,}')
    # 行数守恒通过后才回写 manifest：写坏了不把错误行数登记成正式值。
    write_factors_manifest(target.parent.parent)
    logger.info(
        f'[turnover] 本地派生完成：{new.height:,} 行 / {stats["codes"]} 只，'
        f'表 {before_rows:,} → {after_rows:,} 行')
    return stats

