#!/usr/bin/env python3

"""本地列存构建器与 CLI。

用法（项目根目录执行）::

    # 全市场首建（个股 + 指数 + 基金），只读 .day，不写库
    .venv\\Scripts\\python.exe -m src.data.local_store build --all

    # 预演，只统计不落盘
    .venv\\Scripts\\python.exe -m src.data.local_store build --all --dry-run

    # 增量：指定标的 / 指定日期之后
    .venv\\Scripts\\python.exe -m src.data.local_store build --codes 600000.SH,000001.SZ
    .venv\\Scripts\\python.exe -m src.data.local_store build --since 2026-10-01

    # 危险操作：用远程库整表覆盖本地因子与分红快照（默认禁止，需二次确认）
    .venv\\Scripts\\python.exe -m src.data.local_store refresh-factors --allow-remote \
        --force-overwrite --confirm OVERWRITE-LOCAL-SNAPSHOT

    # 用本地行情+分红补齐全市场因子快照（不写远程库，断点续跑）
    .venv\\Scripts\\python.exe -m src.data.local_store rebuild-factors

    # 查看列存规模
    .venv\\Scripts\\python.exe -m src.data.local_store stats

构建口径与 ``TdxHandler`` 完全一致：同一份 ``parse_day_file`` 原始记录 →
同一套复权因子来源（本地因子快照优先；缺票时按本地分红现场计算；远程预计算
因子仅作最后兜底，且全为 1.0 时跳过）→ 同一个
``DataSourceBase._normalize_kline`` 出口，保证数值逐行等价。
"""

import argparse
import json
import os
import shutil
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterable, Iterator, cast

import polars as pl
from loguru import logger
from polars.exceptions import PolarsError

from src.data.adj_factor_calculator import AdjFactorCalculator
from src.data.atomic_write import (
    recent_write_facts,
    write_parquet_atomic,
    write_text_atomic,
)
from src.data.changelog import batched_changelog
from src.data.factors_manifest import write_factors_manifest
from src.data.local_store.session_guard import (
    filter_intraday_rows,
    filter_nontrading_rows,
    guarded_source_date,
    should_skip_today,
    store_calendar_dates,
)
from src.data.local_store.store import (
    STORE_VERSION,
    LocalFactorStore,
    LocalQuoteStore,
    quote_factors_need_alignment,
    refresh_quote_factor_columns,
    resolve_store_root,
    verify_quote_factor_consistency,
)
from src.data.sources.base import DataSourceBase
from src.data.tdx_day_parser import (
    parse_day_file,
    read_first_last_trade_date,
    read_recent_records,
)
from src.utils.code_converter import is_fund_code, is_index_code
from src.utils.env_settings import build_workers

_KLINE_COLUMN_MAP = {
    'date': 'date', 'open': 'open', 'high': 'high', 'low': 'low',
    'close': 'close', 'pre_close': 'pre_close', 'volume': 'volume',
    'amount': 'amount', 'pct_chg': 'pct_chg', 'change': 'change',
    'qfq_factor': 'qfq_factor', 'hfq_factor': 'hfq_factor',
}
_DIVIDEND_COLUMNS = [
    'ts_code', 'symbol', 'name', 'dividend_year', 'report_date', 'record_date',
    'ex_date', 'pay_date', 'cash_div', 'share_div', 'total_div',
    'rights_issue_price', 'rights_issue_ratio', 'cash_div_fix', 'share_div_fix',
    'share_div_scope', 'share_div_basis', 'share_div_effective',
]


# ----------------------------------------------------------------------
# 文件发现
# ----------------------------------------------------------------------
def _valid_stock_code(code: str, market: str) -> bool:
    """复用 TdxHandler 的股票/基金代码口径，避免两套判定分叉。"""
    from src.data.tdx_handler import _is_valid_tdx_stock_code  # noqa: PLC0415

    return _is_valid_tdx_stock_code(code, market)


def discover_local_files(tdx_path: Path, data_type: str = 'all') -> list[tuple[str, str, Path]]:
    """扫描通达信 lday 目录，返回 (data_type, ts_code, 文件路径)。

    ``data_type`` 取 ``stock`` / ``index`` / ``fund``：基金（ETF/LOF/封闭式/
    REITs）与个股共用 lday 目录和 32 字节布局，但价格缩放为 ÷1000，必须
    单独成类，不能混入 ``stock`` 目录（否则回测会拿到 10 倍价格）。
    """
    found: list[tuple[str, str, Path]] = []
    for market in ('sh', 'sz', 'bj'):
        lday = tdx_path / market / 'lday'
        if not lday.is_dir():
            continue
        suffix = market.upper()
        for path in lday.glob(f'{market}*.day'):
            code = path.stem[2:]
            if not (code.isdigit() and len(code) == 6):
                continue
            ts_code = f'{code}.{suffix}'
            if is_index_code(ts_code):
                kind = 'index'
            elif is_fund_code(code, market):
                kind = 'fund'
            elif _valid_stock_code(code, market):
                kind = 'stock'
            else:
                continue
            if data_type != 'all' and data_type != kind:
                continue
            found.append((kind, ts_code, path))
    return found


# ----------------------------------------------------------------------
# 单标的构建
# ----------------------------------------------------------------------
def _factor_arrays(
    factor_store: LocalFactorStore,
    ts_code: str,
    dates: list[date],
    closes: list[float],
) -> tuple[pl.Series, pl.Series] | tuple[None, None]:
    """按与 ``TdxHandler._get_adj_factors`` 相同的优先级产出因子数组。

    1. 本地快照有预计算因子 → 按日期左连接 + 前向填充 + 兜底 1.0；
    2. 否则用本地分红快照按 ``AdjFactorCalculator`` 本地计算；
    3. 二者都没有 → 返回 None（调用方填 1.0）。
    """
    snapshot = factor_store.factors(ts_code)
    if snapshot is not None and not snapshot.is_empty():
        joined = pl.DataFrame({'trade_date': dates}).join(
            snapshot, on='trade_date', how='left')
        qfq = joined['qfq_factor'].fill_null(strategy='forward').fill_null(1.0)
        hfq = joined['hfq_factor'].fill_null(strategy='forward').fill_null(1.0)
        return qfq, hfq

    dividends = factor_store.dividends(ts_code)
    if dividends is None or dividends.is_empty():
        return None, None

    div = dividends.filter(pl.col('ex_date').is_not_null())
    if div.is_empty():
        return None, None
    div = div.with_columns([
        pl.col('cash_div').cast(pl.Float64).fill_null(0.0),
        pl.col('share_div').cast(pl.Float64).fill_null(0.0),
        pl.col('rights_issue_ratio').cast(pl.Float64).fill_null(0.0),
        pl.col('rights_issue_price').cast(pl.Float64).fill_null(0.0),
    ])

    prices = pl.DataFrame({
        'ts_code': [ts_code] * len(dates),
        'trade_date': dates,
        'close': closes,
    })
    result = AdjFactorCalculator.calculate_factors(prices, div)
    return result['qfq_factor'], result['hfq_factor']


def _derive_price_change(frame: pl.DataFrame) -> pl.DataFrame:
    """按正式口径重算 ``pre_close / change / pct_chg``（输入须按 ``date`` 升序）。

    口径：``pre_close = close.shift(1) × (qfq_factor.shift(1) / qfq_factor)``；
    无因子列（指数、基金）时退化为 ``close.shift(1)``。首行（无前一日）
    ``pre_close`` 为 null，``pct_chg`` 在 ``pre_close`` 为 0/nulls 时为 null。

    同一个函数在 ``build_frame``（源端序列）与合并后（正式表序列）两处复用，
    保证两条路径的公式只有一份。
    """
    if frame.is_empty():
        return frame
    if 'qfq_factor' in frame.columns and 'hfq_factor' in frame.columns:
        pre_close = pl.col('close').shift(1) * (
            pl.col('qfq_factor').shift(1) / pl.col('qfq_factor'))
    else:
        pre_close = pl.col('close').shift(1)
    return frame.with_columns([
        pre_close.alias('pre_close'),
        (pl.col('close') - pre_close).alias('change'),
        pl.when(pre_close.is_not_null() & (pre_close != 0))
        .then((pl.col('close') / pre_close - 1) * 100)
        .otherwise(None).alias('pct_chg'),
    ])


def build_frame(
    data_type: str,
    ts_code: str,
    day_path: Path,
    factor_store: LocalFactorStore,
    *,
    max_days: int | None = None,
) -> pl.DataFrame:
    """把一个 ``.day`` 文件构造成与现有 TDX 出口逐值一致的 DataFrame。

    ``max_days`` 只解析文件末尾的这么多条记录（``parse_day_file`` 的既有参数），
    供双跑门禁把重算限制在最近 N 个交易日；口径链（因子来源 / 派生列 /
    ``_normalize_kline`` 出口）与全量构建完全同一份代码，不另写一套。
    """
    raw = parse_day_file(day_path, max_days=max_days)
    if raw.is_empty():
        return raw
    raw = raw.sort('date').with_columns(pl.col('date').cast(pl.Date))

    qfq: pl.Series | None = None
    hfq: pl.Series | None = None
    if data_type == 'stock':
        qfq, hfq = _factor_arrays(
            factor_store, ts_code, raw['date'].to_list(), raw['close'].to_list())
    # data_type == 'fund'：本地因子快照与分红快照当前均无基金记录
    # （stock_adj_factor / stock_dividend 里基金行为 0），因此基金不查因子，
    # 统一按因子 1.0（原始价）写入；请求复权时由 DataFetcher 显式告警，
    # 不做「伪复权」也不把因子伪造成非 1 值。

    frame = raw.with_columns(pl.lit(ts_code).alias('ts_code'))
    if qfq is not None and hfq is not None:
        frame = frame.with_columns([
            qfq.alias('qfq_factor'),
            hfq.alias('hfq_factor'),
        ])
    frame = _derive_price_change(frame)
    return DataSourceBase._normalize_kline(
        frame,
        column_map=_KLINE_COLUMN_MAP,
        ts_code=ts_code,
        volume_unit='hand',
        date_format=None,
        include_factors=True,
    )


_MERGE_COMPARE_COLUMNS = ('volume', 'amount', 'pre_close')


def _overlap_content_diff_dates(
    existing: pl.DataFrame, fresh: pl.DataFrame,
) -> list:
    """重叠日期里关键数值列与存量不一致的日期清单（内容判定）。

    源 ``.day`` 重新同步会同时刷新侧车 ``source_mtime_ns``，只比 mtime 分不清
    「真刷新」与「mtime 变了、行值仍是取整旧值」；这里逐行比内容：重叠日期上
    ``volume`` / ``amount`` / ``pre_close``（两侧都存在即比）任一不同即判差异。
    存量该列为 null 时不算差异（走 null 补齐，不算内容冲突）。
    """
    key_cols = [
        name for name in _MERGE_COMPARE_COLUMNS
        if name in existing.columns and name in fresh.columns
    ]
    if not key_cols:
        return []
    left = existing.select(['date', *key_cols]).unique('date')
    right = fresh.select(['date', *key_cols]).unique('date')
    overlap = left.join(right, on='date', suffix='_src')
    if overlap.is_empty():
        return []
    mask = pl.any_horizontal([
        pl.col(name).is_not_null()
        & pl.col(f'{name}_src').is_not_null()
        & (pl.col(name).cast(pl.Float64) != pl.col(f'{name}_src').cast(pl.Float64))
        for name in key_cols
    ])
    return overlap.filter(mask)['date'].to_list()


def _merge_incremental(
    existing: pl.DataFrame, fresh: pl.DataFrame, *, source_updated: bool = False,
) -> pl.DataFrame:
    """增量合并：同日按内容判定取哪一侧整行，其余只补缺失。

    旧实现 ``unique(subset=['date'], keep='last')`` 让新构建值整行覆盖旧值，
    人工修复过的历史行会在下一次增量构建时被源端旧值抹回（2026-11-11 18:07
    的增量构建即因此把 2026-11-10 修好的 3 行 ``pre_close`` 抹回旧值，见
    ``docs/行情重写核查_2026-11-11.md``）。

    现行规则（2026-12-23 起由「比 mtime」改为「比内容」）：
      * 重叠日期逐行比 ``volume`` / ``amount`` / ``pre_close``：不一致则以源端
        整行覆盖（挡住「mtime 已刷新、存量仍是取整旧值」的情形；2026-12-23 的
        5,395 只量额残留即此），一致则整行保留存量、只用源端补 null 单元格；
      * ``source_updated=True``（源 ``.day`` 的 ``st_mtime_ns`` 与侧车不一致，
        即源确实重新同步过）时重叠日期一律以源端为准，与内容判定同向更宽；
      * 源端新增日期照常追加，源端缺行不抹存量行。
    """
    if fresh.is_empty():
        return existing.sort('date')
    if existing.is_empty():
        return fresh.sort('date')
    if source_updated:
        overlap = existing.select('date').unique().join(
            fresh.select('date').unique(), on='date')
        take_source = set(overlap['date'].to_list())
    else:
        take_source = set(_overlap_content_diff_dates(existing, fresh))
    combined = pl.concat([existing, fresh], how='diagonal_relaxed')
    combined = combined.with_row_index('_merge_seq')
    from_existing = pl.col('_merge_seq') < existing.height
    if take_source:
        combined = combined.with_columns(
            pl.when(pl.col('date').is_in(sorted(take_source)))
            .then(pl.when(from_existing).then(1).otherwise(0))
            .otherwise(pl.when(from_existing).then(0).otherwise(1))
            .alias('_prio'))
        combined = combined.sort(['date', '_prio', '_merge_seq'])
    else:
        combined = combined.sort(['date', '_merge_seq'])
    return (
        combined
        .group_by('date', maintain_order=True)
        .agg([
            pl.col(name).drop_nulls().first().alias(name)
            for name in combined.columns
            if name not in ('date', '_merge_seq', '_prio')
        ])
        .sort('date')
    )


# ----------------------------------------------------------------------
# 构建入口
# ----------------------------------------------------------------------
def _last_row_matches(local_last: dict[str, Any], source_row: dict[str, Any]) -> bool:
    """比较本地末行与源末记录是否逐字段一致（OHLC/成交量/成交额）。

    价格与成交额源端为 float32 宽化，本地按 float64 原样落地，因此用
    极小的相对容差即可；成交量两端都是 float64，同源重解析应完全一致。
    """
    if local_last['date'] != source_row['date']:
        return False
    for name in ('open', 'high', 'low', 'close', 'volume', 'amount'):
        a = float(local_last[name])
        b = float(source_row[name])
        if abs(a - b) > max(1e-6, abs(b) * 1e-9):
            return False
    return True


def _source_record_at(path: Path, day: date) -> dict[str, Any] | None:
    """读取源文件中日期为 ``day`` 的末条记录（只读末尾少量记录）。"""
    try:
        records = read_recent_records(path, 5)
    except (OSError, ValueError):
        return None
    for record in reversed(records):
        if record.get('date') == day:
            return record
    return None


def _target_is_stale(
    quote_store: LocalQuoteStore, kind: str, ts_code: str, path: Path, *,
    max_date: date | None = None,
) -> bool:
    """目标是否需要重建：本地缺失、源日期更新、或同日但末行内容已变化。"""
    cov = quote_store.coverage(kind, ts_code)
    if cov is None or not cov.full:
        return True
    _, source_last = read_first_last_trade_date(path)
    effective = guarded_source_date(source_last)
    if effective is None:
        return False
    if max_date is not None and effective > max_date:
        effective = max_date
    if cov.end < effective:
        return True
    if cov.end > effective:
        # 源文件比本地还旧（停更/回退），重建只会截断本地历史，保留现有数据。
        return False
    # 日期相同：用末行内容比对，避免源端修订后静默停在旧值。
    source_row = _source_record_at(path, effective)
    if source_row is None:
        return False
    local = quote_store.read_file(kind, ts_code)
    if local is None or local.is_empty():
        return True
    local_last = local.sort('date').tail(1).to_dicts()[0]
    return not _last_row_matches(local_last, source_row)


def _incremental_plan(
    targets: list[tuple[str, str, Path]], quote_store: LocalQuoteStore,
    max_date: date | None = None,
) -> tuple[int, int]:
    """统计落后标的数量与需重读的源行数（用于 dry-run）。"""
    stale_count = 0
    planned_rows = 0
    for kind, ts_code, path in targets:
        if _target_is_stale(quote_store, kind, ts_code, path, max_date=max_date):
            stale_count += 1
            planned_rows += path.stat().st_size // 32
    return stale_count, planned_rows


@dataclass(frozen=True)
class TargetScan:
    """一次预扫的单个标的判定与源文件指纹。

    ``size`` / ``mtime_ns`` 是判 stale 时源 ``.day`` 的实测指纹；子进程复用时
    先比对这两项，不一致说明源盘在两次扫描之间变了，必须回退逐件自查。
    """

    kind: str
    ts_code: str
    path: str
    stale: bool
    size: int
    mtime_ns: int


def _scan_key(path: Path | str) -> str:
    """预扫结果查表键：绝对化 + 大小写归一，跨父子进程稳定。"""
    return os.path.normcase(os.path.abspath(os.fspath(path)))


def scan_targets(
    tdx_path: Path, quote_store: LocalQuoteStore, *,
    data_type: str = 'all', codes: Iterable[str] | None = None,
    max_date: date | None = None, max_workers: int = 1,
) -> dict[str, TargetScan]:
    """扫描全部源 ``.day``，返回 ``{归一化源路径: 判定 + 指纹}``。

    父进程（日更）用它一次算清 stale 集合与源文件指纹，把结果传给构建子进程，
    避免子进程用同一判定再扫一遍（9,802 个源文件实测 10-15s）。单个源文件读
    失败按「不重写」处理并跳过，与构建循环里的跳过一致。

    ``max_workers>1`` 时按文件并发执行同一判定（判据逐字未变，仅并发读源尾部
    与本地件）；结果是 ``{路径: 判定}``，与串行完全等价。
    """
    wanted = {code.strip().upper() for code in (codes or ()) if code.strip()}
    targets = [
        (kind, ts_code, path)
        for kind, ts_code, path in discover_local_files(tdx_path, data_type)
        if not wanted or ts_code.upper() in wanted
    ]

    def _one(item: tuple[str, str, Path]) -> tuple[str, TargetScan] | None:
        kind, ts_code, path = item
        try:
            stale = _target_is_stale(
                quote_store, kind, ts_code, path, max_date=max_date)
            stat = path.stat()
        except (OSError, ValueError, RuntimeError):
            return None
        return _scan_key(path), TargetScan(
            kind=kind, ts_code=ts_code, path=str(path), stale=stale,
            size=stat.st_size, mtime_ns=stat.st_mtime_ns)

    if max_workers <= 1:
        results = map(_one, targets)
        scans = dict(item for item in results if item is not None)
        return scans
    from concurrent.futures import ThreadPoolExecutor  # noqa: PLC0415

    scans: dict[str, TargetScan] = {}
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for item in pool.map(_one, targets):
            if item is not None:
                scans[item[0]] = item[1]
    return scans


def stale_targets(
    tdx_path: Path, quote_store: LocalQuoteStore, *,
    data_type: str = 'all', codes: Iterable[str] | None = None,
    max_date: date | None = None,
) -> list[tuple[str, str, Path]]:
    """列出增量构建真正会重写的目标（与 ``_target_is_stale`` 同一判定）。

    日更的「预期变更集合」必须与构建写盘口径一致：源 ``.day`` 被重新同步后，
    即使末根日期没前进，只要末行内容（OHLC/量额）变了，构建也会重写该件。
    只按末根日期推导预期会把这类正常刷新误报成「预期外改动」。这里只读探测，
    不落盘。
    """
    return [
        (scan.kind, scan.ts_code, Path(scan.path))
        for scan in scan_targets(
            tdx_path, quote_store, data_type=data_type, codes=codes,
            max_date=max_date).values()
        if scan.stale
    ]


def dump_stale_plan(
    scans: dict[str, TargetScan], dest: Path, *, max_date: date | None = None,
) -> None:
    """把父进程预扫结果写成子进程可读的 JSON（临时文件，不进仓库）。"""
    payload = {
        'version': 1,
        'max_date': max_date.isoformat() if max_date else None,
        # 盘中守卫的有效性依赖当前时刻；记录父进程当时的守卫状态，供子进程比对，
        # 防止跨越 15:45 定版时刻后仍沿用「当日 bar 不参与判定」的旧结论。
        'guard_active': should_skip_today(),
        'entries': {
            key: {
                'kind': scan.kind, 'ts_code': scan.ts_code, 'path': scan.path,
                'stale': scan.stale, 'size': scan.size,
                'mtime_ns': scan.mtime_ns,
            }
            for key, scan in scans.items()
        },
    }
    dest.write_text(
        json.dumps(payload, ensure_ascii=False, separators=(',', ':')),
        encoding='utf-8')


def load_stale_plan(
    src: str | os.PathLike[str], *, max_date: date | None = None,
) -> dict[str, TargetScan] | None:
    """读取父进程预扫结果；格式不符或 ``max_date`` 不一致时返回 ``None``。

    返回 ``None`` 表示「不可复用」，调用方回退逐件自查——宁可多扫一遍，也不
    盲信一份口径或格式对不上的结果。
    """
    try:
        payload = json.loads(Path(src).read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return None
    if not isinstance(payload, dict) or payload.get('version') != 1:
        return None
    expected_max = max_date.isoformat() if max_date else None
    if payload.get('max_date') != expected_max:
        return None
    if payload.get('guard_active') != should_skip_today():
        return None
    entries = payload.get('entries')
    if not isinstance(entries, dict):
        return None
    scans: dict[str, TargetScan] = {}
    for key, item in entries.items():
        if not isinstance(item, dict):
            return None
        try:
            scans[str(key)] = TargetScan(
                kind=str(item['kind']), ts_code=str(item['ts_code']),
                path=str(item['path']), stale=bool(item['stale']),
                size=int(item['size']), mtime_ns=int(item['mtime_ns']))
        except (KeyError, TypeError, ValueError):
            return None
    return scans


def _precomputed_verdict(
    scans: dict[str, TargetScan] | None, path: Path,
) -> bool | None:
    """用父进程预扫结果判 stale；拿不到可用结果时返回 ``None`` 交回自查。"""
    if not scans:
        return None
    entry = scans.get(_scan_key(path))
    if entry is None:
        return None
    try:
        stat = path.stat()
    except OSError:
        return None
    if stat.st_size != entry.size or stat.st_mtime_ns != entry.mtime_ns:
        # 源盘在两次扫描之间变了（重新同步/盘中追加），指纹对不上就不复用。
        return None
    return entry.stale


def _target_needs_rebuild(
    quote_store: LocalQuoteStore, kind: str, ts_code: str, path: Path, *,
    max_date: date | None = None,
    precomputed: dict[str, TargetScan] | None = None,
) -> bool:
    """是否需重建：优先复用预扫判定，指纹不符 / 无记录则回退 ``_target_is_stale``。"""
    verdict = _precomputed_verdict(precomputed, path)
    if verdict is not None:
        return verdict
    return _target_is_stale(
        quote_store, kind, ts_code, path, max_date=max_date)



def _merge_source_with_existing(
    quote_store: LocalQuoteStore, kind: str, ts_code: str,
    fresh: pl.DataFrame, since: date | None,
    *, source_mtime_ns: int | None = None,
) -> tuple[pl.DataFrame, bool]:
    """把源端新帧与存量合并，返回（待写入帧, 是否完整覆盖）。

    源端 ``.day`` 并不保证是存量的超集：代码复用换段、停更后回退、同步
    进程盘中重写历史，都会让源端区间比本地短。因此重建一律按
    ``(date)`` 做 upsert —— 保留存量所有行，同日以源端为准 —— 而不是
    用源端整只覆盖本地。源端缺失的历史行只可能来自此前的缺口回补，
    整只覆盖会把它静默删掉。

    同日是否以源端为准以内容为准：重叠日期逐行比 ``volume`` / ``amount`` /
    ``pre_close``，不一致即取源端整行（2026-12-23 的 5,395 只量额残留就是
    mtime 已刷新、行值仍是取整旧值，只比 mtime 判不出来）；入参
    ``source_mtime_ns`` 与侧车 ``daily_index.source_mtime_ns`` 不一致时视为
    源已重新同步，重叠行一律取源端；侧车无记录时只走内容判定。

    ``since`` 只影响从源端取哪一段（无存量时写入的是尾段，标记非完整）；
    有存量时始终合并。
    """
    existing = quote_store.read_file(kind, ts_code)
    if existing is not None and not existing.is_empty():
        tail = fresh.filter(pl.col('date') >= since) if since is not None else fresh
        cov = quote_store.coverage(kind, ts_code)
        source_updated = (
            source_mtime_ns is not None and cov is not None
            and cov.source_mtime_ns is not None
            and int(cov.source_mtime_ns) != int(source_mtime_ns))
        return _merge_incremental(
            existing, tail, source_updated=source_updated), True
    if since is not None:
        return fresh.filter(pl.col('date') >= since), False
    return fresh, True


def _rebuild_target(
    quote_store: LocalQuoteStore,
    factor_store: LocalFactorStore,
    kind: str,
    ts_code: str,
    path: Path,
    *,
    since: date | None,
    max_date: date | None,
    force_intraday: bool,
    calendar_dates: frozenset[date] | None = None,
    blocked: list[tuple[str, date]] | None = None,
    align_pending: dict[str, list[str]] | None = None,
) -> int | None:
    """重建单标的并返回写入行数；源记录为空时返回 None。

    ``calendar_dates`` 非空时，源端新帧里日期不在交易日历内的行会在合并前
    被丢弃（TDX 对无成交标的写 ``close=1.0`` 的自然日占位行，含周末与法定
    假日）。这里只挡源端新行，存量行仍由 ``_merge_source_with_existing``
    原样保留；``blocked`` 用于把被挡行回传给调用方统计，缺省不记。
    """
    fresh = build_frame(kind, ts_code, path, factor_store)
    # 源 ``.day`` 首行日期（TDX 起点）：在 since / 日历过滤**之前**取，代表源文件
    # 本身的第一行。落进 ``daily_index.source_start``，供下游判定「本地起点早于
    # TDX 起点」的混合来源文件（G-139：000004.SZ 112 行来自一次性外部导入）。
    # 零额外 IO：``build_frame`` 已把整个 ``.day`` 读成帧。
    source_start = cast('date | None', fresh['date'].min()) if not fresh.is_empty() else None
    fresh = filter_intraday_rows(fresh, force=force_intraday)
    if max_date is not None:
        fresh = fresh.filter(pl.col('date') <= max_date)
    fresh, blocked_dates = filter_nontrading_rows(fresh, calendar_dates)
    if blocked_dates:
        head = ', '.join(d.isoformat() for d in blocked_dates[:5])
        more = '…' if len(blocked_dates) > 5 else ''
        logger.warning(
            f'[local-store] {ts_code} 源端含 {len(blocked_dates)} 个非交易日'
            f'（{head}{more}），已挡在落盘前')
        if blocked is not None:
            blocked.extend((ts_code, d) for d in blocked_dates)
    if fresh.is_empty():
        return None
    fresh, full = _merge_source_with_existing(
        quote_store, kind, ts_code, fresh, since,
        source_mtime_ns=path.stat().st_mtime_ns)
    if fresh.is_empty():
        return None
    # 合并后按正式表序列重算派生列：源端 ``.day`` 并不保证是本地历史的超集，
    # 缺行时 ``build_frame`` 的 ``shift(1)`` 只看得到源端序列，会把 ``pre_close``
    # 指到 t-2 甚至跨年（880581.SH 源端比本地少 1,087 行）。2026-11-11 18:07 的
    # 增量构建正是因此把 2026-11-10 修好的 3 行 ``pre_close`` 又抹回旧值
    # （见 docs/行情重写核查_2026-11-11.md）。合并后的序列才是「前一日」的正确定义。
    #
    # 基金显式跳过：基金 ``qfq_factor`` 恒为 1.0，除权调整全部落在 ``hfq_factor``
    # 上；源端停更后的回补行 ``pre_close`` 由基金侧链路按除权口径写入。实测口径差
    # 329 行 / 183 只，例 161911.SZ 2019-09-24：前收 1.014，hfq_factor
    # 1.461617→1.488043，pre_close 0.996 = 1.014×1.461617/1.488043。按
    # ``close.shift(1)`` 重算会把这批正常的除权昨收改回原始昨收、change/pct_chg
    # 同步失真——那是另一套口径，不是本函数要修的对象。
    #
    # 收尾只补派生列占位（``_fill_derived_nulls``：首行 pre_close/change/pct_chg
    # 的 null → 0.0，与存量首行口径一致）。价格与量额不再填 0：构建路径
    # ``_normalize_kline`` 第 7 步已剔除价格缺失行，任何 0 价都不会借占位口径
    # 落库（DG-31 的「空值从 0 变成 N」也仍按本节口径处理）。
    if kind in ('stock', 'index'):
        fresh = DataSourceBase._fill_derived_nulls(_derive_price_change(fresh))
    # 先判后读：用刚算好的内存帧判断因子副本是否已与快照一致，一致则收尾
    # 不必再读回这份 parquet；判定不确定（缺快照等）时按 False 处理、走原路径。
    if align_pending is not None and quote_factors_need_alignment(
            fresh, ts_code, factor_store):
        align_pending.setdefault(kind, []).append(ts_code)
    return quote_store.write_daily(
        kind, ts_code, fresh, full=full,
        source_mtime_ns=path.stat().st_mtime_ns,
        source_start=source_start)


def _factor_snapshot_mtimes(factor_store: LocalFactorStore) -> tuple[int | None, int | None]:
    """因子快照两个文件的 mtime_ns，用于判定构建期间快照是否被替换。"""
    result: list[int | None] = []
    for path in (factor_store.factor_path, factor_store.fund_factor_path):
        try:
            result.append(path.stat().st_mtime_ns)
        except OSError:
            result.append(None)
    return result[0], result[1]


def _align_written_factor_copies(
    quote_store: LocalQuoteStore,
    factor_store: LocalFactorStore,
    written_by_kind: dict[str, list[str]],
    *,
    align_by_kind: dict[str, list[str]] | None = None,
) -> dict[str, Any]:
    """把本次写入标的的行情内嵌因子副本对齐到权威快照。

    增量补数追加的新行可能带着默认因子 1.0（尤其基金：源 ``.day`` 没有
    因子列），而权威快照只到前一交易日。若不在同一次构建内对齐，行情副本
    就会与快照漂移，直到有人手工跑 ``sync-quote-factors`` /
    ``factor-governance``。只处理本次写入的标的，避免每次构建全市场重扫。

    ``align_by_kind`` 为构建期「先判后读」的结论：给出时只对齐其中列出的
    标的（构建时已用内存帧确认与快照一致的不再重读）；``None`` 表示无法
    确认（如构建期间快照被替换），退回对全部写入标的逐份重读的原路径。
    """
    aligned: dict[str, Any] = {}
    for kind, written_codes in written_by_kind.items():
        codes = written_codes if align_by_kind is None else align_by_kind.get(kind, [])
        if not codes:
            continue
        try:
            aligned[kind] = refresh_quote_factor_columns(
                quote_store, factor_store, codes=codes, kind=kind)
        except (OSError, ValueError, RuntimeError, PolarsError) as exc:
            logger.warning(
                f'[local-store] {kind} 因子副本对齐失败'
                f'（{len(codes)} 只）：{exc}'
            )
    if aligned:
        logger.info(f'[local-store] 构建收尾因子副本对齐：{aligned}')
    return aligned


def _persist_build_facts(
    quote_store: LocalQuoteStore, written_by_kind: dict[str, list[str]],
) -> None:
    """把本次写入的行情 sha/rows/columns 追加进日更 manifest 事实缓存。

    构建是独立子进程，日更的 ``facts_hash`` 步在父进程里。两者通过已有的
    ``FactsCache`` 文件交接（环境变量 ``QUANT_MANIFEST_HASH_CACHE`` 由日更
    注入，未注入即不写）。缓存键是 ``(size, mtime_ns)``，文件被再次改写就
    自动失效，不会拿旧 sha 顶替——与 ``file_facts`` 的判据完全一致。
    """
    import os  # noqa: PLC0415

    from src.data.hash_cache import ENV_CACHE_PATH  # noqa: PLC0415

    raw = os.environ.get(ENV_CACHE_PATH, '').strip()
    if not raw:
        return
    from src.data.atomic_write import recent_write_facts  # noqa: PLC0415
    from src.data.hash_cache import FactsCache  # noqa: PLC0415

    cache = FactsCache(raw)
    updated = 0
    for kind, codes in written_by_kind.items():
        for code in codes:
            path = quote_store.quote_path(kind, code)
            try:
                stat = path.stat()
            except OSError:
                continue
            facts = recent_write_facts(path, stat)
            if not facts or facts.get('rows') is None or facts.get('columns') is None:
                continue
            cache.put(path, stat, {
                'bytes': int(stat.st_size),
                'sha256': str(facts['sha256']),
                'rows': int(facts['rows']),
                'columns': list(facts['columns']),
            })
            updated += 1
    if updated:
        cache.save()
        logger.info(f'[local-store] 构建写入事实已并入 manifest 缓存：{updated} 件')


@dataclass(frozen=True)
class _TargetOutcome:
    """单个标的构建结果（worker → 主线程的不可变交接物）。

    ``status`` 取 ``uptodate``（增量跳过）/ ``skipped``（源为空或被过滤）/
    ``written``（已写盘）/ ``error``（构建异常，已按原语义降级为告警）四类。
    ``blocked`` 与 ``needs_align`` 是该标的自身的副作用，交回主线程聚合，
    避免多个 worker 共享可变列表。
    """

    status: str
    kind: str
    ts_code: str
    rows: int = 0
    blocked: tuple[tuple[str, date], ...] = ()
    needs_align: bool = False
    error: str = ''


def _process_target(
    target: tuple[str, str, Path],
    *,
    quote_store: LocalQuoteStore,
    factor_store: LocalFactorStore,
    incremental: bool,
    since: date | None,
    max_date: date | None,
    force_intraday: bool,
    calendar_dates: frozenset[date] | None,
    precomputed_targets: dict[str, TargetScan] | None,
) -> _TargetOutcome:
    """构建单个标的（在 worker 线程内执行，不更新任何共享计数）。

    异常语义与串行版逐字一致：只把 ``OSError / ValueError / RuntimeError``
    降级为「跳过 + 告警」，其它异常原样抛出，由主线程判定为致命。
    """
    kind, ts_code, path = target
    blocked: list[tuple[str, date]] = []
    align_pending: dict[str, list[str]] = {}
    try:
        if incremental and not _target_needs_rebuild(
                quote_store, kind, ts_code, path, max_date=max_date,
                precomputed=precomputed_targets):
            return _TargetOutcome('uptodate', kind, ts_code)
        written = _rebuild_target(
            quote_store, factor_store, kind, ts_code, path,
            since=since, max_date=max_date, force_intraday=force_intraday,
            calendar_dates=calendar_dates, blocked=blocked,
            align_pending=align_pending)
        if written is None:
            return _TargetOutcome(
                'skipped', kind, ts_code, blocked=tuple(blocked))
        return _TargetOutcome(
            'written', kind, ts_code, rows=written, blocked=tuple(blocked),
            needs_align=bool(align_pending.get(kind)))
    except (OSError, ValueError, RuntimeError) as exc:
        return _TargetOutcome(
            'error', kind, ts_code, blocked=tuple(blocked), error=str(exc))


@dataclass
class _BuildAggregate:
    """主循环的聚合结果（只在主线程写入，worker 不接触）。"""

    written_rows: int = 0
    written_files: int = 0
    skipped: int = 0
    skipped_uptodate: int = 0
    nontrading_blocked: list[tuple[str, date]] = field(default_factory=list)
    written_by_kind: dict[str, list[str]] = field(default_factory=dict)
    align_pending: dict[str, list[str]] = field(default_factory=dict)


def _run_build_targets(
    targets: list[tuple[str, str, Path]],
    quote_store: LocalQuoteStore,
    factor_store: LocalFactorStore,
    *,
    incremental: bool,
    since: date | None,
    max_date: date | None,
    force_intraday: bool,
    calendar_dates: frozenset[date] | None,
    precomputed_targets: dict[str, TargetScan] | None,
    workers: int,
    started: float,
) -> _BuildAggregate:
    """串行或并发跑完主循环，计数与副作用全部回主线程聚合。

    ``workers<=1`` 直接串行；否则用线程池并发单件构建。两种路径共用同一个
    ``_process_target``，异常语义与结果内容一致，区别只在执行线程。
    """
    worker_kwargs: dict[str, Any] = {
        'quote_store': quote_store, 'factor_store': factor_store,
        'incremental': incremental, 'since': since, 'max_date': max_date,
        'force_intraday': force_intraday, 'calendar_dates': calendar_dates,
        'precomputed_targets': precomputed_targets,
    }
    indexed_targets = list(enumerate(targets, start=1))
    total = len(targets)

    def _iter_outcomes() -> Iterator[tuple[int, _TargetOutcome]]:
        """按提交顺序产出（序号, 结果）；``workers<=1`` 直接串行。"""
        if workers <= 1:
            for index, target in indexed_targets:
                yield index, _process_target(target, **worker_kwargs)
            return
        with ThreadPoolExecutor(
                max_workers=workers, thread_name_prefix='local-build') as pool:
            for (index, _), outcome in zip(
                    indexed_targets, pool.map(
                        lambda item: _process_target(item[1], **worker_kwargs),
                        indexed_targets),
                    strict=True):
                yield index, outcome

    # 线程池只并行单件构建；``pool.map`` 按提交顺序返回，``written_by_kind``
    # 的顺序与串行版一致（产物本身与顺序无关，此处只为收尾遍历确定性）。
    agg = _BuildAggregate()
    for index, outcome in _iter_outcomes():
        agg.nontrading_blocked.extend(outcome.blocked)
        if outcome.status == 'uptodate':
            agg.skipped_uptodate += 1
        elif outcome.status == 'skipped':
            agg.skipped += 1
        elif outcome.status == 'written':
            agg.written_rows += outcome.rows
            agg.written_files += 1
            agg.written_by_kind.setdefault(outcome.kind, []).append(outcome.ts_code)
            if outcome.needs_align:
                agg.align_pending.setdefault(
                    outcome.kind, []).append(outcome.ts_code)
        else:  # error：与串行版同为「跳过 + 告警」，不因并发升级或降级
            agg.skipped += 1
            logger.warning(
                f'[local-store] 构建 {outcome.ts_code} 失败: {outcome.error}')

        if index % 500 == 0 or index == total:
            elapsed = time.perf_counter() - started
            logger.info(
                f'[local-store] 进度 {index}/{total}，已写 {agg.written_files} 文件 / '
                f'{agg.written_rows:,} 行，跳过已最新 {agg.skipped_uptodate} 个 / '
                f'跳过空或失败 {agg.skipped} 个，已用 {elapsed:.1f}s')
    return agg


def build(
    config: Any,
    quote_store: LocalQuoteStore,
    factor_store: LocalFactorStore,
    *,
    data_type: str = 'all',
    codes: Iterable[str] | None = None,
    since: date | None = None,
    incremental: bool = False,
    target_date: date | None = None,
    max_date: date | None = None,
    force_intraday: bool = False,
    dry_run: bool = False,
    precomputed_targets: dict[str, TargetScan] | None = None,
    workers: int = 4,
) -> dict[str, Any]:
    """执行构建（全量或增量），返回统计信息（供 CLI 与测试使用）。

    构建期所有走 ``atomic_write`` 的台账行按批落盘（累计 200 条或 5 秒刷一次，
    退出强制 flush），把 9,000+ 次 fsync 压成约 50 次。``precomputed_targets``
    为父进程预扫结果，仅当源文件指纹未变时复用，不一致自动回退自查。

    ``workers`` 是主循环的并发线程数（默认 4）：单件瓶颈在 H 盘机械盘的
    随机读，线程数继续加大不会线性改善，故默认保守；``workers<=1`` 走原
    串行路径。并发只并行单件构建，计数与副作用聚合仍在主线程完成。
    """
    with batched_changelog():
        return _build_impl(
            config, quote_store, factor_store,
            data_type=data_type, codes=codes, since=since,
            incremental=incremental, target_date=target_date,
            max_date=max_date, force_intraday=force_intraday,
            dry_run=dry_run, precomputed_targets=precomputed_targets,
            workers=workers)


def _build_impl(
    config: Any,
    quote_store: LocalQuoteStore,
    factor_store: LocalFactorStore,
    *,
    data_type: str = 'all',
    codes: Iterable[str] | None = None,
    since: date | None = None,
    incremental: bool = False,
    target_date: date | None = None,
    max_date: date | None = None,
    force_intraday: bool = False,
    dry_run: bool = False,
    precomputed_targets: dict[str, TargetScan] | None = None,
    workers: int = 4,
) -> dict[str, Any]:
    """构建主体（由 :func:`build` 包一层批量台账上下文后调用）。"""
    tdx_path_raw = getattr(getattr(config, 'data', None), 'tdx_data_path', '') or ''
    tdx_path = Path(str(tdx_path_raw))
    if not tdx_path.is_dir():
        raise FileNotFoundError(f'通达信数据路径不存在: {tdx_path}')

    targets = discover_local_files(tdx_path, data_type)
    if codes:
        wanted = {c.strip().upper() for c in codes if c.strip()}
        targets = [t for t in targets if t[1].upper() in wanted]
    if not targets:
        logger.warning('未发现可构建的通达信文件')
        return {'symbols': 0, 'rows': 0, 'elapsed_s': 0.0, 'files': 0}

    started = time.perf_counter()
    #: 交易日历只取一次：源端 ``.day`` 对无成交标的写自然日占位行（含周末与
    #: 法定假日），必须挡在落盘前；日历不可用时为 None，此时放行不拦。
    calendar_dates = store_calendar_dates(quote_store.root)
    factor_mtime_before = _factor_snapshot_mtimes(factor_store)
    total = len(targets)

    if dry_run:
        planned_rows = sum(t[2].stat().st_size // 32 for t in targets)
        if incremental:
            stale_count, planned_rows = _incremental_plan(
                targets, quote_store, max_date=max_date)
            total = stale_count
            logger.info(
                f'[dry-run] 增量模式：{len(targets)} 个标的中 {total} 个落后，'
                f'预计重读约 {planned_rows:,} 行，目标目录 {quote_store.root}')
        else:
            logger.info(
                f'[dry-run] 计划构建 {total} 个文件，约 {planned_rows:,} 行，'
                f'目标目录 {quote_store.root}')
        return {
            'symbols': total,
            'rows': planned_rows,
            'elapsed_s': round(time.perf_counter() - started, 3),
            'files': 0,
            'dry_run': True,
        }

    if not (incremental or codes or since):
        # 全量重建会就地覆盖正式文件，DG-11 要求先留可回滚快照。
        _snapshot_quotes_dir(quote_store, data_type)

    agg = _run_build_targets(
        targets, quote_store, factor_store,
        incremental=incremental, since=since, max_date=max_date,
        force_intraday=force_intraday, calendar_dates=calendar_dates,
        precomputed_targets=precomputed_targets, workers=workers,
        started=started)
    #: 本次被挡下的（标的, 日期），用于构建统计与日志
    nontrading_blocked = agg.nontrading_blocked
    #: 本次实际写入的标的，用于收尾做因子副本对齐（不重扫全市场）
    written_by_kind = agg.written_by_kind
    #: 构建期用内存帧判定「确需对齐」的标的；其余收尾不再重读
    align_pending = agg.align_pending
    written_rows = agg.written_rows
    written_files = agg.written_files
    skipped = agg.skipped
    skipped_uptodate = agg.skipped_uptodate

    # 覆盖度元数据写失败不得中断后续收尾：2026-11-11 16:25 的全量重建正是
    # 在 flush_meta 抛错后直接崩掉，导致因子副本对齐被整段跳过，633 只基金
    # 的 qfq/hfq 退化为 1.0。收尾逻辑见 ``_finalize_build``。
    nontrading: dict[str, Any] = {
        'rows': len(nontrading_blocked),
        'codes': len({code for code, _ in nontrading_blocked}),
        'dates': sorted({day for _, day in nontrading_blocked}),
    }
    if nontrading['rows']:
        logger.warning(
            f'[local-store] 本次构建挡下非交易日行 {nontrading["rows"]:,} 行 / '
            f'{nontrading["codes"]} 只 / {len(nontrading["dates"])} 个日期')
    # 构建期间因子快照被替换时，内存帧的判定已过期，退回逐份重读的原路径。
    if _factor_snapshot_mtimes(factor_store) != factor_mtime_before:
        logger.warning(
            '[local-store] 构建期间因子快照被替换，因子副本对齐退回全量读取')
        align_by_kind: dict[str, list[str]] | None = None
    else:
        align_by_kind = align_pending
    return _finalize_build(
        config, quote_store, factor_store, written_by_kind,
        written_files=written_files, written_rows=written_rows,
        skipped=skipped, skipped_uptodate=skipped_uptodate,
        data_type=data_type, codes=codes, since=since,
        incremental=incremental, target_date=target_date, started=started,
        nontrading=nontrading, align_by_kind=align_by_kind)


def _write_quote_kind_ledgers(
    quote_store: LocalQuoteStore, written_by_kind: dict[str, list[str]],
) -> dict[str, Any]:
    """写 kind 级台账（每 kind 一份）：各标的最新日期 / 行数 / sha256 / mtime。

    事实全部来自构建期内存：``recent_write_facts`` 的 sha/bytes/mtime/rows 与
    ``coverage`` 的覆盖末日，不再逐件重读、也不扫全库。台账是逐件
    ``<code>.manifest.json`` 的替代记账；缺省模式下侧车照旧写，是否停写由日更
    开关 ``QUANT_QUOTES_SIDECAR_MODE=ledger`` 决定。
    """
    if not written_by_kind:
        logger.info('[local-store] kind 台账：本轮无写入标的，跳过')
        return {'written': 0, 'skipped': 'no_written_symbols'}
    result: dict[str, Any] = {}
    for kind, codes in sorted(written_by_kind.items()):
        updates: dict[str, dict[str, Any]] = {}
        for code in codes:
            facts = recent_write_facts(quote_store.quote_path(kind, code)) or {}
            cov = quote_store.coverage(kind, code)
            updates[code] = {
                'last_date': None if cov is None else cov.end.isoformat(),
                'rows': facts.get('rows'),
                'bytes': facts.get('bytes'),
                'mtime_ns': facts.get('mtime_ns'),
                'sha256': facts.get('sha256'),
            }
        result[kind] = quote_store.write_kind_ledger(kind, updates=updates)
    return result


def _finalize_build(
    config: Any,
    quote_store: LocalQuoteStore,
    factor_store: LocalFactorStore,
    written_by_kind: dict[str, list[str]],
    *,
    written_files: int,
    written_rows: int,
    skipped: int,
    skipped_uptodate: int,
    data_type: str,
    codes: Iterable[str] | None,
    since: date | None,
    incremental: bool,
    target_date: date | None,
    started: float,
    nontrading: dict[str, Any] | None = None,
    align_by_kind: dict[str, list[str]] | None = None,
) -> dict[str, Any]:
    """写盘后的收尾：元数据、因子副本对齐、状态与复验。

    三项收尾互相隔离，任一项失败都要把错误回报出去但不得短路后面几项——
    元数据问题不能连带让因子副本对齐（数据层）静默跳过。
    """
    nontrading = nontrading or {'rows': 0, 'codes': 0, 'dates': []}
    meta_error: str | None = None
    try:
        quote_store.flush_meta()
    except (OSError, ValueError, RuntimeError, TypeError, PolarsError) as exc:
        meta_error = f'{type(exc).__name__}: {exc}'
        logger.error(
            f'[local-store] flush_meta 失败（{meta_error}），'
            f'继续执行因子副本对齐；事后请跑 rescan-meta 修复覆盖度元数据')

    # quotes/manifest.json 是人工维护的目录级总账，行情落盘后必须按磁盘实测回写，
    # 否则下游按 manifest 判新鲜度会低估值。失败只告警，不阻断后续收尾。
    try:
        refresh_quotes_manifest(quote_store.root)
    except (OSError, ValueError, RuntimeError, TypeError) as exc:
        logger.error(
            f'[local-store] quotes/manifest.json 回写失败'
            f'（{type(exc).__name__}: {exc}），事后请手工重算总账')

    # 增量补数追加的新行可能带着默认因子 1.0（尤其基金：源 .day 没有因子列），
    # 而权威快照只到前一交易日。若不在同一次构建内对齐，行情内嵌副本就会
    # 与快照漂移，直到有人手工跑 sync-quote-factors / factor-governance。
    # 这里只处理本次写入的标的，避免每次构建全市场重扫。
    factor_alignment = _align_written_factor_copies(
        quote_store, factor_store, written_by_kind, align_by_kind=align_by_kind)
    # 对齐可能重写部分文件：事实缓存必须在它之后按最终字节登记。
    _persist_build_facts(quote_store, written_by_kind)
    # kind 级台账：用构建期内存事实（覆盖度末日期/行数 + 写盘 sha/bytes/mtime），
    # 不重读源、不扫全库；它是逐件侧车的替代记账，缺省侧车照旧写（开关在日更侧）。
    kind_ledgers = _write_quote_kind_ledgers(quote_store, written_by_kind)

    elapsed = time.perf_counter() - started
    stats = quote_store.stats()
    state_error: str | None = None
    try:
        quote_store.write_state({
            'last_build': 'incremental' if (codes or since or incremental) else 'full',
            'data_type': data_type,
            'symbols': stats['symbols'],
            'rows': stats['rows'],
            'files': stats['files'],
            'disk_bytes': stats['disk_bytes'],
            'elapsed_s': round(elapsed, 3),
            'skipped': skipped,
            'skipped_uptodate': skipped_uptodate,
            'target_date': target_date.isoformat() if target_date else None,
            'nontrading_blocked_rows': nontrading['rows'],
            'nontrading_blocked_dates': [
                d.isoformat() for d in nontrading['dates']],
        })
    except (OSError, ValueError, RuntimeError, TypeError) as exc:
        state_error = f'{type(exc).__name__}: {exc}'
        logger.error(f'[local-store] 构建状态写入失败：{state_error}')
    logger.info(
        f'[local-store] 构建完成：{written_files} 文件 / {written_rows:,} 行，'
        f'跳过已最新 {skipped_uptodate} 个，耗时 {elapsed:.1f}s，'
        f'列存共 {stats["rows"]:,} 行 / {stats["files"]} 文件 / '
        f'{stats["disk_bytes"] / 1024 / 1024:.1f} MB')
    if target_date is not None:
        verify_incremental_target(
            config, quote_store, target_date=target_date, data_type=data_type)
    return {
        'symbols': written_files,
        'rows': written_rows,
        'elapsed_s': round(elapsed, 3),
        'files': written_files,
        'skipped': skipped,
        'skipped_uptodate': skipped_uptodate,
        'nontrading_blocked': nontrading,
        'factor_alignment': factor_alignment,
        'kind_ledgers': kind_ledgers,
        'meta_error': meta_error,
        'state_error': state_error,
        'stats': stats,
    }


def _recent_dates(path: Path, count: int = 15) -> set[date]:
    """读取源文件末尾若干条记录的日期集合（用于判断源端是否含目标日）。"""
    try:
        records = read_recent_records(path, count)
    except (OSError, ValueError):
        return set()
    return {r['date'] for r in records if r.get('date') is not None}


def _classify_target(
    quote_store: LocalQuoteStore, kind: str, ts_code: str, path: Path,
    target_date: date,
) -> tuple[str, dict[str, Any]]:
    """按「源是否含目标日 + 本地末行内容」给单个标的分类。"""
    if not path.exists():
        return 'source_missing', {}
    _, source_last = read_first_last_trade_date(path)
    if source_last is None:
        return 'unreadable', {}
    cov = quote_store.coverage(kind, ts_code)
    if cov is None:
        return 'not_built', {}
    info: dict[str, Any] = {
        'ts_code': ts_code, 'data_type': kind,
        'local_end': cov.end.isoformat(),
        'source_last': source_last.isoformat()}
    if cov.end >= target_date:
        if source_last < target_date:
            # 本地已有目标日但源文件没有：源端停更/回退，保留本地数据。
            return 'local_ahead_of_source', info
        if cov.end == target_date:
            source_row = _source_record_at(path, target_date)
            local = quote_store.read_file(kind, ts_code)
            if (source_row is not None and local is not None
                    and not local.is_empty()):
                local_last = local.sort('date').tail(1).to_dicts()[0]
                if not _last_row_matches(local_last, source_row):
                    return 'content_mismatch', info
        return 'at_target', info
    # 源末行早于目标日，或源最近记录里根本没有目标日（如同步只写了
    # 更晚的日期、中间断档），都属于源端自身缺数据，不是本地漏建。
    recent = _recent_dates(path)
    if source_last < target_date or target_date not in recent:
        if source_last < target_date:
            info['reason'] = 'source_lagging'
        else:
            info['reason'] = 'source_missing_target'
        info['gap_days'] = (target_date - cov.end).days
        return 'source_stale', info
    return 'local_behind', info


def verify_incremental_target(
    config: Any,
    quote_store: LocalQuoteStore,
    *,
    target_date: date,
    data_type: str = 'all',
) -> dict[str, Any]:
    """显式校验「本地末行日期 vs 目标日期」，并对异常分类告警。

    分类口径：
    - ``at_target``：本地已到目标日；
    - ``source_stale``：源文件本身缺目标日（末行早于目标日或中间断档），
      属于停牌/退市/源未更新，不是本地构建遗漏；
    - ``local_behind``：源文件最近记录中确实含目标日、但本地落后
      （构建遗漏，需告警）；
    - ``not_built``：有源文件但列存无记录；
    - ``source_missing``：扫描到的标的中源文件不存在（理论不会出现）。
    """
    tdx_path_raw = getattr(getattr(config, 'data', None), 'tdx_data_path', '') or ''
    tdx_path = Path(str(tdx_path_raw))
    targets = discover_local_files(tdx_path, data_type)
    counters = {
        'at_target': 0, 'source_stale': 0, 'local_behind': 0,
        'not_built': 0, 'source_missing': 0, 'unreadable': 0,
        'local_ahead_of_source': 0, 'content_mismatch': 0,
    }
    behind: list[str] = []
    stale_samples: list[dict[str, Any]] = []
    ahead_samples: list[dict[str, Any]] = []
    stale_content: list[str] = []
    for kind, ts_code, path in targets:
        status, info = _classify_target(
            quote_store, kind, ts_code, path, target_date)
        counters[status] += 1
        if status == 'source_stale' and len(stale_samples) < 20:
            stale_samples.append(info)
        elif status == 'local_ahead_of_source' and len(ahead_samples) < 20:
            ahead_samples.append(info)
        elif status == 'content_mismatch' and len(stale_content) < 20:
            stale_content.append(f'{ts_code}({kind})')
        elif status == 'local_behind' and len(behind) < 20:
            behind.append(f'{ts_code}(本地 {info["local_end"]} / 源 {info["source_last"]})')

    if counters['local_behind'] or counters['not_built'] or counters['content_mismatch']:
        logger.warning(
            f'[local-store] 目标日 {target_date} 校验异常：本地落后 '
            f'{counters["local_behind"]} 个，未构建 {counters["not_built"]} 个，'
            f'同日末行内容不一致 {counters["content_mismatch"]} 个，'
            f'样例 {behind[:10] or stale_content[:10]}')
    logger.info(f'[local-store] 目标日 {target_date} 校验结果: {counters}')
    return {
        **counters,
        'target_date': target_date.isoformat(),
        'local_behind_samples': behind,
        'source_stale_samples': stale_samples,
        'local_ahead_samples': ahead_samples,
        'content_mismatch_samples': stale_content,
    }



_OVERWRITE_CONFIRM_TOKEN = 'OVERWRITE-LOCAL-SNAPSHOT'  # noqa: S105


def _load_snapshot_columns(path: Path, columns: list[str]) -> pl.DataFrame | None:
    """读取现有快照中的指定列；文件缺失或损坏时按「无快照」处理。"""
    if not path.exists():
        return None
    try:
        frame = pl.read_parquet(path)
    except (OSError, ValueError, PolarsError) as exc:  # 损坏的快照不应阻塞校验，交给上层决定
        logger.warning(f'读取本地快照失败，按无快照校验：{path} -> {exc}')
        return None
    return frame.select([c for c in columns if c in frame.columns])


def validate_remote_overwrite(
    factor_store: LocalFactorStore,
    factors: pl.DataFrame,
    dividends: pl.DataFrame,
    *,
    max_event_drop_rows: int = 0,
    max_event_drop_codes: int = 0,
    max_latest_date_regression_days: int = 0,
    max_factor_mismatch_codes: int = 0,
) -> dict[str, Any]:
    """写前差异校验：远程数据不得让本地快照「变差」。

    逐项对比现有快照与远程库：分红事件条数（按票）、最新除权日、因子末值。
    默认阈值全为 0，即任何事件减少、除权日倒退、因子末值不一致都会中止写入；
    快照不存在（首次冷启动）时不做回退判定。
    """
    factor_dir = factor_store.root / 'factors'
    snapshot_factors = _load_snapshot_columns(
        factor_dir / 'stock_adj_factor.parquet',
        ['ts_code', 'trade_date', 'qfq_factor', 'hfq_factor'])
    snapshot_dividends = _load_snapshot_columns(
        factor_dir / 'stock_dividend.parquet', ['ts_code', 'ex_date'])

    stats: dict[str, Any] = {
        'snapshot_factor_rows': 0 if snapshot_factors is None else snapshot_factors.height,
        'snapshot_dividend_rows': 0 if snapshot_dividends is None else snapshot_dividends.height,
        'remote_factor_rows': factors.height,
        'remote_dividend_rows': dividends.height,
        'event_drop_rows': 0,
        'event_drop_codes': 0,
        'latest_date_regression_codes': 0,
        'max_latest_date_regression_days': 0,
        'factor_mismatch_codes': 0,
        'violations': [],
        'ok': True,
    }

    if snapshot_dividends is not None and not snapshot_dividends.is_empty():
        snap = (snapshot_dividends.filter(pl.col('ex_date').is_not_null())
                .group_by('ts_code')
                .agg(pl.len().alias('snap_n'),
                     pl.col('ex_date').max().alias('snap_max')))
        remote = (dividends.filter(pl.col('ex_date').is_not_null())
                  .group_by('ts_code')
                  .agg(pl.len().alias('remote_n'),
                       pl.col('ex_date').max().alias('remote_max')))
        joined = snap.join(remote, on='ts_code', how='left').with_columns(
            pl.col('remote_n').fill_null(0),
            pl.col('remote_max').fill_null(pl.date(1900, 1, 1)))
        dropped = joined.with_columns(
            (pl.col('snap_n') - pl.col('remote_n')).clip(lower_bound=0).alias('lost'))
        stats['event_drop_rows'] = int(dropped['lost'].sum())
        stats['event_drop_codes'] = int(dropped.filter(pl.col('lost') > 0).height)

        regressed = joined.with_columns(
            (pl.col('snap_max') - pl.col('remote_max')).dt.total_days().alias('gap')
        ).filter(pl.col('gap') > max_latest_date_regression_days)
        stats['latest_date_regression_codes'] = regressed.height
        if regressed.height:
            stats['max_latest_date_regression_days'] = int(
                cast(int, regressed['gap'].max()))

        if stats['event_drop_rows'] > max_event_drop_rows:
            stats['violations'].append(
                f'分红事件将减少 {stats["event_drop_rows"]} 行（阈值 {max_event_drop_rows}）')
        if stats['event_drop_codes'] > max_event_drop_codes:
            stats['violations'].append(
                f'{stats["event_drop_codes"]} 只票的分红事件减少（阈值 {max_event_drop_codes}）')
        if regressed.height:
            stats['violations'].append(
                f'{regressed.height} 只票最新除权日倒退，最大 '
                f'{stats["max_latest_date_regression_days"]} 天'
                f'（阈值 {max_latest_date_regression_days} 天）')

    if (snapshot_factors is not None and not snapshot_factors.is_empty()
            and not factors.is_empty()):
        snap_last = (snapshot_factors.sort('trade_date').group_by('ts_code')
                     .agg(pl.col('qfq_factor').last().alias('snap_qfq'),
                          pl.col('hfq_factor').last().alias('snap_hfq')))
        remote_last = (factors.sort('trade_date').group_by('ts_code')
                       .agg(pl.col('qfq_factor').last().alias('remote_qfq'),
                            pl.col('hfq_factor').last().alias('remote_hfq')))
        compared = snap_last.join(remote_last, on='ts_code', how='inner')
        mismatch = compared.filter(
            ((pl.col('snap_qfq') - pl.col('remote_qfq')).abs() > 1e-6)
            | ((pl.col('snap_hfq') - pl.col('remote_hfq')).abs() > 1e-6))
        stats['factor_mismatch_codes'] = mismatch.height
        if mismatch.height > max_factor_mismatch_codes:
            stats['violations'].append(
                f'{mismatch.height} 只票因子末值不一致（阈值 {max_factor_mismatch_codes}）')

    stats['ok'] = not stats['violations']
    return stats


def _attach_local_only_columns(
    snapshot: pl.DataFrame | None,
    remote: pl.DataFrame,
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """把只存在于本地快照的列按事件身份回接到远端帧。

    远端 MySQL ``stock_dividend`` 只有 ``_DIVIDEND_COLUMNS`` 那 15 列，
    整表覆盖会把本地增量列（``cash_div_diluted`` / ``source`` / ``*_fix`` 等）
    一起丢掉。这里按 ``(ts_code, ex_date)`` + 同日第 k 个事件对齐：两侧都先按
    ``(cash_div, share_div)`` 排序再取组内序号，避免同日多笔分红错位。

    未命中行的增量列只能为 null。非空值丢失的唯一成因是上面那条「组内行数」守卫
    （远端行数少于本地必然错位并直接抛错），其余情形快照行必然全部命中，因此
    不再重复做逐列 non-null 计数——那种计数在这个守卫之后永远不可能触发。
    """
    stats: dict[str, Any] = {'columns': [], 'matched_rows': 0, 'unmatched_rows': 0}
    if snapshot is None or snapshot.is_empty():
        return remote, stats
    extra = [c for c in snapshot.columns if c not in remote.columns]
    if not extra:
        return remote, stats
    stats['columns'] = extra

    key = ['ts_code', 'ex_date']
    # 同日多笔分红时用「事件自身可观测字段」排序后再取组内序号；只按 cash/share
    # 排序会在并列值上落到不确定顺序，导致增量列错位。sort 全部加 maintain_order
    # 保证同源数据两侧顺序一致。ex_date 为空的行（已公告未除权）同样要保留，
    # 故 join 时开 nulls_equal，否则这些行的增量列会被判成未命中。
    order = [*key] + [c for c in ('cash_div', 'share_div', 'report_date', 'pay_date')
                      if c in snapshot.columns and c in remote.columns]
    snap = (snapshot.sort(order, nulls_last=True, maintain_order=True)
            .with_columns(pl.int_range(pl.len()).over(key).alias('_ord')))
    left = (remote.sort(order, nulls_last=True, maintain_order=True)
            .with_columns(pl.int_range(pl.len()).over(key).alias('_ord')))
    # 组内序号对齐只在「同一 (ts_code, ex_date) 下两侧行数一致」时成立：远端少了
    # 行会让后面的行整体前移，增量列虽非空却挂到了别的事件上（静默错位）。故先守住
    # 本地行数不多于远端行数；远端新增事件不受影响（那些行增量列为空即正确）。
    lost = (snap.group_by(key).len()
            .join(left.group_by(key).len(), on=key, how='left',
                  suffix='_remote', nulls_equal=True)
            .filter(pl.col('len').fill_null(0) > pl.col('len_remote').fill_null(0)))
    if lost.height:
        raise RuntimeError(
            f'{lost.height} 个 (ts_code, ex_date) 组合在远端行数少于本地，'
            f'按事件对齐会错位，已中止覆盖（{", ".join(extra)} 会挂到错误事件）')
    attached = left.join(
        snap.select([*key, '_ord', pl.lit(True).alias('_hit'), *extra]),
        on=[*key, '_ord'], how='left', nulls_equal=True)
    matched = int(attached['_hit'].fill_null(False).sum())
    stats['matched_rows'] = matched
    stats['unmatched_rows'] = attached.height - matched

    # 保持快照既有列顺序，避免同一语义的表因一次覆盖而改变 schema 布局
    ordered = [c for c in snapshot.columns if c in attached.columns]
    ordered += [c for c in remote.columns if c not in set(ordered)]
    return attached.select(ordered), stats


def refresh_factors(
    config: Any,
    factor_store: LocalFactorStore,
    *,
    allow_remote: bool = False,
    force_overwrite: bool = False,
    confirm: str = '',
    dry_run: bool = False,
    max_event_drop_rows: int = 0,
    max_event_drop_codes: int = 0,
    max_latest_date_regression_days: int = 0,
    max_factor_mismatch_codes: int = 0,
) -> dict[str, Any]:
    """危险操作：用远程库整表覆盖本地因子/分红快照（默认禁止）。

    本地快照是唯一权威数据源。该入口默认拒绝覆盖，即使显式
    ``allow_remote`` 也必须同时提供 ``force_overwrite`` 与
    ``confirm='OVERWRITE-LOCAL-SNAPSHOT'``；写前还会做差异校验，
    远程数据相对快照出现任何事件减少/除权日倒退/因子末值不一致即中止。

    仅用于首次冷启动（快照不存在）或经确认的全量重建。
    """
    if not allow_remote:
        raise PermissionError(
            '刷新因子/分红需要显式 --allow-remote，避免运行期偷偷访问远程库')
    if not force_overwrite:
        raise PermissionError(
            '默认禁止用远程库覆盖本地因子/分红快照（本地快照为唯一权威源）；'
            '确需冷启动重建请显式 --force-overwrite --confirm '
            f'{_OVERWRITE_CONFIRM_TOKEN}')
    if confirm != _OVERWRITE_CONFIRM_TOKEN:
        raise PermissionError(
            f'危险操作二次确认失败：--confirm 必须为 {_OVERWRITE_CONFIRM_TOKEN}')

    from src.database.db_manager import DatabaseManager  # noqa: PLC0415

    db = DatabaseManager(config)
    if not db.connect():
        raise RuntimeError('数据库连接失败，无法刷新因子/分红快照')
    engine = db.engine
    if engine is None:  # pragma: no cover - connect() 成功后不应为空
        raise RuntimeError('数据库引擎未初始化，无法刷新因子/分红快照')

    started = time.perf_counter()
    try:
        with engine.connect() as conn:
            factors = pl.read_database(
                'SELECT ts_code, trade_date, qfq_factor, hfq_factor '
                'FROM stock_adj_factor ORDER BY ts_code, trade_date', conn)
            dividends = pl.read_database(
                'SELECT ' + ', '.join(f'`{c}`' for c in _DIVIDEND_COLUMNS) + ' '
                'FROM stock_dividend ORDER BY ts_code, ex_date', conn)
    finally:
        db.disconnect()

    elapsed = time.perf_counter() - started
    validation = validate_remote_overwrite(
        factor_store, factors, dividends,
        max_event_drop_rows=max_event_drop_rows,
        max_event_drop_codes=max_event_drop_codes,
        max_latest_date_regression_days=max_latest_date_regression_days,
        max_factor_mismatch_codes=max_factor_mismatch_codes)
    planned = {'factors': factors.height, 'dividends': dividends.height,
               'elapsed_s': round(elapsed, 3), 'validation': validation,
               'forced': True}

    out_dir = factor_store.root / 'factors'
    factor_path = out_dir / 'stock_adj_factor.parquet'
    dividend_path = out_dir / 'stock_dividend.parquet'

    if not validation['ok']:
        message = '远程数据相对本地快照存在回退，已中止写入：' + '；'.join(
            validation['violations'])
        if dry_run:
            planned['would_abort'] = True
            logger.warning(f'[dry-run] {message}')
            return planned
        raise RuntimeError(message)

    # 校验通过后才回接本地增量列：远端表没有 cash_div_diluted / source / *_fix，
    # 整表覆盖会把它们清空；回接失败会直接报错，不会静默丢值。
    local_snapshot = (pl.read_parquet(factor_store.dividend_path)
                      if factor_store.dividend_path.exists() else None)
    dividends, preserved = _attach_local_only_columns(local_snapshot, dividends)
    planned['preserved_local_columns'] = preserved
    # 分红的「已被替代」终态随 progress 回接；此处再按 source 凭据与 R3 判据
    # 自动重标一次，防止覆盖后标注与取消/否决行状态不一致
    from src.data.quality.dividend_superseded import apply_superseded  # noqa: PLC0415

    dividends, superseded = apply_superseded(dividends)
    planned['superseded_annotations'] = superseded
    planned['dividends'] = dividends.height

    if dry_run:
        logger.info(
            f'[dry-run] 校验通过：因子 {factors.height:,} 行 / 分红 {dividends.height:,} 行')
        return planned

    out_dir.mkdir(parents=True, exist_ok=True)
    # 三个文件各自原子落盘（临时文件 → fsync → replace），单个文件不会写坏；
    # 但它们之间没有真事务：中途失败可能留下「因子已更新、分红/meta 仍是旧值」
    # 的跨文件不一致，需要重新执行一次 refresh-factors 收敛，不能当作已一致。
    write_parquet_atomic(factors, factor_path, compression='zstd',
                         statistics=True)
    write_parquet_atomic(dividends, dividend_path, compression='zstd',
                         statistics=True)
    # 快照已原子替换：丢弃同进程内的旧 LRU / LazyFrame / mtime 结论
    factor_store.invalidate()

    meta = {
        'source': 'remote_mysql',
        'forced_overwrite': True,
        'validation': validation,
        'factor_rows': factors.height,
        'dividend_rows': dividends.height,
        'factor_file_bytes': factor_path.stat().st_size,
        'dividend_file_bytes': dividend_path.stat().st_size,
        'elapsed_s': round(elapsed, 3),
        'updated_at': datetime.now().isoformat(timespec='seconds'),
        'version': STORE_VERSION,
        'preserved_local_columns': preserved,
    }
    write_text_atomic(
        json.dumps(meta, ensure_ascii=False, indent=2), out_dir / 'meta.json')
    # 三个文件均已落盘后再回写目录级 manifest（单文件原子、多文件非事务，
    # 回写放在最后，避免中途失败时登记指向半更新状态）。
    write_factors_manifest(factor_store.root)
    logger.info(
        f'[local-store] 危险覆盖完成：{factors.height:,} / {dividends.height:,} 行，'
        f'耗时 {elapsed:.1f}s')
    return meta


# ----------------------------------------------------------------------
# CLI
# ----------------------------------------------------------------------
def refresh_quotes_manifest(root: Path | str) -> dict[str, Any]:  # noqa: C901 - 待拆分，见审查报告 7.4
    """按磁盘实测重算 ``quotes/manifest.json`` 的统计登记项（原子写、幂等）。

    ``quotes/manifest.json`` 在仓库内没有产者（daily_update 只做只读对账），
    行情增量写盘后必然滞后，因此在构建收尾统一回写一次。
    逐文件读 parquet 元数据：行数取行组元数据，日期取 row-group min/max 统计。
    **日期列名不统一：stock/fund/index 用 ``date``，futures 用 ``trade_date``
    （YYYYMMDD 字符串）**，这里统一归一成 ISO ``YYYY-MM-DD``。
    只改统计字段（顶层 ``files``/``rows``/``bytes``/``date_range``/``counting``
    与 ``universe.<kind>`` 分项），``semantics``/``produced_by``/``upstream``
    等人工字段原样保留；实测值未变时不写盘（幂等，不刷新 ``generated_at``）。
    """
    import json  # noqa: PLC0415
    import os  # noqa: PLC0415
    import tempfile  # noqa: PLC0415
    from concurrent.futures import ThreadPoolExecutor  # noqa: PLC0415
    from datetime import date, datetime  # noqa: PLC0415

    import pyarrow.parquet as pq  # noqa: PLC0415

    from src.data.local_store.paths import (  # noqa: PLC0415
        quote_kind_files,
        quotes_kind_dir,
    )

    quotes = Path(root) / 'quotes'
    manifest_path = quotes / 'manifest.json'
    if not manifest_path.is_file():
        return {'changed': False, 'reason': 'manifest 不存在'}

    def _norm(value: Any) -> str | None:
        if value is None:
            return None
        if isinstance(value, (date, datetime)):
            return value.isoformat()[:10]
        text = str(value)
        if len(text) == 8 and text.isdigit():
            return f'{text[:4]}-{text[4:6]}-{text[6:]}'
        return text[:10]

    def _facts(path: Path) -> tuple[int, str | None, str | None]:
        meta = pq.ParquetFile(str(path)).metadata
        names = list(meta.schema.names)
        column = 'trade_date' if 'trade_date' in names else (
            'date' if 'date' in names else None)
        if column is None:
            return meta.num_rows, None, None
        index = names.index(column)
        lows: list[Any] = []
        highs: list[Any] = []
        for rg in range(meta.num_row_groups):
            stats = meta.row_group(rg).column(index).statistics
            if stats is not None and stats.has_min_max:
                lows.append(stats.min)
                highs.append(stats.max)
        if not lows:
            return meta.num_rows, None, None
        return meta.num_rows, _norm(min(lows)), _norm(max(highs))

    def _symbol_facts(paths: list[Path]) -> tuple[int, str | None, str | None]:
        # 单标的对应单件（深度 3），归组见下方 ``grouped``。
        return _facts(paths[0])

    # 逐标的归组（一组一件），
    # 文件清单经统一助手按布局深度枚举：kind 目录存在却枚举不到分片即硬失败，
    # 不静默返回 0 件把 manifest 统计冲成 0。下限取 1（只拦空 glob / 布局深度
    # 写错）：本函数也被单标的临时根（申万指数写盘后即时回写）调用，kind 级
    # 全表下限由 paths.quote_kind_files 的缺省在整表口径处负责。
    groups: list[tuple[str, str, list[Path]]] = []
    if quotes.is_dir():
        for kind in sorted(p.name for p in quotes.iterdir() if p.is_dir()):
            kind_dir = quotes_kind_dir(root, kind)
            grouped: dict[tuple[str, str], list[Path]] = {}
            for path in quote_kind_files(
                    root, kind, min_files=1,
                    context=f'quotes/manifest.json 回写 quotes/{kind}'):
                parts = path.relative_to(kind_dir).parts
                # 深度 3：``<market>/<ts_code>.parquet``
                market = parts[0]
                code = path.stem
                grouped.setdefault((market, code), []).append(path)
            groups.extend((kind, market, paths)
                          for (market, _code), paths in grouped.items())

    with ThreadPoolExecutor(max_workers=8) as pool:
        computed = list(pool.map(lambda item: _symbol_facts(item[2]), groups))

    agg: dict[str, dict[str, Any]] = {}
    for (kind, market, paths), (rows, low, high) in zip(groups, computed, strict=True):
        size = sum(path.stat().st_size for path in paths)
        block = agg.setdefault(kind, {
            'files': 0, 'rows': 0, 'bytes': 0, 'markets': {},
            'markets_detail': {}, 'dates': []})
        block['files'] += len(paths)
        block['rows'] += rows
        block['bytes'] += size
        detail = block['markets_detail'].setdefault(
            market, {'files': 0, 'rows': 0, 'bytes': 0})
        detail['files'] += len(paths)
        detail['rows'] += rows
        detail['bytes'] += size
        block['markets'][market] = block['markets'].get(market, 0) + len(paths)
        block['dates'] += [item for item in (low, high) if item]

    for block in agg.values():
        dates = sorted(block.pop('dates'))
        block['date_min'] = dates[0] if dates else None
        block['date_max'] = dates[-1] if dates else None

    original = manifest_path.read_text(encoding='utf-8')
    payload = json.loads(original)
    top = {'files': sum(b['files'] for b in agg.values()),
           'rows': sum(b['rows'] for b in agg.values()),
           'bytes': sum(b['bytes'] for b in agg.values())}
    payload.update(top)
    payload['date_range'] = [
        min(b['date_min'] for b in agg.values() if b['date_min']),
        max(b['date_max'] for b in agg.values() if b['date_max'])]
    counting = payload.setdefault('counting', {})
    for key, value in top.items():
        counting[key] = value
    universe = payload.setdefault('universe', {})
    for kind, block in agg.items():
        node = universe.setdefault(kind, {})
        for key in ('files', 'rows', 'bytes', 'markets', 'markets_detail',
                    'date_min', 'date_max'):
            node[key] = block[key]

    text = json.dumps(payload, ensure_ascii=False, indent=2) + '\n'
    if text == original:
        return {'changed': False, **top}
    payload['generated_at'] = datetime.now().isoformat(timespec='seconds')
    text = json.dumps(payload, ensure_ascii=False, indent=2) + '\n'
    handle_fd, tmp = tempfile.mkstemp(dir=str(quotes), suffix='.tmp')
    with os.fdopen(handle_fd, 'w', encoding='utf-8', newline='\n') as handle:
        handle.write(text)
    os.replace(tmp, manifest_path)
    logger.info(f'[local-store] quotes/manifest.json 已按磁盘实测回写：{top}')
    return {'changed': True, **top}


def _freshness_check_step(root: Path, *, dry_run: bool = False) -> None:
    """补数收尾：跑一次全量新鲜度巡检，落报告并对 warn/critical 告警。

    只读 ``data/**``，报告写 ``artifacts/data_freshness``（已被 .gitignore
    排除）。非致命：需要卡口时用 ``tools/data_freshness_check.py --fail-on``。
    """
    from src.data.local_store.paths import freshness_artifacts_dir  # noqa: PLC0415
    from src.data.quality import freshness  # noqa: PLC0415

    results = freshness.check_all(root)
    summary = freshness.summarize(results)
    logger.info(
        f'[freshness] 收尾巡检: ok={summary["ok"]} warn={summary["warn"]} '
        f'critical={summary["critical"]}'
    )
    for result in results:
        if result.severity in ('warn', 'critical'):
            logger.warning(
                f'[freshness] {result.key} {result.severity}: '
                f'{result.reasons[:2]}'
            )
    # 扩展数据契约（停复牌 / 行业 PIT / 指数成分历史）目前均为占位，
    # 这里只把「未就绪」暴露在收尾日志里，不阻断构建、也不静默当成约束成立。
    from src.data.quality.extended_contracts import check_contracts  # noqa: PLC0415

    gaps = [item for item in check_contracts(root) if item['status'] != 'ready']
    if gaps:
        logger.warning(
            f'[contracts] {len(gaps)} 项扩展数据契约未就绪：'
            f'{[item["key"] for item in gaps]}；'
            '相关业务约束（停牌可交易性/行业 PIT/指数成分历史）仍需人工复核'
        )

    if not dry_run:
        today = datetime.now().date()
        freshness.write_outputs(freshness_artifacts_dir(), results, today)


def _factor_mismatch_totals(result: dict[str, Any]) -> tuple[int, int]:
    codes = rows = 0
    for stats in result.values():
        if isinstance(stats, dict):
            codes += int(stats.get('mismatch_codes', 0) or 0)
            rows += int(stats.get('mismatch_rows', 0) or 0)
    return codes, rows


def _factor_snapshot_gate(
    factor_store: LocalFactorStore,
    root: Path,
    *,
    allow_missing: bool = False,
) -> int:
    """``build`` 前置门禁：权威因子快照缺失时拒绝写入行情。

    ``_factor_arrays`` 在「快照与分红表都缺失」时返回 ``(None, None)``，
    调用方会把新写入行的 ``qfq_factor/hfq_factor`` 填成 1.0，把正确的
    复权价悄悄改成未复权价，且构建当时不会报任何错。此处在写盘前拦住，
    避免这类不可逆的历史数据污染。

    同时提示快照末日落后于行情末日的情况（增量补数 + 新分红事件未进快照
    会漏记除权），但不阻断：是否需要重算由人工判断。
    """
    required = {
        'stock_adj_factor': factor_store.factor_path,
        'stock_dividend': factor_store.dividend_path,
        'fund_adj_factor': factor_store.fund_factor_path,
    }
    missing = [f'{name}: {path}' for name, path in required.items()
               if not path.exists()]
    if missing:
        message = (
            '权威因子快照缺失，拒绝构建：' + '；'.join(missing)
            + '。请先恢复 data/local_store/factors/ 快照，或执行 '
              'python -m src.data.local_store rebuild-factors；'
              '确需无快照构建时加 --allow-missing-factors（复权因子将被填成 1.0）'
        )
        if allow_missing:
            logger.warning(message + ' [已由 --allow-missing-factors 放行]')
            return 0
        logger.error(message)
        return 1

    try:
        index = pl.read_parquet(
            root / 'meta' / 'daily_index.parquet',
            columns=['data_type', 'end'],
        )
        quote_end = index.filter(pl.col('data_type') == 'stock')['end'].max()
        quote_end_label = (
            quote_end.decode('utf-8', errors='replace')
            if isinstance(quote_end, bytes) else quote_end
        )
        snap_end = pl.scan_parquet(str(factor_store.factor_path)).select(
            pl.col('trade_date').max()).collect().item()
        if snap_end is not None and quote_end is not None and snap_end < quote_end:
            logger.warning(
                f'[factor-gate] 个股因子快照末日 {snap_end} 早于行情末日 '
                f'{quote_end_label}；若期间有新的除权除息事件，请先执行 '
                'rebuild-factors 再补数，否则新增行会漏记除权'
            )
    except (OSError, ValueError, RuntimeError, PolarsError) as exc:
        logger.warning(f'[factor-gate] 快照新鲜度检查失败（不阻断）：{exc}')
    return 0


def _factor_governance_step(
    quote_store: LocalQuoteStore,
    factor_store: LocalFactorStore,
    *,
    sync: bool = False,
    commit: bool = False,
    fail_on_mismatch: bool = False,
    json_output: bool = False,
) -> int:
    """半自动治理入口：只读校验 →（可选）同步 → 复验 → 可选门禁。

    默认只做校验，不写任何文件；``--sync`` 不加 ``--commit`` 也只是 dry-run
    计划。因子快照是唯一权威源，本入口只把行情内嵌副本对齐到快照，绝不
    反向修改快照。
    """
    before = verify_quote_factor_consistency(quote_store, factor_store)
    if 'error' in before:
        logger.error(f'[factor-governance] 无法校验：{before["error"]}')
        return 1
    before_codes, before_rows = _factor_mismatch_totals(before)
    logger.info(
        f'[factor-governance] 校验：不一致标的 {before_codes} 只 / '
        f'{before_rows:,} 行；明细 {before}'
    )

    sync_stats: dict[str, Any] = {}
    if sync and before_codes:
        for kind, stats in before.items():
            if not isinstance(stats, dict) or not stats.get('mismatch_codes'):
                continue
            sync_stats[kind] = refresh_quote_factor_columns(
                quote_store, factor_store, kind=kind, dry_run=not commit)
            logger.info(
                f'[factor-governance] {kind} 副本同步'
                f'{"（dry-run）" if not commit else ""}：{sync_stats[kind]}'
            )
    elif sync:
        logger.info('[factor-governance] 无差异，跳过同步')

    after = before
    if sync and commit and before_codes:
        after = verify_quote_factor_consistency(quote_store, factor_store)
    after_codes, after_rows = _factor_mismatch_totals(after)
    if sync and commit and before_codes:
        logger.info(
            f'[factor-governance] 复验：不一致标的 {after_codes} 只 / '
            f'{after_rows:,} 行'
        )

    if json_output:
        sys.stdout.write(json.dumps({
            'before': before,
            'sync': sync_stats,
            'after': after,
            'committed': bool(sync and commit),
        }, ensure_ascii=False, indent=2) + '\n')

    if fail_on_mismatch and after_codes:
        logger.error(
            f'[factor-governance] 门禁失败：仍有 {after_codes} 只标的的行情因子'
            '副本与权威快照不一致；请执行 --sync --commit 后复验'
        )
        return 1
    return 0


def _derive_turnover_step(root: Path, *, skip: bool = False,
                          dry_run: bool = False) -> dict[str, Any] | None:
    """补数收尾：用本地行情派生换手率缺口（免上游、幂等、秒级）。

    ``derive_turnover_local`` 按 ``(ts_code, trade_date)`` anti join 只补缺失行，
    不覆盖既有值；无股本记录或 ``volume<=0``（停牌）自然跳过。因此可以无条件
    挂在每日补数末尾——重复执行不会改变已有数据，也不会因为上游断供而失败。

    非致命：股本快照缺失、parquet 读写异常时只告警，退出码仍为 0。
    """
    if skip:
        logger.info('已跳过换手率本地派生（--skip-derive-turnover）')
        return None

    from src.data.local_store.turnover import (  # noqa: PLC0415
        derive_turnover_local,
    )

    try:
        result = derive_turnover_local(root, dry_run=dry_run)
    except (OSError, ValueError, RuntimeError, PolarsError) as exc:
        logger.warning(f'[turnover] 本地派生失败（不影响本次补数）: {exc}')
        return None

    gap = int(result.get('gap_rows') or 0)
    if gap == 0:
        logger.info('[turnover] 换手率无缺口，跳过派生')
        return result

    derived = int(result.get('derived_rows') or 0)
    no_share = int(result.get('no_share_rows') or 0)
    if dry_run:
        logger.info(
            f'[turnover] dry-run：缺口 {gap:,} 行，可派生 {derived:,} 行，'
            f'无股本跳过 {no_share:,} 行')
        return result
    if not result.get('written'):
        logger.info(
            f'[turnover] 缺口 {gap:,} 行中无可派生行（无股本跳过 {no_share:,} 行）')
        return result

    added = int(result.get('rows_added') or 0)
    codes = int(result.get('codes') or 0)
    span = f'{result.get("date_min")}~{result.get("date_max")}'
    logger.info(
        f'[turnover] 本地派生换手率 {added:,} 行 / {codes} 只（{span}），'
        f'表 {int(result.get("before_rows") or 0):,} → '
        f'{int(result.get("after_rows") or 0):,} 行')
    return result


def _refresh_anomaly_lists_step(root: Path, *, skip: bool,
                                dry_run: bool = False) -> dict[str, Any] | None:
    """数据写入完成后的末步：刷新异常台账清单 + 新鲜度巡检（均非致命）。"""
    result: dict[str, Any] | None = None
    if dry_run:
        logger.info('dry-run：跳过异常台账清单刷新')
    elif skip:
        logger.info('已跳过异常台账清单刷新（--skip-anomaly-lists）')
    else:
        from src.data.quality.anomaly_lists import (  # noqa: PLC0415
            refresh_anomaly_lists,
        )

        result = refresh_anomaly_lists(root)
        if result['status'] != 'ok':
            logger.warning(
                f'异常台账清单刷新失败（不影响本次补数，退出码仍为 0）: '
                f'{result["error"]}')
    # 新鲜度巡检是只读的，dry-run 也执行（但不落报告），保证每日补数后
    # 断更类问题（例如公告事件停留在去年）能立刻在收尾日志里暴露。
    _freshness_check_step(root, dry_run=dry_run)
    return result


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog='python -m src.data.local_store')
    sub = parser.add_subparsers(dest='command', required=True)

    build_cmd = sub.add_parser(
        'build', help='构建/增量更新本地行情列存（不指定模式时默认增量）')
    mode_group = build_cmd.add_mutually_exclusive_group()
    mode_group.add_argument(
        '--all', action='store_true',
        help='全市场全量重建（必须显式指定；开始前会把现有 quotes/ 整体移入 _backup/）')
    mode_group.add_argument(
        '--incremental', action='store_true',
        help='只重建源 .day 末行日期比本地新的标的（不指定任何模式时的默认行为）')
    build_cmd.add_argument('--codes', default='', help='逗号分隔的 ts_code 列表')
    build_cmd.add_argument('--since', default='', help='只更新该日期之后的记录（YYYY-MM-DD）')
    build_cmd.add_argument('--data-type', default='all',
                           choices=['all', 'stock', 'index', 'fund'])
    build_cmd.add_argument('--target-date', default='',
                           help='构建后校验本地末行是否到达该日期（YYYY-MM-DD）')
    build_cmd.add_argument('--max-date', default='',
                           help='只写入不晚于该日期的记录（YYYY-MM-DD）')
    build_cmd.add_argument('--force-intraday', action='store_true',
                           help='交易时段也写入当日未收盘 K 线（默认跳过）')
    build_cmd.add_argument('--dry-run', action='store_true', help='只统计不落盘')
    build_cmd.add_argument('--skip-anomaly-lists', action='store_true',
                           help='数据写入完成后不刷新异常台账清单（默认刷新）')
    build_cmd.add_argument('--skip-derive-turnover', action='store_true',
                           help='收尾不做换手率本地派生（默认用行情 volume + 流通股本补齐缺口）')
    build_cmd.add_argument('--allow-missing-factors', action='store_true',
                           help='应急逃生：因子快照缺失时仍允许构建（会把复权因子填成 1.0，仅用于恢复快照）')
    build_cmd.add_argument('--skip-factor-verify', action='store_true',
                           help='收尾不做行情副本与因子快照的全量一致性门禁（默认做，失败返回非零）')
    build_cmd.add_argument('--workers', type=int, default=None,
                           help=('主循环并发线程数（默认取 QUANT_BUILD_WORKERS，未设置则 4；'
                                 '1 表示串行。单件瓶颈在 H 盘机械盘随机读，不建议开大'))

    factor_cmd = sub.add_parser(
        'refresh-factors', help='危险操作：用远程库整表覆盖本地快照（默认拒绝）')
    factor_cmd.add_argument('--allow-remote', action='store_true', help='显式允许访问远程库')
    factor_cmd.add_argument('--force-overwrite', action='store_true',
                            help='危险：允许远程库覆盖本地快照（需配合 --confirm）')
    factor_cmd.add_argument('--confirm', default='',
                            help='二次确认口令，必须为 OVERWRITE-LOCAL-SNAPSHOT')
    factor_cmd.add_argument('--max-event-drop-rows', type=int, default=0,
                            help='允许的分红事件减少行数（默认 0，即不允许）')
    factor_cmd.add_argument('--max-event-drop-codes', type=int, default=0,
                            help='允许的分红事件减少票数（默认 0）')
    factor_cmd.add_argument('--max-latest-date-regression-days', type=int, default=0,
                            help='允许的最新除权日倒退天数（默认 0）')
    factor_cmd.add_argument('--max-factor-mismatch-codes', type=int, default=0,
                            help='允许的因子末值不一致票数（默认 0）')
    factor_cmd.add_argument('--dry-run', action='store_true')
    factor_cmd.add_argument('--skip-anomaly-lists', action='store_true',
                            help='不刷新异常台账清单（默认刷新）')

    rebuild_cmd = sub.add_parser(
        'rebuild-factors', help='用本地行情+分红批量重算因子快照（不写远程库）')
    rebuild_cmd.add_argument('--codes', default='', help='逗号分隔的 ts_code 列表')
    rebuild_cmd.add_argument('--chunk-size', type=int, default=200,
                             help='每个分块处理的标的数（默认 200）')
    rebuild_cmd.add_argument('--include-existing', action='store_true',
                             help='连同快照里已有的标的一起重算（默认只补缺）')
    rebuild_cmd.add_argument('--no-resume', action='store_true',
                             help='忽略断点，从头开始')
    rebuild_cmd.add_argument('--dry-run', action='store_true', help='只统计不落盘')
    rebuild_cmd.add_argument('--skip-anomaly-lists', action='store_true',
                             help='不刷新异常台账清单（默认刷新）')

    sync_cmd = sub.add_parser(
        'sync-quote-factors', help='把行情 parquet 内嵌的 qfq/hfq 副本对齐到因子快照')
    sync_cmd.add_argument('--codes', default='', help='逗号分隔的 ts_code 列表（默认全市场）')
    sync_cmd.add_argument('--kind', default='stock', choices=['stock', 'index', 'fund'],
                          help='行情类型（默认 stock）')
    sync_cmd.add_argument('--dry-run', action='store_true', help='只统计需要重写的标的/行数')

    verify_cmd = sub.add_parser(
        'verify-quote-factors', help='全量核对行情副本与因子快照的一致性')
    verify_cmd.add_argument('--json', action='store_true', help='以 JSON 输出')

    gov_cmd = sub.add_parser(
        'factor-governance',
        help='因子副本一致性治理：只读校验 →（可选）同步 → 复验 → 门禁')
    gov_cmd.add_argument('--sync', action='store_true',
                         help='对有差异的类型执行副本同步（不加 --commit 时仍是 dry-run）')
    gov_cmd.add_argument('--commit', action='store_true',
                         help='与 --sync 配合才真正改写行情 parquet')
    gov_cmd.add_argument('--fail-on-mismatch', action='store_true',
                         help='复验后仍有差异则返回非零退出码（可挂 CI）')
    gov_cmd.add_argument('--json', action='store_true', help='以 JSON 输出校验结果')

    sub.add_parser('rescan-meta', help='从现有 Parquet 重建覆盖度元数据（不重算行情）')
    sub.add_parser('stats', help='查看列存规模')

    turnover_cmd = sub.add_parser(
        'sync-turnover', help='从 baostock 回补换手率事实表（幂等、断点续跑）')
    turnover_cmd.add_argument('--codes', default='', help='逗号分隔的 ts_code 列表（默认全市场）')
    turnover_cmd.add_argument('--chunk-size', type=int, default=200,
                              help='每批写盘的标的数（默认 200）')
    turnover_cmd.add_argument('--workers', type=int, default=1,
                              help='并发进程数；默认 1 串行（实测并发登录会被 baostock 拉黑）')
    turnover_cmd.add_argument('--max-codes', type=int, default=None,
                              help='只处理前 N 只（调试用）')
    turnover_cmd.add_argument('--no-resume', action='store_true',
                              help='忽略断点，从头开始')
    turnover_cmd.add_argument('--dry-run', action='store_true', help='只统计不落盘')

    derive_cmd = sub.add_parser(
        'derive-turnover',
        help='用本地行情 volume + 流通股本派生换手率（免上游，只补缺失行）')
    derive_cmd.add_argument('--start', default='', help='起始交易日 YYYY-MM-DD（含）')
    derive_cmd.add_argument('--end', default='', help='结束交易日 YYYY-MM-DD（含）')
    derive_cmd.add_argument('--codes', default='', help='逗号分隔的 ts_code 列表（默认全市场）')
    derive_cmd.add_argument('--commit', action='store_true', help='真正写入（默认 dry-run）')

    boot_cmd = sub.add_parser(
        'bootstrap-kind-ledger',
        help='从现有逐件侧车 + 磁盘实测生成 quotes/<kind>/ledger.json（一次性）')
    boot_cmd.add_argument('--kinds', default='', help='逗号分隔的 kind 列表（默认全部）')
    boot_cmd.add_argument('--overwrite', action='store_true',
                          help='台账已存在时覆盖（默认拒绝）')
    boot_cmd.add_argument('--dry-run', action='store_true',
                          help='只核对与统计，不写台账')
    boot_cmd.add_argument('--report-dir', default='',
                          help='变更清单输出目录（默认 work/_scratch）')
    return parser.parse_args(argv)


def _resolve_incremental(
    *,
    all_: bool,
    codes: list[str] | None,
    since: date | None,
    incremental: bool,
) -> bool:
    """把 CLI 的模式开关解析成 ``build(incremental=...)``。

    ``--all`` 是唯一进入全量重建的开关（全量会先整体移动 quotes/ 到
    ``_backup/``）；``--codes`` / ``--since`` 是定向重建；三者都不给时
    **默认为增量**，避免裸 ``build`` 静默触发全市场就地覆盖。
    """
    if all_ and (codes or since):
        raise ValueError('--all 不能与 --codes / --since 同时使用')
    return incremental or not (all_ or codes or since)


def _snapshot_quotes_dir(
    quote_store: LocalQuoteStore, data_type: str = 'all',
) -> Path | None:
    """全量重建前把现有行情目录复制一份到 ``_backup/quotes_<日期>/``。

    DG-11 要求派生数据替换前必须留可回滚快照。这里用 ``copy2`` 递归复制
    而不是 ``move``：全量重建会与本地既有文件做合并（``_merge_source_with_
    existing``，用于保留源端没有的回补行），把正式目录移走会让合并基准丢失。
    目标已存在时追加序号，绝不覆盖既有快照；``data_type != 'all'`` 时只
    快照该类型的子目录。
    """
    quotes_root = quote_store.root / 'quotes'
    if not quotes_root.is_dir():
        return None
    # 正式布局是 <repo>/data/local_store，此时 _backup 落在仓库根；
    # 其它（例如测试用的临时 store）就落在 store 根下，绝不塞进 quotes/。
    store_root = quote_store.root
    repo_root = (
        store_root.parent.parent
        if store_root.parent.name.lower() == 'data' else store_root)
    base = repo_root / '_backup' / f'quotes_{date.today():%Y%m%d}'
    if data_type == 'all':
        if not any(quotes_root.iterdir()):
            return None
        target = base
        seq = 1
        while target.exists():
            target = base.with_name(f'quotes_{date.today():%Y%m%d}_{seq}')
            seq += 1
        source = quotes_root
    else:
        source = quotes_root / data_type
        if not source.is_dir() or not any(source.iterdir()):
            return None
        target = base / data_type
        seq = 1
        while target.exists():
            target = base / f'{data_type}_{seq}'
            seq += 1
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(source, target, copy_function=shutil.copy2)
    logger.warning(
        f'[local-store] 全量重建前已把现有行情目录复制到快照：{target}；'
        f'回滚方式：把该目录内容 copy2 回 {source} 并复跑 rescan-meta')
    return target


def _run_build_command(
    args: argparse.Namespace,
    config: Any,
    quote_store: LocalQuoteStore,
    factor_store: LocalFactorStore,
    root: Path,
) -> int:
    """build 子命令：前置快照门禁 → 构建 → 收尾因子一致性复验。"""
    # 快照缺失会把复权因子写成 1.0，必须在写盘前拦住。
    # dry-run 不落盘，跳过门禁以便先看清计划规模。
    if not args.dry_run:
        gate_code = _factor_snapshot_gate(
            factor_store, root,
            allow_missing=args.allow_missing_factors,
        )
        if gate_code:
            return gate_code

    codes = [c for c in args.codes.split(',') if c.strip()] if args.codes else None
    since = datetime.strptime(args.since, '%Y-%m-%d').date() if args.since else None
    try:
        incremental = _resolve_incremental(
            all_=args.all, codes=codes, since=since, incremental=args.incremental)
    except ValueError as exc:
        logger.error(f'[local-store] 模式冲突：{exc}')
        return 2
    if not (args.all or codes or since or args.incremental):
        logger.info('[local-store] 未指定模式，按增量构建（全量重建请显式加 --all）')
    target_date = (
        datetime.strptime(args.target_date, '%Y-%m-%d').date()
        if args.target_date else None)
    max_date = (
        datetime.strptime(args.max_date, '%Y-%m-%d').date()
        if args.max_date else None)
    precomputed: dict[str, TargetScan] | None = None
    plan_file = os.environ.get('QUANT_STALE_PLAN', '').strip()
    if plan_file and not args.dry_run:
        precomputed = load_stale_plan(plan_file, max_date=max_date)
        if precomputed is None:
            logger.warning(
                '[local-store] 父进程预扫结果不可读或与本次参数不符，回退逐件自查')
        else:
            logger.info(
                f'[local-store] 复用父进程预扫结果 {len(precomputed)} 件'
                '（源文件指纹变化时自动回退自查）')
    result = build(
        config, quote_store, factor_store,
        data_type=args.data_type, codes=codes, since=since,
        incremental=incremental, target_date=target_date,
        max_date=max_date, force_intraday=args.force_intraday,
        dry_run=args.dry_run, precomputed_targets=precomputed,
        workers=(args.workers if args.workers is not None else build_workers()),
    )
    logger.info(f'构建结果: {result}')
    # 换手率派生必须在新鲜度巡检之前：巡检会读 factors/stock_turnover.parquet，
    # 若先巡检后派生，刚刚补进来的当日数据仍会被判成「缺最新交易日」。
    # dry-run 时照样跑一次只读统计，把缺口规模暴露在日志里。
    _derive_turnover_step(
        root, skip=args.skip_derive_turnover, dry_run=args.dry_run)
    _refresh_anomaly_lists_step(
        root, skip=args.skip_anomaly_lists, dry_run=args.dry_run)
    # 收尾门禁：确认行情内嵌副本与权威快照逐行一致（stock/index/fund 0/0/0）。
    # 与 factor-governance 同口径，默认只读、失败即返回非零，避免静默漂移。
    if (not args.dry_run and not args.skip_factor_verify
            and _factor_governance_step(
                quote_store, factor_store, fail_on_mismatch=True)):
        logger.error(
            '[local-store] build 收尾因子一致性门禁失败；'
            '请执行 python -m src.data.local_store factor-governance '
            '--sync --commit 后复验'
        )
        return 1
    if result.get('meta_error') or result.get('state_error'):
        logger.error(
            f'[local-store] 构建已完成但元数据写入失败：'
            f'meta_error={result.get("meta_error")} '
            f'state_error={result.get("state_error")}；'
            f'请执行 python -m src.data.local_store rescan-meta 修复覆盖度元数据'
        )
        return 1
    return 0


def _run_bootstrap_kind_ledger(args: argparse.Namespace, quote_store: LocalQuoteStore) -> int:
    """bootstrap-kind-ledger 子命令：核对侧车 → 生成台账 → 落变更清单。"""
    from src.data.local_store.kind_ledger_bootstrap import (  # noqa: PLC0415
        bootstrap_kind_ledgers,
    )

    kinds = [k.strip() for k in args.kinds.split(',') if k.strip()] or None
    try:
        code, report = bootstrap_kind_ledgers(
            quote_store, kinds=kinds, overwrite=args.overwrite,
            dry_run=args.dry_run, report_dir=args.report_dir or None)
    except PermissionError as exc:
        logger.error(f'[local-store] bootstrap-kind-ledger 输出越界：{exc}')
        return 3
    except ValueError as exc:
        logger.error(f'[local-store] bootstrap-kind-ledger 失败：{exc}')
        return 2
    logger.info(
        f'[local-store] bootstrap-kind-ledger：dry_run={args.dry_run}，'
        f'侧车交叉校验 {report.get("cross_check_total", {})}，'
        f'不可读 {report.get("unreadable_total", 0)} 只，'
        f'清单 {report.get("report_path")}')
    return code


def main(argv: list[str] | None = None) -> int:
    """CLI 入口。"""
    args = _parse_args(argv)
    from src.utils.config import Config  # noqa: PLC0415

    config = Config()
    root = resolve_store_root(config)
    quote_store = LocalQuoteStore(root, enabled=True)
    factor_store = LocalFactorStore(root, enabled=True)

    if args.command == 'stats':
        stats = quote_store.stats()
        logger.info(f'列存根目录: {stats["root"]}')
        logger.info(f'标的 {stats["symbols"]} 个，行数 {stats["rows"]:,}，'
                    f'文件 {stats["files"]} 个，磁盘 {stats["disk_bytes"] / 1024 / 1024:.1f} MB')
        logger.info(f'分类: {stats["by_type"]}')
        logger.info(f'因子/分红快照: {factor_store.meta()}')
        return 0

    if args.command == 'refresh-factors':
        refresh_factors(config, factor_store,
                        allow_remote=args.allow_remote,
                        force_overwrite=args.force_overwrite,
                        confirm=args.confirm,
                        dry_run=args.dry_run,
                        max_event_drop_rows=args.max_event_drop_rows,
                        max_event_drop_codes=args.max_event_drop_codes,
                        max_latest_date_regression_days=(
                            args.max_latest_date_regression_days),
                        max_factor_mismatch_codes=args.max_factor_mismatch_codes)
        _refresh_anomaly_lists_step(
            root, skip=args.skip_anomaly_lists, dry_run=args.dry_run)
        return 0

    if args.command == 'rebuild-factors':
        from src.data.local_store.factor_rebuild import (  # noqa: PLC0415
            rebuild_factors_from_local,
        )

        codes = [c for c in args.codes.split(',') if c.strip()] if args.codes else None
        result = rebuild_factors_from_local(
            quote_store, factor_store,
            codes=codes, chunk_size=args.chunk_size,
            include_existing=args.include_existing,
            resume=not args.no_resume, dry_run=args.dry_run,
        )
        logger.info(f'因子重建结果: {result}')
        _refresh_anomaly_lists_step(
            root, skip=args.skip_anomaly_lists, dry_run=args.dry_run)
        return 0

    if args.command == 'sync-quote-factors':
        codes = [c.strip() for c in args.codes.split(',') if c.strip()] if args.codes else None
        stats = refresh_quote_factor_columns(
            quote_store, factor_store, codes=codes, kind=args.kind,
            dry_run=args.dry_run)
        logger.info(f'行情因子副本同步: {stats}')
        return 0

    if args.command == 'verify-quote-factors':
        result = verify_quote_factor_consistency(quote_store, factor_store)
        if args.json:
            sys.stdout.write(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
        else:
            for kind, stats in result.items():
                logger.info(f'[{kind}] {stats}')
        return 0

    if args.command == 'factor-governance':
        return _factor_governance_step(
            quote_store, factor_store,
            sync=args.sync, commit=args.commit,
            fail_on_mismatch=args.fail_on_mismatch,
            json_output=args.json)

    if args.command == 'sync-turnover':
        from src.data.local_store.turnover import backfill_turnover  # noqa: PLC0415

        codes = [c.strip() for c in args.codes.split(',') if c.strip()] if args.codes else None
        result = backfill_turnover(
            quote_store, root,
            codes=codes, chunk_size=args.chunk_size, workers=args.workers,
            resume=not args.no_resume, dry_run=args.dry_run,
            max_codes=args.max_codes)
        logger.info(f'换手率回补结果: {result}')
        return 0

    if args.command == 'derive-turnover':
        from src.data.local_store.turnover import derive_turnover_local  # noqa: PLC0415

        codes = [c.strip() for c in args.codes.split(',') if c.strip()] if args.codes else None
        result = derive_turnover_local(
            root,
            start=date.fromisoformat(args.start) if args.start else None,
            end=date.fromisoformat(args.end) if args.end else None,
            codes=codes, dry_run=not args.commit)
        logger.info(f'换手率本地派生结果: {result}')
        return 0

    if args.command == 'rescan-meta':
        tdx_raw = getattr(getattr(config, 'data', None), 'tdx_data_path', '') or ''
        tdx = Path(str(tdx_raw)) if str(tdx_raw) else None
        result = quote_store.rescan_meta(tdx_path=tdx)
        logger.info(f'元数据重建结果: {result}')
        return 0

    if args.command == 'bootstrap-kind-ledger':
        return _run_bootstrap_kind_ledger(args, quote_store)

    return _run_build_command(args, config, quote_store, factor_store, root)


if __name__ == '__main__':
    sys.exit(main())
