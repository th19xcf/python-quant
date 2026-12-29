#!/usr/bin/env python3

r"""外部依赖数据契约的本地构建器（停复牌 / 行业 PIT / 指数成分历史）。

背景
====
``extended_contracts.py`` 只负责**登记缺口**，不产生数据，因此三项契约长期
停留在 ``missing``。本模块补上生产侧：把能从本地既有资产严格派生出来的部分
真正做出来，派不出来的部分如实标注不完整——绝不用当前快照回填历史，那正是
前视偏差的来源。

三份产物
--------
- **停复牌日表** ``meta/suspension/suspension_daily.parquet``
  口径：``交易日历 − 该标的实际有 bar 的交易日``。通达信 ``.day`` 不为停牌日
  生成记录，缺口即停牌；但与源端漏数不可区分，故给出 ``confidence``。
  区间取每只标的自身的 ``[首个 bar, 末个 bar]``，可声明 ``complete=true``。
- **行业近期快照视图** ``meta/industry_pit/industry_snapshot_recent.parquet``（非正式 PIT）
  口径：对 ``meta/industry/industry_YYYYMMDD.parquet`` 日快照做变更点抽取，
  只写生效日与失效日。本地快照只有最近几天，故 ``complete=false``，契约
  如实保持 ``partial``。**该表只是「近期快照视图」：`end_date` 全空、
  `effective_date` 只落在首份快照日起，禁止用它做 as-of 早于首份快照的历史
  回溯**；行业历史回溯的唯一正式来源是 ``meta/industry_pit/industry_pit_sw.parquet``
  （申万区间表，契约 ``industry_pit`` 已改挂该表）。
- **指数成分进出区间表** ``meta/index_members/membership_intervals.parquet``
  口径：对 ``meta/index_members/index_weight_monthly.parquet``（tushare 月末
  成分快照，6 只指数）按「在该期在册 / 不在册」的月度差分推出进出区间，
  连续在册的合并为一段；首个观测期就在册的 ``in_date`` 取区间起点并标
  ``in_date_known=false``（真实纳入日早于或等于该日），末次在册且仍在册的
  ``out_date`` 留空。官方日快照（2026-11-12 按 DG-32 迁到
  ``_staging/index_membership_snapshots_20261112/``）只作
  原始留档，不再参与派生（旧的两天快照差分表 out_date 全空，已废弃）。

约定
====
- 全部默认 **dry-run**，``--commit`` 才写 ``data/**``；联网还需
  ``--allow-remote``。
- 写入一律走 ``atomic_write``（临时文件 → fsync → 替换），产物与覆盖声明同时落盘。
- 只新增 ``meta/`` 下的派生文件，不改行情/因子等原始资产。
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterable, Sequence, cast

import numpy as np
import polars as pl
from loguru import logger
from polars.exceptions import PolarsError

from src.data.atomic_write import write_parquet_atomic, write_text_atomic
from src.data.interval_semantics import finalize_open_ends
from src.data.local_store.paths import (
    QUOTE_CURRENT_SHARD_RE,
    QUOTE_HISTORY_NAME,
    default_store_root,
    quote_symbol_paths,
)
from src.data.quality.extended_contracts import CONTRACTS
from src.data.staging import staging_dir_for_store
from src.data.trading_calendar import get_calendar

_SPEC = {spec.key: spec for spec in CONTRACTS}

#: 停复牌表默认覆盖的资产类型（指数不会停牌，故排除）。
DEFAULT_ASSET_CLASSES: tuple[str, ...] = ('stock', 'fund')
#: 默认抓取的指数（akshare 代码, ts_code）。
DEFAULT_INDICES: tuple[tuple[str, str], ...] = (
    ('000300', '000300.SH'),
    ('000905', '000905.SH'),
    ('000852', '000852.SH'),
    ('000016', '000016.SH'),
)
#: 指数成分快照抓取的串行间隔（秒）：单连接、逐只请求，失败即停。
_REMOTE_MIN_INTERVAL_SECONDS = 2.0
#: 远程抓取的跳过清单 / 续跑指针文件名（与 ``snapshots/`` 平级，不进快照目录：
#: 快照目录被 ``*.parquet`` glob 消费，续跑点混进去会被当成一份成分快照）。
_FETCH_PROGRESS_NAME = 'fetch_progress.json'
_EXCHANGE_TO_MARKET = {
    '上海证券交易所': 'SH',
    '深圳证券交易所': 'SZ',
    '北京证券交易所': 'BJ',
}
#: 指数成分区间表的唯一权威源（tushare 月末成分快照）
_WEIGHT_REL = 'meta/index_members/index_weight_monthly.parquet'
_WEIGHT_SOURCE = 'tushare.index_weight'

_SUSPENSION_SCHEMA: dict[str, Any] = {
    'ts_code': pl.String, 'trade_date': pl.Date, 'asset_class': pl.String,
    'market': pl.String, 'is_suspended': pl.Boolean, 'run_id': pl.String,
    'run_len': pl.Int32, 'run_pos': pl.Int32, 'confidence': pl.String,
    'source': pl.String, 'detected_at': pl.Date,
}
_INDUSTRY_SCHEMA: dict[str, Any] = {
    'ts_code': pl.String, 'effective_date': pl.Date, 'end_date': pl.Date,
    'industry_code': pl.String, 'industry_name': pl.String,
    'level': pl.String, 'source': pl.String,
}
_MEMBERSHIP_SCHEMA: dict[str, Any] = {
    'interval_id': pl.String, 'index_code': pl.String, 'ts_code': pl.String,
    'in_date': pl.Date, 'out_date': pl.Date, 'in_date_known': pl.Boolean,
    'out_date_known': pl.Boolean, 'source': pl.String,
}


def _path(root: Path, key: str) -> Path:
    return root / _SPEC[key].path


def _coverage_path(root: Path, key: str) -> Path:
    return root / _SPEC[key].coverage_path


def _frame(rows: list[tuple[Any, ...]], schema: dict[str, Any]) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame(schema=schema)
    return pl.DataFrame(rows, schema=schema, orient='row')


def _write_frame(path: Path, frame: pl.DataFrame) -> None:
    write_parquet_atomic(frame, path)


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    write_text_atomic(
        json.dumps(payload, ensure_ascii=False, indent=2) + '\n', path)


_READ_ERRORS = (OSError, ValueError, TypeError, PolarsError)


def _quote_dates(path: Path) -> list[date]:
    """读取单个行情文件的 ``date`` 列；读失败**向上抛出**，由调用方记入失败清单。

    2026-12-23 修正：此前读失败返回空列表，该标的被静默计入 ``skipped`` 且不参与
    缺口判定——分片损坏时当日停牌表会少算该标的且不报错（评估文档第三节）。
    """
    frame = pl.read_parquet(path, columns=['date'])
    return [d for d in frame['date'].to_list() if isinstance(d, date)]


def _quote_key_of(path: str) -> tuple[str, str, str]:
    """行情分片路径 → ``(data_type, market, ts_code)``。

    旧布局 ``quotes/<kind>/<market>/<code>.parquet``（深度 3）；新布局
    ``quotes/<kind>/<market>/<code>/<shard>.parquet``（深度 4）。
    """
    parsed = Path(path)
    if (parsed.name == QUOTE_HISTORY_NAME
            or QUOTE_CURRENT_SHARD_RE.match(parsed.name) is not None):
        return (parsed.parent.parent.parent.name, parsed.parent.parent.name,
                parsed.parent.name)
    return parsed.parent.parent.name, parsed.parent.name, parsed.stem


def _quote_days_by_group(
    store: Path, groups: dict[tuple[str, str], list[str]],
) -> tuple[dict[tuple[str, str, str], set[date]], list[tuple[str, str]]]:
    """按 (data_type, market) 整批列扫描取每标的交易日集合。

    返回 ``(days_by_key, failures)``：``days_by_key`` 的键是
    ``(data_type, market, ts_code)``，``failures`` 是 ``(路径, 异常摘要)`` 清单。

    口径与逐文件读取完全相同（同一批分片的 ``date`` 列，仅忽略非 date 值），
    但把数千次小文件打开换成每个资产组一次 ``scan_parquet`` 列扫描。某组扫描
    失败（分片损坏/被占用）时只回退该组逐文件读取，并把每个读失败的文件逐条
    记入 ``failures``——绝不静默跳过。
    """
    days_by_key: dict[tuple[str, str, str], set[date]] = {}
    failures: list[tuple[str, str]] = []
    for (data_type, market), codes in groups.items():
        by_code = {code: found for code in codes
                   if (found := [path for path in quote_symbol_paths(
                       store, data_type, market, code) if path.is_file()])}
        if not by_code:
            continue
        paths = [path for found in by_code.values() for path in found]
        try:
            frame = (
                pl.scan_parquet([str(path) for path in paths],
                                include_file_paths='__source__')
                # 路径列按字典编码：全历史数千万行若逐行存绝对路径会吃掉数百 MB
                .select(pl.col('__source__').cast(pl.Categorical), 'date')
                .collect())
        except _READ_ERRORS as exc:
            logger.warning(f'行情批量列扫描失败，回退逐文件读取 '
                           f'({data_type}/{market}): {exc}')
            for code, found in by_code.items():
                for path in found:
                    try:
                        days = _quote_dates(path)
                    except _READ_ERRORS as error:
                        failures.append((str(path), f'{type(error).__name__}: {error}'))
                        continue
                    days_by_key.setdefault((data_type, market, code), set()).update(days)
            continue
        code_of = {str(path): code for code, found in by_code.items() for path in found}
        grouped = (frame.drop_nulls('date')
                   .group_by('__source__').agg(pl.col('date').unique()))
        for source, values in grouped.iter_rows():
            code = code_of.get(str(source), _quote_key_of(str(source))[2])
            days_by_key.setdefault((data_type, market, code), set()).update(
                value for value in values if isinstance(value, date))
    return days_by_key, failures


def _runs(positions: np.ndarray) -> list[tuple[int, int]]:
    """把升序位置数组切成连续段 ``[(start, end), ...]``（闭区间）。"""
    if positions.size == 0:
        return []
    runs: list[tuple[int, int]] = []
    start = previous = int(positions[0])
    for raw in positions[1:]:
        value = int(raw)
        if value == previous + 1:
            previous = value
            continue
        runs.append((start, previous))
        start = previous = value
    runs.append((start, previous))
    return runs


def build_suspension(
    root: Path | str, *, as_of: date | None = None,
    asset_classes: Sequence[str] = DEFAULT_ASSET_CLASSES,
    commit: bool = False,
) -> dict[str, Any]:
    """由「交易日历 − 实际 bar 日」派生停复牌日表（只写停牌行）。

    本表**只含停牌行**：``is_suspended`` 恒为 ``True``、不会出现 ``False`` 行，
    查询时「无记录」等价于「当日有 bar」。这不是缺数据——全网格判定由消费方
    自行左连接后 ``fill_null(False)`` 得到（见 ``tools/build_universe_layers.py``
    的 L2 可交易层与 ``src/data/quality/suspension_union.py``）。
    """
    store = Path(root)
    index_path = store / 'meta' / 'daily_index.parquet'
    if not index_path.is_file():
        raise FileNotFoundError(f'缺少行情索引，无法派生停牌表: {index_path}')

    calendar = get_calendar(store, as_of=as_of)
    horizon = calendar.authoritative_end or (
        calendar.dates[-1] if calendar.dates else None)
    if horizon is None:
        raise ValueError('交易日历为空，无法派生停牌表')
    position_of = {day: pos for pos, day in enumerate(calendar.dates)}

    index = pl.read_parquet(index_path).filter(
        pl.col('data_type').is_in(list(asset_classes)))
    if index.is_empty():
        raise ValueError(f'无 {list(asset_classes)} 类标的，无法派生停牌表')

    from src.data.quality.stale_status import stale_codes  # noqa: PLC0415

    stale = stale_codes(store)
    detected_at = as_of or date.today()
    limit = position_of[horizon]

    entries = [(str(item['ts_code']), str(item['data_type']),
                str(item['market']).lower())
               for item in index.iter_rows(named=True)]
    groups: dict[tuple[str, str], list[str]] = {}
    for ts_code, data_type, market in entries:
        groups.setdefault((data_type, market), []).append(ts_code)
    days_by_key, failures = _quote_days_by_group(store, groups)
    for path, error in failures:
        logger.error(f'[extended] 行情分片不可读，停牌表少算该标的: {path} <- {error}')
    # 读失败单独计入 failures，不再同时算进 skipped（两者口径互斥）
    failed_keys = {_quote_key_of(path) for path, _error in failures}

    rows: list[tuple[Any, ...]] = []
    covered = 0
    skipped = 0
    for ts_code, data_type, market in entries:
        key = (data_type, market, ts_code)
        if key in failed_keys:
            continue
        # 无分片 / 分片无 date 列值 => skipped
        days = days_by_key.get(key, set())
        seq = sorted({position_of[d] for d in days if d in position_of})
        if not seq:
            skipped += 1
            continue
        covered += 1
        low, high = seq[0], min(seq[-1], limit)
        if high <= low:
            continue
        expected = np.arange(low, high + 1, dtype=np.int64)
        missing = np.setdiff1d(expected, np.asarray(seq, dtype=np.int64))
        if missing.size == 0:
            continue
        confidence = 'low' if ts_code in stale else 'high'
        for run_no, (start, end) in enumerate(_runs(missing), start=1):
            run_len = int(end - start + 1)
            run_id = f'{ts_code}#{run_no}'
            for offset, pos in enumerate(range(int(start), int(end) + 1), start=1):
                rows.append((
                    ts_code, calendar.dates[pos], data_type, market, True,
                    run_id, run_len, offset, confidence, 'quote_gap',
                    detected_at,
                ))

    frame = _frame(rows, _SUSPENSION_SCHEMA)
    low_confidence = (int(frame.filter(pl.col('confidence') == 'low').height)
                      if frame.height else 0)
    summary: dict[str, Any] = {
        'dataset': 'suspension',
        'codes_covered': covered,
        'codes_skipped': skipped,
        'codes_failed': len(failures),
        'failures': [{'path': path, 'error': error} for path, error in failures],
        'suspended_rows': frame.height,
        'suspended_codes': frame['ts_code'].n_unique() if frame.height else 0,
        'low_confidence_rows': low_confidence,
        'stale_codes': len(stale),
        'calendar_source': calendar.source,
        'start': calendar.dates[0].isoformat() if calendar.dates else None,
        'end': horizon.isoformat(),
        'committed': bool(commit),
    }
    if not commit:
        return summary

    _write_frame(_path(store, 'suspension'), frame)
    _write_json(_coverage_path(store, 'suspension'), {
        'dataset': 'suspension',
        'method': 'derived_from_quote_gap',
        'authority': 'derived',
        'start': summary['start'],
        'end': summary['end'],
        'complete': not failures,
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'calendar_source': calendar.source,
        'codes_covered': covered,
        'codes_skipped': skipped,
        'codes_failed': len(failures),
        'failures': [{'path': path, 'error': error} for path, error in failures],
        'suspended_rows': frame.height,
        'suspended_codes': summary['suspended_codes'],
        'low_confidence_rows': low_confidence,
        'caveats': [
            '停牌与源端漏数在行情缺口上不可区分：confidence=low 的标的'
            '（stale_status 已登记停更）缺口可靠性较低',
            '交易决策应只用 confidence=high 的子集；low 子集只适合'
            '「该日无成交」这类宽松判断',
            '指数标的未纳入（指数不停牌）；基金仅覆盖本地有行情者',
            '缺口口径依赖统一交易日历，基准指数日历退化时口径随之退化',
            '本表只登记停牌行，查询时「无记录」等价于「当日有 bar」',
        ] + ([
            f'{len(failures)} 只标的的行情分片不可读（见 failures），'
            '其停牌缺口未参与判定：本次产物不完整，日更该步判失败，需修复分片后重跑',
        ] if failures else []),
    })
    logger.info(f'[extended] 停复牌表已落盘 {frame.height} 行，'
                f'覆盖 {covered} 只标的（跳读 {skipped}，读失败 {len(failures)}）')
    return summary


def _industry_snapshots(root: Path) -> list[tuple[date, pl.DataFrame]]:
    """``industry_history.parquet`` -> [(as_of, 该层截面)]，按 as_of 升序。"""
    path = root / 'meta' / 'industry' / 'industry_history.parquet'
    if not path.is_file():
        return []
    frame = pl.read_parquet(path, columns=[
        'code', 'industry_l1', 'industry_l2', 'industry_code', 'source', 'as_of'])
    days = sorted(day for day in frame['as_of'].unique().to_list() if day is not None)
    return [(day, frame.filter(pl.col('as_of') == day)) for day in days]


def assert_recent_snapshot_view(path: Path | str, frame: pl.DataFrame | None = None) -> None:
    """读取侧断言：``industry_snapshot_recent.parquet`` 只能当近期快照用，不是 PIT 区间表。

    判据与写入侧自述一致——``end_date`` 至多一个取值、``effective_date`` 跨度 < 30 日。
    任何读取方若打算按 as-of 回溯历史行业归属，必须先过这道断言：它一旦通过，
    说明拿到的是「当前分类的快照视图」，用它回填历史即前视；历史回溯只认
    同目录 ``industry_pit_sw.parquet``（申万区间表）。
    """
    frame = pl.read_parquet(str(path)) if frame is None else frame
    missing = [c for c in ('effective_date', 'end_date') if c not in frame.columns]
    if missing:
        raise RuntimeError(f'{path} 缺少 {missing}，不能当行业区间表使用')
    effective = frame['effective_date'].drop_nulls()
    if effective.is_empty():
        raise RuntimeError(f'{path} 无 effective_date，不能当行业区间表使用')
    span_days = (cast(date, effective.max()) - cast(date, effective.min())).days
    end_values = frame['end_date'].drop_nulls().unique()
    if len(end_values) > 1 or span_days >= 30:
        raise RuntimeError(
            f'{path} 登记为近期快照视图，但实测 end_date 有 {len(end_values)} 个取值、'
            f'effective_date 跨度 {span_days} 天——形态不符，先复核文件再决定能否当 PIT 用')


def build_industry_pit(root: Path | str, *, commit: bool = False) -> dict[str, Any]:
    """把行业日快照抽成「近期快照视图」（只在变更点切段，不做历史外推）。

    产物不是可回溯的正式 PIT：`end_date` 全空、`effective_date` 只落在首份
    本地快照日起，as-of 早于该日必须返回空；历史行业回溯一律走
    ``meta/industry_pit/industry_pit_sw.parquet``（申万区间表）。
    """
    store = Path(root)
    snapshots = _industry_snapshots(store)
    if not snapshots:
        raise FileNotFoundError('meta/industry/industry_history.parquet 不存在或为空')

    history: dict[str, list[tuple[date, str, str, str, str]]] = {}
    for day, frame in snapshots:
        for row in frame.iter_rows(named=True):
            raw_code = str(row['industry_code'] or 'unknown')
            if raw_code == 'unknown' or not raw_code.startswith('T'):
                continue
            history.setdefault(str(row['code']), []).append((
                day, raw_code, str(row['industry_l1'] or 'unknown'),
                str(row['industry_l2'] or 'unknown'), str(row['source'] or ''),
            ))

    rows: list[tuple[Any, ...]] = []
    for code, items in history.items():
        items.sort(key=lambda item: item[0])
        for level, prefix in (('L1', 3), ('L2', 5)):
            open_day: date | None = None
            open_code = open_name = open_source = ''
            current = ''
            for day, raw_code, l1, l2, source in items:
                code_at_level = raw_code[:prefix]
                if code_at_level == current:
                    continue
                if open_day is not None:
                    rows.append((code, open_day, day, open_code, open_name,
                                 level, open_source))
                open_day = day
                open_code = code_at_level
                open_name = l1 if level == 'L1' else l2
                open_source = source
                current = code_at_level
            if open_day is not None:
                rows.append((code, open_day, None, open_code, open_name,
                             level, open_source))

    frame = _frame(rows, _INDUSTRY_SCHEMA)
    first_day, last_day = snapshots[0][0], snapshots[-1][0]
    summary: dict[str, Any] = {
        'dataset': 'industry_pit',
        'snapshots': len(snapshots),
        'codes': len(history),
        'intervals': frame.height,
        'start': first_day.isoformat(),
        'end': last_day.isoformat(),
        'committed': bool(commit),
    }
    if not commit:
        return summary

    # 契约已改挂申万区间表 `industry_pit_sw.parquet`，产物路径不能再从
    # `_SPEC` 取，否则本构建器会把「近期快照视图」写到申万正式表上。
    artifact = store / 'meta' / 'industry_pit' / 'industry_snapshot_recent.parquet'
    coverage_path = store / 'meta' / 'industry_pit' / 'coverage.json'
    _write_frame(artifact, frame)
    _write_json(coverage_path, {
        'dataset': 'industry_pit',
        'method': 'snapshot_change_points',
        # 非正式 PIT：只有首份快照起的近期视图，禁止 as-of 回溯
        'authority': 'recent_snapshot_view（近期快照视图，禁止 as-of 回溯）',
        'start': summary['start'],
        'end': summary['end'],
        # 只有最近若干天快照，之前的历史行业未知，不得声明完整
        'complete': False,
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'snapshots': len(snapshots),
        'intervals': frame.height,
        'incomplete_reason': (
            f'本地行业快照仅 {len(snapshots)} 份（{summary["start"]} 起），'
            '此前历史行业无权威来源；PIT 查询早于该日应返回空，'
            '不得用当前行业回填'
        ),
        'caveats': [
            '行业口径为通达信行业（T 代码树），非申万/中信，跨口径不可混用',
            'industry_code=unknown 的标的不入表，避免把缺失当成某一级行业',
            '快照缺失的交易日不做插值，变更生效日只精确到快照日',
        ],
    })
    logger.info(f'[extended] 行业 PIT 区间表已落盘 {frame.height} 段，'
                f'{len(snapshots)} 份快照，覆盖 {len(history)} 只标的')
    return summary


def _fetch_membership_snapshot(index_code: str) -> tuple[pl.DataFrame, date] | None:
    """抓取单只指数的官方成分快照（需 akshare；失败返回 None 而非空表）。"""
    try:
        import akshare as ak  # noqa: PLC0415
    except ImportError as exc:  # pragma: no cover - 环境缺依赖时降级
        logger.error(f'[extended] 缺少 akshare，无法抓取指数成分: {exc}')
        return None
    try:
        frame = ak.index_stock_cons_csindex(symbol=index_code)
    except (OSError, ValueError, RuntimeError, TypeError) as exc:
        logger.error(f'[extended] {index_code} 成分抓取失败: {exc}')
        return None
    if frame is None or len(frame) == 0:
        logger.error(f'[extended] {index_code} 成分返回空表')
        return None

    rows: list[tuple[Any, ...]] = []
    snapshot_date: date | None = None
    for record in frame.to_dict('records'):
        raw_code = str(record.get('成分券代码') or '').strip()
        market = _EXCHANGE_TO_MARKET.get(str(record.get('交易所') or '').strip())
        if not (raw_code.isdigit() and len(raw_code) == 6 and market):
            continue
        try:
            day = datetime.strptime(str(record.get('日期') or '')[:10],
                                    '%Y-%m-%d').date()
        except ValueError:
            day = snapshot_date or date.today()
        snapshot_date = snapshot_date or day
        rows.append((index_code, f'{raw_code}.{market}', day, 'csindex'))
    if not rows or snapshot_date is None:
        logger.error(f'[extended] {index_code} 成分解析后无有效行')
        return None
    return pl.DataFrame(rows, schema={
        'index_code': pl.String, 'ts_code': pl.String,
        'snapshot_date': pl.Date, 'source': pl.String,
    }, orient='row'), snapshot_date


def _parse_yyyymmdd(raw: Any) -> date | None:
    """``20261030`` / ``2026-10-30`` -> date；不可解析返回 None。"""
    text = str(raw or '').strip().replace('-', '')
    if len(text) != 8 or not text.isdigit():
        return None
    try:
        return date(int(text[:4]), int(text[4:6]), int(text[6:]))
    except ValueError:
        return None


def _normalize_index_code(raw: str) -> str:
    """``000300.SH`` -> ``000300``；与契约表既有的指数代码口径保持一致。"""
    head, _, tail = str(raw).partition('.')
    return head if tail.upper() in ('SH', 'SZ', 'BJ', 'CSI') else str(raw)


def _load_weight_panels(
    path: Path,
) -> tuple[dict[str, list[tuple[date, set[str]]]], int]:
    """读 ``index_weight_monthly``，按指数返回按期排序的成分集合序列。"""
    try:
        frame = pl.read_parquet(
            path, columns=['index_code', 'ts_code', 'trade_date'])
    except (OSError, ValueError, TypeError, PolarsError) as exc:
        raise ValueError(f'指数成分月度快照不可读 {path}: {exc}') from exc

    panels: dict[str, dict[date, set[str]]] = {}
    skipped = 0
    for index_code, ts_code, raw_day in frame.iter_rows():
        day = _parse_yyyymmdd(raw_day)
        if day is None:
            skipped += 1
            continue
        panels.setdefault(_normalize_index_code(index_code), {}).setdefault(
            day, set()).add(str(ts_code))
    return {code: sorted(periods.items()) for code, periods in panels.items()}, skipped


def _intervals_for_index(
    index_code: str, timeline: Sequence[tuple[date, set[str]]],
) -> list[tuple[Any, ...]]:
    """月度在册序列做进出差分：连续在册合并一段，末段仍在册则 out_date 为空。"""
    dates = [day for day, _members in timeline]
    universe: set[str] = set()
    for _day, members in timeline:
        universe |= members

    rows: list[tuple[Any, ...]] = []
    for ts_code in sorted(universe):
        start: int | None = None
        for pos, (_day, members) in enumerate(timeline):
            present = ts_code in members
            if present and start is None:
                start = pos
            elif not present and start is not None:
                rows.append(_interval_row(index_code, ts_code, dates, start, pos))
                start = None
        if start is not None:
            rows.append(_interval_row(index_code, ts_code, dates, start, None))
    return rows


def _interval_row(index_code: str, ts_code: str, dates: Sequence[date],
                  start: int, stop: int | None) -> tuple[Any, ...]:
    """``start`` 是首个在册期，``stop`` 是首个不在册期（None 表示仍在册）。"""
    in_date = dates[start]
    out_date = dates[stop] if stop is not None else None
    # 首期就在册 -> 真实纳入日不晚于该期，只能左截断，不假装精确
    in_date_known = start > 0
    return (
        f'{index_code}:{ts_code}:{in_date:%Y%m%d}', index_code, ts_code,
        in_date, out_date, in_date_known, stop is not None, _WEIGHT_SOURCE,
    )


def _resume_index(path: Path, order: Sequence[str]) -> str | None:
    """读上次中断留下的续跑指针；无记录、已完成或指针不在清单内都返回 None。"""
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text('utf-8'))
    except (OSError, ValueError) as exc:
        logger.warning(f'[extended] 续跑记录不可读，忽略 {path}: {exc}')
        return None
    if payload.get('complete'):
        return None
    next_index = payload.get('next_index')
    return next_index if next_index in order else None


def build_index_membership(
    root: Path | str, *, indices: Iterable[tuple[str, str]] = DEFAULT_INDICES,
    allow_remote: bool = False, commit: bool = False,
) -> dict[str, Any]:
    """由指数成分月度快照派生进出区间表（官方日快照仅作原始留档）。"""
    store = Path(root)
    snapshot_dir = staging_dir_for_store(store, 'index_membership_snapshots_20261112')
    # 续跑点是缓存态，与快照同落 staging（2026-11-12 按 DG-32 迁出正式层）；
    # 扩展名 .json，不会被快照目录的 *.parquet glob 当成一份成分快照。
    progress_path = snapshot_dir / _FETCH_PROGRESS_NAME
    index_list = list(indices)
    fetched = 0
    completed: list[str] = []
    skipped_remote: list[str] = []
    failed_index: str | None = None
    resume_from: str | None = None
    if allow_remote:
        order = [ts_code for _symbol, ts_code in index_list]
        start = 0
        if commit:
            # 只认上一次中断留下的next_index，完整跑完的记录不触发续跑
            resume_from = _resume_index(progress_path, order)
            if resume_from is not None:
                start = order.index(resume_from)
                logger.info(f'[extended] 按续跑记录从 {resume_from} 开始，'
                            f'跳过已完成的前 {start} 只')
        for position in range(start, len(index_list)):
            symbol, ts_code = index_list[position]
            if position:
                # 单连接串行 + 节流：不并发、不连发
                time.sleep(_REMOTE_MIN_INTERVAL_SECONDS)
            result = _fetch_membership_snapshot(symbol)
            if result is None:
                # 限流/超时/空表一律不再压后续指数，直接停手
                skipped_remote = order[position + 1:]
                failed_index = ts_code
                logger.error(f'[extended] {ts_code} 成分抓取中断，停止后续远程请求；'
                             f'已完成 {len(completed)} 只，跳过 {len(skipped_remote)} 只，'
                             f'下次从 {ts_code} 继续')
                break
            frame, snapshot_date = result
            path = snapshot_dir / (
                f'snapshot_{ts_code.replace(".", "_")}_{snapshot_date:%Y%m%d}.parquet')
            if commit:
                _write_frame(path, frame)
            fetched += 1
            completed.append(ts_code)
            logger.info(f'[extended] {ts_code} 成分 {frame.height} 只'
                        f'（{snapshot_date}）{"已落盘" if commit else "dry-run 未落盘"}')
        if commit:
            _write_json(progress_path, {
                'dataset': 'index_membership',
                'stage': 'remote_fetch',
                'generated_at': datetime.now().isoformat(timespec='seconds'),
                'indices_total': len(index_list),
                'resume_from': resume_from,
                'completed': completed,
                'failed': failed_index,
                'skipped': skipped_remote,
                'next_index': failed_index,
                'complete': failed_index is None,
                'caveat': 'skipped 为因上一只失败而未发起的指数，'
                          'next_index 是失败的那只、也是下次续跑起点',
            })

    weight_path = store / _WEIGHT_REL
    if not weight_path.is_file():
        raise FileNotFoundError(
            f'缺少指数成分月度快照，无法派生区间表: {weight_path}')
    panels, skipped = _load_weight_panels(weight_path)
    if not panels:
        raise ValueError(f'{weight_path} 无有效 (指数, 期, 成分) 记录')

    index_codes = sorted(panels)
    rows: list[tuple[Any, ...]] = []
    period_counts: dict[str, int] = {}
    for index_code in index_codes:
        timeline = panels[index_code]
        period_counts[index_code] = len(timeline)
        rows.extend(_intervals_for_index(index_code, timeline))

    frame = _frame(rows, _MEMBERSHIP_SCHEMA)
    # 复用 out_date_known 作为显式开闭标记（false=仍未出册），只把 NULL
    # out_date 换成哨兵；不新增重复的 is_open_ended 列。
    frame = finalize_open_ends(
        frame, 'out_date', None,
        open_mask=~pl.col('out_date_known').fill_null(False))
    all_days = [day for timeline in panels.values() for day, _m in timeline]
    first_day, last_day = min(all_days), max(all_days)
    open_intervals = (int(frame.filter(~pl.col('out_date_known')).height)
                      if frame.height else 0)
    censored = (int(frame.filter(~pl.col('in_date_known')).height)
                if frame.height else 0)
    summary: dict[str, Any] = {
        'dataset': 'index_membership',
        'source': _WEIGHT_SOURCE,
        'snapshots': len(all_days),
        'indices': len(index_codes),
        'index_codes': index_codes,
        'periods': period_counts,
        'intervals': frame.height,
        'open_intervals': open_intervals,
        'left_censored_intervals': censored,
        'skipped_rows': skipped,
        'fetched': fetched,
        'remote_failed': failed_index,
        'remote_skipped': skipped_remote,
        'resume_from': resume_from,
        'start': first_day.isoformat(),
        'end': last_day.isoformat(),
        'committed': bool(commit),
    }
    if not commit:
        return summary

    _write_frame(_path(store, 'index_membership'), frame)
    _write_json(_coverage_path(store, 'index_membership'), {
        'dataset': 'index_membership',
        'method': 'monthly_weight_snapshot_diff',
        'authority': 'tushare_index_weight',
        'source': _WEIGHT_REL,
        'start': summary['start'],
        'end': summary['end'],
        'complete': True,
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'periods': period_counts,
        'indices': index_codes,
        'intervals': frame.height,
        'open_intervals': open_intervals,
        'left_censored_intervals': censored,
        'resolution': 'monthly',
        'caveats': [
            '分辨率为月末最后交易日：in_date 是首个在册快照日，out_date 是'
            '首个不在册快照日，真实调仓日落在相邻两个快照日之间',
            'in_date_known=false 表示该票在面板首期已在册，真实纳入日不晚于该期'
            '（左截断），下游据此判断是否可用于早期 PIT 查询',
            'out_date 为哨兵 9999-12-31（out_date_known=false）表示截至 '
            'coverage.end 仍在成分内，不等于永不退出',
            '旧表 meta/index_membership/membership_intervals.parquet 由 2 天官方'
            '快照差分得到、out_date 全空，已废弃，不再被契约读取',
        ],
    })
    logger.info(f'[extended] 指数成分区间表已落盘 {frame.height} 段，'
                f'{len(index_codes)} 只指数 / {len(all_days)} 期')
    return summary


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='扩展数据契约产物构建（默认 dry-run）')
    parser.add_argument('target', nargs='?', default='all',
                        choices=('all', 'suspension', 'industry-pit',
                                 'membership'),
                        help='要构建的产物，缺省 all')
    parser.add_argument('--root', default=None, help='列存根目录（缺省用配置默认值）')
    parser.add_argument('--as-of', default=None, help='观察日 YYYY-MM-DD')
    parser.add_argument('--asset-classes', nargs='*',
                        default=list(DEFAULT_ASSET_CLASSES),
                        help='停牌表覆盖的资产类型')
    parser.add_argument('--allow-remote', action='store_true',
                        help='允许联网抓取指数成分快照')
    parser.add_argument('--commit', action='store_true',
                        help='真正写入 data/**；缺省只打印计划')
    parser.add_argument('--json', action='store_true', help='以 JSON 输出')
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    root = Path(args.root) if args.root else default_store_root()
    as_of = (datetime.strptime(args.as_of[:10], '%Y-%m-%d').date()
             if args.as_of else None)
    payload: dict[str, Any] = {}
    exit_code = 0

    if args.target in ('all', 'suspension'):
        payload['suspension'] = build_suspension(
            root, as_of=as_of, asset_classes=tuple(args.asset_classes),
            commit=args.commit)
        # 有分片不可读即判本步失败（返回非零给日更门禁）；表与 coverage 仍落盘，
        # coverage.complete=false + failures 明细可查，不允许无声通过。
        if payload['suspension'].get('codes_failed'):
            exit_code = 1
    if args.target in ('all', 'industry-pit'):
        payload['industry_pit'] = build_industry_pit(root, commit=args.commit)
    if args.target in ('all', 'membership'):
        payload['index_membership'] = build_index_membership(
            root, allow_remote=args.allow_remote, commit=args.commit)

    if args.json:
        sys.stdout.write(json.dumps(payload, ensure_ascii=False, indent=2) + '\n')
    else:
        for key, item in payload.items():
            logger.info(f'[extended] {key}: {item}')
        if not args.commit:
            logger.info('[extended] dry-run：加 --commit 才会写入 data/**')
    return exit_code


if __name__ == '__main__':
    sys.exit(main())
