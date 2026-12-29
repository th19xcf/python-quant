#!/usr/bin/env python3

"""异常台账清单刷新（日常补数流程末步）。

从本地列存快照复算五份标的清单，覆盖写入
``data/local_store/meta/anomalies/``，供 ``src.data.quality.anomalies`` 按
mtime 懒加载：

- ``factor_tail_lag_codes.csv``：因子快照末端落后行情末端（近 N 天）；
- ``no_local_quote_codes.csv``：有除权事件但无本地行情的标的；
- ``source_stale_codes.csv``：本地序列未到最新交易日的标的（源端停更）；
- ``rights_issue_codes.csv``：配股事件日（仅同源复核，low_confidence）；
- ``placeholder_quote_codes.csv``：价格恒为 1.0 的占位行情（整段或尾部）。

设计约束：
- **只读数据文件**，不修改任何行情/因子/分红值；
- **幂等**：内容确定（排序稳定），重复执行覆盖旧文件，SHA 不变；
- ``placeholder_quote_codes.csv`` 是「派生 ∪ 人工补登」混合件：刷新时保留
  ``fund_pseudo_registry.json`` 的 ``kinds`` 里已登记、但本次派生不出的段
  （``nav_series`` / ``post_delist`` 在派生判据下永远产不出来），仅当该段已从
  ``kinds`` 删除时才视为人工退役、不再复现；
- **非致命**：任何异常只记 warning 并返回 ``status='failed'``，不抛给调用方；
- 返回耗时与各文件行数，供日常补数耗时表引用。
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl
from loguru import logger

from src.data.atomic_write import write_text_atomic
from src.data.local_store.paths import (
    QUOTE_CURRENT_SHARD_RE,
    QUOTE_HISTORY_NAME,
    quote_kind_files,
)
from src.data.quality.anomalies import ANOMALY_LIST_DIR
from src.data.quote_schema import quote_symbol_floor

#: 因子末端落后的“近期”窗口（天）：窗口内视为当次增量未覆盖，窗口外归入
#: 源端停更/历史缺口，避免把历史性落后重复登记。
DEFAULT_LAG_DAYS = 30


def _write_atomic(path: Path, frame: pl.DataFrame) -> None:
    """临时文件 → fsync → 替换，避免台账读取到半个 CSV。"""
    write_text_atomic(frame.write_csv(include_header=True), path)


from src.utils.hashing import sha256_file as _sha256


def _build_factor_tail_lag(di: pl.DataFrame, adj_path: Path,
                           cutoff: date) -> pl.DataFrame:
    stock = di.filter(pl.col('data_type') == 'stock').select([
        'ts_code', pl.col('end').alias('quote_end')])
    factor = (
        pl.scan_parquet(adj_path)
        .group_by('ts_code')
        .agg(pl.col('trade_date').max().alias('factor_end'))
        .collect()
    )
    return (stock.join(factor, on='ts_code', how='left')
            .filter(pl.col('factor_end').is_not_null() &
                    (pl.col('factor_end') < pl.col('quote_end')) &
                    (pl.col('factor_end') >= cutoff))
            .with_columns((pl.col('factor_end') + timedelta(days=1)).alias('start'))
            .select(['ts_code', 'start', pl.col('quote_end').alias('end')])
            .sort('ts_code'))


def _build_no_local_quote(di: pl.DataFrame, div: pl.DataFrame) -> pl.DataFrame:
    stock_codes = set(di.filter(pl.col('data_type') == 'stock')['ts_code'].to_list())
    codes = sorted(set(div['ts_code'].unique().to_list()) - stock_codes)
    # 空列表时 Polars 会把 ts_code 推断成 Null，与右侧 str 连接键冲突；
    # 显式声明 schema，让「清单变干净 → 0 行」也能正常落盘。
    left = pl.DataFrame({'ts_code': codes}, schema={'ts_code': pl.Utf8})
    events = (div.filter(pl.col('ts_code').is_in(codes) &
                         pl.col('ex_date').is_not_null())
              .group_by('ts_code')
              .agg(pl.len().alias('events'),
                   pl.col('ex_date').max().alias('last_event')))
    if events.is_empty():
        events = pl.DataFrame(schema={
            'ts_code': pl.Utf8,
            'events': pl.UInt32,
            'last_event': div.schema['ex_date'],
        })
    empty_date = pl.lit(None, dtype=pl.Date)
    return (left
            .join(events, on='ts_code', how='left')
            .select(['ts_code', empty_date.alias('start'),
                     empty_date.alias('end'), 'events', 'last_event'])
            .sort('ts_code'))


def _build_source_stale(di: pl.DataFrame, latest: date) -> pl.DataFrame:
    empty_date = pl.lit(None, dtype=pl.Date)
    return (di.filter(pl.col('end') < latest)
            .select(['ts_code', 'data_type', pl.col('end').alias('local_end')])
            .with_columns(
                (pl.col('local_end') + timedelta(days=1)).alias('start'),
                empty_date.alias('end'))
            .select(['ts_code', 'start', 'end', 'data_type', 'local_end'])
            .sort(['data_type', 'ts_code']))


def _merge_constant_price_runs(
    flags: list[bool],
    close: list[float],
    volume: list[float],
    amount: list[float],
) -> list[bool]:
    """把「无成交 + 价格恒定 + 量级不符」的连续段并入占位标记。"""
    total = len(flags)
    traded = [c for c, v in zip(close, volume, strict=True) if v and v > 0]
    if total == 0 or not traded:
        return flags
    low, high = min(traded), max(traded)
    merged = list(flags)
    index = 0
    while index < total:
        if volume[index] != 0 or amount[index] != 0:
            index += 1
            continue
        end = index
        while (end + 1 < total and volume[end + 1] == 0
               and amount[end + 1] == 0 and close[end + 1] == close[index]):
            end += 1
        price = close[index]
        mismatched = price > high * 3 or (low > 0 and price < low / 3)
        if end > index and mismatched:
            for pos in range(index, end + 1):
                merged[pos] = True
        index = end + 1
    return merged


def _fund_paths_by_code(root: Path) -> dict[str, list[Path]]:
    """基金标的 → 读路径（旧布局单文件；新布局 ``history`` + ``current`` 分片）。

    标的维而非文件维：新布局分片名不是代码，且 ``history`` / ``current`` 必须
    合并成一只标的一条序列，否则会被当成两只不同标的或重复计数。
    """
    base = root / 'quotes' / 'fund'
    if not base.is_dir():
        return {}
    groups: dict[str, list[Path]] = {}
    for path in quote_kind_files(root, 'fund',
                                 min_files=quote_symbol_floor(root, 'fund'),
                                 context='anomaly_lists 基金占位行情'):
        shard = (path.name == QUOTE_HISTORY_NAME
                 or QUOTE_CURRENT_SHARD_RE.match(path.name) is not None)
        code = path.parent.name if shard else path.stem
        groups.setdefault(code, []).append(path)
    # ``history`` 在前、``current`` 按分片名（含日期）在后，同日取后写者
    return {code: sorted(paths, key=lambda p: (p.name != QUOTE_HISTORY_NAME, p.name))
            for code, paths in groups.items()}


def _build_placeholder_quote(root: Path) -> pl.DataFrame | None:
    """扫描基金行情，识别源端「无行情」占位桩。

    判据是**三重条件** ``close == 1.0 且 volume == 0 且 amount == 0``。
    只看 ``close == 1.0`` 会把新发基金面值 1 元误判成占位桩；而真实成交换手
    不可能 ``volume == 0``，三个条件同时成立才确定是占位。

    第二判据处理 ``close`` 不是 1.0 的同类伪数据：连续段内 ``volume`` 与
    ``amount`` 全为 0、``close`` 恒定，且该常数价跳出本标的**有成交**行的
    价格区间 3 倍以上。实测命中 3 只 12 段 414 行（``163001.SZ`` 上市前
    2004-03-22~2006 共 390 行 ``close=100.0``；``160806.SZ`` 2009 年 10 段
    ``99.9~105.4``；``160314.SZ`` 2008-01-08~09 两行 ``102.2``），而这三只
    的真实成交价都在 0.5~2.3 元量级。

    加量级约束是因为「无成交 + 价格恒定」本身不足以判伪：真实停牌/极低
    流动性标的也会出现同价零成交连续段（实测 ``510070.SH`` 2020-06-29~
    08-12 共 33 行 ``2.177``，属真实停牌），但它们的常数价落在自身成交
    区间内。没有任何真实成交的标的（如只有净值序列的 ``160603.SZ``）不适用
    第二判据——没有基线可比，硬套会把整条净值序列误判成占位。

    通达信对已退市/转型/长期无成交的 LOF，用 ``close=1.0, volume=0`` 表示
    「该日无行情」（实测 ``163803.SZ`` 源端 1,456 行全是如此），本地只是
    忠实复制，因此这些行**不可修、只能隔离**。

    区间按**连续段**切分，一只标的多段就多行：早先只识别「全序列」与
    「尾部连续」两种形态，会漏掉头部连续段与中间的分散段（实测漏 147 只）。

    基金行情目录不存在或无任何 parquet 时返回 ``None``，调用方跳过该清单并
    保留旧文件，避免把故障态写成空清单。
    """
    groups = _fund_paths_by_code(root)
    if not groups:
        return None
    rows: list[tuple[str, date, date, int, int, bool]] = []
    for code, paths in groups.items():
        # 严格判据需要 volume/amount；早期落盘的基金文件可能只有 date/close，
        # 此时退回「只看 close==1.0」的宽松判据，并标记为不可池级剔除，
        # 避免因单只文件缺列把整份台账刷成 failed。
        schema = pl.read_parquet_schema(paths[0])
        strict = {'volume', 'amount'} <= set(schema)
        columns = (['date', 'close', 'volume', 'amount'] if strict
                   else ['date', 'close'])
        frame = pl.read_parquet([str(path) for path in paths], columns=columns)
        if len(paths) > 1:
            # 新布局 history + current 同日两行：取后写者
            frame = frame.unique(subset=['date'], keep='last')
        frame = frame.sort('date')
        if frame.is_empty():
            continue
        if strict:
            mask = ((pl.col('close') == 1.0)
                    & (pl.col('volume') == 0)
                    & (pl.col('amount') == 0))
        else:
            mask = pl.col('close') == 1.0
        flags = frame.select(mask.alias('placeholder'))['placeholder'].to_list()
        if strict:
            flags = _merge_constant_price_runs(
                flags, frame['close'].to_list(),
                frame['volume'].to_list(), frame['amount'].to_list())
        dates = frame['date'].to_list()
        total = len(flags)
        # 连续段切分：遇到 False 就结算前一段
        start_idx: int | None = None
        for index, flag in enumerate(flags):
            if flag and start_idx is None:
                start_idx = index
            elif not flag and start_idx is not None:
                seg = index - start_idx
                rows.append((code, dates[start_idx], dates[index - 1],
                             seg, total, seg == total and strict))
                start_idx = None
        if start_idx is not None:
            seg = total - start_idx
            rows.append((code, dates[start_idx], dates[-1],
                         seg, total, seg == total and strict))
    if not rows:
        return pl.DataFrame(
            schema={'ts_code': pl.Utf8, 'start': pl.Date, 'end': pl.Date,
                    'rows': pl.Int64, 'total': pl.Int64, 'full': pl.Boolean})
    return pl.DataFrame(
        rows,
        schema=['ts_code', 'start', 'end', 'rows', 'total', 'full'],
        orient='row',
    ).sort(['ts_code', 'start'])


def _build_rights_issue(div: pl.DataFrame,
                        verified: pl.DataFrame | None = None) -> pl.DataFrame:
    """配股事件清单；``verified`` 中的事件已由独立价格源核实，不再视为存疑。"""
    out = (div.filter((pl.col('rights_issue_ratio') > 0) |
                      (pl.col('rights_issue_price') > 0))
           .filter(pl.col('ex_date').is_not_null())
           .select(['ts_code', pl.col('ex_date').alias('start'),
                    pl.col('ex_date').alias('end'), 'source'])
           .unique(subset=['ts_code', 'start'])
           .sort(['ts_code', 'start']))
    if verified is None or not verified.height:
        return out
    keys = verified.select(
        ['ts_code', pl.col('ex_date').str.to_date().alias('start')]).unique()
    return (out.join(keys.with_columns(pl.lit(True).alias('_verified')),
                     on=['ts_code', 'start'], how='left')
            .filter(pl.col('_verified').is_null())
            .drop('_verified')
            .sort(['ts_code', 'start']))


def _load_registry_kinds(registry: Path) -> dict[str, str] | None:
    """读 ``fund_pseudo_registry.json`` 的 ``kinds``（``code|start|end`` -> 类别）。

    缺失或不可解析时返回 ``None``：此时无法区分「人工补登」与「人工退役」，
    调用方必须退化为纯派生并留 warning，不得把两者一起当退役删掉。
    """
    if not registry.is_file():
        logger.warning(f'基金伪数据类别侧车缺失，按纯派生覆盖: {registry}')
        return None
    try:
        data = json.loads(registry.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning(f'基金伪数据类别侧车不可读，按纯派生覆盖: {registry} ({exc})')
        return None
    kinds = data.get('kinds') or {}
    return {str(key): str(kind) for key, kind in kinds.items()}


def _sig_expr() -> pl.Expr:
    return pl.concat_str([
        pl.col('ts_code'), pl.lit('|'), pl.col('start').cast(pl.Utf8)])


def _merge_registered_spans(
    derived: pl.DataFrame, target: Path, registry: Path
) -> tuple[pl.DataFrame, dict[str, int], dict[str, str] | None]:
    """派生结果 ∪ 保留「``kinds`` 已登记但本次派生不出」的段。

    ``placeholder_quote_codes.csv`` 同时承载派生段与人工补登段：上市前净值序列
    (``nav_series``) 与退市后结转 (``post_delist``) 在 :func:`_build_placeholder_quote`
    的判据下永远产不出来，整份覆盖会静默丢掉它们（2026-11-12 实测一次覆盖丢
    219 段 / 3,090 行）。保留判据只看 ``kinds``：仍登记则保留原
    ``rows/total/full``，已从 ``kinds`` 删除则视为人工退役、不再复现。

    覆盖规则（2026-11-23）：同一 ``ts_code + start`` 若本次派生出了段，则用派生段
    替换登记段（``end`` 前移/行数变化时只保留更长覆盖），不再新旧并存。
    旧逻辑按 ``code|start|end`` 精确匹配，重跑时 end 前移会同时留下旧段并追加新段
    （2026-11-20 实测 60 只重复 16,665 行、registry 停留在 475 段）。
    返回 ``(合并结果, 统计, 更新后的 kinds)``。
    """
    stats = {'derived': derived.height, 'preserved': 0, 'retired': 0,
             'registry_only': 0, 'replaced': 0}
    kinds = _load_registry_kinds(registry)
    if kinds is None:
        return derived, stats, None
    if not target.is_file():
        stats['registry_only'] = len(kinds)
        return derived, stats, kinds
    try:
        existing = pl.read_csv(target, schema_overrides=_SPAN_SCHEMA)
    except Exception as exc:  # noqa: BLE001 - 坏台账不应阻断其余四份清单
        logger.warning(f'旧台账不可解析，按纯派生覆盖: {target} ({exc})')
        stats['registry_only'] = len(kinds)
        return derived, stats, kinds
    if not kinds:
        logger.warning(f'kinds 为空，无法判定登记段，按纯派生覆盖: {registry}')
        return derived, stats, kinds

    derived_w = derived.with_columns(
        [_span_key_expr().alias('_key'), _sig_expr().alias('_sig')])
    existing = existing.with_columns(
        [_span_key_expr().alias('_key'), _sig_expr().alias('_sig')])
    derived_sigs = set(derived_w['_sig'].to_list())
    registered = existing.filter(pl.col('_key').is_in(sorted(kinds)))
    keep = registered.filter(~pl.col('_sig').is_in(sorted(derived_sigs)))
    replaced = registered.filter(pl.col('_sig').is_in(sorted(derived_sigs)))
    merged = pl.concat(
        [derived_w.select(list(_SPAN_SCHEMA)), keep.select(list(_SPAN_SCHEMA))],
        how='vertical').sort(['ts_code', 'start', 'end'])
    stats['preserved'] = keep.height
    stats['replaced'] = replaced.height
    stats['retired'] = existing.height - registered.height
    kept_keys = set(keep['_key'].to_list())
    stats['registry_only'] = len(
        set(kinds) - set(derived_w['_key'].to_list()) - kept_keys)

    sig_kind: dict[str, str] = {}
    for key, kind in kinds.items():
        sig_kind.setdefault(key.rsplit('|', 1)[0], kind)
    new_kinds = {}
    for row in merged.iter_rows(named=True):
        key = f"{row['ts_code']}|{row['start']}|{row['end']}"
        new_kinds[key] = (kinds.get(key) or sig_kind.get(f"{row['ts_code']}|{row['start']}")
                          or 'placeholder')
    return merged, stats, new_kinds


#: 台账 CSV 的显式类型：``concat`` 要求两侧 dtype 完全一致，不靠推断。
_SPAN_SCHEMA = {
    'ts_code': pl.Utf8, 'start': pl.Date, 'end': pl.Date,
    'rows': pl.Int64, 'total': pl.Int64, 'full': pl.Boolean,
}


def _span_key_expr() -> pl.Expr:
    return pl.concat_str([
        pl.col('ts_code'), pl.lit('|'),
        pl.col('start').cast(pl.Utf8), pl.lit('|'),
        pl.col('end').cast(pl.Utf8)])


def _sync_pseudo_registry(
    registry: Path, kinds: dict[str, str], frame: pl.DataFrame
) -> None:
    """把合并后的段类别与行数写回 ``fund_pseudo_registry.json``。

    2026-11-20 事故：CSV 重写后 registry 停留在旧 ``kinds``（475 段），
    读取侧因新段缺类别直接抛错。此处在每次刷新的同一流程内同步三元计数。
    """
    doc: dict[str, Any] = {}
    if registry.is_file():
        try:
            doc = json.loads(registry.read_text(encoding='utf-8'))
        except (OSError, json.JSONDecodeError):
            doc = {}
    doc['updated_at'] = datetime.now().isoformat(timespec='seconds')
    doc['csv_rows'] = frame.height
    doc['registered_rows_after'] = int(frame['rows'].sum())
    doc['kinds'] = dict(sorted(kinds.items()))
    counts: dict[str, int] = {}
    for row in frame.iter_rows(named=True):
        kind = kinds.get(f"{row['ts_code']}|{row['start']}|{row['end']}", 'placeholder')
        counts[kind] = counts.get(kind, 0) + int(row['rows'])
    doc['kind_counts'] = counts
    write_text_atomic(json.dumps(doc, ensure_ascii=False, indent=2), registry)


def _refresh_sidecar_manifest(out_dir: Path, names: tuple[str, ...]) -> None:
    """刷新 ``meta/anomalies/manifest.json`` 中指定件的 sha256 / bytes / rows。"""
    path = out_dir / 'manifest.json'
    if not path.is_file():
        return
    try:
        doc = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError):
        return
    for entry in doc.get('files', []):
        name = entry.get('path')
        if name not in names:
            continue
        target = out_dir / name
        if not target.is_file():
            continue
        entry['sha256'] = _sha256(target)
        entry['bytes'] = target.stat().st_size
        if name.endswith('.csv'):
            with target.open(encoding='utf-8') as handle:
                entry['rows'] = sum(1 for _ in handle) - 1
    doc['generated_at'] = datetime.now().isoformat(timespec='seconds')
    write_text_atomic(json.dumps(doc, ensure_ascii=False, indent=2), path)


def refresh_anomaly_lists(
    store_root: str | Path,
    *,
    list_dir: str | Path | None = None,
    lag_days: int = DEFAULT_LAG_DAYS,
) -> dict[str, Any]:
    """复算并覆盖五份异常台账清单（非致命、幂等）。

    Args:
        store_root: 本地列存根目录（含 ``meta/daily_index.parquet`` 与
            ``factors/*.parquet``）
        list_dir: 清单输出目录；None 用 ``ANOMALY_LIST_DIR``
        lag_days: 因子末端落后的近期窗口天数

    Returns:
        ``status``（ok/failed）、``elapsed_sec``、各文件行数/标的数/SHA；
        失败时额外带 ``error``，调用方据此记录 warning，不中断主流程。
    """
    started = datetime.now()
    root = Path(store_root)
    out_dir = Path(list_dir) if list_dir else ANOMALY_LIST_DIR
    result: dict[str, Any] = {
        'status': 'failed',
        'elapsed_sec': 0.0,
        'list_dir': str(out_dir),
        'files': {},
        'error': None,
    }
    try:
        di = pl.read_parquet(root / 'meta' / 'daily_index.parquet')
        div = pl.read_parquet(root / 'factors' / 'stock_dividend.parquet')
        latest_raw = di.filter(pl.col('data_type') == 'stock')['end'].max()
        if latest_raw is None:
            raise ValueError('行情快照为空，无法确定最新交易日')
        latest = (latest_raw if isinstance(latest_raw, date)
                  else date.fromisoformat(str(latest_raw)[:10]))
        cutoff = latest - timedelta(days=lag_days)
        verified_path = root / 'meta' / 'anomalies' / 'rights_issue_verified.csv'
        verified = (pl.read_csv(verified_path) if verified_path.exists() else None)
        frames = {
            'factor_tail_lag_codes.csv': _build_factor_tail_lag(
                di, root / 'factors' / 'stock_adj_factor.parquet', cutoff),
            'no_local_quote_codes.csv': _build_no_local_quote(di, div),
            'source_stale_codes.csv': _build_source_stale(di, latest),
            'rights_issue_codes.csv': _build_rights_issue(div, verified),
        }
        placeholder = _build_placeholder_quote(root)
        span_stats: dict[str, int] = {}
        new_kinds: dict[str, str] | None = None
        registry_path = root / 'meta' / 'anomalies' / 'fund_pseudo_registry.json'
        if placeholder is not None:
            placeholder, span_stats, new_kinds = _merge_registered_spans(
                placeholder,
                out_dir / 'placeholder_quote_codes.csv',
                registry_path)
            frames['placeholder_quote_codes.csv'] = placeholder
        out_dir.mkdir(parents=True, exist_ok=True)
        for name, frame in frames.items():
            path = out_dir / name
            _write_atomic(path, frame)
            entry = {
                'rows': frame.height,
                'codes': frame['ts_code'].n_unique(),
                'sha256': _sha256(path),
                'path': str(path),
            }
            if name == 'placeholder_quote_codes.csv':
                entry.update(span_stats)
            result['files'][name] = entry
        if new_kinds is not None:
            _sync_pseudo_registry(
                registry_path, new_kinds, frames['placeholder_quote_codes.csv'])
            _refresh_sidecar_manifest(
                out_dir, ('placeholder_quote_codes.csv', 'fund_pseudo_registry.json'))
        result['status'] = 'ok'
        result['latest_trade_date'] = str(latest)
        result['lag_cutoff'] = str(cutoff)
    except Exception as exc:  # noqa: BLE001 - 清单刷新失败不得拖垮补数主流程
        result['error'] = f'{type(exc).__name__}: {exc}'
    finally:
        result['elapsed_sec'] = round(
            (datetime.now() - started).total_seconds(), 2)
    if result['status'] == 'ok':
        logger.info(
            f'异常台账清单刷新完成：{result["files"]}，'
            f'耗时 {result["elapsed_sec"]}s')
    return result


__all__ = ('DEFAULT_LAG_DAYS', 'refresh_anomaly_lists')
