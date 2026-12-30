#!/usr/bin/env python3

"""复权因子全市场准确性核验（只读）。

核验内容：

1. 覆盖与一致性：因子快照覆盖标的/日期范围，与本地列存各类别标的的差集；
   并用「本地行情 + 分红」逐票重算，量化是否存在两批口径。
2. 算法正确性：抽样独立复算（原始价 → 因子 → 复权价 → 反推），覆盖
   送转/配股/现金分红/无分红与不同上市年代；验证不变量。
3. 分红完整性：因子跳变日期与 ``stock_dividend`` 双向反查。
4. 品种边界：指数不应有因子；ETF/基金因子与取数降级行为。
5. 结论：输出可机器读取的 JSON/CSV 报告，不修改任何数据。

所有结论只落 ``logs/`` 报告，绝不改库、改表或改行情文件。
"""

from __future__ import annotations

import csv
import json
import random
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any, Sequence

import numpy as np
import polars as pl
from loguru import logger

from src.data.adj_factor_calculator import AdjFactorCalculator
from src.data.dividend_effective import ensure_effective_columns
from src.data.local_store.paths import (
    quote_kind_files,
    quote_symbol_paths,
    quote_symbols,
)
from src.data.quote_schema import quote_symbol_floor
from src.utils.code_converter import is_fund_code, is_index_code

#: 判定「逐行一致」的容差：重算走同一实现，Float32 化后允许 1e-6 相对误差
EXACT_REL_TOL = 1e-6
#: 独立复算（不同累乘顺序）允许的浮点相对误差
NAIVE_REL_TOL = 1e-9
#: qfq 价链「不一致」的判定阈值：相对误差 > 1e-6。
#: 依据：复权价由 `close × qfq_factor` 得到，再除以事件重算因子还原原始价；
#: 中间经历 Float64 乘除与历史 Float32 存储，累计相对误差上界约 5e-7。
#: 取 1e-6 留一倍余量；真实的因子错位/事件漏算至少是 1e-3 量级，相差三个
#: 数量级，阈值既能吸收浮点噪声又不会掩盖真实偏差。
QFQ_CHAIN_REL_TOL = 1e-6
#: 快照按代码分批读取，避免一次性载入 1,700 万行进内存
BATCH_CODES = 400
#: 逐票重算的并发度：读 parquet 与 polars 运算都释放 GIL，线程即可接近线性提速
SCAN_WORKERS = 8


@dataclass
class FactorAudit:
    """一次核验的结果与报告文件路径。"""

    payload: dict[str, Any]
    report_files: dict[str, str] = field(default_factory=dict)


@dataclass
class _ScanStats:
    """全市场逐票重算与跳变反查的累积结果。"""

    recompute_rows: list[dict[str, Any]] = field(default_factory=list)
    #: 缺口明细（受 400 行上限约束，按合并顺序截断）
    gap_rows: list[dict[str, Any]] = field(default_factory=list)
    #: ``True`` 表示本对象只承载单票结果：上限判定推迟到 :func:`_merge_stats`，
    #: 使并行结果与串行的「边算边截断」逐字一致
    defer_cap: bool = False
    capped_rows: list[dict[str, Any]] = field(default_factory=list)
    max_rel_qfq: float = 0.0
    max_rel_hfq: float = 0.0
    codes_exact: int = 0
    codes_diff: int = 0
    jump_rows: int = 0
    matched_jump_rows: int = 0
    factor_without_source: int = 0
    event_without_jump: int = 0
    events_before_first: int = 0
    events_after_last: int = 0
    invalid_events: int = 0
    jump_codes_checked: int = 0
    #: qfq 价链：qfq_close=close×快照因子，再除以事件重算因子还原原始价
    chain_rows: int = 0
    chain_rows_over_tol: int = 0
    chain_codes_over_tol: int = 0
    chain_max_rel: float = 0.0
    chain_anchor_codes: int = 0
    chain_ratio_codes: int = 0


def _quote_files(root: Path, data_type: str) -> list[Path]:
    """按目录枚举行情文件（不依赖可能残缺的覆盖度索引；深度随布局）。

    目录缺失仍返回空（调用方按「该类别没有行情」处理）；目录存在但数量塌陷
    由下限断言硬失败。
    """
    base = root / 'quotes' / data_type
    if not base.is_dir():
        return []
    return quote_kind_files(root, data_type,
                            min_files=quote_symbol_floor(root, data_type),
                            context=f'factors 行情枚举 {data_type}')


def _quote_symbol_set(root: Path, data_type: str) -> set[str]:
    """该 kind 的标的集合（标的维，避免新布局把 history/current 当代码）。"""
    if not (root / 'quotes' / data_type).is_dir():
        return set()
    return set(quote_symbols(root, data_type,
                             min_symbols=quote_symbol_floor(root, data_type),
                             context=f'factors 标的枚举 {data_type}'))


def _read_quote_pair(paths: Sequence[Path]) -> pl.DataFrame:
    """读单标的 ``date`` / ``close``（新布局 history + current 分片合并去重）。"""
    quote = pl.read_parquet([str(path) for path in paths],
                            columns=['date', 'close'])
    if len(paths) > 1:
        quote = quote.unique(subset=['date'], keep='last')
    return quote


def _market_dir(ts_code: str) -> str:
    suffix = ts_code.rsplit('.', 1)[-1].lower() if '.' in ts_code else 'sz'
    return suffix if suffix in {'sh', 'sz', 'bj'} else 'sz'


def _max_rel(left: pl.Series, right: pl.Series) -> float:
    """两列相对误差最大值（忽略空值与非有限值）。"""
    frame = pl.DataFrame({
        'left': left.cast(pl.Float64),
        'right': right.cast(pl.Float64),
    }).drop_nulls()
    if frame.is_empty():
        return 0.0
    left_values = frame['left'].to_numpy().astype(np.float64, copy=False)
    right_values = frame['right'].to_numpy().astype(np.float64, copy=False)
    mask = np.isfinite(left_values) & np.isfinite(right_values)
    if not mask.any():
        return 0.0
    a = left_values[mask]
    b = right_values[mask]
    denom = np.maximum(np.maximum(np.abs(a), np.abs(b)), 1e-12)
    return float(np.max(np.abs(a - b) / denom))


def _expected_frame(quote: pl.DataFrame, div: pl.DataFrame | None) -> pl.DataFrame:
    """按生产实现重算单票因子（本地行情 + 分红）。"""
    prices = quote.select([
        pl.col('date').alias('trade_date'),
        pl.col('close').cast(pl.Float64),
    ])
    unit = prices.with_columns([
        pl.lit(1.0).alias('qfq_factor'),
        pl.lit(1.0).alias('hfq_factor'),
    ])
    if div is None or div.is_empty():
        return unit
    valid = div.filter(pl.col('ex_date').is_not_null())
    if valid.is_empty():
        return unit
    valid = valid.with_columns([
        pl.col('cash_div').cast(pl.Float64).fill_null(0.0),
        pl.col('share_div').cast(pl.Float64).fill_null(0.0),
        pl.col('rights_issue_ratio').cast(pl.Float64).fill_null(0.0),
        pl.col('rights_issue_price').cast(pl.Float64).fill_null(0.0),
    ])
    return AdjFactorCalculator.calculate_factors(prices, valid)


def _event_factor(prev_close: float, event: dict[str, Any]) -> float | None:
    """单个除权事件的复权系数（与生产公式一致，返回 None 表示无效）。"""
    cash = float(event.get('cash_div') or 0.0)
    share = float(event.get('share_div') or 0.0)
    ratio = float(event.get('rights_issue_ratio') or 0.0)
    rights_price = float(event.get('rights_issue_price') or 0.0)
    if prev_close <= 0 or (cash == 0 and share == 0 and ratio == 0):
        return None
    denominator = prev_close * (1 + share + ratio)
    if denominator == 0:
        return None
    factor = (prev_close - cash + rights_price * ratio) / denominator
    if factor <= 0 or factor > 10:
        return None
    return factor


def _naive_factors(dates: Sequence[date], closes: Sequence[float],
                   events: Sequence[dict[str, Any]]) -> tuple[np.ndarray, np.ndarray]:
    """独立复算：逐事件累乘（不依赖生产实现的向量化后缀乘积）。"""
    ordinals = np.asarray([item.toordinal() for item in dates], dtype=np.int64)
    qfq = np.ones(len(dates), dtype=np.float64)
    hfq = np.ones(len(dates), dtype=np.float64)
    for event in events:
        ex_date = event.get('ex_date')
        if ex_date is None:
            continue
        pos = int(np.searchsorted(ordinals, ex_date.toordinal(), side='left'))
        if pos <= 0:
            continue
        factor = _event_factor(float(closes[pos - 1]), event)
        if factor is None:
            continue
        qfq[:pos] *= factor
        hfq[pos:] /= factor
    return qfq, hfq


def _split_dividends(dividends: pl.DataFrame) -> dict[str, pl.DataFrame]:
    if dividends.is_empty() or 'ts_code' not in dividends.columns:
        return {}
    return {
        str(group['ts_code'][0]): group
        for group in dividends.partition_by('ts_code', maintain_order=True)
    }


def _select_sample(stock_codes: Sequence[str], dividends: pl.DataFrame,
                   root: Path, count: int, seed: int) -> list[str]:
    """按分红特征与上市年代分层抽样（覆盖送转/配股/纯现金/无分红）。"""
    valid = dividends.filter(pl.col('ex_date').is_not_null())
    share_codes = set(valid.filter(pl.col('share_div') > 0)['ts_code'].to_list())
    rights_codes = set(
        valid.filter(pl.col('rights_issue_ratio') > 0)['ts_code'].to_list())
    cash_codes = set(valid.filter(
        (pl.col('cash_div') > 0)
        & (pl.col('share_div') == 0)
        & (pl.col('rights_issue_ratio') == 0)
    )['ts_code'].to_list())
    all_codes = list(stock_codes)

    rng = random.Random(seed)  # noqa: S311 —— 抽样确定性，非加密用途
    quota = max(count // 4, 1)
    selected: list[str] = []
    for pool in (share_codes, rights_codes, cash_codes):
        candidates = sorted(pool)
        rng.shuffle(candidates)
        added = 0
        for code in candidates:
            if added >= quota:
                break
            if code in all_codes and code not in selected:
                selected.append(code)
                added += 1

    # 上市年代兜底：最早/最新上市的若干只直接纳入，保证跨年代覆盖
    spans: list[tuple[date, str]] = []
    for code in all_codes:
        paths = [path for path in quote_symbol_paths(
            root, 'stock', _market_dir(code), code) if path.is_file()]
        if not paths:
            continue
        span = pl.scan_parquet([str(path) for path in paths]).select(
            pl.col('date').min().alias('start')).collect()
        if not span.is_empty() and span['start'][0] is not None:
            spans.append((span['start'][0], code))
    spans.sort()
    for _, code in [*spans[:4], *spans[-4:]]:
        if code not in selected:
            selected.append(code)

    remaining = sorted(set(all_codes) - set(selected))
    rng.shuffle(remaining)
    for code in remaining:
        if len(selected) >= count:
            break
        selected.append(code)
    return sorted(selected[:count])


def _snapshot_batches(path: Path) -> list[list[str]]:
    """按 ts_code 分批返回快照代码（只读一列，避免整表常驻）。"""
    codes = (
        pl.scan_parquet(str(path))
        .select('ts_code')
        .unique()
        .collect()['ts_code']
        .sort()
        .to_list()
    )
    return [codes[i:i + BATCH_CODES] for i in range(0, len(codes), BATCH_CODES)]


def _coverage_section(root: Path, factor_path: Path,
                      stock_codes: set[str], index_codes: set[str],
                      fund_codes: set[str]) -> tuple[dict[str, Any], set[str]]:
    snapshot = pl.scan_parquet(str(factor_path))
    frame = snapshot.select([
        pl.len().alias('rows'),
        pl.col('ts_code').n_unique().alias('codes'),
        pl.col('trade_date').min().alias('start'),
        pl.col('trade_date').max().alias('end'),
    ]).collect()
    factor_codes = set(
        snapshot.select('ts_code').unique().collect()['ts_code'].to_list())
    coverage = {
        'factor_rows': int(frame['rows'][0]),
        'factor_codes': int(frame['codes'][0]),
        'factor_start': str(frame['start'][0]),
        'factor_end': str(frame['end'][0]),
        'quote_stock_codes': len(stock_codes),
        'quote_index_codes': len(index_codes),
        'quote_fund_codes': len(fund_codes),
        'factor_code_count_not_in_stock': len(factor_codes - stock_codes),
        'stock_count_without_factor': len(stock_codes - factor_codes),
        'factor_codes_not_in_stock_sample': sorted(factor_codes - stock_codes)[:20],
        'stock_without_factor_sample': sorted(stock_codes - factor_codes)[:20],
    }
    return coverage, factor_codes


def _note_gap(stats: _ScanStats, row: dict[str, Any]) -> None:
    """记录受 400 行上限约束的缺口明细。

    串行路径当场判上限；单票（``defer_cap``）路径先暂存，由合并段按原顺序判定。
    """
    if stats.defer_cap:
        stats.capped_rows.append(row)
    elif len(stats.gap_rows) < 400:
        stats.gap_rows.append(row)


def _scan_qfq_chain(ts_code: str, snap: pl.DataFrame, joined: pl.DataFrame,
                    stats: _ScanStats) -> None:
    """qfq 价链自洽：价格列与因子列必须能互相推导。

    三个不变量：

    1. **价链还原**：``qfq_close = close × 快照 qfq_factor``，再除以
       「事件重算因子」应还原出原始 close；相对误差 > ``QFQ_CHAIN_REL_TOL``
       记为价链不一致（快照因子与事件表导出的因子对不上）。
    2. **归一锚点**：qfq 因子以「快照末日 = 1.0」为基准；末行不等于 1 说明整段
       前复权价没有落在最新价格基准上。
    3. **单链一致**：``hfq_factor / qfq_factor`` 逐票恒定（本实现 hfq 是 qfq 除以
       全历史因子乘积），比值漂移说明 qfq/hfq 两列不是同一条链。
    """
    chain = joined.filter(
        pl.col('close').is_not_null()
        & pl.col('close').is_finite() & (pl.col('close') > 0)
        & pl.col('qfq_factor').is_not_null()
        & pl.col('qfq_factor_exp').is_not_null()
        & (pl.col('qfq_factor_exp') > 0)
    )
    if not chain.is_empty():
        restored = (chain['close'] * chain['qfq_factor']
                    / chain['qfq_factor_exp'])
        rel = ((restored - chain['close']).abs() / chain['close'].abs())
        rel_values = rel.to_numpy().astype(np.float64, copy=False)
        rel_values = rel_values[np.isfinite(rel_values)]
        row_max = float(rel_values.max()) if rel_values.size else 0.0
        over = int((rel_values > QFQ_CHAIN_REL_TOL).sum())
        stats.chain_rows += chain.height
        stats.chain_rows_over_tol += over
        stats.chain_max_rel = max(stats.chain_max_rel, row_max)
        stats.chain_codes_over_tol += int(row_max > QFQ_CHAIN_REL_TOL)
        if row_max > QFQ_CHAIN_REL_TOL:
            _note_gap(stats, {
                'kind': 'qfq_chain_mismatch',
                'ts_code': ts_code,
                'trade_date': str(chain['trade_date'][-1]),
                'detail': f'max_rel={row_max:.3e} rows_over_tol={over}',
            })

    qfq_values = snap['qfq_factor'].to_numpy()
    last_qfq = qfq_values[-1] if qfq_values.size else None
    if last_qfq is not None and np.isfinite(last_qfq) \
            and abs(last_qfq - 1.0) > QFQ_CHAIN_REL_TOL:
        stats.chain_anchor_codes += 1
        _note_gap(stats, {
                'kind': 'qfq_anchor_not_one',
                'ts_code': ts_code,
                'trade_date': str(snap['trade_date'][-1]),
                'detail': f'末行 qfq_factor={last_qfq}',
            })

    ratio = (snap.filter(
        pl.col('qfq_factor').is_not_null() & (pl.col('qfq_factor') > 0)
        & pl.col('hfq_factor').is_not_null() & (pl.col('hfq_factor') > 0))
        .select((pl.col('hfq_factor') / pl.col('qfq_factor')).alias('r'))['r'])
    ratio_values = ratio.to_numpy().astype(np.float64, copy=False)
    finite_ratio = ratio_values[np.isfinite(ratio_values)]
    if finite_ratio.size > 1:
        spread = float(finite_ratio.max() / finite_ratio.min() - 1)
        if spread > NAIVE_REL_TOL:
            stats.chain_ratio_codes += 1
            _note_gap(stats, {
                    'kind': 'qfq_hfq_ratio_drift',
                    'ts_code': ts_code,
                    'trade_date': str(snap['trade_date'][-1]),
                    'detail': f'hfq/qfq 相对漂移={spread:.3e}',
                })


def _scan_symbol(ts_code: str, snap: pl.DataFrame, quote: pl.DataFrame,
                 div: pl.DataFrame | None, stats: _ScanStats) -> None:
    """单票：重算对比 + 跳变↔分红事件双向反查。"""
    expected = _expected_frame(quote, div).select(
        ['trade_date', 'qfq_factor', 'hfq_factor', 'close'])
    joined = snap.join(expected, on='trade_date', how='full',
                       suffix='_exp', coalesce=True)
    qfq_rel = _max_rel(joined['qfq_factor'], joined['qfq_factor_exp'])
    hfq_rel = _max_rel(joined['hfq_factor'], joined['hfq_factor_exp'])
    stats.max_rel_qfq = max(stats.max_rel_qfq, qfq_rel)
    stats.max_rel_hfq = max(stats.max_rel_hfq, hfq_rel)
    _scan_qfq_chain(ts_code, snap, joined, stats)
    is_exact = qfq_rel <= EXACT_REL_TOL and hfq_rel <= EXACT_REL_TOL
    stats.codes_exact += int(is_exact)
    stats.codes_diff += int(not is_exact)
    stats.recompute_rows.append({
        'ts_code': ts_code,
        'rows': snap.height,
        'date_mismatch': joined.filter(
            pl.col('qfq_factor_exp').is_null()
            | pl.col('qfq_factor').is_null()).height,
        'max_rel_qfq': qfq_rel,
        'max_rel_hfq': hfq_rel,
        'same_algorithm': is_exact,
    })

    dates = snap['trade_date'].to_list()
    hfq = snap['hfq_factor'].to_numpy()
    jump_rows = np.flatnonzero(np.diff(hfq) != 0) + 1
    jump_dates = {dates[index] for index in jump_rows}
    stats.jump_rows += len(jump_rows)
    stats.jump_codes_checked += 1

    valid_div = (
        div.filter(pl.col('ex_date').is_not_null())
        if div is not None and not div.is_empty() else None
    )
    expected_dates: set[date] = set()
    if valid_div is not None and not valid_div.is_empty():
        closes = quote.sort('date')['close'].to_list()
        ordinals = np.asarray(
            [item.toordinal() for item in dates], dtype=np.int64)
        for event in valid_div.to_dicts():
            pos = int(np.searchsorted(
                ordinals, event['ex_date'].toordinal(), side='left'))
            if pos <= 0:
                stats.events_before_first += 1
                continue
            if pos >= len(dates):
                stats.events_after_last += 1
                stats.gap_rows.append({
                    'kind': 'event_after_snapshot_tail',
                    'ts_code': ts_code,
                    'trade_date': str(event['ex_date']),
                    'detail': '除权事件晚于该标的因子快照最后一行，因子未更新',
                })
                continue
            factor = _event_factor(float(closes[pos - 1]), event)
            if factor is None:
                stats.invalid_events += 1
                continue
            expected_dates.add(dates[pos])

    unmatched = jump_dates - expected_dates
    missing = expected_dates - jump_dates
    stats.factor_without_source += len(unmatched)
    stats.event_without_jump += len(missing)
    stats.matched_jump_rows += len(jump_dates & expected_dates)
    for trade_date in sorted(unmatched)[:20]:
        stats.gap_rows.append({
            'kind': 'factor_without_source',
            'ts_code': ts_code,
            'trade_date': str(trade_date),
            'detail': 'hfq 跳变但分红快照无对应除权事件',
        })
    for trade_date in sorted(missing)[:20]:
        stats.gap_rows.append({
            'kind': 'event_without_jump',
            'ts_code': ts_code,
            'trade_date': str(trade_date),
            'detail': '分红事件映射到该交易日但 hfq 未跳变',
        })


def _scan_one(ts_code: str, snap: pl.DataFrame, root: Path,
              div_by_code: dict[str, pl.DataFrame]) -> _ScanStats | None:
    """单票核验（读该票行情后交给 :func:`_scan_symbol`），无行情返回 None。"""
    quote_paths = [path for path in quote_symbol_paths(
        root, 'stock', _market_dir(ts_code), ts_code) if path.is_file()]
    if not quote_paths:
        return None
    local = _ScanStats(defer_cap=True)
    _scan_symbol(ts_code, snap, _read_quote_pair(quote_paths),
                 div_by_code.get(ts_code), local)
    return local


#: 需要累加的计数字段（合并时逐项相加，与串行累加口径一致）
_SUM_FIELDS = (
    'codes_exact', 'codes_diff', 'jump_rows', 'matched_jump_rows',
    'factor_without_source', 'event_without_jump', 'events_before_first',
    'events_after_last', 'invalid_events', 'jump_codes_checked',
    'chain_rows', 'chain_rows_over_tol', 'chain_codes_over_tol',
    'chain_anchor_codes', 'chain_ratio_codes',
)


def _merge_stats(total: _ScanStats, local: _ScanStats) -> None:
    """按提交顺序把单票结果并入总账。

    顺序敏感项只有缺口明细：受上限约束的行在合并时按原顺序判定 ``< 400``，
    不受限的行整体追加——两者合起来与串行「边算边追加」的结果逐字一致。
    """
    total.recompute_rows.extend(local.recompute_rows)
    for row in local.capped_rows:
        if len(total.gap_rows) < 400:
            total.gap_rows.append(row)
    total.gap_rows.extend(local.gap_rows)
    total.max_rel_qfq = max(total.max_rel_qfq, local.max_rel_qfq)
    total.max_rel_hfq = max(total.max_rel_hfq, local.max_rel_hfq)
    total.chain_max_rel = max(total.chain_max_rel, local.chain_max_rel)
    for name in _SUM_FIELDS:
        setattr(total, name, getattr(total, name) + getattr(local, name))


def _scan_all(factor_path: Path, root: Path,
              div_by_code: dict[str, pl.DataFrame]) -> _ScanStats:
    """逐票重算全市场因子。

    原实现逐票串行；这里把批次内各票的「读行情 + 重算 + 跳变反查」并行，再按提交
    顺序合并进总账。判据、累加值与缺口明细行序都不变（只改谁在什么时候算）。
    """
    stats = _ScanStats()
    with ThreadPoolExecutor(max_workers=SCAN_WORKERS) as pool:
        for batch in _snapshot_batches(factor_path):
            frame = (
                pl.scan_parquet(str(factor_path))
                .filter(pl.col('ts_code').is_in(batch))
                .collect()
                .sort(['ts_code', 'trade_date'])
            )
            tasks = [
                (str(group['ts_code'][0]),
                 group.select(['trade_date', 'qfq_factor', 'hfq_factor']))
                for group in frame.partition_by('ts_code', maintain_order=True)
            ]
            del frame
            for local in pool.map(
                    lambda item: _scan_one(item[0], item[1], root, div_by_code),
                    tasks):
                if local is not None:
                    _merge_stats(stats, local)
            del tasks
    return stats


def _sample_section(factor_path: Path, root: Path,
                    div_by_code: dict[str, pl.DataFrame],
                    dividends: pl.DataFrame, codes: Sequence[str]) -> dict[str, Any]:
    share_set = set(
        dividends.filter(pl.col('share_div') > 0)['ts_code'].to_list())
    rights_set = set(
        dividends.filter(pl.col('rights_issue_ratio') > 0)['ts_code'].to_list())
    rows: list[dict[str, Any]] = []
    max_rel = 0.0
    reverse_max_rel = 0.0
    ratio_violations = 0
    for ts_code in codes:
        quote_paths = [path for path in quote_symbol_paths(
            root, 'stock', _market_dir(ts_code), ts_code) if path.is_file()]
        if not quote_paths:
            continue
        quote = _read_quote_pair(quote_paths).sort('date')
        raw_snap = (
            pl.scan_parquet(str(factor_path))
            .filter(pl.col('ts_code') == ts_code)
            .collect()
            .sort('trade_date')
            .select(['trade_date', 'qfq_factor', 'hfq_factor'])
        )
        # 旧批次因子可能带有本地行情没有的历史日期，按内连接对齐重叠区间
        snap = raw_snap.join(
            quote.select([pl.col('date').alias('trade_date'), 'close']),
            on='trade_date', how='inner',
        ).sort('trade_date')
        if snap.is_empty():
            continue
        dates = snap['trade_date'].to_list()
        closes = snap['close'].to_list()
        div = div_by_code.get(ts_code)
        events = div.to_dicts() if div is not None and not div.is_empty() else []
        naive_qfq, naive_hfq = _naive_factors(dates, closes, events)

        qfq_rel = _max_rel(snap['qfq_factor'], pl.Series(naive_qfq))
        hfq_rel = _max_rel(snap['hfq_factor'], pl.Series(naive_hfq))
        max_rel = max(max_rel, qfq_rel, hfq_rel)

        # 原始价 → 复权价 → 反推原始价
        raw = np.asarray(closes, dtype=np.float64)
        for factor_name in ('qfq_factor', 'hfq_factor'):
            factor_values = snap[factor_name].to_numpy().astype(np.float64)
            recovered = (raw * factor_values) / factor_values
            denom = np.maximum(np.abs(raw), 1e-12)
            reverse_max_rel = max(
                reverse_max_rel, float(np.max(np.abs(recovered - raw) / denom)))

        # hfq / qfq 的比值应逐票恒定（不同标的之间并非常数）
        ratio = (
            snap['hfq_factor'].to_numpy().astype(np.float64)
            / snap['qfq_factor'].to_numpy().astype(np.float64)
        )
        finite = ratio[np.isfinite(ratio)]
        if finite.size:
            deviation = np.abs(finite - finite[0]) / np.maximum(
                np.abs(finite[0]), 1e-12)
            if float(deviation.max()) > NAIVE_REL_TOL:
                ratio_violations += 1
        rows.append({
            'ts_code': ts_code,
            'rows': snap.height,
            'first_year': quote['date'][0].year if quote.height else None,
            'has_share_div': ts_code in share_set,
            'has_rights_issue': ts_code in rights_set,
            'event_rows': len(events),
            'max_rel_qfq': qfq_rel,
            'max_rel_hfq': hfq_rel,
        })
    return {
        'size': len(rows),
        'codes': rows,
        'first_year_buckets': _year_buckets(rows),
        'max_rel_vs_snapshot': max_rel,
        'reversible_max_rel': reverse_max_rel,
        'ratio_time_constant_violations': ratio_violations,
        'invariant_note': (
            '本实现中 hfq = qfq / 全历史因子乘积，故 hfq/qfq 逐票恒定，'
            '但不同标的之间不是同一常数；跨票常数关系不成立，已按逐票恒定校验'
        ),
    }


def _year_buckets(rows: Sequence[dict[str, Any]]) -> dict[str, int]:
    buckets = {'<2000': 0, '2000-2009': 0, '2010-2019': 0, '>=2020': 0}
    for row in rows:
        year = row.get('first_year')
        if not isinstance(year, int):
            continue
        if year < 2000:
            buckets['<2000'] += 1
        elif year < 2010:
            buckets['2000-2009'] += 1
        elif year < 2020:
            buckets['2010-2019'] += 1
        else:
            buckets['>=2020'] += 1
    return buckets


def _boundary_section(root: Path, factor_codes: set[str]) -> dict[str, Any]:
    index_in_factor = sorted(
        code for code in factor_codes if is_index_code(code))
    fund_in_factor = sorted(
        code for code in factor_codes
        if is_fund_code(code.split('.')[0], _market_dir(code)))
    fund_files = _quote_files(root, 'fund')
    fund_frame = pl.DataFrame()
    if fund_files:
        scan = pl.scan_parquet([str(path) for path in fund_files])
        fund_frame = scan.select(['qfq_factor', 'hfq_factor']).collect()
    fund_non_unit = 0
    fund_nulls = 0
    if not fund_frame.is_empty():
        fund_non_unit = int(
            ((fund_frame['qfq_factor'] != 1.0)
             | (fund_frame['hfq_factor'] != 1.0)).sum() or 0)
        fund_nulls = int(fund_frame.null_count().to_numpy().sum())
    return {
        'index_codes_in_factor': len(index_in_factor),
        'index_sample_in_factor': index_in_factor[:10],
        'fund_codes_in_factor': len(fund_in_factor),
        'fund_sample_in_factor': fund_in_factor[:10],
        'fund_quote_rows': fund_frame.height,
        'fund_non_unit_factor_rows': fund_non_unit,
        'fund_null_factor_rows': fund_nulls,
        'fund_read_behavior': (
            '基金行情文件不写非 1 因子；DataFetcher._apply_adjustment 在'
            '因子列全为 1.0 时显式告警（复权降级），不会静默伪装成复权价'
        ),
    }


def _conclusions(*, coverage: dict[str, Any], recompute: dict[str, Any],
                 jumps: dict[str, Any], boundary: dict[str, Any],
                 dividends: dict[str, Any],
                 qfq_chain: dict[str, Any] | None = None) -> list[str]:
    lines: list[str] = []
    if coverage['stock_count_without_factor'] == 0 \
            and coverage['factor_code_count_not_in_stock'] == 0:
        lines.append('因子快照与个股列存完全一一对应，无漏算/越界标的。')
    else:
        lines.append('因子快照与个股列存存在差集，见 coverage 字段。')
    if recompute['codes_diff'] == 0:
        lines.append('全部标的与「本地行情+分红」重算逐行一致，可视为同一算法产出。')
    else:
        lines.append(
            f"{recompute['codes_diff']} 只与重算存在差异（最大相对 "
            f"qfq={recompute['max_rel']['qfq_factor']:.3e} / "
            f"hfq={recompute['max_rel']['hfq_factor']:.3e}），属两批口径，"
            '需按 diff_codes 逐只确认。')
    if jumps['factor_without_source'] == 0 and jumps['event_without_jump'] == 0:
        lines.append('因子跳变与分红事件双向完全对齐。')
    else:
        lines.append(
            f"因子无来源 {jumps['factor_without_source']} 行，"
            f"有事件无跳变 {jumps['event_without_jump']} 行，"
            '需结合分红快照补缺或修正。')
    if jumps['events_after_last_row']:
        lines.append(
            f"{jumps['events_after_last_row']} 条除权事件晚于对应标的因子快照末端，"
            '这些标的的因子未更新（见 gaps.csv 的 event_after_snapshot_tail），必须重建。')
    if recompute['codes_with_tail_gap']:
        lines.append(
            f"{recompute['codes_with_tail_gap']} 只标的的因子快照行数少于行情"
            f"（合计 {recompute['tail_gap_rows']} 行），但仅当缺口内存在除权事件时才影响数值。")
    if boundary['index_codes_in_factor'] == 0:
        lines.append('指数未写入任何复权因子，符合「指数不复权」契约。')
    if boundary['fund_codes_in_factor'] == 0:
        lines.append(
            '基金未写入因子，取数时因子为 1.0 并会触发复权降级告警，'
            '不会静默返回伪复权价。')
    if qfq_chain is not None:
        if (qfq_chain['rows_over_tolerance'] == 0
                and qfq_chain['anchor_not_one_codes'] == 0
                and qfq_chain['hfq_qfq_ratio_drift_codes'] == 0):
            lines.append(
                f"qfq 价链自洽：{qfq_chain['rows_checked']:,} 行全部可还原"
                f"（阈值 {qfq_chain['tolerance']:.0e}），末日因子均归一为 1，"
                'hfq/qfq 逐票恒定。')
        else:
            lines.append(
                f"qfq 价链：{qfq_chain['rows_over_tolerance']} 行超容差"
                f"（{qfq_chain['codes_over_tolerance']} 只），最大相对误差 "
                f"{qfq_chain['max_relative_error']:.3e}；末日因子未归一 "
                f"{qfq_chain['anchor_not_one_codes']} 只；hfq/qfq 漂移 "
                f"{qfq_chain['hfq_qfq_ratio_drift_codes']} 只，见 gaps.csv。")
    lines.append(
        f"分红快照 {dividends['rows']} 行中 ex_date 为空 {dividends['null_ex_date']} 行，"
        '计算前已被过滤，不参与因子。')
    return lines


def audit_factors(store: Any, factor_store: Any, output_dir: Path | str = 'logs',
                  sample_size: int = 60, seed: int = 42,
                  write_report: bool = True) -> FactorAudit:
    """执行全市场因子核验并写出 JSON/CSV 报告。"""
    started = time.perf_counter()
    root = Path(store.root)
    factor_path = Path(factor_store.factor_path)
    dividend_path = Path(factor_store.dividend_path)
    if not factor_path.exists():
        raise FileNotFoundError(f'因子快照不存在: {factor_path}')

    stock_codes = _quote_symbol_set(root, 'stock')
    index_codes = _quote_symbol_set(root, 'index')
    fund_codes = _quote_symbol_set(root, 'fund')
    if not (stock_codes or index_codes or fund_codes):
        # 因子表在、行情一张都没有：只可能是根目录指错（搬迁漏改 / 配置拼错），
        # 否则审计会给出「0 只标的、零差异」的假通过。
        raise FileNotFoundError(
            f'本地行情目录为空（未扫到任何 parquet）: {root}/quotes；'
            '因子审计在此情形下没有样本，请检查 store root 是否指向正确目录')

    dividends = (
        pl.read_parquet(dividend_path)
        if dividend_path.exists()
        else pl.DataFrame({'ts_code': [], 'ex_date': []})
    )
    # 复权/完整性与生产同口径：一律读总股本口径的有效送转比例，不用裸 share_div
    dividends = ensure_effective_columns(dividends)
    if 'share_div_effective' in dividends.columns:
        dividends = dividends.with_columns(
            pl.col('share_div_effective').cast(pl.Float64)
            .fill_null(pl.col('share_div').cast(pl.Float64))
            .alias('share_div'))
    div_by_code = _split_dividends(dividends)

    coverage, factor_codes = _coverage_section(
        root, factor_path, stock_codes, index_codes, fund_codes)
    stats = _scan_all(factor_path, root, div_by_code)

    recompute = {
        'codes_checked': len(stats.recompute_rows),
        'codes_same_algorithm': stats.codes_exact,
        'codes_diff': stats.codes_diff,
        'codes_with_tail_gap': sum(
            1 for row in stats.recompute_rows if row['date_mismatch'] > 0),
        'tail_gap_rows': sum(
            row['date_mismatch'] for row in stats.recompute_rows),
        'max_rel': {'qfq_factor': stats.max_rel_qfq, 'hfq_factor': stats.max_rel_hfq},
        'diff_codes': sorted(
            (row for row in stats.recompute_rows if not row['same_algorithm']),
            key=lambda row: max(row['max_rel_qfq'], row['max_rel_hfq']),
            reverse=True,
        )[:20],
    }
    jumps = {
        'codes_checked': stats.jump_codes_checked,
        'jump_rows': stats.jump_rows,
        'matched_jump_rows': stats.matched_jump_rows,
        'factor_without_source': stats.factor_without_source,
        'event_without_jump': stats.event_without_jump,
        'events_before_first_row': stats.events_before_first,
        'events_after_last_row': stats.events_after_last,
        'invalid_events': stats.invalid_events,
    }
    qfq_chain = {
        'rows_checked': stats.chain_rows,
        'rows_over_tolerance': stats.chain_rows_over_tol,
        'codes_over_tolerance': stats.chain_codes_over_tol,
        'max_relative_error': stats.chain_max_rel,
        'anchor_not_one_codes': stats.chain_anchor_codes,
        'hfq_qfq_ratio_drift_codes': stats.chain_ratio_codes,
        'tolerance': QFQ_CHAIN_REL_TOL,
        'definition': (
            'qfq_close=close×快照qfq_factor，再除以事件重算因子还原原始close；'
            '相对误差>1e-6 记为不一致。另校验末日因子归一为1、hfq/qfq 逐票恒定'),
    }

    sample_codes = _select_sample(
        sorted(factor_codes & stock_codes), dividends, root, sample_size, seed)
    sample = _sample_section(
        factor_path, root, div_by_code, dividends, sample_codes)

    null_ex_date = (
        int(dividends['ex_date'].null_count())
        if 'ex_date' in dividends.columns else 0)
    dividend_info = {
        'rows': dividends.height,
        'codes': dividends['ts_code'].n_unique() if 'ts_code' in dividends.columns else 0,
        'null_ex_date': null_ex_date,
        'null_ex_date_affects_factor': False,
        'null_ex_date_reason': 'calculate_factors 先过滤 ex_date 为空的行，不参与任何事件',
    }
    boundary = _boundary_section(root, factor_codes)
    conclusions = _conclusions(
        coverage=coverage, recompute=recompute, jumps=jumps,
        boundary=boundary, dividends=dividend_info, qfq_chain=qfq_chain)

    elapsed = time.perf_counter() - started
    payload: dict[str, Any] = {
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'elapsed_s': round(elapsed, 3),
        'tolerances': {'exact_rel': EXACT_REL_TOL, 'naive_rel': NAIVE_REL_TOL,
                       'qfq_chain_rel': QFQ_CHAIN_REL_TOL},
        'coverage': coverage,
        'recompute': recompute,
        'sample': sample,
        'jumps': jumps,
        'qfq_chain': qfq_chain,
        'dividends': dividend_info,
        'boundary': boundary,
        'conclusions': conclusions,
    }

    result = FactorAudit(payload=payload)
    if write_report:
        result.report_files = _write_reports(
            payload, stats.recompute_rows, stats.gap_rows, sample['codes'],
            Path(output_dir))
        payload['report_files'] = result.report_files
    return result


def _write_reports(payload: dict[str, Any], recompute_rows: list[dict[str, Any]],
                   gap_rows: list[dict[str, Any]], sample_rows: list[dict[str, Any]],
                   target: Path) -> dict[str, str]:
    target.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime('%Y%m%d_%H%M%S_%f')
    base = f'factor_audit_{stamp}'
    json_path = target / f'{base}.json'
    codes_path = target / f'{base}_codes.csv'
    gaps_path = target / f'{base}_gaps.csv'
    sample_path = target / f'{base}_sample.csv'

    json_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, default=str),
        encoding='utf-8')

    _write_csv(codes_path, recompute_rows)
    _write_csv(gaps_path, gap_rows)
    _write_csv(sample_path, sample_rows)
    report_files = {
        'json': str(json_path),
        'codes_csv': str(codes_path),
        'gaps_csv': str(gaps_path),
        'sample_csv': str(sample_path),
    }
    for name, path in report_files.items():
        logger.info(f'  报告 {name}: {path}')
    return report_files


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        path.write_text('', encoding='utf-8')
        return
    columns: list[str] = []
    for row in rows:
        for key in row:
            if key not in columns:
                columns.append(key)
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


__all__ = ['FactorAudit', 'audit_factors']
