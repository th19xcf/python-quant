#!/usr/bin/env python3

"""单日 ±50% 跳空扫描与归因（只读）。

判据
----
对同一 ``ts_code`` 的相邻两根日线，令 ``pct = close_t / close_{t-1} - 1``。
命中条件：``abs(pct) > 0.5`` 且 ``t`` 不是该标的首根行情。

阈值依据：A 股单日涨跌幅上限最高为北交所 30%（创业板/科创板 20%、主板 10%、
ST 5%），交易所制度内**不存在**单日 50% 以上的正常波动。因此 >50% 只能来自
三类原因——除权除息、停复牌/长期停牌复牌、数据错误；把它们逐条归因，剩下的
就是需要人工复核的异常。

归因顺序（命中即停，evidence 记录证据）
--------------------------------------
1. ``ex_rights``：``(prev_date, trade_date]`` 内有除权除息事件（``ex_date``
   落在非交易日时，价格跳变发生在之后首个交易日）；
2. ``suspension_resume``：``(prev_date, trade_date)`` 内有登记的无成交日
   （``meta/suspension/implied_suspension``），即复牌缺口；
3. ``new_listing_unlimited``：当日 ``limit_basis=new_stock_exempt``（上市初期
   制度性不限价，科创板/创业板前 5 日、北交所首日、全面注册制主板前 5 日）；
4. ``trading_gap``：相邻两根日线相隔 >10 个自然日（长假最多 9 天，>10 必为
   停牌），用于 implied_suspension 漏登时兜底；
5. ``delisting_period_first_day``：``trade_date`` 是「退市整理期」简称生效日
   （``meta/name_history`` 的 ``change_reason=退市整理期``），整理期首日不设
   涨跌幅限制，-50%~-96% 属于制度性重估；
6. ``pre_limit_regime``：交易日早于 1996-12-16（沪深统一 ±10% 涨跌幅起点，
   此前报价口径与制度变更会造成 >50% 跳空）；
7. ``st_change``：``trade_date`` 是 ST/摘帽区间生效日（制度切换，弱证据）；
8. ``unexplained``：以上都不成立，必须人工复核。

未命中事件的不做删除、不改数据；结果落 ``work/price_jumps_<date>.csv``。
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any, Iterable, Sequence

import polars as pl

from src.data.local_store.paths import (
    QuoteGlobError,
    quote_kind_files,
)
from src.data.quote_schema import quote_symbol_floor

#: 命中阈值：|close_t/close_{t-1}-1| > 0.5
JUMP_THRESHOLD = 0.5
#: 相邻日线自然日差超过该值即视为停牌缺口（春节最长约 9 天）
GAP_DAYS_THRESHOLD = 10
#: 沪深统一 ±10% 涨跌幅制度起点（1996-12-16 起实施）；此前不设涨跌幅，
#: 该段 >50% 跳空属制度性波动。注意与 ``rules.py`` 的 ``HISTORICAL_RULE_START``
#: （1996-01-01，管量纲/周末交易口径）不是同一口径，勿混用。
PRE_LIMIT_REGIME_START = date(1996, 12, 16)
#: 文件分批读取，控制峰值内存
FILE_BATCH = 400

OUTPUT_COLUMNS = (
    'ts_code', 'trade_date', 'prev_date', 'prev_close', 'close',
    'pct_chg', 'gap_days', 'attribution', 'evidence',
)


@dataclass
class JumpContext:
    """单标的可用的归因事件集合。"""

    ex_dates: list[date] = field(default_factory=list)
    suspension_dates: list[date] = field(default_factory=list)
    st_starts: list[date] = field(default_factory=list)
    #: 上市初期不限价日（limit_basis=new_stock_exempt，制度性无涨跌幅限制）
    unlimited_dates: list[date] = field(default_factory=list)
    #: 退市整理期首日 -> 当日简称（``change_reason=退市整理期`` 的生效日）
    delisting_dates: dict[date, str] = field(default_factory=dict)
    first_date: date | None = None


@dataclass
class JumpScanReport:
    files: int
    rows: int
    candidates: int
    elapsed_s: float
    by_attribution: dict[str, int]
    candidates_df: pl.DataFrame
    unexplained: pl.DataFrame
    report_files: dict[str, str] = field(default_factory=dict)

    def summary(self) -> dict[str, Any]:
        return {
            'files': self.files,
            'rows': self.rows,
            'candidates': self.candidates,
            'by_attribution': dict(sorted(self.by_attribution.items())),
            'unexplained': self.unexplained.height,
            'threshold': JUMP_THRESHOLD,
            'elapsed_s': round(self.elapsed_s, 3),
        }


def _in_open_interval(day: date | None, low: date, high: date) -> bool:
    """``day`` 是否落在 ``(low, high]``。"""
    return day is not None and low < day <= high


def attribute_jump(context: JumpContext, prev_date: date, trade_date: date
                   ) -> tuple[str, str]:
    """给一次跳空归因，返回 (attribution, evidence)。顺序见模块文档。"""
    gap_days = (trade_date - prev_date).days

    hits = [day for day in context.ex_dates
            if _in_open_interval(day, prev_date, trade_date)]
    if hits:
        return 'ex_rights', f'ex_date={min(hits)}'

    if trade_date in context.delisting_dates:
        return 'delisting_period_first_day', (
            f'name={context.delisting_dates[trade_date]}'
            f' 整理期首日={trade_date}（不设涨跌幅）')

    suspended = [day for day in context.suspension_dates
                 if _in_open_interval(day, prev_date, trade_date)]
    if suspended:
        return 'suspension_resume', (
            f'suspension_days={len(suspended)}'
            f' first={min(suspended)} gap_days={gap_days}')

    if trade_date in context.unlimited_dates:
        return 'new_listing_unlimited', 'limit_phase=exempt（上市初期不限价）'

    if gap_days > GAP_DAYS_THRESHOLD:
        return 'trading_gap', f'gap_days={gap_days}'

    if trade_date < PRE_LIMIT_REGIME_START:
        return 'pre_limit_regime', 'date<1996-12-16（沪深统一涨跌幅制度前）'

    if trade_date in context.st_starts:
        return 'st_change', f'st_start={trade_date}'

    return 'unexplained', f'gap_days={gap_days}'


def _event_contexts(root: Path) -> dict[str, JumpContext]:
    """读事件表，按标的建归因集合。事件表缺失时退化为空集（不静默丢事件）。"""
    contexts: dict[str, JumpContext] = {}

    def _context(code: str) -> JumpContext:
        if code not in contexts:
            contexts[code] = JumpContext()
        return contexts[code]

    dividend_path = root / 'factors' / 'stock_dividend.parquet'
    if dividend_path.is_file():
        div = pl.read_parquet(dividend_path, columns=['ts_code', 'ex_date'])
        for code, ex_date in div.filter(pl.col('ex_date').is_not_null()).iter_rows():
            _context(str(code)).ex_dates.append(ex_date)

    suspension_path = root / 'meta' / 'suspension' / 'implied_suspension.parquet'
    if suspension_path.is_file():
        sus = pl.read_parquet(
            suspension_path, columns=['ts_code', 'trade_date', 'asset_class'])
        sus = sus.filter(pl.col('asset_class') == 'stock')
        for code, trade_date in sus.select(['ts_code', 'trade_date']).iter_rows():
            _context(str(code)).suspension_dates.append(trade_date)

    st_path = root / 'meta' / 'st' / 'st_intervals.parquet'
    if st_path.is_file():
        st = pl.read_parquet(st_path, columns=['ts_code', 'start_date'])
        for code, start_date in st.filter(pl.col('start_date').is_not_null()).iter_rows():
            _context(str(code)).st_starts.append(start_date)

    name_path = root / 'meta' / 'name_history.parquet'
    if name_path.is_file():
        nm = pl.read_parquet(
            name_path, columns=['ts_code', 'name', 'start_date', 'change_reason'])
        nm = nm.filter(pl.col('change_reason').is_not_null()
                       & pl.col('change_reason').str.contains('退市整理')
                       & pl.col('start_date').is_not_null())
        for code, name, start_date in nm.select(
                ['ts_code', 'name', 'start_date']).iter_rows():
            _context(str(code)).delisting_dates[start_date] = str(name)

    limit_files = sorted(
        (root / 'meta' / 'limit' / 'daily').glob('limit_daily_[0-9]*.parquet'))
    if limit_files:
        exempt = (
            pl.scan_parquet([str(path) for path in limit_files])
            .select(['trade_date', 'ts_code', 'limit_basis'])
            .filter(pl.col('limit_basis') == 'new_stock_exempt')
            .collect()
        )
        for code, trade_date in exempt.select(['ts_code', 'trade_date']).iter_rows():
            _context(str(code)).unlimited_dates.append(trade_date)

    return contexts


def _code_of(path: Path) -> str:
    """标的代码：``<ts_code>.parquet`` 取 stem。"""
    return path.stem


def _quote_files(root: Path) -> list[Path]:
    """按当前布局列个股行情文件（深度由布局开关决定，含标的数下限）。"""
    base = root / 'quotes' / 'stock'
    if not base.is_dir():
        return []
    return quote_kind_files(root, 'stock',
                            min_files=quote_symbol_floor(root, 'stock'),
                            context='price_jumps 个股行情')


def _jump_candidates(merged: pl.DataFrame, sharded: bool) -> pl.DataFrame:
    """由「ts_code/date/close」合并帧产出跳空候选（判据与列口径与原分块一致）。"""
    merged = merged.sort(['ts_code', 'date'])
    if sharded:
        # 新布局 history + current 同日两行：取更晚写的一片，避免重复计数
        merged = merged.unique(subset=['ts_code', 'date'], keep='last').sort(
            ['ts_code', 'date'])
    merged = merged.with_columns([
        pl.col('date').shift(1).over('ts_code').alias('prev_date'),
        pl.col('close').shift(1).over('ts_code').alias('prev_close'),
    ])
    valid = (
        pl.col('prev_close').is_not_null() & pl.col('close').is_not_null()
        & pl.col('prev_close').is_finite() & pl.col('close').is_finite()
        & (pl.col('prev_close') > 0) & (pl.col('close') > 0)
    )
    merged = merged.filter(valid).with_columns([
        (pl.col('close') / pl.col('prev_close') - 1).alias('pct_chg'),
        (pl.col('date') - pl.col('prev_date')).dt.total_days()
        .cast(pl.Int32).alias('gap_days'),
    ])
    return merged.filter(pl.col('pct_chg').abs() > JUMP_THRESHOLD).select([
        'ts_code', pl.col('date').alias('trade_date'), 'prev_date',
        'prev_close', 'close', 'pct_chg', 'gap_days',
    ])


def _scan_chunk(paths: Sequence[Path]) -> tuple[pl.DataFrame, int]:
    """读一批个股文件，返回 (相邻日线跳空候选, 读取的行情行数)。"""
    frames: list[pl.DataFrame] = []
    read_rows = 0
    sharded = False
    for path in paths:
        frame = pl.read_parquet(path, columns=['date', 'close'])
        read_rows += frame.height
        if frame.is_empty():
            continue
        code = _code_of(path)
        sharded = sharded or code != path.stem
        frames.append(frame.with_columns(pl.lit(code).alias('ts_code')))
    if not frames:
        empty = pl.DataFrame(schema={
            'ts_code': pl.Utf8, 'trade_date': pl.Date, 'prev_date': pl.Date,
            'prev_close': pl.Float64, 'close': pl.Float64,
            'pct_chg': pl.Float64, 'gap_days': pl.Int32,
        })
        return empty, read_rows
    merged = pl.concat(frames, how='vertical_relaxed')
    return _jump_candidates(merged, sharded), read_rows


def scan_price_jumps(root: Path | str, quotes: pl.DataFrame | None = None
                     ) -> JumpScanReport:
    """全市场扫描单日 >50% 跳空并逐条归因。

    ``quotes`` 可由调用方传入已加载的个股整帧（需含 ``ts_code/date/close``）；
    其行集合与该 kind 全部行情的并集相同，故候选、归因与计数与自读一遍逐字一致，
    只是不再重读 5,928 个 parquet 文件。
    """
    started = time.perf_counter()
    base = Path(root)
    try:
        files = _quote_files(base)
    except QuoteGlobError as exc:
        # 空目录沿用既有 FileNotFoundError 文案；数量塌陷的原因挂在异常链上
        raise FileNotFoundError(f'{base}/quotes/stock 下没有行情文件') from exc
    if not files:
        raise FileNotFoundError(f'{base}/quotes/stock 下没有行情文件')

    contexts = _event_contexts(base)
    reuse = quotes is not None and {'ts_code', 'date', 'close'} <= set(quotes.columns)
    if reuse:
        candidates = _jump_candidates(
            quotes.select(['ts_code', 'date', 'close']), sharded=False)
        rows = quotes.height
    else:
        chunks: list[pl.DataFrame] = []
        rows = 0
        for offset in range(0, len(files), FILE_BATCH):
            chunk, read_rows = _scan_chunk(files[offset:offset + FILE_BATCH])
            rows += read_rows
            if not chunk.is_empty():
                chunks.append(chunk)

        candidates = (
            pl.concat(chunks, how='vertical_relaxed')
            if chunks else pl.DataFrame(schema={
                'ts_code': pl.Utf8, 'trade_date': pl.Date, 'prev_date': pl.Date,
                'prev_close': pl.Float64, 'close': pl.Float64,
                'pct_chg': pl.Float64, 'gap_days': pl.Int32})
        )

    labels: list[str] = []
    evidences: list[str] = []
    for code, trade_date, prev_date in candidates.select(
            ['ts_code', 'trade_date', 'prev_date']).iter_rows():
        context = contexts.get(code) or JumpContext()
        label, evidence = attribute_jump(context, prev_date, trade_date)
        labels.append(label)
        evidences.append(evidence)
    candidates = candidates.with_columns([
        pl.Series('attribution', labels, dtype=pl.Utf8),
        pl.Series('evidence', evidences, dtype=pl.Utf8),
    ]).select(list(OUTPUT_COLUMNS)).sort(
        ['attribution', 'trade_date', 'ts_code'])

    by_attribution: dict[str, int] = {}
    for label in candidates['attribution'].to_list():
        by_attribution[label] = by_attribution.get(label, 0) + 1
    unexplained = candidates.filter(pl.col('attribution') == 'unexplained')
    return JumpScanReport(
        files=len(files),
        rows=rows,
        candidates=candidates.height,
        elapsed_s=time.perf_counter() - started,
        by_attribution=by_attribution,
        candidates_df=candidates,
        unexplained=unexplained,
    )


def write_report(report: JumpScanReport, target_dir: Path | str,
                 stamp: str) -> dict[str, str]:
    """写出候选明细 CSV，返回文件路径。"""
    target = Path(target_dir)
    target.mkdir(parents=True, exist_ok=True)
    path = target / f'price_jumps_{stamp}.csv'
    report.candidates_df.write_csv(path)
    report.report_files = {'jumps_csv': str(path)}
    return report.report_files


__all__ = [
    'GAP_DAYS_THRESHOLD',
    'JUMP_THRESHOLD',
    'JumpContext',
    'JumpScanReport',
    'OUTPUT_COLUMNS',
    'attribute_jump',
    'scan_price_jumps',
    'write_report',
]
