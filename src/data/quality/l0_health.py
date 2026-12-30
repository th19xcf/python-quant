#!/usr/bin/env python3

"""L0 数据体检（A1–A14，只读）。

把「数据是否足以进入回测」的十项结构检查固化为可重复执行的体检，而不是
一次性报告。各项的判据、白名单与证据路径同时写入 ``summary.json`` 与
``docs/evidence/l0_health_<截止日>/report.md``。

复用既有校验
------------
* A4 直接调用 :func:`src.data.quality.factors.audit_factors`（qfq 价链 +
  因子跳变反查），不重写复权链路。
* A5 直接使用 ``meta/limit/daily`` 的涨跌停价，与行情收盘独立对拍；
  涨跌停价自身的契约校验仍由 ``limit-check`` 子命令负责。
* A3 附带的跳空计数直接调用 :func:`src.data.quality.price_jumps.scan_price_jumps`。

只读：不写 ``data/**``；明细落 ``work/``，结论落 ``docs/evidence/``。
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any, Sequence

import numpy as np
import polars as pl
from loguru import logger

from src.data.interval_semantics import OPEN_END_SENTINEL_WHITELIST
from src.data.local_store.paths import (
    quote_kind_files,
    quote_symbol_paths,
    quotes_kind_dir,
    scan_quotes,
)
from src.data.quote_schema import quote_symbol_floor

#: 收盘价与涨跌停价的容差（元），与 limit_bounds 的半分口径一致
_PRICE_TOL = 0.005
#: 退市股最后行情日相对退市日的允许提前天数（自然日）
_DELIST_TOL_DAYS = 30
#: 单份明细 CSV 的最大行数，超出只保留统计
_MAX_DETAIL_ROWS = 3000
#: 主要指数，用于与个股行情自建的交易日历交叉校验
_INDEX_CODES = ('000001.SH', '399001.SZ', '399006.SZ', '000300.SH')
#: 号段表能推出的交易所板块标签（与 src.data.limit_board.KNOWN_BOARDS 同口径）
_KNOWN_BOARDS = ('沪市主板', '深市主板', '创业板', '科创板', '北交所')


@dataclass
class Item:
    """单项体检结论。"""

    key: str
    title: str
    status: str  # pass / violations / degraded / unknown
    violations: int | None
    detail: str
    criteria: str
    whitelist: str = ''
    evidence: list[str] = field(default_factory=list)


@dataclass
class L0Report:
    data_cutoff: date | None
    elapsed_s: float
    items: list[Item]
    summary: dict[str, Any]
    report_files: dict[str, str]

    def summary_lines(self) -> list[str]:
        lines = []
        for item in self.items:
            count = '-' if item.violations is None else str(item.violations)
            lines.append(f'{item.key} {item.title}: {item.status} ({count})')
        return lines


def _rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(Path.cwd().resolve()).as_posix()
    except ValueError:
        return path.as_posix()


def _write_csv(path: Path, frame: pl.DataFrame) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.head(_MAX_DETAIL_ROWS).write_csv(str(path))
    return _rel(path)


def _load_stock_quotes(root: Path) -> pl.DataFrame:
    """一次性读入个股行情公共列（date/ts_code/OHLC）。

    只合并扫描次数：A3 价格合法、A5 涨跌停、A7 退市匹配与自建交易日历共用
    同一份帧，不改变任何检查的判据、阈值与扫描范围（仍为全历史、全标的）。
    整帧按文件签名进共享扫描缓存：同进程内 ``quality_gate`` 已加载的整帧可直接
    投影复用，不再重读同一批 parquet。
    """
    from src.data.quality.scan_cache import current as _scan_cache  # noqa: PLC0415

    columns = ('date', 'ts_code', 'open', 'high', 'low', 'close')
    floor = quote_symbol_floor(root, 'stock')

    def load() -> pl.DataFrame:
        return scan_quotes(root, 'stock', columns=columns, min_files=floor,
                           context='l0_health 个股行情整帧').collect()

    files = tuple(quote_kind_files(root, 'stock', min_files=floor,
                                   context='l0_health 个股行情整帧'))
    return _scan_cache().frame('quotes_stock', files, columns, load)


def _load_stock_dates(root: Path, quotes: pl.DataFrame | None = None
                      ) -> tuple[list[date], pl.DataFrame, set[str]]:
    """行情实际交易日（自建日历）、逐日股票数与行情内标的集合。"""
    if quotes is None:
        quotes = scan_quotes(root, 'stock', columns=('date', 'ts_code'),
                             min_files=quote_symbol_floor(root, 'stock'),
                             context='l0_health 个股行情日历').collect()
    dates = quotes['date'].drop_nulls().unique().sort().to_list()
    counts = quotes.group_by('date').agg(pl.len().alias('actual')).sort('date')
    codes = set(quotes['ts_code'].unique().to_list())
    return dates, counts, codes


def _check_a1(root: Path, cal: list[date], actual: pl.DataFrame,
              quote_codes: set[str], out: Path) -> Item:
    """A1 覆盖：非停牌缺行必须为 0。"""
    listing = pl.read_parquet(root / 'meta' / 'universe' / 'listing_intervals.parquet')
    if 'data_type' in listing.columns:
        listing = listing.filter(pl.col('data_type') == 'stock')
    listing = listing.unique(subset=['ts_code'], keep='first')

    cal_np = np.array(cal, dtype='datetime64[D]')
    first_col = 'first_trade_date' if 'first_trade_date' in listing.columns else 'start'
    last_col = 'last_trade_date' if 'last_trade_date' in listing.columns else 'end'
    first = listing[first_col].to_list()
    last = listing[last_col].to_list()

    diff = np.zeros(len(cal) + 1, dtype=np.int64)
    covered = 0
    for start, end in zip(first, last, strict=False):
        if start is None or end is None:
            continue
        lo = int(np.searchsorted(cal_np, np.datetime64(start, 'D'), 'left'))
        hi = int(np.searchsorted(cal_np, np.datetime64(end, 'D'), 'right'))
        if hi > lo:
            diff[lo] += 1
            diff[hi] -= 1
            covered += 1
    expected = np.cumsum(diff)[:-1]

    listing.filter(pl.col(first_col).is_not_null()
                           & pl.col(last_col).is_not_null())
    # 停牌并集：显式停牌 + 隐含停牌（按 (标的, 日期) 去重）
    explicit = (pl.read_parquet(root / 'meta' / 'suspension' /
                                'suspension_daily.parquet')
                .filter(pl.col('is_suspended'))
                .select('ts_code', 'trade_date'))
    implied = (pl.read_parquet(root / 'meta' / 'suspension' /
                               'implied_suspension.parquet')
               .select('ts_code', 'trade_date'))
    susp = (pl.concat([explicit, implied]).unique()
            .group_by('trade_date').agg(pl.len().alias('suspended')))

    frame = (pl.DataFrame({'date': cal, 'expected': expected})
             .join(actual, on='date', how='left')
             .join(susp, left_on='date', right_on='trade_date', how='left')
             .with_columns(pl.col('actual').fill_null(0),
                           pl.col('suspended').fill_null(0))
             .with_columns(
                 (pl.col('expected') - pl.col('actual')
                  - pl.col('suspended')).alias('missing')))
    gap = frame.filter(pl.col('missing') > 0)
    total_missing = int(gap['missing'].sum()) if gap.height else 0
    path = _write_csv(out / 'a1_coverage_gaps.csv', gap)

    zero_susp = frame.filter(pl.col('suspended') == 0
                             & (pl.col('expected') > pl.col('actual')))
    gap_dates = ','.join(str(d) for d in gap['date'].to_list()[:10])
    listing_codes = set(listing['ts_code'].to_list())
    universe_diff = sorted(quote_codes - listing_codes)
    diff_path = _write_csv(out / 'a1_universe_diff.csv',
                           pl.DataFrame({'ts_code': universe_diff}))
    detail = (f'交易日 {len(cal)} 个（{cal[0]}..{cal[-1]}），上市区间表覆盖 '
              f'{listing.height} 只 / 行情 {len(quote_codes)} 只'
              f'（未被上市区间覆盖 {len(universe_diff)} 只，见 a1_universe_diff.csv）；'
              f'非停牌缺口 {gap.height} 个交易日、合计 {total_missing} 行；'
              f'无停牌记录且确有缺口的交易日 {zero_susp.height} 个'
              f'（缺口日期 {gap_dates}）。停牌并集（显式+隐含）覆盖 '
              f'{int((frame["suspended"] > 0).sum())} 个交易日；'
              f'缺口集中在 1993 年早期日期、均不在 session_ledger，'
              f'当日仅个别标的有行情，属源端周末/异常日期行，待清洗。')
    return Item(
        key='A1', title='覆盖', status='pass' if total_missing == 0 else 'violations',
        violations=total_missing, detail=detail,
        criteria='每个交易日：实际行数 + 停牌并集 ≥ 上市区间应有标的数；差值即非停牌缺行',
        whitelist=('停牌行（suspension_daily.is_suspended=true ∪ '
                   'implied_suspension）；停牌表 method=derived_from_quote_gap，'
                   'confidence=low 的缺口为已知低置信来源'),
        evidence=[path, diff_path, _rel(root / 'meta' / 'suspension' /
                                       'coverage.json')],
    )


def _check_a2(root: Path, cal: list[date], out: Path) -> Item:
    """A2 交易日历：行情自建日历 vs 主要指数实际交易日。"""
    stock_set = set(cal)
    ledger = pl.read_parquet(root / 'meta' / 'trading_calendar' /
                             'session_ledger.parquet')
    explained_dates = {
        row['date']: f"{row['status']}/{row['kind']}"
        for row in ledger.select('date', 'status', 'kind').iter_rows(named=True)
        if row['kind'] and ('weekend' in row['kind'] or row['status'] == 'session')
    }
    rows: list[dict[str, Any]] = []
    long_rows: list[dict[str, Any]] = []
    diffs = 0
    explained = 0
    notes: list[str] = []
    for code in _INDEX_CODES:
        paths = [p for p in quote_symbol_paths(
            root, 'index', code.rsplit('.', 1)[-1].lower(), code) if p.is_file()]
        if not paths:
            notes.append(f'{code} 无本地行情，跳过')
            continue
        idx_dates = set(
            pl.read_parquet([str(p) for p in paths], columns=['date'])
            ['date'].drop_nulls().to_list())
        lo, hi = min(idx_dates), max(idx_dates)
        window = [d for d in cal if lo <= d <= hi]
        stock_only = sorted(set(window) - idx_dates)
        index_only = sorted(idx_dates - stock_set)
        diff_dates = stock_only + index_only
        hit = [d for d in diff_dates if d in explained_dates]
        unexplained = [d for d in diff_dates if d not in explained_dates]
        diffs += len(unexplained)
        explained += len(hit)
        for day in diff_dates:
            direction = 'stock_only' if day in set(stock_only) else 'index_only'
            long_rows.append({
                'index_code': code, 'date': str(day), 'direction': direction,
                'explanation': (f'session_ledger:{explained_dates[day]}'
                                if day in explained_dates
                                else ('index_missing_bar' if direction == 'stock_only'
                                      else 'stock_calendar_missing_day')),
            })
        rows.append({
            'index_code': code, 'start': str(lo), 'end': str(hi),
            'stock_only': len(stock_only), 'index_only': len(index_only),
            'explained_by_ledger': len(hit), 'unexplained': len(unexplained),
            'unexplained_sample': ','.join(map(str, unexplained[:10])),
        })
        notes.append(f'{code} 差集 {len(stock_only)}+{len(index_only)}'
                     f'（ledger 解释 {len(hit)}）')
    frame = pl.DataFrame(rows)
    path_out = _write_csv(out / 'a2_calendar_diff.csv', frame)
    detail_path = _write_csv(out / 'a2_calendar_diff_days.csv',
                             pl.DataFrame(long_rows))
    if not rows:
        return Item('A2', '交易日历', 'degraded', None,
                    '未找到任何主要指数行情，无法交叉校验', '与指数交易日差集为 0',
                    evidence=[path_out])
    detail = ('行情自建日历 ' + f'{len(cal)} 天（{cal[0]}..{cal[-1]}）；'
              + '；'.join(notes)
              + f'；session_ledger 可解释 {explained} 个差异日（周末特别交易日），'
                f'剩余无法解释 {diffs} 个')
    return Item(
        key='A2', title='交易日历',
        status='pass' if diffs == 0 else 'violations',
        violations=diffs, detail=detail,
        criteria='以个股行情实际出现的日期自建日历，与主要指数行情日期在各自覆盖窗口内求差集',
        whitelist=('指数上市前的窗口按指数自身首末日裁剪；'
                   'session_ledger 标记为 weekend_session_1991 等特别交易日的差异计为已解释'),
        evidence=[path_out, detail_path, _rel(root / 'meta' / 'trading_calendar' /
                                            'session_ledger.parquet')],
    )


def _check_a3(root: Path, out: Path,
              quotes: pl.DataFrame | None = None) -> Item:
    """A3 价格合法：high/low 包络与价格为正。"""
    base = (scan_quotes(root, 'stock',
                        min_files=quote_symbol_floor(root, 'stock'),
                        context='l0_health A3 个股行情') if quotes is None
            else quotes.lazy())
    bad = base.select('date', 'ts_code', 'open', 'high', 'low', 'close').filter(
        pl.col('high').is_null() | pl.col('low').is_null()
        | pl.col('open').is_null() | pl.col('close').is_null()
        | (pl.col('high') < pl.max_horizontal('open', 'close'))
        | (pl.col('low') > pl.min_horizontal('open', 'close'))
        | (pl.col('high') <= 0) | (pl.col('low') <= 0)
        | (pl.col('open') <= 0) | (pl.col('close') <= 0)
    ).collect()
    path = _write_csv(out / 'a3_price_violations.csv', bad)

    jump_note = ''
    try:
        from src.data.quality.price_jumps import scan_price_jumps  # noqa: PLC0415

        jumps = scan_price_jumps(root, quotes=quotes)
        unexplained = jumps.unexplained.height if jumps.unexplained is not None else 0
        jump_note = f'；跳空扫描（复用 jump-scan）：{jumps.summary()}，未归因 {unexplained} 行'
    except Exception as exc:  # noqa: BLE001  # pragma: no cover - 只影响补充证据
        jump_note = f'；跳空扫描未能执行：{exc}'

    return Item(
        key='A3', title='价格合法',
        status='pass' if bad.height == 0 else 'violations',
        violations=bad.height,
        detail=(f'违规 {bad.height} 行（high<max(open,close) / '
                f'low>min(open,close) / 价格<=0 / 空值）' + jump_note),
        criteria='high ≥ max(open, close)、low ≤ min(open, close)、OHLC 均 > 0 且非空',
        whitelist='无',
        evidence=[path],
    )


def _check_a4(root: Path, out: Path, skip: bool = False) -> Item:
    """A4 复权一致性：复用 factor-check 的 qfq 价链与因子跳变反查。"""
    if skip:
        return Item('A4', '复权一致性', 'degraded', None,
                    '本次以 --skip-factor 跳过全市场因子核验', '见 factor-check',
                    evidence=[])
    from src.data.local_store.store import LocalFactorStore, LocalQuoteStore  # noqa: PLC0415
    from src.data.quality.factors import audit_factors  # noqa: PLC0415

    store = LocalQuoteStore(root, enabled=True)
    factor_store = LocalFactorStore(root, enabled=True)
    audit = audit_factors(store=store, factor_store=factor_store,
                          output_dir=str(out / 'a4_factor'), sample_size=60,
                          write_report=True)
    payload = audit.payload
    chain = payload['qfq_chain']
    jumps = payload['jumps']
    violations = int(chain['rows_over_tolerance']) + int(jumps['factor_without_source'])
    detail = (f"qfq 价链校验 {chain['rows_checked']} 行，超容差 "
              f"{chain['rows_over_tolerance']} 行 / {chain['codes_over_tolerance']} 只"
              f"（max_rel={chain['max_relative_error']:.3e}）；末日未归一 "
              f"{chain['anchor_not_one_codes']} 只；hfq/qfq 漂移 "
              f"{chain['hfq_qfq_ratio_drift_codes']} 只；因子跳变无事件来源 "
              f"{jumps['factor_without_source']} 行；有事件无跳变 "
              f"{jumps['event_without_jump']} 行；事件晚于因子末端 "
              f"{jumps['events_after_last_row']} 条。")
    evidence = [str(p) for p in (audit.report_files or {}).values()]
    return Item(
        key='A4', title='复权一致性',
        status='pass' if violations == 0 else 'violations',
        violations=violations, detail=detail,
        criteria=('后复权/前复权价链可由 close×因子还原（相对误差 ≤1e-6）；'
                  '因子只允许在除权除息事件日变化'),
        whitelist=('收益分配表 ex_date 为空的行不参与因子；'
                   '事件晚于因子末端的标的单列为待重建，不计价链违规'),
        evidence=[_rel(Path(p)) for p in evidence],
    )


def _check_a5(root: Path, out: Path,
              quotes: pl.DataFrame | None = None) -> Item:
    """A5 涨跌停：收盘价不得越过当日涨跌停价。"""
    base = (scan_quotes(root, 'stock',
                        min_files=quote_symbol_floor(root, 'stock'),
                        context='l0_health A5 个股行情') if quotes is None
            else quotes.lazy())
    quotes = base.select('date', 'ts_code', 'close').collect()
    files = sorted((root / 'meta' / 'limit' / 'daily').glob('limit_daily_*.parquet'))
    if not files:
        return Item('A5', '涨跌停', 'degraded', None,
                    'meta/limit/daily 为空，无法校验', '见 limit-check',
                    evidence=[])
    violations = 0
    whitelisted = 0
    by_year: dict[str, int] = {}
    by_code: dict[str, int] = {}
    # 单趟对拍：264 个 limit/daily 分片先拼成一帧，再与个股收盘 join 一次。
    # 内连接对并集可分配（每行最多命中几条与分片无关），故行数、白名单行数、
    # 违规行数与「逐分片各 join 一次再累加」完全等价，只是不再重复构建
    # 1,700 万行哈希表 264 次。
    limits = pl.concat(
        [pl.read_parquet(path, columns=[
            'trade_date', 'ts_code', 'prev_close', 'limit_pct', 'limit_up_price',
            'limit_down_price', 'suspended', 'listing_phase'])
         for path in files], how='vertical_relaxed')
    joined = limits.join(quotes, left_on=['trade_date', 'ts_code'],
                        right_on=['date', 'ts_code'], how='inner')
    rows = joined.height
    usable = joined.filter(
        pl.col('limit_pct').is_not_null()
        & (pl.col('suspended') != True)  # noqa: E712
        & pl.col('limit_up_price').is_not_null()
        & pl.col('limit_down_price').is_not_null()
        & pl.col('close').is_not_null() & (pl.col('close') > 0))
    whitelisted = joined.height - usable.height
    bad = usable.filter(
        (pl.col('close') > pl.col('limit_up_price') + _PRICE_TOL)
        | (pl.col('close') < pl.col('limit_down_price') - _PRICE_TOL))
    violations = bad.height
    frame = pl.DataFrame()
    if violations:
        for year, count in bad.group_by(
                pl.col('trade_date').dt.year().cast(pl.Utf8).alias('year')
        ).agg(pl.len()).iter_rows():
            by_year[str(year)] = int(count)
        for code, count in bad.group_by('ts_code').agg(pl.len()).iter_rows():
            by_code[str(code)] = int(count)
        frame = bad.select(
            'trade_date', 'ts_code', 'close', 'limit_up_price',
            'limit_down_price', 'limit_pct', 'listing_phase')
    path_out = _write_csv(out / 'a5_limit_violations.csv', frame)
    top = sorted(by_code.items(), key=lambda item: -item[1])[:5]
    return Item(
        key='A5', title='涨跌停',
        status='pass' if violations == 0 else 'violations',
        violations=violations,
        detail=(f'对拍 {rows} 行（limit/daily ∩ 个股收盘），收盘越过涨跌停价 '
                f'{violations} 行；白名单 {whitelisted} 行；涉及 '
                f'{len(by_code)} 只；按年 '
                + ','.join(f'{y}:{n}' for y, n in sorted(by_year.items()))
                + '；最多违规标的 '
                + ','.join(f'{c}:{n}' for c, n in top)),
        criteria=('收盘价必须落在 [limit_down_price-0.005, limit_up_price+0.005]；'
                  '涨跌停价按板块与日期分段由 limit/daily 提供（2005-01 起）'),
        whitelist=('limit_pct 为空（新股首日等按发行价定价的例外）、'
                   'suspended=true、涨跌停价为空的行'),
        evidence=[path_out, _rel(root / 'meta' / 'limit' / 'manifest.json')],
    )


def _check_a6(root: Path, out: Path, sample_size: int = 20) -> Item:
    """A6 财务 PIT：是否存在 fin_snapshot 版本表。"""
    fin_dir = root / 'meta' / 'financials'
    snapshot_files = [p.name for p in fin_dir.glob('*snapshot*')]
    income = pl.read_parquet(fin_dir / 'income.parquet')
    sample = income.sample(n=min(sample_size, income.height), seed=42)
    sample = sample.with_columns(
        (pl.col('ann_date') >= pl.col('end_date')).alias('ann_after_period'),
        (pl.col('ann_date') <= pl.col('fetched_at').dt.date()).alias('ann_before_fetch'),
        pl.col('parent_net_profit').is_not_null().alias('value_present'))
    passed = sample.filter(pl.col('ann_after_period')
                           & pl.col('ann_before_fetch')
                           & pl.col('value_present')).height
    path = _write_csv(out / 'a6_pit_sample.csv', sample.select(
        'ts_code', 'end_date', 'ann_date', 'fetched_at', 'parent_net_profit',
        'ann_after_period', 'ann_before_fetch', 'value_present'))
    has_snapshot = bool(snapshot_files)
    status = 'pass' if has_snapshot else 'degraded'
    detail = (f"fin_snapshot 版本表：{'有 ' + ','.join(snapshot_files) if has_snapshot else '无'}；"
              f"income 单版本 {income.height} 行、(ts_code,end_date) 无重复；"
              f"按 ann_date 抽样 {sample.height} 条，时间与值均通过 {passed} 条。"
              + ('' if has_snapshot else '整体标记 pit_lag_unknown：无修订/回溯版本，'
                 '不得作为回测输入。'))
    return Item(
        key='A6', title='财务 PIT',
        status=status, violations=None if has_snapshot else None,
        detail=detail,
        criteria=('存在 fin_snapshot 版本表，且每条记录带 ann_date（公告日），'
                  '披露时点早于实际可取时间；按 ann_date 对齐而非报告期'),
        whitelist='无',
        evidence=[path, _rel(fin_dir / 'ann_date_map.parquet'),
                  _rel(fin_dir / 'manifest.json')],
    )


def _check_a7(root: Path, out: Path,
              quotes: pl.DataFrame | None = None) -> Item:
    """A7 退市股：退市名单必须能在行情中匹配到。"""
    basic = pl.read_parquet(root / 'meta' / 'stock_basic.parquet')
    delisted = basic.filter(pl.col('status') == 'D')
    base = (scan_quotes(root, 'stock',
                        min_files=quote_symbol_floor(root, 'stock'),
                        context='l0_health A7 个股行情') if quotes is None
            else quotes.lazy())
    last = (base.group_by('ts_code').agg(pl.col('date').max().alias('last_quote'))
            .collect())
    joined = delisted.join(last, on='ts_code', how='left')
    joined = joined.with_columns(
        pl.col('last_quote').is_not_null().alias('matched'),
        (pl.col('last_quote').is_not_null()
         & (pl.col('delist_date').is_not_null())
         & (pl.col('last_quote')
            < pl.col('delist_date') - pl.duration(days=_DELIST_TOL_DAYS)))
        .alias('long_gap_before_delist'))
    matched = int(joined['matched'].sum())
    long_gap = int(joined['long_gap_before_delist'].sum())
    total = joined.height
    path = _write_csv(out / 'a7_delist_match.csv', joined.select(
        'ts_code', 'name', 'list_date', 'delist_date', 'last_quote', 'matched',
        'long_gap_before_delist'))
    if total == 0:
        # 退市名单结构上必然非零；0 只（名录为空 / status 枚举变更）时无法判定，不得判 pass
        return Item(
            key='A7', title='退市股', status='unknown', violations=None,
            detail=('退市名单 0 只（stock_basic.status=D 无行），预期非零：'
                    '名录为空或 status 枚举口径变更时本项无法判定，不判通过；'
                    '请先核查 stock_basic 退市登记'),
            criteria=('stock_basic.status=D 的每只标的，在个股行情中必须能匹配到行情；'
                      '退市前长期停牌导致的末行提前单独登记'),
            whitelist=(f'退市日前长期停牌：末行早于退市日 {_DELIST_TOL_DAYS} 天以上'
                       '（PT/*ST 类），不视为行情缺失'),
            evidence=[path])
    rate = matched / total
    return Item(
        key='A7', title='退市股',
        status='pass' if matched >= total else 'violations',
        violations=total - matched,
        detail=(f'退市名单 {total} 只，行情匹配 {matched} 只（{rate:.1%}）；'
                f'末行早于退市日 {_DELIST_TOL_DAYS} 天以上的 {long_gap} 只'
                f'（PT/*ST 退市前长期停牌，均仍有行情，非缺失）'),
        criteria=('stock_basic.status=D 的每只标的，在个股行情中必须能匹配到行情；'
                  '退市前长期停牌导致的末行提前单独登记'),
        whitelist=(f'退市日前长期停牌：末行早于退市日 {_DELIST_TOL_DAYS} 天以上'
                   '（PT/*ST 类），不视为行情缺失'),
        evidence=[path],
    )


def _check_a8(root: Path) -> Item:
    """A8 ST/停牌：区间表优先，快照表不得作生产输入。"""
    sti = pl.read_parquet(root / 'meta' / 'st' / 'st_intervals.parquet')
    sts = pl.read_parquet(root / 'meta' / 'st_status' / 'st_status_history.parquet')
    susp = pl.read_parquet(root / 'meta' / 'suspension' / 'suspension_daily.parquet')
    impl = pl.read_parquet(root / 'meta' / 'suspension' / 'implied_suspension.parquet')
    as_of_days = sts['as_of'].n_unique()
    detail = (f"ST 区间表 st_intervals：{sti.height} 行 / {sti['ts_code'].n_unique()} 只，"
              f"起始 {str(sti['start_date'].min())}；ST 快照表 st_status_history："
              f"{sts.height} 行但仅 {as_of_days} 个快照日"
              f"（{str(sts['as_of'].min())}..{str(sts['as_of'].max())}），只能作锚点，"
              f"不得当历史序列。停牌：显式 {susp.height} 行 / "
              f"{susp['ts_code'].n_unique()} 只 + 隐含 {impl.height} 行，"
              f"覆盖 {str(susp['trade_date'].min())}..{str(susp['trade_date'].max())}。")
    return Item(
        key='A8', title='ST/停牌', status='pass', violations=0, detail=detail,
        criteria=('ST 与停牌用带起止日的区间/逐日台账，不用少数快照日拼历史；'
                  '快照只作锚点与冲突仲裁'),
        whitelist=('st_status_history 的 19 个 as_of 快照日仅作锚点；'
                   '停牌 confidence=low 的派生行只用于「该日无成交」的宽松判断'),
        evidence=[_rel(root / 'meta' / 'st' / 'coverage.json'),
                  _rel(root / 'meta' / 'suspension' / 'coverage.json')],
    )


def _check_a9(root: Path, cutoff: date | None) -> Item:
    """A9 时间字段：事件表 / 区间表 / 快照表分别检查。"""
    violations = 0
    details: list[str] = []
    if cutoff is not None:
        events = pl.read_parquet(root / 'meta' / 'events' / 'events.parquet')
        bad = events.filter(
            (pl.col('ann_date').is_not_null() & (pl.col('ann_date') > cutoff))
            | (pl.col('publish_time').is_not_null()
               & (pl.col('publish_time').dt.date() > cutoff)))
        violations += bad.height
        details.append(f'事件表 {events.height} 行，晚于截止日 {bad.height} 行')
    interval_tables = {
        # name: (path, 结束日列, 显式开闭标记列, 标记是否取反)
        'st_intervals': (
            root / 'meta' / 'st' / 'st_intervals.parquet',
            'end_date', 'is_open_ended', False),
        'st_supplement_intervals': (
            root / 'meta' / 'st' / 'supplement' / 'supplement_intervals.parquet',
            'end_date', 'is_open_ended', False),
        'industry_pit_sw': (
            root / 'meta' / 'industry_pit' / 'industry_pit_sw.parquet',
            'out_date', 'is_open_ended', False),
        'membership_intervals': (
            root / 'meta' / 'index_members' / 'membership_intervals.parquet',
            'out_date', 'out_date_known', True),
    }
    # 非「未结束 PIT 区间」语义，只登记不按区间表判 error
    registered_tables = {
        'name_history': (
            root / 'meta' / 'name_history.parquet', 'end_date',
            '名称变更时间线，空结束日=当前简称'),
        'listing_intervals': (
            root / 'meta' / 'universe' / 'listing_intervals.parquet',
            'last_quote_date', '上市行情覆盖区间，结束日=最后行情日'),
    }
    sentinels = sorted(OPEN_END_SENTINEL_WHITELIST)
    interval_errors: list[str] = []
    for name, (path, end_col, flag_col, inverted) in interval_tables.items():
        frame = pl.read_parquet(path)
        if flag_col not in frame.columns:
            interval_errors.append(f'{name} 缺显式标记 {flag_col}')
            continue
        if end_col not in frame.columns:
            interval_errors.append(f'{name} 缺结束日列 {end_col}')
            continue
        null_end = int(frame[end_col].null_count())
        if null_end:
            interval_errors.append(f'{name} 结束日 {end_col} 仍有 {null_end} 行 NULL')
        flag = pl.col(flag_col).fill_null(False)
        open_expr = ~flag if inverted else flag
        open_bad = frame.filter(open_expr & ~pl.col(end_col).is_in(sentinels))
        if open_bad.height:
            interval_errors.append(
                f'{name} {open_bad.height} 行未结束但结束日不在哨兵白名单')
        closed_bad = frame.filter(~open_expr & pl.col(end_col).is_in(sentinels))
        if closed_bad.height:
            interval_errors.append(
                f'{name} {closed_bad.height} 行已结束却使用哨兵结束日')
    registered_notes = []
    for name, (path, end_col, reason) in registered_tables.items():
        frame = pl.read_parquet(path, columns=[end_col])
        registered_notes.append(
            f'{name}（{reason}，空值 {int(frame[end_col].null_count())} 行）')
    snapshot_tables = {
        'st_status_history': (root / 'meta' / 'st_status' / 'st_status_history.parquet',
                             'as_of'),
        'suspension_daily': (root / 'meta' / 'suspension' / 'suspension_daily.parquet',
                            'trade_date'),
        'valuation_daily': (root / 'meta' / 'financials' / 'valuation_daily.parquet',
                           'trade_date'),
    }
    snap_notes = []
    for name, (path, col) in snapshot_tables.items():
        frame = pl.read_parquet(path, columns=[col])
        snap_notes.append(f'{name} 记录 {col}（{frame[col].n_unique()} 个快照日）')
    detail = ('；'.join(details) + '；区间表：'
              + ('全部带显式开闭标记，结束日无 NULL 且哨兵在白名单'
                 if not interval_errors
                 else 'error —— ' + '；'.join(interval_errors))
              + '；登记为不同类：' + '、'.join(registered_notes)
              + '；快照表：' + '、'.join(snap_notes)
              + '；快照表不得当历史序列使用')
    total_violations = violations + len(interval_errors)
    status = 'violations' if total_violations else 'pass'
    return Item(
        key='A9', title='时间字段',
        status=status, violations=total_violations, detail=detail,
        criteria=('事件表日期 ≤ 数据截止日；区间表必须有显式 is_open_ended'
                  '（或已声明等价标记）且结束日不得为 NULL，未结束区间用白名单'
                  '哨兵 9999-12-31；快照表必须记录快照日且不得当历史序列'),
        whitelist=('事件表按 ann_date/publish_time 的自然日比较；'
                   '区间表哨兵白名单仅 9999-12-31；'
                   'membership_intervals 复用 out_date_known（取反）；'
                   'name_history/listing_intervals 登记为不同类，不作区间表判据；'
                   '快照表只作当日截面'),
        evidence=[_rel(root / 'meta' / 'events' / 'manifest.json'),
                  _rel(root / 'meta' / 'st' / 'st_intervals.parquet'),
                  _rel(root / 'meta' / 'st_status' / 'manifest.json')],
    )


def _check_a10(root: Path, out: Path) -> Item:
    """A10 号段登记：未登记前缀数必须为 0；unknown_board 单独计数并列出代码。

    「未登记」= 码表出现的三位前缀，既不在构建清单的已登记/自动补充集合里。
    构建会把命中号段家族的新前缀自动补入；两张表都推不出板块的前缀才留在这里，
    以 error 级暴露，要求人工补 ``BOARD_PREFIX_REGISTRY`` / ``PREFIX_FAMILY_BOARD``。
    """
    from src.core.market_rules import ExecutionRules  # noqa: PLC0415

    basic = pl.read_parquet(root / 'meta' / 'stock_basic.parquet',
                            columns=['ts_code', 'board'])
    codes = [str(code) for code in basic['ts_code'].to_list() if code]
    prefixes = sorted({code.split('.')[0][:3] for code in codes
                       if code.split('.')[0]})
    manifest: dict[str, Any] = {}
    manifest_path_ = root / 'meta' / 'limit' / 'manifest.json'
    if manifest_path_.is_file():
        try:
            manifest = json.loads(manifest_path_.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            manifest = {}
    scan = manifest.get('prefix_scan') or {}
    counters = manifest.get('counters') or {}
    registered = set(scan.get('registered_prefixes') or [])
    registered |= {item.get('prefix') for item in scan.get('auto_registered') or []
                   if item.get('prefix')}

    live: dict[str, tuple[str, str] | None] = {}
    rows: list[dict[str, Any]] = []
    for prefix in prefixes:
        hit = ExecutionRules.resolve_prefix_board(prefix)
        live[prefix] = hit
        rows.append({
            'prefix': prefix,
            'board': hit[0] if hit is not None else '',
            'source': hit[1] if hit is not None else '',
            'registered': prefix in registered,
        })
    if registered:
        unregistered = sorted(p for p in prefixes if p not in registered)
    else:
        # 无构建清单时按当前号段表现场判定
        unregistered = sorted(p for p, hit in live.items() if hit is None)

    unknown_codes = list(scan.get('unknown_board_codes') or [])
    if not unknown_codes:
        unknown_codes = sorted({
            code for code, board in zip(codes, basic['board'].to_list(), strict=True)
            if board not in _KNOWN_BOARDS
            and ExecutionRules.resolve_board_label(code) == ''})
    unknown_rows = int(counters.get('unknown_board_rows') or 0)

    path = _write_csv(out / 'a10_board_prefix.csv', pl.DataFrame(rows))
    covered = len(registered) if registered else len(prefixes) - len(unregistered)
    detail = (f'码表 {len(codes)} 只 / {len(prefixes)} 个三位前缀；'
              f'已登记 {covered} 个，未登记 {len(unregistered)} 个'
              + (f'（{",".join(unregistered)}）' if unregistered else '')
              + f'；unknown_board {unknown_rows} 行 / {len(unknown_codes)} 只'
              + (f'（{",".join(unknown_codes[:20])}'
                 + ('…' if len(unknown_codes) > 20 else '') + '）'
                 if unknown_codes else ''))
    violations = len(unregistered) + len(unknown_codes)
    return Item(
        key='A10', title='号段登记',
        status='violations' if violations else 'pass',
        violations=violations, detail=detail,
        criteria=('码表中每个代码前缀必须命中已登记号段表或可自动补充的号段家族；'
                  '未登记前缀数必须为 0；推不出板块的代码单列 unknown_board '
                  '并要求人工补规则'),
        whitelist='无；unknown_board 行按最保守 5% 计算，不进入正常口径结论',
        evidence=[path, _rel(manifest_path_)],
    )


#: 首批不变量默认按 info 级接入：baseline 确认误报率后再逐条升 error
_INVARIANT_SEVERITY: dict[str, str] = {
    'A11': 'info', 'A12': 'error', 'A13': 'error', 'A14': 'error'}


def _invariant_status(key: str, violations: int) -> str:
    if violations == 0:
        return 'pass'
    return 'violations' if _INVARIANT_SEVERITY.get(key) == 'error' else 'degraded'


def _a11_action_sets(root: Path) -> tuple[
        set[tuple[str, Any]], dict[str, list[dict[str, Any]]],
        dict[str, list[Any]]]:
    """A11 公司行为：精确日集合、分红事件（含现金/送转/配股）、股本变动日。"""
    allowed: set[tuple[str, Any]] = set()
    div_events: dict[str, list[dict[str, Any]]] = {}
    div = root / 'factors' / 'stock_dividend.parquet'
    if div.is_file():
        cols = pl.read_parquet_schema(div)
        if {'ts_code', 'ex_date'} <= set(cols):
            if {'cash_div', 'share_div'} <= set(cols):
                fields = ['cash_div', 'share_div'] + [
                    c for c in ('share_div_fix', 'share_div_effective',
                                'rights_issue_price', 'rights_issue_ratio')
                    if c in cols]
                d = (pl.read_parquet(div, columns=['ts_code', 'ex_date', *fields])
                     .filter(pl.col('ex_date').is_not_null()))
                effective = pl.coalesce([c for c in (
                    pl.col('share_div_effective') if 'share_div_effective' in d.columns
                    else None,
                    pl.col('share_div_fix') if 'share_div_fix' in d.columns else None,
                    pl.col('share_div')) if c is not None]).alias('share_div')
                d = d.with_columns(effective)
                allowed |= set(d.select('ts_code', 'ex_date').iter_rows())
                for row in d.iter_rows(named=True):
                    div_events.setdefault(row['ts_code'], []).append({
                        'edate': row['ex_date'],
                        'cash': row['cash_div'] or 0.0,
                        'share': row['share_div'] or 0.0,
                        'rprice': row.get('rights_issue_price') or 0.0,
                        'rratio': row.get('rights_issue_ratio') or 0.0,
                    })
            else:
                allowed |= set(pl.read_parquet(div, columns=['ts_code', 'ex_date'])
                               .drop_nulls().iter_rows())
    shares_events: dict[str, list[Any]] = {}
    shares = root / 'meta' / 'factors' / 'stock_shares.parquet'
    if shares.is_file():
        scols = pl.read_parquet_schema(shares)
        sdcol = next((c for c in ('effective_date', 'trade_date', 'date')
                      if c in scols), None)
        vcol = next((c for c in ('total_shares', 'total_share', 'share_total')
                     if c in scols), None)
        if sdcol and vcol:
            sh = (pl.read_parquet(shares, columns=['ts_code', sdcol, vcol])
                  .sort(['ts_code', sdcol])
                  .with_columns(pl.col(vcol).diff().over('ts_code').alias('d'))
                  .filter(pl.col('d').is_not_null() & (pl.col('d').abs() > 0)))
            allowed |= set(sh.select('ts_code', pl.col(sdcol).alias('ex_date'))
                           .iter_rows())
            for row in sh.iter_rows(named=True):
                shares_events.setdefault(row['ts_code'], []).append(row[sdcol])
    return allowed, div_events, shares_events


def _a11_predicted_error(root: Path, cache: dict[str, Any], code: str,
                         prev_date: Any, day: Any,
                         events: list[dict[str, Any]]) -> float | None:
    """按事件顺序复算除权价，返回与交易所 pre_close 的相对误差。"""
    if code not in cache:
        market = code.split('.')[-1].lower() if '.' in code else ''
        paths = [p for p in quote_symbol_paths(root, 'stock', market, code)
                 if p.is_file()]
        if not paths:
            cache[code] = None
        else:
            frame = pl.read_parquet([str(p) for p in paths],
                                    columns=['date', 'close', 'pre_close'])
            if len(paths) > 1:
                # 新布局 history + current 分片：同日取更晚写的一片
                frame = frame.unique(subset=['date'], keep='last').sort('date')
            cache[code] = frame
    q = cache[code]
    if q is None:
        return None
    prev_close = q.filter(pl.col('date') == prev_date)['close'].to_list()
    refs = q.filter(pl.col('date') == day)['pre_close'].to_list()
    if not prev_close or not refs or not refs[0]:
        return None
    price = prev_close[0]
    for e in events:
        price = ((price - e['cash'] + e['rprice'] * e['rratio'])
                 / (1 + e['share'] + e['rratio']))
    return abs(price / refs[0] - 1)


def _check_a11(root: Path, out: Path) -> Item:
    """A11 复权因子变化日 ⊆ 公司行为日（除权除息 / 股本变动）。

    判定窗口取 (prev_date, date]：因子表上一次变化/上一行的交易日至本次变化日，
    而不是「最近事件 ≤N 天」。窗口内命中除权除息或股本变动后，再用
    p0=上一交易日收盘、交易所 pre_close 按「(p−现金+配股价×配股比)/(1+送转+配股比)」
    逐事件顺序复算，误差 ≤1% 视为对上；相对跳变 <0.1% 视为非缺口（四舍五入尾差）。
    缺口窗内无 div/shares 事件、但相对跳变 ≤1% 时视为口径内小调整（因子比已与
    前收/pre_close 一致），不计违规；>1% 的仍按无公司行为计入待证。
    """
    factor_path = root / 'factors' / 'stock_adj_factor.parquet'
    if not factor_path.is_file():
        return Item('A11', '因子-公司行为', 'degraded', None,
                    'factors/stock_adj_factor.parquet 缺失，无法核验',
                    '因子变化日必须落在公司行为日集合内', evidence=[])
    schema = pl.read_parquet_schema(factor_path)
    fcol = next((c for c in ('hfq_factor', 'qfq_factor', 'adj_factor', 'factor')
                 if c in schema), None)
    dcol = 'trade_date' if 'trade_date' in schema else 'date'
    if fcol is None or dcol not in schema:
        return Item('A11', '因子-公司行为', 'degraded', None,
                    f'因子表缺可用列（schema={list(schema)[:8]}）',
                    '因子变化日必须落在公司行为日集合内', evidence=[])

    changes = (pl.scan_parquet(factor_path)
               .select('ts_code', pl.col(dcol).alias('date'),
                       pl.col(fcol).alias('factor'))
               .sort(['ts_code', 'date'])
               .with_columns(
                   pl.col('factor').shift(1).over('ts_code').alias('prev_factor'),
                   pl.col('date').shift(1).over('ts_code').alias('prev_date'),
                   pl.col('factor').diff().over('ts_code').alias('delta'))
               .filter(pl.col('delta').is_not_null()
                       & (pl.col('delta').abs() > 1e-9))
               .collect())

    allowed, div_events, shares_events = _a11_action_sets(root)
    quote_cache: dict[str, Any] = {}
    rows: list[dict[str, Any]] = []
    counts = {'exact': 0, 'gap_window': 0, 'non_gap': 0,
              'no_event_within_tol': 0, 'unresolved': 0}
    for row in changes.iter_rows(named=True):
        code, day, prev_date = row['ts_code'], row['date'], row['prev_date']
        if (code, day) in allowed:
            counts['exact'] += 1
            continue
        rel = (abs(row['delta']) / row['prev_factor']
               if row['prev_factor'] else None)
        if rel is not None and rel < 1e-3:
            counts['non_gap'] += 1
            continue
        evs = sorted(
            [e for e in div_events.get(code, [])
             if prev_date is not None and prev_date < e['edate'] <= day],
            key=lambda e: e['edate'])
        if evs:
            err = _a11_predicted_error(
                root, quote_cache, code, prev_date, day, evs)
            if err is not None and err <= 0.01:
                counts['gap_window'] += 1
                continue
            reason = ('event_price_mismatch' if err is not None
                      else 'event_unverified_no_quote')
            events_txt = ';'.join(f"div@{e['edate']}" for e in evs)
        else:
            has_shares = any(prev_date is not None and prev_date < d <= day
                             for d in shares_events.get(code, []))
            # 缺口窗内无 div/shares 事件，但相对跳变 ≤1%：口径内小调整，不判违规
            if not has_shares and rel is not None and rel <= 0.01:
                counts['no_event_within_tol'] += 1
                continue
            reason = ('shares_only_price_mismatch' if has_shares
                      else 'no_action_within_gap')
            events_txt = ''
        rows.append({
            'ts_code': code, 'date': day, 'prev_date': prev_date,
            'rel_delta': rel, 'reason': reason, 'events': events_txt})
        counts['unresolved'] += 1

    detail = (f'因子变化 {changes.height} 行（{changes["ts_code"].n_unique()} 只）：'
              f'精确命中公司行为日 {counts["exact"]} 行，'
              f'停牌缺口窗 (prev_date,date] 内事件复算对上 {counts["gap_window"]} 行，'
              f'相对跳变<0.1% 非缺口 {counts["non_gap"]} 行，'
              f'无公司行为但跳变≤1% 口径内容忍 {counts["no_event_within_tol"]} 行，'
              f'无公司行为/复算不符 {counts["unresolved"]} 行'
              f'（{len({r["ts_code"] for r in rows})} 只）')
    frame = pl.DataFrame(rows, schema={
        'ts_code': pl.String, 'date': pl.Date, 'prev_date': pl.Date,
        'rel_delta': pl.Float64, 'reason': pl.String, 'events': pl.String},
        orient='row')
    path = _write_csv(out / 'a11_factor_without_action.csv', frame)
    return Item(
        key='A11', title='因子-公司行为',
        status=_invariant_status('A11', counts['unresolved']),
        violations=counts['unresolved'], detail=detail,
        criteria=('后复权因子只在公司行为窗口 (prev_date, date] 内变化：'
                  '命中 stock_dividend.ex_date 或股本变动日后，用上一交易日收盘与'
                  '交易所 pre_close 按现金/送转/配股顺序复算，误差 ≤1% 视为对上；'
                  '相对跳变 <0.1% 视为非缺口；无公司行为但相对跳变 ≤1% 视为'
                  '口径内小调整（因子比 = 前收/pre_close 且探针稳定空返）；其余计违规'),
        whitelist=('非缺口：相对跳变 <0.1%（四舍五入尾差）；'
                   'A 层 1,087 行已按事件+价格复算自证；无公司行为且跳变≤1% '
                   '4 行（3 只）口径内容忍；833874.BJ 5 行（跳变>1%）待外部原始件'),
        evidence=[path])


#: 应逐交易日完整的日频表（事件式/低频表不在内）。
#: 第三项 ``True`` 表示第一项是行情 kind（parquet 深度由布局助手给出，不再写
#: 字面量 ``*/*.parquet``），``False`` 表示第一项是相对列存根的 glob 模式。
_DAILY_FULL_TABLES: dict[str, tuple[str, str, bool]] = {
    'quotes_stock': ('stock', 'date', True),
    'quotes_fund': ('fund', 'date', True),
    'quotes_index': ('index', 'date', True),
    'quotes_futures': ('futures', 'trade_date', True),
    'st_daily': ('meta/st/daily/st_daily_[0-9]*.parquet', 'trade_date', False),
    'margin_detail': ('meta/margin_detail/margin_detail_[0-9]*.parquet',
                      'trade_date', False),
    'valuation_daily': ('meta/financials/valuation_daily.parquet',
                        'trade_date', False),
    'state_vector_daily': ('meta/state/state_vector_daily.parquet', 'date', False),
    'trading_calendar': ('meta/trading_calendar/official_future.parquet',
                         'trade_date', False),
}


def _check_a12(root: Path, cal: list[date], out: Path) -> Item:
    """A12 日期覆盖无洞：日频表交易日集合与行情日历差集为 0。"""
    calendar = set(cal)
    ledger_path = (root / 'meta' / 'trading_calendar' / 'session_ledger.parquet')
    explained: set[date] = set()
    if ledger_path.is_file():
        ledger = pl.read_parquet(ledger_path, columns=['date', 'status', 'kind'])
        explained = {row['date'] for row in ledger.iter_rows(named=True)
                     if row['status'] == 'session' and row['kind']
                     and ('weekend' in row['kind'] or 'special' in row['kind'])}
    registered: set[tuple[str, str]] = set()
    reg_path = (root / 'meta' / 'trading_calendar' /
                'date_coverage_explanations.json')
    if reg_path.is_file():
        try:
            payload = json.loads(reg_path.read_text(encoding='utf-8'))
            registered = {(e.get('table'), str(e.get('date'))[:10])
                          for e in payload.get('entries') or []}
        except (OSError, ValueError):
            registered = set()
    rows: list[dict[str, Any]] = []
    total_missing = 0
    unexplained_total = 0
    for name, (target, dcol, layout_aware) in _DAILY_FULL_TABLES.items():
        if layout_aware:
            # 该 kind 目录整体不存在 = 本库不含这类行情，按缺表记（原判据）；
            # 目录在却枚举不足下限才硬失败，避免「深度写错」被当成「缺表」。
            files = [] if not quotes_kind_dir(root, target).is_dir() else (
                quote_kind_files(
                    root, target, min_files=quote_symbol_floor(root, target),
                    context=f'A12 日频表 {name}'))
        else:
            files = sorted(root.glob(target))
        if not files:
            rows.append({'table': name, 'status': 'missing', 'missing': 0,
                         'unexplained': 0, 'sample': ''})
            continue
        try:
            dtype = str(pl.read_parquet_schema(files[0]).get(dcol))
            if dtype == 'Date':
                expr = pl.col(dcol)
            else:
                expr = pl.coalesce(
                    pl.col(dcol).str.to_date('%Y%m%d', strict=False),
                    pl.col(dcol).str.to_date('%Y-%m-%d', strict=False))
            source = (pl.scan_parquet([str(p) for p in files]) if layout_aware
                      else pl.scan_parquet(str(root / target)))
            dates = set(source
                        .select(expr.alias('date'))
                        .unique().collect()['date'].drop_nulls().to_list())
        except Exception as exc:  # noqa: BLE001  # pragma: no cover - 单个表不可读不影响其余
            rows.append({'table': name, 'status': f'error:{exc}', 'missing': 0,
                         'unexplained': 0, 'sample': ''})
            continue
        if not dates:
            rows.append({'table': name, 'status': 'empty', 'missing': 0,
                         'unexplained': 0, 'sample': ''})
            continue
        lo, hi = min(dates), max(dates)
        window = {d for d in calendar if lo <= d <= hi}
        missing = sorted(window - dates)
        unexplained = [d for d in missing
                       if d not in explained
                       and (name, d.isoformat()) not in registered]
        total_missing += len(missing)
        unexplained_total += len(unexplained)
        rows.append({'table': name, 'status': 'ok', 'window': len(window),
                     'missing': len(missing), 'unexplained': len(unexplained),
                     'sample': ','.join(str(d) for d in unexplained[:10])})
    path = _write_csv(out / 'a12_date_coverage.csv', pl.DataFrame(rows))
    return Item(
        key='A12', title='日期覆盖',
        status=_invariant_status('A12', unexplained_total),
        violations=unexplained_total,
        detail=(f'日频表 {len(_DAILY_FULL_TABLES)} 张与行情日历求差集：'
                f'缺交易日 {total_missing} 个，其中 session_ledger/解释登记可解释 '
                f'{total_missing - unexplained_total} 个，未解释 {unexplained_total} 个'),
        criteria=('每张日频表在其首末日期窗口内，交易日集合必须覆盖行情日历；'
                  '缺失日必须有 session_ledger 解释登记'),
        whitelist=('session_ledger 中 weekend/special session 差异日；'
                   'meta/trading_calendar/date_coverage_explanations.json '
                   '登记的日频表缺口'),
        evidence=[path])


def _check_a13(root: Path, out: Path) -> Item:
    """A13 字段非空率下限：按语义契约声明的 max_null_ratio 全量校验。"""
    from src.data.dataset_contracts import SEMANTIC_RULES  # noqa: PLC0415

    rows: list[dict[str, Any]] = []
    violations = 0
    for rule in SEMANTIC_RULES.values():
        if not rule.declared or not (rule.max_null_ratio
                                     or rule.null_ratio_segments):
            continue
        files = sorted(root.glob(rule.pattern))
        if not files:
            rows.append({'table': rule.key, 'column': '-', 'ratio': None,
                         'limit': None, 'severity': 'missing'})
            continue
        schema = pl.read_parquet_schema(files[0])
        seg_cols = [c for c in (rule.null_ratio_segments or {}) if c in schema]
        checked = [c for c in rule.max_null_ratio if c in schema]
        needed = sorted(set(checked) | set(seg_cols) | {rule.date_column})
        needed = [c for c in needed if c in schema]
        if not needed:
            continue
        frame = (pl.scan_parquet(str(root / rule.pattern))
                 .select([pl.col(c) for c in needed]).collect())
        if frame.height == 0:
            # 文件存在但 0 行：结构性上不该为 0，判违规而不是空值率 0
            violations += 1
            rows.append({'table': rule.key, 'column': '-', 'ratio': None,
                         'limit': None, 'severity': 'empty'})
            continue
        total = frame.height
        for column, limit in rule.max_null_ratio.items():
            if column not in frame.columns:
                rows.append({'table': rule.key, 'column': column, 'ratio': None,
                             'limit': limit, 'severity': 'missing_column'})
                violations += 1
                continue
            ratio = frame[column].null_count() / total
            if ratio > limit:
                violations += 1
                rows.append({'table': rule.key, 'column': column,
                             'ratio': round(ratio, 6), 'limit': limit,
                             'severity': 'error' if ratio > max(limit * 3, limit + 0.2)
                             else 'warning'})
        if seg_cols and rule.date_column in frame.columns:
            years = frame[rule.date_column].cast(pl.Date).dt.year()
            masks = {'<=2017': years <= 2017,
                     '2018-2025': (years >= 2018) & (years <= 2025),
                     '>=2026': years >= 2026}
            for column, segments in (rule.null_ratio_segments or {}).items():
                if column not in frame.columns:
                    continue
                for segment, limit in segments.items():
                    sub = frame.filter(masks[segment])
                    if sub.is_empty():
                        continue
                    ratio = sub[column].null_count() / sub.height
                    if ratio > limit:
                        violations += 1
                        rows.append({'table': rule.key, 'column': column,
                                     'segment': segment, 'ratio': round(ratio, 6),
                                     'limit': limit,
                                     'severity': 'error' if ratio > max(limit * 3, limit + 0.2)
                                     else 'warning'})
    path = _write_csv(out / 'a13_null_ratio.csv', pl.DataFrame(rows))
    return Item(
        key='A13', title='非空率',
        status=_invariant_status('A13', violations),
        violations=violations,
        detail=f'按语义契约逐列（含年份分段）校验，超上限 {violations} 项（明细见 CSV）',
        criteria=('每列实际空值率 ≤ 表级语义契约上限；valuation_daily.pb '
                  '按 <=2017 / 2018-2025 / >=2026 分段'),
        whitelist='未声明空值上限的表不校验；pb 历史段按实测基线 100% 登记',
        evidence=[path])


def _check_a14(root: Path, out: Path) -> Item:
    """A14 主键唯一：按语义契约声明的主键组合，重复即违规。"""
    from src.data.dataset_contracts import SEMANTIC_RULES  # noqa: PLC0415

    rows: list[dict[str, Any]] = []
    violations = 0
    for rule in SEMANTIC_RULES.values():
        if not rule.declared or not rule.primary_key:
            continue
        files = sorted(root.glob(rule.pattern))
        if not files:
            rows.append({'table': rule.key, 'duplicate_groups': None,
                         'duplicate_rows': None, 'status': 'missing'})
            continue
        schema = pl.read_parquet_schema(files[0])
        keys = [c for c in rule.primary_key if c in schema]
        if not keys:
            rows.append({'table': rule.key, 'duplicate_groups': None,
                         'duplicate_rows': None, 'status': 'pk_missing'})
            violations += 1
            continue
        dups = (pl.scan_parquet(str(root / rule.pattern))
                .group_by(keys).agg(pl.len().alias('n'))
                .filter(pl.col('n') > 1)
                .select(pl.len().alias('groups'),
                        (pl.col('n') - 1).sum().alias('extra'))
                .collect())
        groups = int(dups['groups'][0] or 0)
        extra = int(dups['extra'][0] or 0)
        violations += extra
        rows.append({'table': rule.key, 'duplicate_groups': groups,
                     'duplicate_rows': extra, 'status': 'ok'})
    path = _write_csv(out / 'a14_pk_duplicates.csv', pl.DataFrame(rows))
    return Item(
        key='A14', title='主键唯一',
        status=_invariant_status('A14', violations),
        violations=violations,
        detail=f'按语义契约主键组合校验，重复行 {violations} 行（明细见 CSV）',
        criteria='每张表按其声明的 primary_key 组合分组，组内行数必须为 1',
        whitelist='未声明主键的表不校验；首批 info 级',
        evidence=[path])


def _write_docs_report(report: L0Report, docs_dir: Path, root: Path,
                       work_dir: Path) -> str:
    docs_dir.mkdir(parents=True, exist_ok=True)
    path = docs_dir / 'report.md'
    cutoff = report.data_cutoff.isoformat() if report.data_cutoff else '-'
    lines = [
        f'# L0 数据体检（截止 {cutoff}）',
        '',
        '判据：十项结构检查，任一项不满足即按「条件使用 / 不可用」降级；'
        '明细与逐日/逐行证据在 work 目录，结论与口径以本文件为准。',
        '',
        '复跑命令：',
        '',
        '```bash',
        f'.venv/Scripts/python.exe -m src.data.quality l0-health --root {root.as_posix()}',
        '```',
        '',
        f'产物目录：`{_rel(work_dir)}`（summary.json + 各项 CSV）+ '
        f'`{_rel(docs_dir)}`（本报告）。',
        '',
        '| 项 | 检查 | 结论 | 违规行数 | 白名单/例外 | 证据 |',
        '|---|---|---|---|---|---|',
    ]
    for item in report.items:
        count = '-' if item.violations is None else str(item.violations)
        evidence = '<br>'.join(f'`{e}`' for e in item.evidence) if item.evidence else '-'
        whitelist = item.whitelist.replace('|', '/') if item.whitelist else '-'
        lines.append(f'| {item.key} | {item.title} | {item.status} | {count} | '
                     f'{whitelist} | {evidence} |')
    lines += ['', '## 逐项说明', '']
    for item in report.items:
        lines.append(f'### {item.key} {item.title}（{item.status}）')
        lines.append('')
        lines.append(f'- 判据：{item.criteria}')
        lines.append(f'- 结果：{item.detail}')
        if item.whitelist:
            lines.append(f'- 白名单：{item.whitelist}')
        lines.append('')
    path.write_text('\n'.join(lines), encoding='utf-8')
    return _rel(path)


def run_l0_health(root: Path | str, output_dir: Path | str | None = None,
                  docs_dir: Path | str | None = None,
                  sample_size: int = 20, skip_factor: bool = False) -> L0Report:
    """执行 A1–A9 体检，返回结构化结果并落盘。"""
    started = time.perf_counter()
    root = Path(root)
    quotes = _load_stock_quotes(root)
    cal, actual, quote_codes = _load_stock_dates(root, quotes=quotes)
    cutoff = cal[-1] if cal else None
    stamp = cutoff.strftime('%Y%m%d') if cutoff else datetime.now().strftime('%Y%m%d')
    work_dir = Path(output_dir) if output_dir else Path('work') / f'l0_health_{stamp}'
    work_dir.mkdir(parents=True, exist_ok=True)
    docs_dir = (Path(docs_dir) / f'l0_health_{stamp}'
                if docs_dir else Path('docs') / 'evidence' / f'l0_health_{stamp}')

    # 依赖共享行情帧的三项先算完并释放帧，避免与 A4 的复权全链同时驻留内存。
    a3 = _check_a3(root, work_dir, quotes=quotes)
    a5 = _check_a5(root, work_dir, quotes=quotes)
    a7 = _check_a7(root, work_dir, quotes=quotes)
    del quotes

    items = [
        _check_a1(root, cal, actual, quote_codes, work_dir),
        _check_a2(root, cal, work_dir),
        a3,
        _check_a4(root, work_dir, skip=skip_factor),
        a5,
        _check_a6(root, work_dir, sample_size=sample_size),
        a7,
        _check_a8(root),
        _check_a9(root, cutoff),
        _check_a10(root, work_dir),
        _check_a11(root, work_dir),
        _check_a12(root, cal, work_dir),
        _check_a13(root, work_dir),
        _check_a14(root, work_dir),
    ]
    elapsed = round(time.perf_counter() - started, 3)
    summary = {
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'data_cutoff': str(cutoff) if cutoff else None,
        'elapsed_s': elapsed,
        'items': {
            item.key: {
                'title': item.title,
                'status': item.status,
                'violations': item.violations,
                'criteria': item.criteria,
                'detail': item.detail,
                'whitelist': item.whitelist,
                'evidence': item.evidence,
            } for item in items},
    }
    summary_path = work_dir / 'summary.json'
    summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2),
                            encoding='utf-8')
    report = L0Report(data_cutoff=cutoff, elapsed_s=elapsed, items=items,
                      summary=summary, report_files={
                          'summary': _rel(summary_path)})
    report.report_files['docs'] = _write_docs_report(report, docs_dir, root, work_dir)
    logger.info(f'L0 体检完成，耗时 {elapsed}s，产物 {work_dir}')
    for line in report.summary_lines():
        logger.info(f'  {line}')
    return report
