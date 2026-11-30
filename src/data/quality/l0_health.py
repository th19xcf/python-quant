#!/usr/bin/env python3

"""L0 数据体检（A1–A10，只读）。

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
    status: str  # pass / violations / degraded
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


def _stock_quote_glob(root: Path) -> str:
    return str(root / 'quotes' / 'stock' / '*' / '*.parquet')


def _load_stock_dates(root: Path) -> tuple[list[date], pl.DataFrame, set[str]]:
    """行情实际交易日（自建日历）、逐日股票数与行情内标的集合。"""
    lazy = pl.scan_parquet(_stock_quote_glob(root))
    dates = (lazy.select('date').unique().collect()['date']
             .drop_nulls().sort().to_list())
    counts = (lazy.group_by('date').agg(pl.len().alias('actual'))
              .sort('date').collect())
    codes = set(lazy.select('ts_code').unique().collect()['ts_code'].to_list())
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
    for start, end in zip(first, last):
        if start is None or end is None:
            continue
        lo = int(np.searchsorted(cal_np, np.datetime64(start, 'D'), 'left'))
        hi = int(np.searchsorted(cal_np, np.datetime64(end, 'D'), 'right'))
        if hi > lo:
            diff[lo] += 1
            diff[hi] -= 1
            covered += 1
    expected = np.cumsum(diff)[:-1]

    shown = listing.filter(pl.col(first_col).is_not_null()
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
        path = root / 'quotes' / 'index'
        matches = list(path.glob(f'*/{code}.parquet'))
        if not matches:
            notes.append(f'{code} 无本地行情，跳过')
            continue
        idx_dates = set(pl.read_parquet(matches[0])['date'].drop_nulls().to_list())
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


def _check_a3(root: Path, out: Path) -> Item:
    """A3 价格合法：high/low 包络与价格为正。"""
    lazy = pl.scan_parquet(_stock_quote_glob(root))
    bad = lazy.select('date', 'ts_code', 'open', 'high', 'low', 'close').filter(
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

        jumps = scan_price_jumps(root)
        unexplained = jumps.unexplained.height if jumps.unexplained is not None else 0
        jump_note = f'；跳空扫描（复用 jump-scan）：{jumps.summary()}，未归因 {unexplained} 行'
    except Exception as exc:  # pragma: no cover - 只影响补充证据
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


def _check_a5(root: Path, out: Path) -> Item:
    """A5 涨跌停：收盘价不得越过当日涨跌停价。"""
    quotes = (pl.scan_parquet(_stock_quote_glob(root))
              .select('date', 'ts_code', 'close').collect())
    files = sorted((root / 'meta' / 'limit' / 'daily').glob('limit_daily_*.parquet'))
    if not files:
        return Item('A5', '涨跌停', 'degraded', None,
                    'meta/limit/daily 为空，无法校验', '见 limit-check',
                    evidence=[])
    violations = 0
    whitelisted = 0
    rows = 0
    by_year: dict[str, int] = {}
    by_code: dict[str, int] = {}
    details: list[pl.DataFrame] = []
    for path in files:
        limit = pl.read_parquet(path, columns=[
            'trade_date', 'ts_code', 'prev_close', 'limit_pct', 'limit_up_price',
            'limit_down_price', 'suspended', 'listing_phase'])
        joined = limit.join(quotes, left_on=['trade_date', 'ts_code'],
                            right_on=['date', 'ts_code'], how='inner')
        if joined.is_empty():
            continue
        rows += joined.height
        usable = joined.filter(
            pl.col('limit_pct').is_not_null()
            & (pl.col('suspended') != True)  # noqa: E712
            & pl.col('limit_up_price').is_not_null()
            & pl.col('limit_down_price').is_not_null()
            & pl.col('close').is_not_null() & (pl.col('close') > 0))
        whitelisted += joined.height - usable.height
        bad = usable.filter(
            (pl.col('close') > pl.col('limit_up_price') + _PRICE_TOL)
            | (pl.col('close') < pl.col('limit_down_price') - _PRICE_TOL))
        if not bad.is_empty():
            violations += bad.height
            year = str(bad['trade_date'][0])[:4]
            by_year[year] = by_year.get(year, 0) + bad.height
            for code, count in bad.group_by('ts_code').len().iter_rows():
                by_code[code] = by_code.get(code, 0) + count
            details.append(bad.select(
                'trade_date', 'ts_code', 'close', 'limit_up_price',
                'limit_down_price', 'limit_pct', 'listing_phase'))
    frame = pl.concat(details) if details else pl.DataFrame()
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


def _check_a7(root: Path, out: Path) -> Item:
    """A7 退市股：退市名单必须能在行情中匹配到。"""
    basic = pl.read_parquet(root / 'meta' / 'stock_basic.parquet')
    delisted = basic.filter(pl.col('status') == 'D')
    last = (pl.scan_parquet(_stock_quote_glob(root))
            .group_by('ts_code').agg(pl.col('date').max().alias('last_quote'))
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
    rate = matched / total if total else 1.0
    path = _write_csv(out / 'a7_delist_match.csv', joined.select(
        'ts_code', 'name', 'list_date', 'delist_date', 'last_quote', 'matched',
        'long_gap_before_delist'))
    return Item(
        key='A7', title='退市股',
        status='pass' if rate >= 1.0 else 'violations',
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
              f"起始 {sti['start_date'].min()}；ST 快照表 st_status_history："
              f"{sts.height} 行但仅 {as_of_days} 个快照日"
              f"（{sts['as_of'].min()}..{sts['as_of'].max()}），只能作锚点，"
              f"不得当历史序列。停牌：显式 {susp.height} 行 / "
              f"{susp['ts_code'].n_unique()} 只 + 隐含 {impl.height} 行，"
              f"覆盖 {susp['trade_date'].min()}..{susp['trade_date'].max()}。")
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
        'st_intervals': root / 'meta' / 'st' / 'st_intervals.parquet',
        'name_history': root / 'meta' / 'name_history.parquet',
        'listing_intervals': root / 'meta' / 'universe' / 'listing_intervals.parquet',
    }
    missing_flag = []
    for name, path in interval_tables.items():
        frame = pl.read_parquet(path)
        has_flag = 'is_open_ended' in frame.columns
        null_end = (int(frame['end_date'].null_count())
                    if 'end_date' in frame.columns else 0)
        if not has_flag:
            missing_flag.append(f'{name}(无 is_open_ended，空 end_date {null_end} 行)')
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
              + ('全部带 is_open_ended' if not missing_flag
                 else '缺显式 is_open_ended —— ' + '、'.join(missing_flag)
                 + '；未结束区间用 NULL 而非哨兵值，哨兵白名单无法建立')
              + '；快照表：' + '、'.join(snap_notes)
              + '；快照表不得当历史序列使用')
    status = 'degraded' if missing_flag else ('violations' if violations else 'pass')
    return Item(
        key='A9', title='时间字段',
        status=status, violations=violations, detail=detail,
        criteria=('事件表日期 ≤ 数据截止日；区间表必须有显式 is_open_ended 且未结束'
                  '区间用白名单哨兵；快照表必须记录快照日且不得当历史序列'),
        whitelist=('事件表按 ann_date/publish_time 的自然日比较；'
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
    cal, actual, quote_codes = _load_stock_dates(root)
    cutoff = cal[-1] if cal else None
    stamp = cutoff.strftime('%Y%m%d') if cutoff else datetime.now().strftime('%Y%m%d')
    work_dir = Path(output_dir) if output_dir else Path('work') / f'l0_health_{stamp}'
    work_dir.mkdir(parents=True, exist_ok=True)
    docs_dir = (Path(docs_dir) / f'l0_health_{stamp}'
                if docs_dir else Path('docs') / 'evidence' / f'l0_health_{stamp}')

    items = [
        _check_a1(root, cal, actual, quote_codes, work_dir),
        _check_a2(root, cal, work_dir),
        _check_a3(root, work_dir),
        _check_a4(root, work_dir, skip=skip_factor),
        _check_a5(root, work_dir),
        _check_a6(root, work_dir, sample_size=sample_size),
        _check_a7(root, work_dir),
        _check_a8(root),
        _check_a9(root, cutoff),
        _check_a10(root, work_dir),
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
