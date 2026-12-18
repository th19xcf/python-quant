#!/usr/bin/env python3
# [ONESHOT] 2026-12-15 Tushare 实测可补数据补采（可续跑，token 仅从本地读取）。
r"""外部数据缺口补采：ETF份额 / 分析师预期 / 指数估值日频 / 个股资金流 / 北向资金。

口径与边界见 ``docs/数据缺口可补性评估_Tushare实测_2026-12-15.md``；本脚本只补那一份
评估里判定 B 类（可补、需建适配层）的 5 张表，不碰 C 类（分钟线 / 期权日线）与
D 类（财务 PIT 版本表 / 逐笔 tick / 国债曲线源端替换）。

设计约束：

- token 只从 ``TS_TOKEN`` / ``.secrets/tushare_token.txt`` 读取，不写入代码或数据；
- 每张表按 SINGLE 契约受控写入（``write_dataset``），先写 staging 缓存（断点续跑），
  再合并成正式表；所有口径分段写进 ``source`` 列；
- ``report_rc`` 源端限频 1 次/分钟：按报告日窗口逐段抓，段间强制 sleep 61s，
  ``--max-windows`` 可限制单次运行窗口数，多次运行可续；
- ``moneyflow_hsgt`` 单次最多 300 行：按自然年分段抓再合并；
- 不做一致预期聚合，只落单条原始预测（聚合属研究决策，进 L3 须先预注册）。

用法::

    python tools/_oneshot/collect_external_gaps_20261215.py --dataset etf_share_daily
    python tools/_oneshot/collect_external_gaps_20261215.py --dataset analyst_forecast --max-windows 12
    python tools/_oneshot/collect_external_gaps_20261215.py --dataset all --dry-run
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable

import polars as pl
from loguru import logger

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.data.atomic_write import write_parquet_atomic, write_text_atomic  # noqa: E402
from src.data.dataset_contracts import write_dataset  # noqa: E402

STORE = ROOT / 'data/local_store'
STAGING = ROOT / '_staging/external_gaps_20261215'
TOKEN_FILE = ROOT / '.secrets/tushare_token.txt'

DATASETS = ('etf_share_daily', 'analyst_forecast', 'index_valuation_daily',
            'stock_moneyflow_daily', 'northbound_daily')

# 指数日估值：只收 index_dailybasic 官方有值的宽基；000015.SH/000922.CSI 走既有重建口径。
INDEX_CODES = ('000300.SH', '000905.SH', '000852.SH', '000001.SH',
               '000016.SH', '000688.SH', '399300.SZ')
INDEX_SOURCE = 'tushare.index_dailybasic'
ETF_SOURCE = 'tushare.fund_share'
ANALYST_SOURCE = 'tushare.report_rc'
MONEYFLOW_SOURCE = 'tushare.moneyflow.classic'
NORTH_SOURCE = 'tushare.moneyflow_hsgt'
#: 2024-08-19 起交易所停止披露北向净买入，same API 改给当日成交额；source 按段标注
NORTH_SOURCE_NET_BUY = f'{NORTH_SOURCE}.net_buy'
NORTH_SOURCE_TURNOVER = f'{NORTH_SOURCE}.turnover'
NORTH_DISCLOSURE_BREAK = date(2024, 8, 19)

REPORT_SLEEP = 61.0   # report_rc 限频 1 次/分钟
BATCH_SLEEP = 0.4
START_ALL = date(2010, 1, 1)


class CollectError(RuntimeError):
    """采集失败。"""


def _token() -> str:
    token = (os.environ.get('TS_TOKEN') or '').strip()
    if not token and TOKEN_FILE.is_file():
        token = TOKEN_FILE.read_text(encoding='utf-8').strip()
    if not token:
        raise CollectError('TS_TOKEN 未设置且 .secrets/tushare_token.txt 不存在')
    return token


def _pro() -> Any:
    import tushare as ts  # noqa: PLC0415

    ts.set_token(_token())
    return ts.pro_api()


def _retry(fn: Callable[..., Any], *args: Any,
           attempts: int = 3, **kwargs: Any) -> Any:
    last: Exception | None = None
    for attempt in range(attempts):
        try:
            return fn(*args, **kwargs)
        except Exception as exc:  # noqa: BLE001
            last = exc
            if '频率超限' in str(exc):
                time.sleep(REPORT_SLEEP)
            else:
                time.sleep(2.0 * (attempt + 1))
    raise CollectError(f'tushare 调用连续失败：{last}')


def _to_date(value: Any) -> date:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value.date()
    return datetime.strptime(str(value)[:10], '%Y-%m-%d').date()


def _cache_path(dataset: str, key: str) -> Path:
    return STAGING / dataset / f'{key}.parquet'


def _from_cache(dataset: str, key: str) -> pl.DataFrame | None:
    path = _cache_path(dataset, key)
    return pl.read_parquet(path) if path.is_file() else None


def _to_cache(dataset: str, key: str, frame: pl.DataFrame) -> None:
    path = _cache_path(dataset, key)
    path.parent.mkdir(parents=True, exist_ok=True)
    write_parquet_atomic(frame, path)


def _load_existing(dataset: str) -> pl.DataFrame | None:
    import src.data.dataset_contracts as dc  # noqa: PLC0415

    contract = dc.contract_for_key(dataset)
    path = STORE / contract.pattern
    if not path.is_file():
        return None
    return pl.read_parquet(path)


# ---------------------------------------------------------------------------
# 采集器：各返回符合契约列序的 frame（正式落盘前统一走 write_dataset）
# ---------------------------------------------------------------------------

def collect_etf_share(end: date, dry_run: bool) -> pl.DataFrame:
    cols = ('ts_code', 'trade_date', 'fd_share', 'fund_type', 'market', 'source')
    pool_path = STORE / 'meta/multi_asset/etf_pool.parquet'
    if not pool_path.is_file():
        raise CollectError(f'缺少 ETF 池 {pool_path}，先跑 pool 步骤')
    pool = pl.read_parquet(pool_path, columns=['ts_code'])
    codes = sorted(pool['ts_code'].drop_nulls().unique().to_list())
    if dry_run:
        logger.info('etf_share_daily dry-run：{} 只 ETF，估 1 call/只', len(codes))
        return pl.DataFrame(schema=dict.fromkeys(cols, pl.Utf8))
    pro = _pro()
    frames: list[pl.DataFrame] = []
    for i, code in enumerate(codes, 1):
        cached = _from_cache('etf_share_daily', code)
        if cached is not None:
            frames.append(cached)
            continue
        raw = _retry(pro.fund_share, ts_code=code,
                     start_date=START_ALL.strftime('%Y%m%d'),
                     end_date=end.strftime('%Y%m%d'))
        time.sleep(BATCH_SLEEP)
        if raw is None or len(raw) == 0:
            _to_cache('etf_share_daily', code, pl.DataFrame(schema=dict.fromkeys(cols, pl.Utf8)))
            continue
        frame = (pl.from_pandas(raw)
                 .with_columns(pl.col('trade_date').str.strptime(pl.Date, '%Y%m%d'))
                 .select(['ts_code', 'trade_date', pl.col('fd_share').cast(pl.Float64),
                          'fund_type', 'market'])
                 .with_columns(pl.lit(ETF_SOURCE).alias('source'))
                 .select(list(cols)))
        _to_cache('etf_share_daily', code, frame)
        frames.append(frame)
        if i % 50 == 0:
            logger.info('etf_share_daily {}/{}', i, len(codes))
    if not frames:
        raise CollectError('etf_share_daily 无数据')
    merged = (pl.concat([f for f in frames if f.width == len(cols) and f.height])
              .unique(subset=['ts_code', 'trade_date'], keep='last')
              .filter(pl.col('trade_date') <= end)
              .sort(['ts_code', 'trade_date']))
    return merged


def _report_windows(start: date, end: date, window_days: int) -> list[tuple[date, date]]:
    windows: list[tuple[date, date]] = []
    cur = start
    while cur <= end:
        stop = min(cur + timedelta(days=window_days - 1), end)
        windows.append((cur, stop))
        cur = stop + timedelta(days=1)
    return windows


def collect_analyst_forecast(start: date, end: date, window_days: int,
                             max_windows: int, dry_run: bool) -> pl.DataFrame:
    cols = ('ts_code', 'report_date', 'quarter', 'org_name', 'report_type',
            'eps', 'np', 'roe', 'pe', 'rating', 'source')
    windows = _report_windows(start, end, window_days)
    logger.info('analyst_forecast 共 {} 个窗口，本次最多 {} 个', len(windows), max_windows)
    if dry_run:
        return pl.DataFrame(schema=dict.fromkeys(cols, pl.Utf8))
    pro = _pro()
    frames: list[pl.DataFrame] = []
    ran = 0
    attempted = False
    for win_start, win_end in windows:
        key = f'{win_start:%Y%m%d}_{win_end:%Y%m%d}'
        cached = _from_cache('analyst_forecast', key)
        if cached is not None:
            if cached.height:
                frames.append(cached)
            continue
        if ran >= max_windows:
            logger.info('analyst_forecast 达到 max-windows={}，剩余窗口下次续跑', max_windows)
            break
        if attempted:
            time.sleep(REPORT_SLEEP)
        attempted = True
        try:
            raw = pro.report_rc(
                start_date=win_start.strftime('%Y%m%d'),
                end_date=win_end.strftime('%Y%m%d'),
                fields='ts_code,report_date,quarter,org_name,report_type,eps,np,roe,pe,rating')
        except Exception as exc:  # noqa: BLE001 - 源端限频需优雅停手
            msg = str(exc)
            if '次/天' in msg or '次/分钟' in msg:
                logger.warning('analyst_forecast 源端限频（{}），窗口 {} 未完成；'
                               '已完成窗口已缓存，次日续跑即可', msg, key)
                break
            raise CollectError(f'analyst_forecast 窗口 {key} 失败：{msg}') from exc
        frame = _normalize_report(raw, cols)
        _to_cache('analyst_forecast', key, frame)
        if frame.height:
            frames.append(frame)
        ran += 1
        logger.info('analyst_forecast 窗口 {} 完成 {} 行', key, frame.height)
    if not frames:
        # 日限频 / 窗口未抓到任何数据时，不写空表（空表会污染契约登记与新鲜度判定）；
        # 已完成窗口已落 staging 缓存，次日重跑同命令即可续。
        raise CollectError(
            'analyst_forecast 本次窗口全部未抓到数据（多为 report_rc 限频）；'
            '未写空表，已完成分片已缓存，次日重跑续采')
    merged = (pl.concat([f for f in frames if f.height])
              .unique(subset=['ts_code', 'report_date', 'org_name', 'quarter'], keep='last')
              .sort(['ts_code', 'report_date', 'org_name']))
    return merged


def _normalize_report(raw: Any, cols: tuple[str, ...]) -> pl.DataFrame:
    if raw is None or len(raw) == 0:
        return pl.DataFrame(schema=dict.fromkeys(cols, pl.Utf8))
    frame = (pl.from_pandas(raw)
             .with_columns(pl.col('report_date').str.strptime(pl.Date, '%Y%m%d'))
             .select(['ts_code', 'report_date',
                      pl.col('quarter').cast(pl.Utf8),
                      pl.col('org_name').cast(pl.Utf8),
                      pl.col('report_type').cast(pl.Utf8),
                      pl.col('eps').cast(pl.Float64), pl.col('np').cast(pl.Float64),
                      pl.col('roe').cast(pl.Float64), pl.col('pe').cast(pl.Float64),
                      pl.col('rating').cast(pl.Utf8)])
             .with_columns(pl.lit(ANALYST_SOURCE).alias('source'))
             .select(list(cols)))
    return frame


def collect_index_valuation_daily(end: date, dry_run: bool) -> pl.DataFrame:
    cols = ('index_code', 'trade_date', 'pe', 'pe_ttm', 'pb', 'source')
    if dry_run:
        return pl.DataFrame(schema=dict.fromkeys(cols, pl.Utf8))
    pro = _pro()
    frames: list[pl.DataFrame] = []
    for code in INDEX_CODES:
        raw = _retry(pro.index_dailybasic, ts_code=code,
                     start_date=START_ALL.strftime('%Y%m%d'),
                     end_date=end.strftime('%Y%m%d'),
                     fields='ts_code,trade_date,pe,pe_ttm,pb')
        time.sleep(BATCH_SLEEP)
        if raw is None or len(raw) == 0:
            logger.warning('index_dailybasic 空返回 {}（按设计跳过）', code)
            continue
        frames.append(pl.from_pandas(raw)
                       .rename({'ts_code': 'index_code'})
                       .with_columns(pl.col('trade_date').str.strptime(pl.Date, '%Y%m%d'))
                       .select(['index_code', 'trade_date',
                                pl.col('pe').cast(pl.Float64),
                                pl.col('pe_ttm').cast(pl.Float64),
                                pl.col('pb').cast(pl.Float64)])
                       .with_columns(pl.lit(INDEX_SOURCE).alias('source'))
                       .select(list(cols)))
    if not frames:
        raise CollectError('index_valuation_daily 无数据')
    return (pl.concat(frames).unique(subset=['index_code', 'trade_date'], keep='last')
            .sort(['index_code', 'trade_date']))


def collect_stock_moneyflow(start: date, end: date, dry_run: bool,
                            workers: int = 6) -> pl.DataFrame:
    cols = ('ts_code', 'trade_date', 'net_mf_amount', 'net_mf_vol',
            'buy_sm_amount', 'sell_sm_amount', 'buy_md_amount', 'sell_md_amount',
            'buy_lg_amount', 'sell_lg_amount', 'buy_elg_amount', 'sell_elg_amount',
            'source')
    if dry_run:
        return pl.DataFrame(schema=dict.fromkeys(cols, pl.Utf8))
    # 按标的逐只拉全历史（单只 ~4100 行，一次到位）；从本地个股估值表取标的域。
    val_path = STORE / 'meta/financials/valuation_daily.parquet'
    if not val_path.is_file():
        raise CollectError(f'缺少标的域 {val_path}')
    codes = sorted(pl.read_parquet(val_path, columns=['ts_code'])['ts_code']
                   .drop_nulls().unique().to_list())
    logger.info('stock_moneyflow_daily 标的域 {} 只，workers={}', len(codes), workers)

    def fetch_one(code: str) -> pl.DataFrame | None:
        cached = _from_cache('stock_moneyflow_daily', code)
        if cached is not None:
            return cached if cached.height else None
        try:
            import tushare as ts  # noqa: PLC0415 - 线程内独立 pro_api 客户端
            pro = ts.pro_api(_token())
            raw = _retry(pro.moneyflow, ts_code=code,
                         start_date=start.strftime('%Y%m%d'),
                         end_date=end.strftime('%Y%m%d'))
        except Exception as exc:  # noqa: BLE001 - 单只失败不阻断全表
            logger.warning('stock_moneyflow_daily {} 抓取失败：{}', code, str(exc)[:80])
            return None
        frame = _normalize_moneyflow(raw, cols)
        _to_cache('stock_moneyflow_daily', code, frame)
        return frame if frame.height else None

    frames: list[pl.DataFrame] = []
    done = 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(fetch_one, code): code for code in codes}
        for future in as_completed(futures):
            done += 1
            frame = future.result()
            if frame is not None:
                frames.append(frame)
            if done % 500 == 0:
                logger.info('stock_moneyflow_daily {}/{}', done, len(codes))
    if not frames:
        raise CollectError('stock_moneyflow_daily 无数据')
    return (pl.concat(frames)
            .unique(subset=['ts_code', 'trade_date'], keep='last')
            .filter(pl.col('trade_date') <= end)
            .sort(['ts_code', 'trade_date']))


def _normalize_moneyflow(raw: Any, cols: tuple[str, ...]) -> pl.DataFrame:
    if raw is None or len(raw) == 0:
        return pl.DataFrame(schema=dict.fromkeys(cols, pl.Utf8))
    source_cols = ['buy_sm_amount', 'sell_sm_amount', 'buy_md_amount', 'sell_md_amount',
                   'buy_lg_amount', 'sell_lg_amount', 'buy_elg_amount', 'sell_elg_amount']
    frame = (pl.from_pandas(raw)
             .with_columns(pl.col('trade_date').str.strptime(pl.Date, '%Y%m%d'))
             .select(['ts_code', 'trade_date',
                      pl.col('net_mf_amount').cast(pl.Float64),
                      pl.col('net_mf_vol').cast(pl.Float64),
                      *[pl.col(c).cast(pl.Float64) for c in source_cols]])
             .with_columns(pl.lit(MONEYFLOW_SOURCE).alias('source'))
             .select(list(cols)))
    return frame


def collect_northbound(start: date, end: date, dry_run: bool) -> pl.DataFrame:
    cols = ('trade_date', 'ggt_ss', 'ggt_sz', 'hgt', 'sgt',
            'north_money', 'south_money', 'source')
    if dry_run:
        return pl.DataFrame(schema=dict.fromkeys(cols, pl.Utf8))
    pro = _pro()
    frames: list[pl.DataFrame] = []
    for year in range(start.year, end.year + 1):
        key = str(year)
        cached = _from_cache('northbound_daily', key)
        if cached is not None:
            if cached.height:
                frames.append(cached)
            continue
        lo = max(start, date(year, 1, 1))
        hi = min(end, date(year, 12, 31))
        raw = _retry(pro.moneyflow_hsgt, start_date=lo.strftime('%Y%m%d'),
                     end_date=hi.strftime('%Y%m%d'))
        time.sleep(BATCH_SLEEP)
        frame = _normalize_northbound(raw, cols)
        _to_cache('northbound_daily', key, frame)
        if frame.height:
            frames.append(frame)
        logger.info('northbound_daily {} {} 行', year, frame.height)
    if not frames:
        raise CollectError('northbound_daily 无数据')
    return (pl.concat(frames).unique(subset=['trade_date'], keep='last')
            .sort('trade_date'))


def _normalize_northbound(raw: Any, cols: tuple[str, ...]) -> pl.DataFrame:
    if raw is None or len(raw) == 0:
        return pl.DataFrame(schema=dict.fromkeys(cols, pl.Utf8))
    frame = (pl.from_pandas(raw)
             .with_columns(pl.col('trade_date').str.strptime(pl.Date, '%Y%m%d'))
             .select(['trade_date',
                      *[pl.col(c).cast(pl.Float64) for c in
                        ('ggt_ss', 'ggt_sz', 'hgt', 'sgt', 'north_money', 'south_money')]])
             .with_columns(pl.when(pl.col('trade_date') < NORTH_DISCLOSURE_BREAK)
                           .then(pl.lit(NORTH_SOURCE_NET_BUY))
                           .otherwise(pl.lit(NORTH_SOURCE_TURNOVER)).alias('source'))
             .select(list(cols)))
    return frame


def _write(dataset: str, frame: pl.DataFrame, writer: str) -> dict[str, Any]:
    return write_dataset(dataset, frame, writer=writer,
                         allow_extra_columns=False, sort_by=None)


def _summary(dataset: str, frame: pl.DataFrame) -> str:
    date_col = {
        'etf_share_daily': 'trade_date', 'analyst_forecast': 'report_date',
        'index_valuation_daily': 'trade_date', 'stock_moneyflow_daily': 'trade_date',
        'northbound_daily': 'trade_date',
    }[dataset]
    return (f'{dataset}: {frame.height:,} 行, '
            f'{date_col} {frame[date_col].min()} ~ {frame[date_col].max()}')


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Tushare 可补数据缺口补采')
    parser.add_argument('--dataset', choices=[*DATASETS, 'all'], default='all')
    parser.add_argument('--start', default='2010-01-01', help='起始日（分析师/资金流/北向）')
    parser.add_argument('--end', default=date.today().isoformat())
    parser.add_argument('--window-days', type=int, default=25, help='report_rc 单窗口天数')
    parser.add_argument('--max-windows', type=int, default=12, help='单次运行最多报告日窗口数')
    parser.add_argument('--workers', type=int, default=6, help='moneyflow 并发抓取线程数')
    parser.add_argument('--dry-run', action='store_true', help='只打印规模不抓数')
    parser.add_argument('--allow-standalone', action='store_true',
                        help='显式放行独立写入（记入 standalone_writes.jsonl）')
    parser.add_argument('--standalone-reason', default='外部数据缺口补采（2026-12-15 Tushare 实测 B 类）')
    args = parser.parse_args(argv)

    start = date.fromisoformat(args.start)
    end = date.fromisoformat(args.end)
    targets = DATASETS if args.dataset == 'all' else (args.dataset,)
    registrations: list[dict[str, Any]] = []
    for dataset in targets:
        if dataset == 'etf_share_daily':
            frame = collect_etf_share(end, args.dry_run)
        elif dataset == 'analyst_forecast':
            frame = collect_analyst_forecast(
                start, end, args.window_days, args.max_windows, args.dry_run)
        elif dataset == 'index_valuation_daily':
            frame = collect_index_valuation_daily(end, args.dry_run)
        elif dataset == 'stock_moneyflow_daily':
            frame = collect_stock_moneyflow(start, end, args.dry_run,
                                            workers=args.workers)
        else:
            frame = collect_northbound(start, end, args.dry_run)
        if args.dry_run:
            logger.info('dry-run {}（未落盘）', _summary(dataset, frame))
            continue
        reg = _write(dataset, frame, f'{Path(__file__).name}:{dataset}')
        registrations.append(reg)
        logger.info('已写入 {}', _summary(dataset, frame))
    if registrations:
        report = STAGING / f'backfill_report_{datetime.now():%Y%m%d_%H%M%S}.json'
        report.parent.mkdir(parents=True, exist_ok=True)
        write_text_atomic(json.dumps(registrations, ensure_ascii=False, indent=2), report)
        logger.info('登记回执 {}', report)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
