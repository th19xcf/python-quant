#!/usr/bin/env python3
"""指数日估值 / 个股资金流 / 北向资金三张日表增量维护（tushare，按交易日补本地末日之后）。

口径：三张表都是一行 = 标的 × 交易日（北向为一行 = 交易日），契约键分别是
``index_valuation_daily`` / ``stock_moneyflow_daily`` / ``northbound_daily``
（``src/data/dataset_contracts.py``）。只做追加：既有主键行一律不覆盖、不改值；
补到的行与既有表合并后走 ``write_dataset`` 受控写入，同一次写入刷新各自的数据集
侧车 ``<pattern>.manifest.json``（rows / bytes / sha256 / 日期区间），供 manifest 步对账。

源端依据（2026-12-18 实测）：三个接口均支持按交易日取当日全量：
``index_dailybasic``（38 行/日）、``moneyflow``（5,582 行/日）、``moneyflow_hsgt``
（跨日 300 行内）；北向自 2024-08-19 起交易所停止披露净买入，同接口改给当日成交额，
``source`` 按段标注 ``.net_buy`` / ``.turnover``。

用法::

    python tools/refresh_fundflow_valuation_daily.py --end 2026-12-17
    python tools/refresh_fundflow_valuation_daily.py --dataset northbound --end 2026-12-17 --dry-run
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, cast

import polars as pl
from loguru import logger

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.data.atomic_write import write_text_atomic  # noqa: E402
from src.data.dataset_contracts import (  # noqa: E402
    contract_for_key,
    write_dataset,
)
from src.data.local_store.paths import default_store_root  # noqa: E402
from src.utils.hashing import sha256_file  # noqa: E402

TOKEN_FILE = ROOT / '.secrets/tushare_token.txt'
INDEX_SOURCE = 'tushare.index_dailybasic'
MONEYFLOW_SOURCE = 'tushare.moneyflow.classic'
NORTH_SOURCE = 'tushare.moneyflow_hsgt'
NORTH_SOURCE_NET_BUY = f'{NORTH_SOURCE}.net_buy'
NORTH_SOURCE_TURNOVER = f'{NORTH_SOURCE}.turnover'
NORTH_DISCLOSURE_BREAK = date(2024, 8, 19)

DATASETS = ('index_valuation_daily', 'stock_moneyflow_daily', 'northbound_daily')
PRIMARY_KEYS = {
    'index_valuation_daily': ['index_code', 'trade_date'],
    'stock_moneyflow_daily': ['ts_code', 'trade_date'],
    'northbound_daily': ['trade_date'],
}
#: 单轮最多补的交易日数：正常日更 1~2 天；历史大缺口另开批次，不在日更里扫全表。
MAX_DAYS_PER_RUN = 10
BATCH_SLEEP = 0.4
MONEYFLOW_FIELDS = ('ts_code,trade_date,net_mf_amount,net_mf_vol,buy_sm_amount,'
                    'sell_sm_amount,buy_md_amount,sell_md_amount,buy_lg_amount,'
                    'sell_lg_amount,buy_elg_amount,sell_elg_amount')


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

    # tushare 1.4.x 的 set_token(token) 必然把 token 明文写到 ~/tk.csv，该路径不在
    # 仓库内、也可能不可写（个人目录落在受控盘时抛 PermissionError）。直接传 token
    # 给 pro_api 可跳过这次写盘，与 refresh_etf_share_daily.py 的取用方式一致。
    return ts.pro_api(_token())


def _retry(fn: Callable[..., Any], *args: Any, attempts: int = 3,
           **kwargs: Any) -> Any:
    last: Exception | None = None
    for attempt in range(attempts):
        try:
            return fn(*args, **kwargs)
        except Exception as exc:  # noqa: BLE001
            last = exc
            time.sleep(2.0 * (attempt + 1))
    raise CollectError(f'tushare 调用连续失败：{last}')


def sidecar_rel(key: str) -> str:
    return Path(contract_for_key(key).pattern).with_suffix('.manifest.json').as_posix()


def write_sidecar(root: Path, key: str) -> dict[str, Any]:
    contract = contract_for_key(key)
    path = root / contract.pattern
    stats = pl.scan_parquet(str(path)).select(
        pl.len().alias('rows'),
        pl.col(contract.date_column).min().alias('min_date'),
        pl.col(contract.date_column).max().alias('max_date'),
    ).collect().row(0, named=True)
    payload = {
        'dataset': contract.key,
        'label': contract.label,
        'path': contract.pattern,
        'kind': 'dataset_sidecar',
        'producer': 'tools/refresh_fundflow_valuation_daily.py',
        'built_at': datetime.now().isoformat(timespec='seconds'),
        'rows': int(stats['rows']),
        'bytes': path.stat().st_size,
        'sha256': sha256_file(path),
        'date_range': [str(stats['min_date']), str(stats['max_date'])],
        'columns': list(contract.columns),
    }
    write_text_atomic(json.dumps(payload, ensure_ascii=False, indent=2),
                      root / sidecar_rel(key))
    return payload


def _trading_days(root: Path, start: date, end: date) -> list[date]:
    from src.data.trading_calendar import is_trading_day  # noqa: PLC0415

    days: list[date] = []
    cur = start
    while cur <= end:
        if is_trading_day(cur, root):
            days.append(cur)
        cur += timedelta(days=1)
    return days


def _normalise_index(raw: Any, codes: set[str]) -> pl.DataFrame:
    if raw is None or len(raw) == 0:
        return pl.DataFrame()
    return (pl.from_pandas(raw)
            .rename({'ts_code': 'index_code'})
            .with_columns(pl.col('trade_date').cast(pl.Utf8).str.strptime(
                pl.Date, '%Y%m%d', strict=False))
            .filter(pl.col('index_code').is_in(sorted(codes)),
                    pl.col('trade_date').is_not_null())
            .with_columns(pl.col('pe').cast(pl.Float64),
                          pl.col('pe_ttm').cast(pl.Float64),
                          pl.col('pb').cast(pl.Float64),
                          pl.lit(INDEX_SOURCE).alias('source'))
            .select(['index_code', 'trade_date', 'pe', 'pe_ttm', 'pb', 'source']))


def _normalise_moneyflow(raw: Any) -> pl.DataFrame:
    if raw is None or len(raw) == 0:
        return pl.DataFrame()
    amounts = ('buy_sm_amount', 'sell_sm_amount', 'buy_md_amount', 'sell_md_amount',
               'buy_lg_amount', 'sell_lg_amount', 'buy_elg_amount', 'sell_elg_amount')
    return (pl.from_pandas(raw)
            .with_columns(pl.col('trade_date').cast(pl.Utf8).str.strptime(
                pl.Date, '%Y%m%d', strict=False))
            .filter(pl.col('trade_date').is_not_null())
            .with_columns(pl.col('net_mf_amount').cast(pl.Float64),
                          pl.col('net_mf_vol').cast(pl.Float64),
                          *[pl.col(c).cast(pl.Float64) for c in amounts],
                          pl.lit(MONEYFLOW_SOURCE).alias('source'))
            .select(['ts_code', 'trade_date', 'net_mf_amount', 'net_mf_vol',
                     *amounts, 'source']))


def _normalise_north(raw: Any) -> pl.DataFrame:
    if raw is None or len(raw) == 0:
        return pl.DataFrame()
    return (pl.from_pandas(raw)
            .with_columns(pl.col('trade_date').cast(pl.Utf8).str.strptime(
                pl.Date, '%Y%m%d', strict=False))
            .filter(pl.col('trade_date').is_not_null())
            .with_columns(*[pl.col(c).cast(pl.Float64) for c in
                            ('ggt_ss', 'ggt_sz', 'hgt', 'sgt', 'north_money', 'south_money')])
            .with_columns(pl.when(pl.col('trade_date') < NORTH_DISCLOSURE_BREAK)
                          .then(pl.lit(NORTH_SOURCE_NET_BUY))
                          .otherwise(pl.lit(NORTH_SOURCE_TURNOVER)).alias('source'))
            .select(['trade_date', 'ggt_ss', 'ggt_sz', 'hgt', 'sgt',
                     'north_money', 'south_money', 'source']))


def merge_new(key: str, existing: pl.DataFrame,
              frames: list[pl.DataFrame]) -> pl.DataFrame:
    """只追加既有表里没有的主键行，既有值一律不改。"""
    contract = contract_for_key(key)
    cols = list(contract.columns)
    fresh = [item for item in frames if item.height]
    if not fresh:
        return existing
    new = pl.concat(fresh).unique(subset=PRIMARY_KEYS[key], keep='last')
    if existing.height:
        new = new.join(existing.select(PRIMARY_KEYS[key]),
                       on=PRIMARY_KEYS[key], how='anti')
    if new.height == 0:
        return existing
    return pl.concat([existing.select(cols), new.select(cols)]).sort(PRIMARY_KEYS[key])


def _fetch_index(root: Path, pro: Any, existing: pl.DataFrame,
                 days: list[date]) -> list[pl.DataFrame]:
    codes = set(existing['index_code'].drop_nulls()) if existing.height else set()
    if not codes:
        raise CollectError('index_valuation_daily 既有表为空，无法确定指数域')
    frames: list[pl.DataFrame] = []
    for day in days:
        raw = _retry(pro.index_dailybasic, trade_date=day.strftime('%Y%m%d'),
                     fields='ts_code,trade_date,pe,pe_ttm,pb')
        time.sleep(BATCH_SLEEP)
        frame = _normalise_index(raw, codes)
        if frame.height:
            frames.append(frame)
            logger.info('[index_valuation] {} 补 {} 行', day, frame.height)
        else:
            logger.info('[index_valuation] {} 源端暂无数据（未发布）', day)
    return frames


def _fetch_moneyflow(pro: Any, days: list[date]) -> list[pl.DataFrame]:
    frames: list[pl.DataFrame] = []
    for day in days:
        raw = _retry(pro.moneyflow, trade_date=day.strftime('%Y%m%d'),
                     fields=MONEYFLOW_FIELDS)
        time.sleep(BATCH_SLEEP)
        frame = _normalise_moneyflow(raw)
        if frame.height:
            frames.append(frame)
            logger.info('[moneyflow] {} 补 {} 行', day, frame.height)
        else:
            logger.info('[moneyflow] {} 源端暂无数据（未发布）', day)
    return frames


def _fetch_north(pro: Any, days: list[date]) -> list[pl.DataFrame]:
    if not days:
        return []
    raw = _retry(pro.moneyflow_hsgt, start_date=days[0].strftime('%Y%m%d'),
                 end_date=days[-1].strftime('%Y%m%d'))
    frame = _normalise_north(raw)
    logger.info('[northbound] {}~{} 补 {} 行', days[0], days[-1], frame.height)
    return [frame] if frame.height else []


def refresh(root: Path, key: str, end: date, *, dry_run: bool = False,
            max_days: int = MAX_DAYS_PER_RUN) -> dict[str, Any]:
    contract = contract_for_key(key)
    path = root / contract.pattern
    existing = (pl.read_parquet(path) if path.is_file()
                else pl.DataFrame(schema=cast('dict[str, Any]', dict(contract.dtypes))))
    last_raw = existing['trade_date'].max() if existing.height else None
    last = last_raw if isinstance(last_raw, date) else None
    start = (last + timedelta(days=1)) if last else end
    days = _trading_days(root, start, end)[:max_days]
    if dry_run:
        logger.info('[{}] dry-run：待补 {} 个交易日 {}', key, len(days), days[:3])
        return {'dataset': key, 'days': len(days), 'rows_before': existing.height,
                'max_date_before': str(last) if last else None}
    if not days:
        payload = write_sidecar(root, key)
        payload.update({'days': 0, 'rows_before': existing.height, 'rows_added': 0})
        return payload
    pro = _pro()
    if key == 'index_valuation_daily':
        frames = _fetch_index(root, pro, existing, days)
    elif key == 'stock_moneyflow_daily':
        frames = _fetch_moneyflow(pro, days)
    else:
        frames = _fetch_north(pro, days)
    merged = merge_new(key, existing, frames)
    added = merged.height - existing.height
    if added:
        write_dataset(key, merged, root=root,
                      writer='tools/refresh_fundflow_valuation_daily.py')
    payload = write_sidecar(root, key)
    payload.update({'days': len(days), 'rows_before': existing.height, 'rows_added': added})
    return payload


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='指数估值/个股资金流/北向日表增量维护')
    parser.add_argument('--dataset', choices=[*DATASETS, 'all'], default='all')
    parser.add_argument('--end', default=date.today().isoformat(), help='目标交易日')
    parser.add_argument('--store-root', default='')
    parser.add_argument('--max-days', type=int, default=MAX_DAYS_PER_RUN)
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args(argv)
    root = Path(args.store_root) if args.store_root else Path(default_store_root())
    targets = DATASETS if args.dataset == 'all' else (args.dataset,)
    failed: list[str] = []
    for key in targets:
        try:
            report = refresh(root, key, date.fromisoformat(args.end),
                             dry_run=args.dry_run, max_days=args.max_days)
        except CollectError as exc:
            logger.error('[{}] 失败：{}', key, exc)
            failed.append(key)
            continue
        if args.dry_run:
            continue
        logger.info('[{}] {} 行 {}-{}，本次 +{} 行', key, report['rows'],
                    report['date_range'][0], report['date_range'][1],
                    report.get('rows_added', 0))
    return 1 if failed else 0


if __name__ == '__main__':
    raise SystemExit(main())
