#!/usr/bin/env python3
"""ETF 份额日表增量维护（tushare ``fund_share``，按交易日补本地末日之后的新行）。

口径：一行 = ETF × 交易日，``fd_share`` 为当日份额（份），契约键 ``etf_share_daily``
（``src/data/dataset_contracts.py``）。只做追加：既有 (ts_code, trade_date) 行一律
不覆盖、不改值；补到的行先按 ETF 池代码集过滤，再与既有表合并后走 ``write_dataset``
受控写入，同一次写入刷新数据集侧车 ``meta/multi_asset/etf_share_daily.manifest.json``
（rows / bytes / sha256 / 日期区间），使 manifest 对账与磁盘一致。

用法::

    python tools/refresh_etf_share_daily.py --end 2026-12-16
    python tools/refresh_etf_share_daily.py --end 2026-12-16 --dry-run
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
SOURCE = 'tushare.fund_share'
#: 单轮最多补的交易日数：正常日更 1~2 天；历史大缺口另开批次，不在日更里扫全表。
MAX_DAYS_PER_RUN = 10
BATCH_SLEEP = 0.4


class CollectError(RuntimeError):
    """采集失败。"""


def _token() -> str:
    """tushare token：环境变量优先（``TS_TOKEN`` / ``TUSHARE_TOKEN``），其次本地 secrets 文件。"""
    for key in ('TS_TOKEN', 'TUSHARE_TOKEN'):
        token = (os.environ.get(key) or '').strip()
        if token:
            return token
    if TOKEN_FILE.is_file():
        token = TOKEN_FILE.read_text(encoding='utf-8').strip()
        if token:
            return token
    raise CollectError('未取到 tushare token：请设置环境变量 TS_TOKEN（或 TUSHARE_TOKEN），'
                       '或写入 .secrets/tushare_token.txt')


def _client(ts_module: Any, token: str,
            cache_writer: Callable[[str], Any] | None = None) -> Any:
    """用 token 直传 ``pro_api`` 构造客户端，不落 ``~/tk.csv`` 缓存。

    tushare 1.4.x 的 ``set_token(token)`` 必然把 token 写到 ``~/tk.csv``，沙箱或权限
    受限时抛 ``PermissionError``，整步 rc=1。故默认不走缓存；若调用方显式给了
    ``cache_writer``，写失败只告警并继续用已取得的 token。
    """
    if cache_writer is not None:
        try:
            cache_writer(token)
        except Exception as exc:  # noqa: BLE001 - 缓存写失败不得阻塞取数
            logger.warning('[etf_share] token 缓存写入失败，改用直传 token：{}', exc)
    return ts_module.pro_api(token)


def _pro() -> Any:
    import tushare as ts  # noqa: PLC0415

    return _client(ts, _token())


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


def sidecar_rel() -> str:
    """数据集侧车相对路径：``<pattern>`` 换后缀为 ``.manifest.json``。"""
    return Path(contract_for_key('etf_share_daily').pattern).with_suffix(
        '.manifest.json').as_posix()


def write_sidecar(root: Path) -> dict[str, Any]:
    """按磁盘实测写数据集侧车（表统计 + 日期区间），返回侧车内容。"""
    contract = contract_for_key('etf_share_daily')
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
        'producer': 'tools/refresh_etf_share_daily.py',
        'built_at': datetime.now().isoformat(timespec='seconds'),
        'rows': int(stats['rows']),
        'bytes': path.stat().st_size,
        'sha256': sha256_file(path),
        'date_range': [str(stats['min_date']), str(stats['max_date'])],
        'columns': list(contract.columns),
    }
    write_text_atomic(json.dumps(payload, ensure_ascii=False, indent=2),
                      root / sidecar_rel())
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


def _normalise(raw: Any, codes: set[str]) -> pl.DataFrame:
    frame = pl.from_pandas(raw) if not isinstance(raw, pl.DataFrame) else raw
    if frame.height == 0:
        return frame
    frame = (frame.with_columns(pl.col('trade_date').cast(pl.Utf8).str.strptime(
                  pl.Date, '%Y%m%d', strict=False).alias('trade_date'))
             .filter(pl.col('ts_code').is_in(sorted(codes)))
             .with_columns(pl.col('fd_share').cast(pl.Float64),
                           pl.lit(SOURCE).alias('source'))
             .select(['ts_code', 'trade_date', 'fd_share', 'fund_type',
                      'market', 'source'])
             .filter(pl.col('trade_date').is_not_null()))
    return frame


def merge_new(existing: pl.DataFrame, fetched: list[pl.DataFrame]) -> pl.DataFrame:
    """只追加既有表里没有的 (ts_code, trade_date) 行，既有值一律不改。"""
    cols = ['ts_code', 'trade_date', 'fd_share', 'fund_type', 'market', 'source']
    fresh = [item for item in fetched if item.height]
    if not fresh:
        return existing
    new = pl.concat(fresh).unique(subset=['ts_code', 'trade_date'], keep='last')
    if existing.height:
        new = new.join(existing.select(['ts_code', 'trade_date']),
                       on=['ts_code', 'trade_date'], how='anti')
    if new.height == 0:
        return existing
    merged = pl.concat([existing.select(cols), new.select(cols)])
    return merged.sort(['ts_code', 'trade_date'])


def refresh(root: Path, end: date, *, dry_run: bool = False,
            max_days: int = MAX_DAYS_PER_RUN) -> dict[str, Any]:
    contract = contract_for_key('etf_share_daily')
    path = root / contract.pattern
    existing = (pl.read_parquet(path) if path.is_file()
                else pl.DataFrame(schema=cast('dict[str, Any]', dict(contract.dtypes))))
    pool_path = root / 'meta/multi_asset/etf_pool.parquet'
    if not pool_path.is_file():
        raise CollectError(f'缺少 ETF 池 {pool_path}，先跑 pool 步骤')
    codes = set(pl.read_parquet(pool_path, columns=['ts_code'])['ts_code'].drop_nulls())
    last_raw = existing['trade_date'].max() if existing.height else None
    last = last_raw if isinstance(last_raw, date) else None
    start = (last + timedelta(days=1)) if last else end
    days = _trading_days(root, start, end)[:max_days]
    if dry_run:
        logger.info('[etf_share] dry-run：待补 {} 个交易日 {}', len(days), days[:3])
        return {'days': len(days), 'rows_before': existing.height,
                'max_date_before': str(last) if last else None}
    pro = _pro()
    frames: list[pl.DataFrame] = []
    for day in days:
        raw = _retry(pro.fund_share, trade_date=day.strftime('%Y%m%d'))
        time.sleep(BATCH_SLEEP)
        frame = _normalise(raw, codes) if raw is not None and len(raw) else None
        if frame is not None and frame.height:
            frames.append(frame)
            logger.info('[etf_share] {} 补 {} 行', day, frame.height)
        else:
            logger.info('[etf_share] {} 源端暂无数据（未发布）', day)
    merged = merge_new(existing, frames)
    added = merged.height - existing.height
    if merged.height != existing.height:
        write_dataset('etf_share_daily', merged, root=root,
                      writer='tools/refresh_etf_share_daily.py')
    payload = write_sidecar(root)
    payload.update({'days': len(days), 'rows_before': existing.height,
                    'rows_added': added})
    return payload


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='ETF 份额日表增量维护')
    parser.add_argument('--end', default=date.today().isoformat(), help='目标交易日')
    parser.add_argument('--store-root', default='')
    parser.add_argument('--max-days', type=int, default=MAX_DAYS_PER_RUN)
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args(argv)
    root = Path(args.store_root) if args.store_root else Path(default_store_root())
    try:
        report = refresh(root, date.fromisoformat(args.end), dry_run=args.dry_run,
                         max_days=args.max_days)
    except CollectError as exc:
        logger.error('[etf_share] 失败：{}', exc)
        return 1
    logger.info('[etf_share] {} 行 {}-{}，本次 +{} 行',
                report['rows'], report['date_range'][0], report['date_range'][1],
                report.get('rows_added', 0))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
