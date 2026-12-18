#!/usr/bin/env python3

"""全 A 股财务三表 + 日频估值的本地采集器（akshare / 东方财富）。

设计要点：
- 三表主体走「按报告期」的全市场批量接口，一页 5,000+ 行、单期 6~8 秒；
- 批量接口的「公告日期」实测是**数据更新日**而非首次公告日，不能用于点时。
  另用东方财富原始 ``RPT_LICO_FN_CPD`` 接口按报告期取 ``NOTICE_DATE``（真公告日），
  缺失时退化为**法定披露截止日**（季报 4/30、半年报 8/31、三季报 10/31、
  年报次年 4/30），保证不会提前可见；
- 北交所无批量利润表/现金流量表，按单票 ``stock_profit_sheet_by_report_em`` /
  ``stock_cash_flow_sheet_by_report_em`` 拉取；资产负债表有 ``stock_zcfz_bj_em``；
- 估值默认走东方财富 datacenter ``RPT_VALUEANALYSIS_DET`` **按交易日批量**（单页
  可取全市场，日增量与区间回补都走它）；``stock_value_em`` 单票日频保留为兜底
  （单票补数、批量缺票时用），原线程池 + 全局限速不变；
- 公告日映射落单表 ``meta/financials/ann_date_map.parquet``（键 ``(period, symbol)``），
  逐报告期增量 upsert。该表**只是 2010+ 的公告日采集缓存**，不是三表公告日的
  唯一来源：1990–2009 段的公告日只存在于三表自身的 ``ann_date`` 列，本表对
  pre-2010 零覆盖（见 ``store.py`` 模块文档的 G-090 说明）；
- 幂等 + 断点续跑：每期/每票先落 ``parts`` 分片，``progress.json`` 记进度，
  失败写 ``failed.csv``；重跑只补缺口。
"""

from __future__ import annotations

import csv
import json
import math
import threading
import time
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl
import requests
from loguru import logger

import src.data.financials.store as store
from src.data.atomic_write import write_parquet_atomic, write_text_atomic
from src.data.rate_limit import RateLimiter
from src.data.trading_calendar import trading_dates

EM_DATACENTER_URL = 'https://datacenter-web.eastmoney.com/api/data/v1/get'
REPORT_NAME_YJBB = 'RPT_LICO_FN_CPD'
#: 估值批量报表（与 akshare ``stock_value_em`` 同源），按交易日一页取全市场
REPORT_NAME_VALUEANALYSIS = 'RPT_VALUEANALYSIS_DET'
VALUE_BATCH_PAGE_SIZE = 10000
VALUE_BATCH_SOURCE = 'eastmoney:RPT_VALUEANALYSIS_DET'
#: 只请求落表需要的列，裁剪响应体积（全列 3.2MB → 9 列约 1.3MB）
VALUE_BATCH_COLUMNS: tuple[str, ...] = (
    'SECUCODE', 'TRADE_DATE', 'CLOSE_PRICE', 'PE_TTM', 'PE_LAR',
    'PB_MRQ', 'PS_TTM', 'TOTAL_MARKET_CAP', 'NOTLIMITED_MARKETCAP_A',
)
#: 批量报表英文字段 → 事实表列（``SECUCODE`` / ``TRADE_DATE`` 单独处理）
_VALUE_BATCH_MAPPING: dict[str, str] = {
    'CLOSE_PRICE': 'close',
    'PE_TTM': 'pe',
    'PE_LAR': 'pe_static',
    'PB_MRQ': 'pb',
    'PS_TTM': 'ps',
    'TOTAL_MARKET_CAP': 'total_mv',
    'NOTLIMITED_MARKETCAP_A': 'circ_mv',
}

# 批量接口中文列 → 事实表列
_BULK_MAPPINGS: dict[str, dict[str, str]] = {
    'income': {
        '营业总收入': 'revenue',
        '营业总收入同比': 'revenue_yoy',
        '营业总支出-营业支出': 'operating_cost',
        '营业总支出-销售费用': 'selling_expense',
        '营业总支出-管理费用': 'admin_expense',
        '营业总支出-财务费用': 'finance_expense',
        '营业利润': 'operate_profit',
        '利润总额': 'total_profit',
        '净利润': 'net_profit',
        '净利润同比': 'net_profit_yoy',
    },
    'balance': {
        '资产-货币资金': 'monetary_funds',
        '资产-应收账款': 'accounts_receivable',
        '资产-存货': 'inventory',
        '资产-总资产': 'total_assets',
        '资产-总资产同比': 'total_assets_yoy',
        '负债-应付账款': 'accounts_payable',
        '负债-预收账款': 'advance_receipts',
        '负债-总负债': 'total_liab',
        '负债-总负债同比': 'total_liab_yoy',
        '资产负债率': 'debt_ratio',
        '股东权益合计': 'total_equity',
    },
    'cashflow': {
        '净现金流-净现金流': 'net_cash_flow',
        '净现金流-同比增长': 'net_cash_flow_yoy',
        '经营性现金流-现金流量净额': 'operating_cf',
        '投资性现金流-现金流量净额': 'investing_cf',
        '融资性现金流-现金流量净额': 'financing_cf',
    },
}

def _akshare() -> Any:
    """惰性导入 akshare（可选数据源依赖）。

    akshare 只在真正采集财务/估值数据时加载，避免整条推荐链路把可选数据源
    变成导入期强依赖；缺失时给出明确安装提示而不是裸 ImportError。
    """
    try:
        import akshare as ak_module
    except ImportError as exc:
        raise ImportError(
            '财务数据采集需要可选依赖 akshare，请先安装：pip install akshare'
        ) from exc
    return ak_module


def _bulk_fetcher(name: str) -> Callable[..., Any]:
    """按函数名惰性绑定 akshare 批量接口，避免模块导入期加载 akshare。"""
    def _fetch(**kwargs: Any) -> Any:
        return getattr(_akshare(), name)(**kwargs)
    _fetch.__name__ = name
    return _fetch


_BULK_FUNCS: dict[str, Callable[..., Any]] = {
    'income': _bulk_fetcher('stock_lrb_em'),
    'balance': _bulk_fetcher('stock_zcfz_em'),
    'cashflow': _bulk_fetcher('stock_xjll_em'),
}

_BULK_SOURCES = {
    'income': 'akshare:stock_lrb_em',
    'balance': 'akshare:stock_zcfz_em',
    'cashflow': 'akshare:stock_xjll_em',
}

_VALUATION_MAPPING: dict[str, str] = {
    '数据日期': 'trade_date',
    '当日收盘价': 'close',
    'PE(TTM)': 'pe',
    'PE(静)': 'pe_static',
    '市净率': 'pb',
    '市销率': 'ps',
    '总市值': 'total_mv',
    '流通市值': 'circ_mv',
}


def fetch_valuation_frame(ts_code: str) -> Any:
    """单票日频估值的唯一取数入口（全市场采集与单票补数共用）。

    akshare 1.20.x 的 ``stock_value_em`` 只有 ``symbol`` 一个入参，且要 6 位
    纯数字代码，不接受 ``ts_code``；带交易所后缀的代码必须先剥后缀再传。
    """
    return _akshare().stock_value_em(symbol=ts_code.split('.')[0])


def fetch_valuation_page(day: date, page: int = 1,
                         page_size: int = VALUE_BATCH_PAGE_SIZE) -> dict[str, Any]:
    """按交易日取一页估值（东方财富 ``RPT_VALUEANALYSIS_DET``）。

    非交易日或越界页返回 ``success=false`` + 「返回数据为空」，这里统一折算成
    空页（``success=True`` + 空 ``data``），交由调用方按空日处理，不触发重试。
    """
    params = {
        'reportName': REPORT_NAME_VALUEANALYSIS,
        'columns': ','.join(VALUE_BATCH_COLUMNS),
        'filter': f"(TRADE_DATE='{day.isoformat()}')",
        'pageSize': str(page_size),
        'pageNumber': str(page),
        'sortColumns': 'TRADE_DATE',
        'source': 'WEB',
        'client': 'WEB',
    }
    resp = requests.get(EM_DATACENTER_URL, params=params, timeout=30)
    resp.raise_for_status()
    payload = resp.json()
    if payload.get('success'):
        return payload
    message = str(payload.get('message') or '')
    if '为空' in message:
        return {'success': True, 'result': {'pages': 0, 'data': []}}
    raise RuntimeError(f'东方财富估值接口返回失败: {message or payload}')


@dataclass(frozen=True)
class RetryPolicy:
    """重试策略（默认值与 ``config.data`` 的出厂设置一致）。"""

    max_retries: int = 3
    delay: float = 1.0
    backoff_factor: float = 2.0
    max_delay: float = 10.0


@dataclass
class CollectResult:
    """单次采集的汇总结果（供 CLI 输出）。"""

    section: str
    rows: int = 0
    units: int = 0
    failed: int = 0
    elapsed_s: float = 0.0
    details: dict[str, Any] = field(default_factory=dict)


class FinancialsCollector:
    """财务事实表采集器（幂等、可断点续跑）。"""

    def __init__(self, store_root: Path | str | None = None, *,
                 workers: int = 3, retry: RetryPolicy | None = None,
                 valuation_interval: float = 0.15,
                 request_interval: float = 0.25) -> None:
        self.store_root = Path(store_root) if store_root is not None else store.DEFAULT_STORE_ROOT
        self.workers = max(1, int(workers))
        self.retry = retry or RetryPolicy()
        self._valuation_limiter = RateLimiter(valuation_interval, log_prefix='[financials] 估值')
        self._request_limiter = RateLimiter(request_interval, log_prefix='[financials] 接口')
        self._lock = threading.Lock()
        self._progress_lock = threading.Lock()
        self._progress = self._load_progress()

    # ------------------------------------------------------------------
    # 路径与进度
    # ------------------------------------------------------------------
    @property
    def base_dir(self) -> Path:
        return store.financials_dir(self.store_root)

    @property
    def progress_path(self) -> Path:
        return store.parts_root(self.store_root) / 'progress.json'

    @property
    def failed_path(self) -> Path:
        return store.parts_root(self.store_root) / 'failed.csv'

    def _part_path(self, table: str, name: str) -> Path:
        return store.parts_dir(table, self.store_root) / f'{name}.parquet'

    def _load_progress(self) -> dict[str, Any]:
        path = self.progress_path
        if not path.exists():
            return {'statements': {}, 'ann_dates': [], 'bj_balance': [],
                    'bj_statements': {}, 'valuation': [], 'valuation_ranges': {},
                    'valuation_batch_days': {}, 'updated_at': None}
        try:
            data = json.loads(path.read_text(encoding='utf-8'))
        except (OSError, ValueError) as exc:
            logger.warning(f'[financials] progress.json 读取失败，按空进度重启: {exc}')
            return {'statements': {}, 'ann_dates': [], 'bj_balance': [],
                    'bj_statements': {}, 'valuation': [], 'valuation_ranges': {},
                    'valuation_batch_days': {}, 'updated_at': None}
        data.setdefault('statements', {})
        data.setdefault('ann_dates', [])
        data.setdefault('bj_balance', [])
        data.setdefault('bj_statements', {})
        data.setdefault('valuation', [])
        data.setdefault('valuation_ranges', {})
        data.setdefault('valuation_batch_days', {})
        return data

    def _save_progress(self) -> None:
        with self._progress_lock:
            payload = dict(self._progress)
            payload['updated_at'] = datetime.now().isoformat(timespec='seconds')
            write_text_atomic(
                json.dumps(payload, ensure_ascii=False, indent=2),
                self.progress_path)

    def _mark_done(self, section: str, key: str, sub: str | None = None) -> None:
        """只更新内存进度；落盘由调用方按批触发，避免每票写 JSON。"""
        with self._progress_lock:
            if sub is not None:
                bucket = self._progress.setdefault(section, {}).setdefault(sub, [])
            else:
                bucket = self._progress.setdefault(section, [])
            if key not in bucket:
                bucket.append(key)

    def _record_failure(self, task: str, *, ts_code: str | None = None,
                        period: str | None = None, error: str = '',
                        retries: int = 0, error_type: str = 'Error') -> None:
        row = {
            'time': datetime.now().isoformat(timespec='seconds'),
            'task': task,
            'ts_code': ts_code or '',
            'period': period or '',
            'error_type': error_type,
            'retries': str(retries),
            'message': str(error).replace('\n', ' ')[:500],
        }
        with self._lock:
            self.failed_path.parent.mkdir(parents=True, exist_ok=True)
            exists = self.failed_path.exists()
            with self.failed_path.open('a', encoding='utf-8', newline='') as fh:
                writer = csv.DictWriter(fh, fieldnames=list(row))
                if not exists:
                    writer.writeheader()
                writer.writerow(row)

    # ------------------------------------------------------------------
    # 重试
    # ------------------------------------------------------------------
    @staticmethod
    def _is_retryable(exc: BaseException) -> bool:
        """程序性错误（参数/字段名）不重试，网络与 IO 错误重试。"""
        return not isinstance(exc, (ValueError, KeyError, TypeError, AttributeError))

    def _safe_call(self, task: str, func: Callable[..., Any], *args: Any,
                   ts_code: str | None = None, period: str | None = None,
                   **kwargs: Any) -> tuple[Any | None, str | None, int]:
        """带指数退避的重试；返回 ``(结果, 错误, 重试次数)``。"""
        attempts = 0
        delay = self.retry.delay
        while True:
            try:
                return func(*args, **kwargs), None, attempts
            except Exception as exc:  # noqa: BLE001 - 采集需兜底并落失败清单
                attempts += 1
                if attempts >= self.retry.max_retries or not self._is_retryable(exc):
                    logger.error(f'[financials] {task} 失败（重试 {attempts} 次）: {exc}')
                    self._record_failure(task, ts_code=ts_code, period=period,
                                         error=str(exc), retries=attempts,
                                         error_type=type(exc).__name__)
                    return None, str(exc), attempts
                sleep_for = min(delay, self.retry.max_delay)
                logger.warning(f'[financials] {task} 失败，{sleep_for:.1f}s 后重试 '
                               f'({attempts}/{self.retry.max_retries}): {exc}')
                time.sleep(sleep_for)
                delay *= self.retry.backoff_factor

    # ------------------------------------------------------------------
    # 公告日（真实首次公告日）
    # ------------------------------------------------------------------
    def fetch_ann_date_map(self, period_end: date, *, force: bool = False,
                           ) -> dict[str, tuple[date, date | None, float | None]]:
        """按报告期拉取 ``SECURITY_CODE -> (NOTICE_DATE, UPDATE_DATE, 归母净利润)``。

        先读合并表 ``meta/financials/ann_date_map.parquet``（键 ``(period, symbol)``）
        里该报告期的切片，命中即复用；未命中则分页拉取东方财富接口，再按
        ``(period, symbol)`` 增量 upsert 回同一张表。``force=True`` 时重新拉取
        （用于补齐旧缓存缺失的归母净利润列）。断点仍记在
        ``_staging/financials_parts_<YYYYMMDD>/progress.json`` 的 ``ann_dates``，
        不写回 ``meta/financials/`` 正式层（DG-32）。

        语义边界：本表是 **2010-03-31 起的公告日采集缓存**，不是三表公告日的
        唯一来源；1990–2009 段的公告日只存在于 ``income.parquet`` /
        ``balance.parquet`` / ``cashflow.parquet`` 自身的 ``ann_date`` 列，
        本表对 pre-2010 零覆盖。
        """
        period = period_end.strftime('%Y-%m-%d')
        cached = store.read_ann_date_map(period_end, self.store_root)
        has_parent = 'parent_net_profit' in cached.columns
        # 旧缓存可能缺归母净利润列，此时即使未 force 也要重拉补齐；此外缓存只有
        # 在法定披露截止日之后才算稳定——披露期内首次抓到的非空缓存若直接复用，
        # 后披露公司会永久缺公告日（2026-12-18 同类排查发现）。
        settled = ann_date_cache_settled(period_end, date.today())
        if not force and not cached.is_empty() and has_parent and settled:
            return {
                str(row['symbol']): (
                    row['ann_date'], row['update_date'],
                    row['parent_net_profit'])
                for row in cached.to_dicts()
            }

        if not force and not cached.is_empty() and has_parent and not settled:
            logger.info(f'[financials] {period} 公告日缓存处于披露期内'
                        f'（{cached.height:,} 只），向源端重新确认')

        rows: list[dict[str, Any]] = []
        page = 1
        pages = 1
        while page <= pages:
            def _fetch(p: int = page) -> dict[str, Any]:
                self._request_limiter.wait()
                params = {
                    'reportName': REPORT_NAME_YJBB,
                    'columns': 'SECURITY_CODE,NOTICE_DATE,UPDATE_DATE,PARENT_NETPROFIT',
                    'pageSize': '500',
                    'pageNumber': str(p),
                    'filter': f"(REPORTDATE='{period}')",
                }
                resp = requests.get(EM_DATACENTER_URL, params=params, timeout=20)
                resp.raise_for_status()
                payload = resp.json()
                if not payload.get('success', True):
                    raise RuntimeError(f'东方财富接口返回失败: {payload.get("message")}')
                return payload

            payload, error, _ = self._safe_call(
                'ann_date', _fetch, period=period_end.strftime('%Y%m%d'))
            if payload is None:
                logger.error(f'[financials] {period} 公告日映射拉取失败: {error}')
                return {}
            result = payload.get('result') or {}
            pages = int(result.get('pages') or 1)
            rows.extend(result.get('data') or [])
            page += 1

        if not rows:
            logger.warning(f'[financials] {period} 公告日映射为空')
            return {}

        frame = pl.DataFrame({
            'period': pl.Series([period_end] * len(rows), dtype=pl.Date),
            'symbol': [str(r.get('SECURITY_CODE') or '').zfill(6) for r in rows],
            'ann_date': [store.as_date(r.get('NOTICE_DATE')) for r in rows],
            'update_date': [store.as_date(r.get('UPDATE_DATE')) for r in rows],
            'parent_net_profit': [to_float(r.get('PARENT_NETPROFIT')) for r in rows],
        })
        frame = frame.filter(pl.col('symbol') != '').unique(
            subset=['period', 'symbol'], keep='last').sort('symbol')
        total = store.upsert_ann_date_map(frame, self.store_root)
        self._mark_done('ann_dates', period_end.strftime('%Y%m%d'))
        self._save_progress()
        logger.info(f'[financials] 公告日映射 {period}: {frame.height:,} 只'
                    f'（合并表 {total:,} 行）')
        return {
            str(row['symbol']): (row['ann_date'], row['update_date'],
                                 row['parent_net_profit'])
            for row in frame.to_dicts()
        }

    # ------------------------------------------------------------------
    # 三表（批量）
    # ------------------------------------------------------------------
    def collect_statements(self, periods: Sequence[date],
                           symbols: dict[str, str], *, force: bool = False) -> CollectResult:
        """采集全市场利润表 / 资产负债表 / 现金流量表（不含北交所两张表）。"""
        started = time.perf_counter()
        result = CollectResult(section='statements')
        for period_end in periods:
            period = period_end.strftime('%Y%m%d')
            ann_map = self.fetch_ann_date_map(period_end)
            for table in store.STATEMENTS:
                part = self._part_path(table, period)
                if part.exists() and not force:
                    result.rows += pl.scan_parquet(str(part)).select(pl.len()).collect().item()
                    continue
                func = _BULK_FUNCS[table]
                df, error, retries = self._safe_call(
                    f'{table}:{period}', func, date=period, period=period)
                if df is None:
                    result.failed += 1
                    continue
                try:
                    frame = normalize_bulk_statement(
                        table, df, period_end, ann_map, symbols,
                        source=_BULK_SOURCES[table])
                    self._write_part(table, period, frame)
                    result.rows += frame.height
                    self._mark_done('statements', period, sub=table)
                # 兜底理由：单期结构变化不得中断整轮采集，记失败后继续
                except Exception as exc:  # noqa: BLE001
                    logger.error(f'[financials] {table}:{period} 规范化失败: {exc}')
                    self._record_failure(f'{table}:{period}', period=period,
                                         error=str(exc), retries=retries)
                    result.failed += 1
                result.units += 1
                self._save_progress()
            logger.info(f'[financials] 报告期 {period_end} 三表完成')
        result.elapsed_s = round(time.perf_counter() - started, 2)
        return result

    def collect_bj_balance(self, periods: Sequence[date],
                           symbols: dict[str, str], *, force: bool = False) -> CollectResult:
        """北交所资产负债表（``stock_zcfz_bj_em``，按报告期批量）。"""
        started = time.perf_counter()
        result = CollectResult(section='bj_balance')
        for period_end in periods:
            period = period_end.strftime('%Y%m%d')
            part = self._part_path('balance_bj', period)
            if part.exists() and not force:
                result.rows += pl.scan_parquet(str(part)).select(pl.len()).collect().item()
                continue
            ann_map = self.fetch_ann_date_map(period_end)
            df, error, retries = self._safe_call(
                f'balance_bj:{period}', _akshare().stock_zcfz_bj_em,
                date=period, period=period)
            if df is None:
                result.failed += 1
                continue
            try:
                frame = normalize_bulk_statement(
                    'balance', df, period_end, ann_map, symbols,
                    source='akshare:stock_zcfz_bj_em')
                self._write_part('balance_bj', period, frame)
                result.rows += frame.height
            # 兜底理由：单期失败不阻塞其余报告期
            except Exception as exc:  # noqa: BLE001
                logger.error(f'[financials] 北交所资产负债表 {period} 失败: {exc}')
                self._record_failure(f'balance_bj:{period}', period=period,
                                     error=str(exc), retries=retries)
                result.failed += 1
            result.units += 1
            self._mark_done('bj_balance', period)
            self._save_progress()
        result.elapsed_s = round(time.perf_counter() - started, 2)
        return result

    def collect_bj_statements(self, codes: Sequence[str], *,
                              start_period: date) -> CollectResult:
        """北交所利润表 / 现金流量表（逐票全历史）。"""
        started = time.perf_counter()
        result = CollectResult(section='bj_statements')
        tasks: list[tuple[str, str]] = []
        done_map: dict[str, list[str]] = self._progress.get('bj_statements', {})
        for table in ('income', 'cashflow'):
            done = set(done_map.get(table, []))
            for code in codes:
                if code not in done:
                    tasks.append((table, code))

        funcs = {
            'income': _akshare().stock_profit_sheet_by_report_em,
            'cashflow': _akshare().stock_cash_flow_sheet_by_report_em,
        }

        def _one(table: str, code: str) -> tuple[str, str, pl.DataFrame | None, str | None]:
            symbol = f'BJ{code.split(".")[0]}'
            self._request_limiter.wait()
            df, error, retries = self._safe_call(
                f'{table}_bj', funcs[table], ts_code=code, period='ALL',
                symbol=symbol)
            if df is None:
                return table, code, None, error
            try:
                frame = normalize_bj_statement(table, df, code, start_period)
                return table, code, frame, None
            # 兜底理由：单票字段缺失记失败，不中断整池
            except Exception as exc:  # noqa: BLE001
                self._record_failure(f'{table}_bj', ts_code=code, period='ALL',
                                     error=str(exc), retries=retries)
                from src.data.managers.data_fetcher import record_data_notice  # noqa: PLC0415
                record_data_notice(
                    'financials_bj_normalize', exc,
                    f'北交所单票 {table} 字段归一化失败，该票该表本次不写入',
                    source='financials')
                return table, code, None, str(exc)

        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            futures = [pool.submit(_one, table, code) for table, code in tasks]
            for future in as_completed(futures):
                table, code, frame, error = future.result()
                if frame is None:
                    result.failed += 1
                    continue
                self._write_part(f'{table}_bj', code, frame)
                result.rows += frame.height
                result.units += 1
                self._mark_done('bj_statements', code, sub=table)
                if result.units % 20 == 0:
                    self._save_progress()
        self._save_progress()
        result.elapsed_s = round(time.perf_counter() - started, 2)
        return result

    # ------------------------------------------------------------------
    # 归母净利润回补（批量接口本身不含该列）
    # ------------------------------------------------------------------
    def backfill_parent_net_profit(self, periods: Sequence[date], *,
                                   force: bool = False) -> CollectResult:
        """用东方财富业绩报表接口回补利润表的 ``parent_net_profit``。

        只重写已有分片，不触发整表重采；默认复用 ``ann_date`` 缓存，
        ``force=True`` 时重新拉取。
        """
        started = time.perf_counter()
        result = CollectResult(section='parent_net_profit')
        for period_end in periods:
            period = period_end.strftime('%Y%m%d')
            part = self._part_path('income', period)
            if not part.exists():
                continue
            mapping = self.fetch_ann_date_map(period_end, force=force)
            if not mapping:
                result.failed += 1
                continue
            frame = pl.read_parquet(part)
            # 分片落盘后是 ts_code（如 600519.SH），接口映射键是 6 位 symbol
            if 'ts_code' not in frame.columns:
                continue
            frame = frame.with_columns(
                _parent_expr(pl.col('ts_code').str.split('.').list.first(), mapping)
                .alias('parent_net_profit'))
            self._write_part('income', period, frame)
            result.rows += frame.height
            result.units += 1
            filled = frame['parent_net_profit'].is_not_null().sum()
            logger.info(f'[financials] 回补归母净利润 {period}: '
                        f'{filled:,}/{frame.height:,}')
        self._save_progress()
        result.elapsed_s = round(time.perf_counter() - started, 2)
        return result

    # ------------------------------------------------------------------
    # 日频估值
    # ------------------------------------------------------------------
    def _valuation_resume_state(self, since: date | None, until: date | None,
                                ) -> tuple[str | None, str, set[str]]:
        """返回 ``(区间键, 分片前缀, 已完成代码)``；区间模式下只认同区间的分片。"""
        batch_dir = store.parts_dir('valuation', self.store_root)
        if since is None:
            range_key, prefix = None, 'batch_'
            done = set(self._progress.get('valuation', []))
            source_files = sorted(batch_dir.glob('*.parquet'))
        elif until is None:
            raise ValueError('until 需要与 since 一起使用')
        else:
            range_key = f'{since.isoformat()}_{until.isoformat()}'
            prefix = f'incr_{since:%Y%m%d}_'
            ranges = self._progress.get('valuation_ranges', {})
            if range_key not in ranges:
                # 只保留当前区间的断点桶，避免 progress.json 随时间无限增长；
                # 历史区间的分片本身（incr_YYYYMMDD_*.parquet）仍是可恢复依据
                ranges = {range_key: []}
                self._progress['valuation_ranges'] = ranges
            done = set(ranges.get(range_key, []))
            source_files = sorted(batch_dir.glob(f'{prefix}*.parquet'))
        for path in source_files:
            try:
                done.update(pl.read_parquet(path, columns=['ts_code'])
                            ['ts_code'].unique().to_list())
            except (OSError, pl.exceptions.PolarsError) as exc:
                logger.warning(f'[financials] 估值分片读取失败 {path}: {exc}')
        return range_key, prefix, done

    def _mark_valuation_done(self, code: str, range_key: str | None) -> None:
        if range_key is None:
            self._mark_done('valuation', code)
        else:
            self._mark_done('valuation_ranges', code, sub=range_key)

    def _valuation_local_last_dates(self) -> dict[str, date]:
        """读合并后估值表的每票末根交易日（只读两列），供按码末日跳过使用。

        最终表缺失或读取失败时返回空表（等价于不跳过任何代码，宁可重抓）。
        """
        path = store.table_path('valuation', self.store_root)
        if not path.is_file():
            return {}
        try:
            frame = pl.read_parquet(path, columns=['ts_code', 'trade_date'])
        except (OSError, pl.exceptions.PolarsError) as exc:
            logger.warning(f'[financials] 估值表读取失败，本轮不按末根跳过: {exc}')
            return {}
        if frame.is_empty():
            return {}
        grouped = frame.group_by('ts_code').agg(pl.col('trade_date').max())
        return {str(code): last for code, last in grouped.iter_rows()}

    @staticmethod
    def _clip_valuation(frame: pl.DataFrame, since: date | None,
                        until: date | None) -> pl.DataFrame:
        """区间模式下只保留 ``since <= trade_date <= until``。"""
        if since is None:
            return frame
        clipped = frame.filter(pl.col('trade_date') >= since)
        return clipped if until is None else clipped.filter(pl.col('trade_date') <= until)

    def collect_valuation(self, codes: Sequence[str], *,  # noqa: C901 - 采集分支，拆分需单独成单
                          force: bool = False, batch_size: int = 100,
                          since: date | None = None,
                          until: date | None = None) -> CollectResult:
        """采集单票日频估值（``stock_value_em``），按批写分片。

        两种模式互斥：

        - 默认 / ``force=True``：每票落全历史；``force`` 额外忽略断点重采全部代码；
        - ``since``（可配 ``until``）：区间增量，只落 ``since <= trade_date <= until``
          的行，断点记在 ``progress.json`` 的 ``valuation_ranges`` 下（按区间分桶），
          已补完该区间的代码直接跳过，中断后重跑不会重写全历史。
        """
        if force and since is not None:
            raise ValueError('force（全历史重写）与 since（区间增量）互斥')
        if until is not None and since is None:
            raise ValueError('until 需要与 since 一起使用')
        if since is not None:
            until = until or date.today()
            if since > until:
                raise ValueError(f'since({since}) 不能晚于 until({until})')

        started = time.perf_counter()
        result = CollectResult(section='valuation')
        batch_dir = store.parts_dir('valuation', self.store_root)
        batch_dir.mkdir(parents=True, exist_ok=True)
        range_key, prefix, done = self._valuation_resume_state(since, until)
        existing_batches = len(list(batch_dir.glob(f'{prefix}*.parquet')))
        pending = [c for c in codes if force or c not in done]
        skipped_resume = len(codes) - len(pending)
        skipped_current = 0
        if until is not None and not force and pending:
            # 跳过判据只认「该码末根 == 目标交易日」，不用「最近 N 天」或文件 mtime；
            # 末根落后（含无数据/停牌）的代码照常抓取，避免把缺口永久标完成。
            last_dates = self._valuation_local_last_dates()
            kept: list[str] = []
            for code in pending:
                if last_dates.get(code) == until:
                    skipped_current += 1
                else:
                    kept.append(code)
            pending = kept

        dividends = self._load_dividends()
        buffer: list[pl.DataFrame] = []
        batch_no = existing_batches

        def _one(code: str) -> tuple[str, pl.DataFrame | None, str | None]:
            self._valuation_limiter.wait()
            # 取数参数只有位置参数 code；ts_code 是 _safe_call 的失败记账字段，
            # 不会被转发给 akshare（stock_value_em 只接受 symbol）
            df, error, retries = self._safe_call(
                'valuation', fetch_valuation_frame, code, ts_code=code)
            if df is None:
                return code, None, error
            try:
                frame = normalize_valuation(df, code, dividends)
                return code, self._clip_valuation(frame, since, until), None
            # 兜底理由：单票字段异常记失败，不中断线程池
            except Exception as exc:  # noqa: BLE001
                self._record_failure('valuation', ts_code=code, period='ALL',
                                     error=str(exc), retries=retries)
                from src.data.managers.data_fetcher import record_data_notice  # noqa: PLC0415
                record_data_notice(
                    'financials_valuation_normalize', exc,
                    '估值单票字段归一化失败，该票本次估值不写入',
                    source='financials')
                return code, None, str(exc)

        def _flush() -> None:
            nonlocal buffer, batch_no
            if not buffer:
                return
            frame = pl.concat(buffer, how='vertical_relaxed')
            batch_no += 1
            path = batch_dir / f'{prefix}{batch_no:04d}.parquet'
            write_parquet_atomic(frame, path, compression='zstd', statistics=True)
            logger.info(f'[financials] 估值分片 {path.name}: {frame.height:,} 行')
            buffer = []
            self._save_progress()

        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            futures = [pool.submit(_one, code) for code in pending]
            for future in as_completed(futures):
                code, frame, error = future.result()
                result.units += 1
                if frame is None:
                    result.failed += 1
                    continue
                result.rows += frame.height
                if frame.height:
                    buffer.append(frame)
                self._mark_valuation_done(code, range_key)
                if len(buffer) >= batch_size:
                    _flush()
        _flush()
        self._save_progress()
        result.elapsed_s = round(time.perf_counter() - started, 2)
        result.details['codes'] = len(pending)
        result.details['skipped_current'] = skipped_current
        result.details['skipped_resume'] = skipped_resume
        if range_key is not None:
            result.details['range'] = range_key
        logger.info(f'[financials] 估值本轮实抓 {len(pending)} 只 / 断点跳过 {skipped_resume} 只'
                    f' / 按末日跳过 {skipped_current} 只'
                    + (f'（末根 == {until}）' if until is not None else ''))
        return result

    def _fetch_valuation_day(self, day: date) -> list[dict[str, Any]]:
        """翻页取某一交易日的全市场估值；单页失败抛错，由调用方按日兜底。"""
        rows: list[dict[str, Any]] = []
        page, pages = 1, 1
        while page <= pages:
            self._valuation_limiter.wait()
            payload, error, _ = self._safe_call(
                'valuation_batch', fetch_valuation_page, day, page,
                ts_code=day.isoformat(), period='DAY')
            if payload is None:
                raise RuntimeError(error or '估值分页拉取失败')
            result = payload.get('result') or {}
            pages = int(result.get('pages') or 0)
            rows.extend(result.get('data') or [])
            page += 1
        return rows

    def collect_valuation_by_date(self, *, since: date, until: date,
                                  codes: Sequence[str] | None = None,
                                  force: bool = False) -> CollectResult:
        """按交易日批量采集估值（默认路径），日增量与区间回补共用。

        - 只遍历 ``[since, until]`` 内的**交易日**（本地日历），非交易日不发请求；
        - 每个交易日翻页拉全市场，一页 10,000 行通常一页拿完；
        - 单页失败只记该日失败（``failed.csv`` + 计数），不影响其它交易日；
        - 空日（源端未发布或接口返回「数据为空」）不落分片、不标完成，下次重试；
        - 断点记在 ``progress.json`` 的 ``valuation_batch_days``（按区间分桶），
          中断重跑只补未完成交易日；分片名 ``valdate_<起>_<止>_d<日>.parquet``，
          与逐票模式的 ``incr_*`` / ``batch_*`` 前缀隔离，互不误判断点。
        - ``codes`` 给定时只保留这些标的（与逐票路径只采在市清单保持一致）。
        """
        if since > until:
            raise ValueError(f'since({since}) 不能晚于 until({until})')
        started = time.perf_counter()
        result = CollectResult(section='valuation')
        batch_dir = store.parts_dir('valuation', self.store_root)
        batch_dir.mkdir(parents=True, exist_ok=True)
        range_key = f'{since.isoformat()}_{until.isoformat()}'
        prefix = f'valdate_{since:%Y%m%d}_{until:%Y%m%d}_'
        progress = self._progress.setdefault('valuation_batch_days', {})
        if force:
            progress[range_key] = []
        bucket = progress.setdefault(range_key, [])
        done = set() if force else set(bucket)
        for path in batch_dir.glob(f'{prefix}d*.parquet'):
            stamp = path.stem.rsplit('_d', 1)[-1]
            try:
                done.add(date(int(stamp[:4]), int(stamp[4:6]), int(stamp[6:8])).isoformat())
            except ValueError:
                logger.warning(f'[financials] 估值批量分片名无法解析日期: {path.name}')
        wanted = set(codes) if codes is not None else None
        days = [d for d in trading_dates(since, until, self.store_root)
                if force or d.isoformat() not in done]
        dividends = self._load_dividends()
        divs_long = dividend_snapshot_long(dividends)

        fetched_rows = 0
        failed_days = 0
        empty_days = 0
        for day in days:
            try:
                rows = self._fetch_valuation_day(day)
            # 兜底理由：单日失败（含分页中断）只记失败，不让整轮回补报废
            except (RuntimeError, ValueError, TypeError, KeyError) as exc:
                failed_days += 1
                result.failed += 1
                logger.error(f'[financials] 估值批量 {day} 拉取失败: {exc}')
                continue
            result.units += 1
            frame = normalize_valuation_batch(rows, divs_long)
            if frame.height and wanted is not None:
                frame = frame.filter(pl.col('ts_code').is_in(list(wanted)))
            frame = frame.filter(pl.col('trade_date') == day)
            if frame.is_empty():
                empty_days += 1
                continue
            fetched_rows += frame.height
            path = batch_dir / f'{prefix}d{day:%Y%m%d}.parquet'
            write_parquet_atomic(store.coerce_schema(frame, 'valuation'), path,
                                 compression='zstd', statistics=True)
            bucket.append(day.isoformat())
            self._save_progress()
        self._save_progress()
        result.rows = fetched_rows
        result.elapsed_s = round(time.perf_counter() - started, 2)
        result.details['days'] = len(days)
        result.details['failed_days'] = failed_days
        result.details['empty_days'] = empty_days
        result.details['range'] = range_key
        logger.info(f'[financials] 估值批量 {range_key}: 待补 {len(days)} 个交易日 / '
                    f'成功 {len(days) - failed_days - empty_days} / 空日 {empty_days} / '
                    f'失败 {failed_days} / {fetched_rows:,} 行 / {result.elapsed_s}s')
        return result

    def _write_part(self, table: str, name: str, frame: pl.DataFrame) -> None:
        """原子写分片（自动对齐 schema；空帧也落盘以标记完成）。"""
        aligned = store.coerce_schema(frame, table.split('_')[0])
        path = self._part_path(table, name)
        write_parquet_atomic(aligned, path, compression='zstd', statistics=True)

    def _load_dividends(self) -> dict[str, pl.DataFrame] | None:
        """读取本地分红快照，用于计算股息率（只读，不修改该文件）。

        返回 ``None`` 表示快照整体不可用（此时 ``dv_ratio`` 保持为空，避免把
        「缺数据」误写成 0）；快照可用但某标的无分红记录时由调用方按空表处理，
        股息率记为 0。
        """
        path = Path(self.store_root) / 'factors' / 'stock_dividend.parquet'
        if not path.exists():
            logger.warning(f'[financials] 分红快照不存在，dv_ratio 将为空: {path}')
            return None
        try:
            frame = pl.read_parquet(
                path, columns=['ts_code', 'ex_date', 'cash_div']).filter(
                pl.col('ex_date').is_not_null() & (pl.col('cash_div') > 0))
            return {str(group['ts_code'][0]): group
                    for group in frame.partition_by('ts_code', maintain_order=True)}
        except (OSError, pl.exceptions.PolarsError) as exc:
            logger.warning(f'[financials] 分红快照读取失败，dv_ratio 将为空: {exc}')
            return None

    # ------------------------------------------------------------------
    # 合并
    # ------------------------------------------------------------------
    def merge_all(self) -> dict[str, int]:
        """把全部分片合并为四张最终事实表。"""
        stats: dict[str, int] = {}
        for table in store.STATEMENTS:
            extra = [store.parts_dir(f'{table}_bj', self.store_root)]
            stats[table] = store.merge_parts(table, self.store_root, extra_dirs=extra)
        stats['valuation'] = store.merge_parts('valuation', self.store_root)
        return stats


# ----------------------------------------------------------------------
# 规范化（纯函数，便于单测）
# ----------------------------------------------------------------------
def _statutory_deadline_expr(end: pl.Expr) -> pl.Expr:
    """``statutory_deadline`` 的向量化版本（逐元素语义完全一致，null 进 null 出）。"""
    year = end.dt.year()
    month = end.dt.month()
    return (pl.when(month == 3).then(pl.date(year, 4, 30))
            .when(month == 6).then(pl.date(year, 8, 31))
            .when(month == 9).then(pl.date(year, 10, 31))
            .otherwise(pl.date(year + 1, 4, 30)))


def statutory_deadline(period_end: date) -> date:
    """法定披露截止日（保守可见日）：季报 4/30、半年报 8/31、三季报 10/31。"""
    if period_end.month == 3:
        return date(period_end.year, 4, 30)
    if period_end.month == 6:
        return date(period_end.year, 8, 31)
    if period_end.month == 9:
        return date(period_end.year, 10, 31)
    return date(period_end.year + 1, 4, 30)


ANN_DATE_SETTLE_GRACE_DAYS = 15


def ann_date_cache_settled(period_end: date, today: date) -> bool:
    """公告日映射缓存是否已稳定（法定披露截止日 + 宽限之后）。"""
    return today > statutory_deadline(period_end) + timedelta(
        days=ANN_DATE_SETTLE_GRACE_DAYS)


def infer_ts_code(symbol: str) -> str:
    """把 6 位代码推断成标准 ``ts_code``（兜底用）。"""
    code = str(symbol).zfill(6)
    if code.startswith(('4', '8', '9')):
        return f'{code}.BJ'
    if code.startswith('6'):
        return f'{code}.SH'
    return f'{code}.SZ'


def periods_between(start: date, end: date) -> list[date]:
    """返回 ``[start, end]`` 区间内的所有报告期末（按季）。"""
    period = date(start.year, ((start.month - 1) // 3) * 3 + 3, 1)
    if period.month == 3:
        period = date(period.year, 3, 31)
    elif period.month == 6:
        period = date(period.year, 6, 30)
    elif period.month == 9:
        period = date(period.year, 9, 30)
    else:
        period = date(period.year, 12, 31)
    periods: list[date] = []
    while period <= end:
        periods.append(period)
        if period.month == 12:
            period = date(period.year + 1, 3, 31)
        elif period.month == 3:
            period = date(period.year, 6, 30)
        elif period.month == 6:
            period = date(period.year, 9, 30)
        else:
            period = date(period.year, 12, 31)
    return periods


def to_float(value: Any) -> float | None:
    """把接口返回值转 float（空值/NaN 返回 None）。"""
    if value is None or value == '' or value == '-':
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(number) else number


def normalize_bulk_statement(table: str, df: Any, period_end: date,
                             ann_map: dict[str, tuple[date, date | None, float | None]],
                             symbols: dict[str, str], *, source: str,
                             fetched_at: datetime | None = None) -> pl.DataFrame:
    """把 ``stock_lrb_em`` 等批量返回规范化为事实表 schema。"""
    if df is None or len(df) == 0:
        return pl.DataFrame(schema=store.SCHEMAS[table])
    frame = pl.from_pandas(df)
    if '股票代码' not in frame.columns:
        raise ValueError(f'{table} 批量返回缺少「股票代码」列: {frame.columns}')
    symbol_col = (pl.col('股票代码').cast(pl.Utf8, strict=False)
                  .str.zfill(6))
    exprs: list[pl.Expr] = [
        symbol_col.alias('symbol'),
        pl.col('公告日期').cast(pl.Utf8, strict=False).str.slice(0, 10)
        .str.to_date('%Y-%m-%d', strict=False).alias('_source_ann_date')
        if '公告日期' in frame.columns else pl.lit(None, dtype=pl.Date).alias('_source_ann_date'),
    ]
    for src, dst in _BULK_MAPPINGS[table].items():
        if src in frame.columns:
            exprs.append(pl.col(src).cast(pl.Float64, strict=False).alias(dst))
        else:
            exprs.append(pl.lit(None, dtype=pl.Float64).alias(dst))
    frame = frame.with_columns(exprs)
    frame = frame.with_columns([
        pl.col('symbol').replace_strict(symbols, default=None, return_dtype=pl.Utf8)
        .fill_null(pl.col('symbol').map_elements(infer_ts_code, return_dtype=pl.Utf8))
        .alias('ts_code'),
        pl.lit(period_end).alias('end_date'),
        pl.lit(source).alias('source'),
        pl.lit(fetched_at or datetime.now()).alias('fetched_at'),
    ])
    if table == 'income':
        frame = frame.with_columns(
            (pl.col('revenue') - pl.col('operating_cost')).alias('gross_profit'))
    frame = frame.with_columns(_ann_date_expr(ann_map)).unnest('_ann_info')
    if table == 'income':
        frame = frame.with_columns(
            _parent_expr(pl.col('symbol'), ann_map).alias('parent_net_profit'))
    return store.coerce_schema(frame, table)


def _parent_expr(symbol: pl.Expr,
                 ann_map: dict[str, tuple[date, date | None, float | None]]) -> pl.Expr:
    """``_parent_lookup`` 的向量化版本：按 symbol 字典映射归母净利润，未命中为 null。"""
    mapping = {k: v[2] for k, v in ann_map.items() if v and v[2] is not None}
    if not mapping:
        # 用 when 不带 otherwise 生成与 symbol 等长的全 null 列；pl.lit(None) 在
        # select 中只有 1 行，与原逐行实现（每行 None）的长度不一致
        return pl.when(pl.lit(False)).then(symbol.cast(pl.Float64, strict=False))
    return symbol.cast(pl.Utf8).replace_strict(
        mapping, default=None, return_dtype=pl.Float64)


def _parent_lookup(
        ann_map: dict[str, tuple[date, date | None, float | None]]) -> Callable[[Any], float | None]:
    def _lookup(symbol: Any) -> float | None:
        mapped = ann_map.get(str(symbol)) if symbol is not None else None
        return mapped[2] if mapped else None
    return _lookup


def _ann_date_expr(
        ann_map: dict[str, tuple[date, date | None, float | None]]) -> pl.Expr:
    """按 symbol 取真实公告日，缺失/早于报告期时退化为法定截止日。

    2026-11-24 向量化：与原 ``_ann_lookup`` 逐行语义一致（end_date 为 null 时
    ann_date=null、来源记 statutory_deadline），输出同名 struct 列 ``_ann_info``。
    """
    mapping = {k: v[0] for k, v in ann_map.items() if v and v[0] is not None}
    ann = (pl.col('symbol').cast(pl.Utf8).replace_strict(
        mapping, default=None, return_dtype=pl.Date)
        if mapping else pl.when(pl.lit(False)).then(pl.col('end_date')))
    end = pl.col('end_date')
    use_notice = ann.is_not_null() & end.is_not_null() & (ann >= end)
    ann_date = (pl.when(end.is_null()).then(pl.lit(None, dtype=pl.Date))
                .when(use_notice).then(ann)
                .otherwise(_statutory_deadline_expr(end)))
    source = (pl.when(use_notice).then(pl.lit('em_notice'))
              .otherwise(pl.lit('statutory_deadline')))
    return pl.struct([ann_date.alias('ann_date'),
                      source.alias('ann_date_source')]).alias('_ann_info')

def _ann_lookup(
        ann_map: dict[str, tuple[date, date | None, float | None]]
        ) -> Callable[[Any], dict[str, Any]]:
    def _lookup(payload: dict[str, Any]) -> dict[str, Any]:
        symbol = payload.get('symbol')
        period_end = payload.get('end_date')
        mapped = ann_map.get(str(symbol)) if symbol is not None else None
        ann = mapped[0] if mapped else None
        if period_end is None:
            return {'ann_date': None, 'ann_date_source': 'statutory_deadline'}
        if ann is not None and ann >= period_end:
            return {'ann_date': ann, 'ann_date_source': 'em_notice'}
        return {'ann_date': statutory_deadline(period_end),
                'ann_date_source': 'statutory_deadline'}
    return _lookup


def normalize_bj_statement(table: str, df: Any, ts_code: str,
                           start_period: date,
                           fetched_at: datetime | None = None) -> pl.DataFrame:
    """把北交所单票三表规范化为事实表 schema。"""
    if df is None or len(df) == 0:
        return pl.DataFrame(schema=store.SCHEMAS[table])
    frame = pl.from_pandas(df)
    end_col = 'REPORT_DATE' if 'REPORT_DATE' in frame.columns else None
    if end_col is None:
        raise ValueError(f'{table} 单票返回缺少 REPORT_DATE: {frame.columns}')
    exprs: list[pl.Expr] = [
        pl.col('REPORT_DATE').cast(pl.Utf8, strict=False).str.slice(0, 10)
        .str.to_date('%Y-%m-%d', strict=False).alias('end_date'),
    ]
    if table == 'income':
        mapping = {
            'TOTAL_OPERATE_INCOME': 'revenue',
            'TOTAL_OPERATE_INCOME_YOY': 'revenue_yoy',
            'OPERATE_COST': 'operating_cost',
            'SALE_EXPENSE': 'selling_expense',
            'MANAGE_EXPENSE': 'admin_expense',
            'FINANCE_EXPENSE': 'finance_expense',
            'OPERATE_PROFIT': 'operate_profit',
            'TOTAL_PROFIT': 'total_profit',
            'NETPROFIT': 'net_profit',
            'NETPROFIT_YOY': 'net_profit_yoy',
            'PARENT_NETPROFIT': 'parent_net_profit',
        }
    else:
        mapping = {
            'CCE_ADD': 'net_cash_flow',
            'CCE_ADD_YOY': 'net_cash_flow_yoy',
            'NETCASH_OPERATE': 'operating_cf',
            'NETCASH_INVEST': 'investing_cf',
            'NETCASH_FINANCE': 'financing_cf',
        }
    for src, dst in mapping.items():
        exprs.append(
            pl.col(src).cast(pl.Float64, strict=False).alias(dst)
            if src in frame.columns else pl.lit(None, dtype=pl.Float64).alias(dst))
    frame = frame.with_columns(exprs)
    frame = frame.filter(pl.col('end_date') >= start_period)
    ann_col = (pl.col('NOTICE_DATE').cast(pl.Utf8, strict=False).str.slice(0, 10)
               .str.to_date('%Y-%m-%d', strict=False)
               if 'NOTICE_DATE' in frame.columns else pl.lit(None, dtype=pl.Date))
    frame = frame.with_columns([
        ann_col.alias('_notice'),
        pl.lit(ts_code).alias('ts_code'),
        pl.lit(f'akshare:stock_{"profit" if table == "income" else "cash_flow"}_sheet_by_report_em')
        .alias('source'),
        pl.lit(fetched_at or datetime.now()).alias('fetched_at'),
    ])
    valid = pl.col('_notice').is_not_null() & (pl.col('_notice') >= pl.col('end_date'))
    frame = frame.with_columns(
        pl.when(valid).then(pl.col('_notice'))
        .otherwise(_statutory_deadline_expr(pl.col('end_date')))
        .alias('ann_date'),
        pl.when(valid).then(pl.lit('em_notice')).otherwise(pl.lit('statutory_deadline'))
        .alias('ann_date_source'),
    )
    if table == 'income':
        frame = frame.with_columns(
            (pl.col('revenue') - pl.col('operating_cost')).alias('gross_profit'))
    return store.coerce_schema(frame, table)


def normalize_valuation(df: Any, ts_code: str,
                        dividends: dict[str, pl.DataFrame] | None = None,
                        fetched_at: datetime | None = None) -> pl.DataFrame:
    """把 ``stock_value_em`` 返回规范化为日频估值表（含股息率）。"""
    if df is None or len(df) == 0:
        return pl.DataFrame(schema=store.SCHEMAS['valuation'])
    frame = pl.from_pandas(df)
    if '数据日期' not in frame.columns:
        raise ValueError(f'估值返回缺少「数据日期」: {frame.columns}')
    exprs: list[pl.Expr] = [
        pl.col('数据日期').cast(pl.Utf8, strict=False).str.slice(0, 10)
        .str.to_date('%Y-%m-%d', strict=False).alias('trade_date'),
    ]
    for src, dst in _VALUATION_MAPPING.items():
        if src == '数据日期':
            continue
        exprs.append(
            pl.col(src).cast(pl.Float64, strict=False).alias(dst)
            if src in frame.columns else pl.lit(None, dtype=pl.Float64).alias(dst))
    frame = frame.with_columns(exprs).filter(pl.col('trade_date').is_not_null())
    frame = frame.with_columns([
        pl.lit(ts_code).alias('ts_code'),
        pl.lit('akshare:stock_value_em').alias('source'),
        pl.lit(fetched_at or datetime.now()).alias('fetched_at'),
    ])
    if dividends is None:
        divs = None
    else:
        divs = dividends.get(ts_code)
        if divs is None:
            # 快照可用但该标的无任何分红记录：视为零股息，而不是缺数据
            divs = pl.DataFrame(schema={'ex_date': pl.Date, 'cash_div': pl.Float64})
    frame = _attach_dividend_yield(frame, divs)
    return store.coerce_schema(frame, 'valuation')


def _attach_dividend_yield(frame: pl.DataFrame,
                           divs: pl.DataFrame | None) -> pl.DataFrame:
    """用本地分红快照计算滚动 12 个月股息率（百分数，按除息日计）。

    ``divs=None`` 表示分红快照整体不可用，结果保持为空；``divs`` 为空表表示
    该标的确认无分红记录，股息率记 0；有记录但近 365 天无分红时同样记 0。
    """
    if divs is None:
        return frame.with_columns(pl.lit(None, dtype=pl.Float64).alias('dv_ratio'))
    if divs.is_empty():
        return frame.with_columns(pl.lit(0.0, dtype=pl.Float64).alias('dv_ratio'))
    divs = divs.sort('ex_date').with_columns(
        pl.col('cash_div').cum_sum().alias('_cum_div'))
    left = frame.sort('trade_date')
    left = left.join_asof(
        divs.select([pl.col('ex_date'), pl.col('_cum_div')]).sort('ex_date'),
        left_on='trade_date', right_on='ex_date', strategy='backward')
    left = left.with_columns(
        (pl.col('trade_date') - pl.duration(days=365)).alias('_window_start'))
    left = left.join_asof(
        divs.select([pl.col('ex_date').alias('_window_start'),
                     pl.col('_cum_div').alias('_cum_before')])
        .sort('_window_start'),
        on='_window_start', strategy='backward')
    ratio = ((pl.col('_cum_div') - pl.col('_cum_before').fill_null(0.0))
             / pl.col('close').clip(1e-9) * 100)
    result = left.with_columns(
        pl.when(pl.col('_cum_div').is_not_null()).then(ratio)
        .otherwise(0.0).alias('dv_ratio'))
    return result.select(frame.columns + ['dv_ratio'])


def dividend_snapshot_long(dividends: dict[str, pl.DataFrame] | None,
                           ) -> pl.DataFrame | None:
    """把「代码 → 分红快照」字典摊平成 ``(ts_code, ex_date, cash_div)`` 长表。

    ``None`` 原样返回（表示快照整体不可用）；无任何分红记录的标的直接缺席，
    与逐票路径「按空表记 0」等价（数据集级 join 后取不到累计额即记 0）。
    """
    if dividends is None:
        return None
    frames: list[pl.DataFrame] = []
    for code, group in dividends.items():
        if group is None or group.is_empty():
            continue
        frames.append(group.select(['ex_date', 'cash_div'])
                      .with_columns(pl.lit(str(code)).alias('ts_code')))
    if not frames:
        return pl.DataFrame(schema={'ts_code': pl.Utf8, 'ex_date': pl.Date,
                                    'cash_div': pl.Float64})
    return pl.concat(frames, how='vertical_relaxed').select(
        ['ts_code', 'ex_date', 'cash_div'])


def normalize_valuation_batch(rows: Sequence[dict[str, Any]],
                              dividends_long: pl.DataFrame | None = None,
                              fetched_at: datetime | None = None) -> pl.DataFrame:
    """把 ``RPT_VALUEANALYSIS_DET`` 原始行规范化为日频估值表（含股息率）。

    与逐票 :func:`normalize_valuation` 输出同一张表、同一套列；``divs`` 用
    数据集级 join（:func:`_attach_dividend_yield_dataset`）一次算出，语义与被
    逐票循环调用 :func:`_attach_dividend_yield` 完全等价。
    """
    if not rows:
        return pl.DataFrame(schema=store.SCHEMAS['valuation'])
    raw_codes = [str(r.get('SECUCODE') or '').strip() for r in rows]
    ts_codes = [c if '.' in c else (infer_ts_code(c) if c else '') for c in raw_codes]
    columns: dict[str, pl.Series] = {
        'ts_code': pl.Series(ts_codes, dtype=pl.Utf8),
        'TRADE_DATE': pl.Series([r.get('TRADE_DATE') for r in rows], dtype=pl.Utf8),
    }
    for src, dst in _VALUE_BATCH_MAPPING.items():
        columns[dst] = pl.Series([to_float(r.get(src)) for r in rows], dtype=pl.Float64)
    frame = pl.DataFrame(columns).with_columns(
        pl.col('TRADE_DATE').str.slice(0, 10)
        .str.to_date('%Y-%m-%d', strict=False).alias('trade_date'))
    frame = frame.filter((pl.col('ts_code') != '') & pl.col('trade_date').is_not_null())
    frame = frame.with_columns([
        pl.lit(VALUE_BATCH_SOURCE).alias('source'),
        pl.lit(fetched_at or datetime.now()).alias('fetched_at'),
    ])
    frame = _attach_dividend_yield_dataset(frame, dividends_long)
    return store.coerce_schema(frame, 'valuation')


def _attach_dividend_yield_dataset(frame: pl.DataFrame,
                                   divs_long: pl.DataFrame | None) -> pl.DataFrame:
    """数据集级滚动 12 个月股息率，逐票语义与 :func:`_attach_dividend_yield` 一致。"""
    if divs_long is None:
        return frame.with_columns(pl.lit(None, dtype=pl.Float64).alias('dv_ratio'))
    if divs_long.is_empty():
        return frame.with_columns(pl.lit(0.0, dtype=pl.Float64).alias('dv_ratio'))
    codes = frame['ts_code'].unique().to_list()
    divs = divs_long.filter(pl.col('ts_code').is_in(codes))
    if divs.is_empty():
        return frame.with_columns(pl.lit(0.0, dtype=pl.Float64).alias('dv_ratio'))
    divs = divs.sort(['ts_code', 'ex_date']).with_columns(
        pl.col('cash_div').cum_sum().over('ts_code').alias('_cum_div'))
    left = frame.sort(['ts_code', 'trade_date'])
    left = left.join_asof(
        divs.select(['ts_code', 'ex_date', '_cum_div']).sort(['ts_code', 'ex_date']),
        left_on='trade_date', right_on='ex_date', by='ts_code', strategy='backward')
    left = left.with_columns(
        (pl.col('trade_date') - pl.duration(days=365)).alias('_window_start'))
    left = left.sort(['ts_code', '_window_start']).join_asof(
        divs.select(['ts_code', pl.col('ex_date').alias('_window_start'),
                     pl.col('_cum_div').alias('_cum_before')])
        .sort(['ts_code', '_window_start']),
        on='_window_start', by='ts_code', strategy='backward')
    ratio = ((pl.col('_cum_div') - pl.col('_cum_before').fill_null(0.0))
             / pl.col('close').clip(1e-9) * 100)
    result = left.with_columns(
        pl.when(pl.col('_cum_div').is_not_null()).then(ratio)
        .otherwise(0.0).alias('dv_ratio'))
    return result.select(frame.columns + ['dv_ratio'])
