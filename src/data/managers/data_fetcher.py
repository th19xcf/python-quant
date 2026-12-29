#!/usr/bin/env python3

"""
数据获取模块

负责从多个数据源获取数据，处理数据源优先级和故障转移
"""

import concurrent.futures
import inspect
import multiprocessing
import threading
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, List, Literal, Union, cast

import polars as pl
from loguru import logger

from src.data.data_cache import global_data_cache
from src.data.data_source_health import (
    DataSourceHealthChecker,
    get_global_health_checker,
)
from src.data.local_store import get_local_quote_store, remote_database_enabled
from src.data.local_store import metrics as route_metrics
from src.data.managers.source_worker import call_source, init_worker, warmup
from src.data.quality.quarantine import drop_quarantined
from src.data.tdx_day_parser import build_day_file_path, read_recent_records
from src.utils.code_converter import is_fund_code, is_index_code, parse_code
from src.utils.config import remote_sources_enabled
from src.utils.dataframe_columns import resolve_date_column
from src.utils.dates import as_date
from src.utils.exceptions import DataSourceException
from src.utils.memory_optimizer import MemoryOptimizer
from src.utils.monitoring import global_monitoring_system

# 允许子进程隔离的远程纯网络源（handler 类路径）
# 本地源（TDX）依赖进程内状态，不走子进程；插件源无法保证可重建，也不走。
_PROCESS_ISOLATED_HANDLERS = {
    'src.data.akshare_handler:AkShareHandler',
    'src.data.baostock_handler:BaostockHandler',
}


@dataclass
class _SourceAttempts:
    """单次取数的源尝试记录。

    用于把「全部数据源都故障」与「数据源正常但没有该标的数据」分开：
    后者返回空 DataFrame（业务流程据此提示"无数据"），前者抛结构化异常，
    避免数据源整体不可用时被静默当成"没有数据"。
    """

    attempted: int = 0
    failed: List[str] = field(default_factory=list)
    # 尝试过的源序列（含成功源），用于事后追溯本次命中的是哪个源
    tried: List[str] = field(default_factory=list)
    # 各源失败原因（源名 -> 原因）；空结果不算故障，不登记原因
    reasons: dict[str, str] = field(default_factory=dict)

    def record(self, source_name: str, failed: bool,
               reason: str | None = None) -> None:
        self.attempted += 1
        self.tried.append(source_name)
        if failed:
            self.failed.append(source_name)
            if reason:
                self.reasons[source_name] = reason

    @property
    def all_failed(self) -> bool:
        """全部尝试过的源都报错（而非返回空结果）"""
        return self.attempted > 0 and len(self.failed) == self.attempted



@dataclass(frozen=True)
class StaleNotice:
    """本地列存滞后于源端时的可观测告警。

    ``is_stale`` 判据本身不变（源端末行交易日 > 列存末行交易日），本结构只负责
    把「哪只标的、两边各到哪天、落后多少天」结构化带出来，供 GUI / CLI /
    回测报告直接读取，而不是只写一行日志。
    """

    ts_code: str
    data_type: str
    local_last: date | None
    source_last: date | None
    lag_days: int

    def to_dict(self) -> dict:
        return {
            'ts_code': self.ts_code,
            'data_type': self.data_type,
            'is_stale': True,
            'local_last_trade_date': self.local_last.isoformat() if self.local_last else None,
            'source_last_trade_date': self.source_last.isoformat() if self.source_last else None,
            'lag_days': self.lag_days,
        }


# ---------------------------------------------------------------------------
# 数据层吞错留痕（模块级）
# ---------------------------------------------------------------------------
# 无法拿到 DataFetcher 实例的读取/构建模块在 except 内登记一条 notice：只观测，
# 不返回、不修改任何业务数据。用例层 drain 后并入 data_quality.warnings，既有
# ``degraded = any(severity == 'degraded')`` 自动生效；不设阈值、不计数折算。
_DATA_NOTICES: dict[tuple[str, str], dict[str, Any]] = {}
_DATA_NOTICES_LOCK = threading.Lock()


def record_data_notice(stage: str, exc: BaseException | str, impact: str,
                       *, source: str | None = None) -> None:
    """登记一次被吞掉的异常并写 WARNING；不抛出、不改变调用方返回值。"""
    error = exc if isinstance(exc, str) else f'{type(exc).__name__}: {exc}'
    name = source or stage
    notice = {
        'stage': stage, 'severity': 'degraded', 'impact': impact,
        'error': error, 'source': name,
    }
    with _DATA_NOTICES_LOCK:
        _DATA_NOTICES[(stage, name)] = notice
    logger.warning(
        f'[data-notice] {stage} 降级: {error}',
        **{'stage': stage, 'source': name})


def drain_data_notices() -> list[dict[str, Any]]:
    """取走并清空模块级 notice（供用例层写入 ``data_quality.warnings``）。"""
    with _DATA_NOTICES_LOCK:
        notices = list(_DATA_NOTICES.values())
        _DATA_NOTICES.clear()
    return notices


# ---------------------------------------------------------------------------
# 复权降级（因子全为 1.0）的归类、批量汇总与明细落盘
# ---------------------------------------------------------------------------
# 背景：基金长尾（ETF 中多数无分红）与个股长尾都会出现「请求复权但因子全 1.0」。
# 逐只打 WARNING 会在一次批量里刷出上百条同格式日志，且无法区分「正常无分红」
# 与「分红覆盖不足」。这里改为：单只调用打一条带代码与判定依据的日志；批量调用
# 只打一条汇总，逐只明细落 logs/qfq_degradation_<日期>.csv。

_STORE_ROOT_DEFAULT = None


def _store_root() -> Path:
    """分红覆盖统计用的列存根：统一走中央解析器，不再写死 ``data/local_store``。"""
    global _STORE_ROOT_DEFAULT
    if _STORE_ROOT_DEFAULT is None:
        from src.data.local_store.paths import default_store_root  # noqa: PLC0415

        _STORE_ROOT_DEFAULT = default_store_root()
    return _STORE_ROOT_DEFAULT
# 「该类型多数有分红」的门槛：有分红记录的标的占同类型 ≥ 该比例即视为多数
_QFQ_MAJORITY_THRESHOLD = 0.5
_QFQ_DETAIL_COLUMNS = ('time', 'ts_code', 'kind', 'rows', 'dividend_rows',
                       'type_total', 'type_with_dividend', 'coverage', 'verdict')
_QFQ_FACT_CACHE: dict[str, tuple[float, Any]] = {}
_QFQ_FACT_CACHE_LOCK = threading.Lock()
_QFQ_DEGRADE_STATE = threading.local()


def _cached_parquet_fact(key: str, path: Path, loader: Any) -> Any:
    """按文件 mtime 缓存事实表读取结果（进程内，线程安全）。"""
    try:
        mtime = path.stat().st_mtime
    except OSError:
        return loader()
    with _QFQ_FACT_CACHE_LOCK:
        hit = _QFQ_FACT_CACHE.get(key)
        if hit is not None and hit[0] == mtime:
            return hit[1]
    value = loader()
    with _QFQ_FACT_CACHE_LOCK:
        _QFQ_FACT_CACHE[key] = (mtime, value)
    return value


def _load_dividend_counts(table: str) -> dict[str, int]:
    """分红事件表 → {ts_code: 记录数}；文件缺失时返回空表（不阻断取数）。"""
    path = _store_root() / 'factors' / f'{table}_dividend.parquet'

    def _load() -> dict[str, int]:
        try:
            frame = pl.read_parquet(path, columns=['ts_code'])
        except (OSError, pl.exceptions.PolarsError):
            return {}
        grouped = frame.group_by('ts_code').len()
        return dict(zip(grouped['ts_code'].to_list(), grouped['len'].to_list(), strict=True))

    return _cached_parquet_fact(f'{table}_dividend_counts', path, _load)


def _load_fund_type_map() -> dict[str, str]:
    """fund_basic → {ts_code: fund_type}（ETF / LOF / 分级）。"""
    path = _store_root() / 'meta' / 'fund_basic.parquet'

    def _load() -> dict[str, str]:
        try:
            frame = pl.read_parquet(path, columns=['ts_code', 'fund_type'])
        except (OSError, pl.exceptions.PolarsError):
            return {}
        return dict(zip(frame['ts_code'].to_list(), frame['fund_type'].to_list(), strict=True))

    return _cached_parquet_fact('fund_type_map', path, _load)


def _load_stock_codes() -> set[str]:
    """stock_basic 全量代码（含退市），作为个股分红覆盖的分母。"""
    path = _store_root() / 'meta' / 'stock_basic.parquet'

    def _load() -> set[str]:
        try:
            frame = pl.read_parquet(path, columns=['ts_code'])
        except (OSError, pl.exceptions.PolarsError):
            return set()
        return set(frame['ts_code'].to_list())

    return _cached_parquet_fact('stock_codes', path, _load)


def _load_stock_status_map() -> dict[str, str]:
    """stock_basic → {ts_code: status}；'L' 在市，'D' 退市。"""
    path = _store_root() / 'meta' / 'stock_basic.parquet'

    def _load() -> dict[str, str]:
        try:
            frame = pl.read_parquet(path, columns=['ts_code', 'status'])
        except (OSError, pl.exceptions.PolarsError):
            return {}
        return dict(zip(frame['ts_code'].to_list(), frame['status'].to_list(), strict=True))

    return _cached_parquet_fact('stock_status_map', path, _load)


def _stock_status(code: str) -> str | None:
    """标的在市状态；名录缺失时返回 None（按在市处理，不误判退市）。"""
    return _load_stock_status_map().get(code)


def _delisted_codes(codes: List[str]) -> List[str]:
    """按本地名录筛出退市标的（status != 'L'），名录外的代码不在此列。"""
    status = _load_stock_status_map()
    return [c for c in codes if status.get(c) not in (None, 'L')]


def _load_dividend_ledger() -> dict[str, dict[str, str]]:
    """无分红判定清单 → {ts_code: {status, evidence_source, evidence_date}}。

    清单由 ``tools/build_no_dividend_ledger.py`` 生成，是「确实无分红」的唯一判定出处；
    不覆盖原始分红表与因子表。
    """
    path = _store_root() / 'meta' / 'dividend_status' / 'no_dividend_ledger.parquet'

    def _load() -> dict[str, dict[str, str]]:
        try:
            frame = pl.read_parquet(path, columns=[
                'ts_code', 'status', 'evidence_source', 'evidence_date'])
        except (OSError, pl.exceptions.PolarsError):
            return {}
        return {
            row['ts_code']: {
                'status': row['status'],
                'evidence_source': row['evidence_source'] or '',
                'evidence_date': row['evidence_date'] or '',
            }
            for row in frame.to_dicts()
        }

    return _cached_parquet_fact('dividend_ledger', path, _load)


def _qfq_degradation_facts(code: str) -> dict[str, Any]:
    """标的的分红事实与同类型覆盖参照，供复权降级归类使用。"""
    fund_types = _load_fund_type_map()
    fund_type = fund_types.get(code)
    if fund_type:
        kind = fund_type
        dividend_counts = _load_dividend_counts('fund')
        denominator = {c for c, t in fund_types.items() if t == fund_type}
    else:
        kind = '个股'
        dividend_counts = _load_dividend_counts('stock')
        denominator = _load_stock_codes()
    return {
        'kind': kind,
        'dividend_rows': dividend_counts.get(code, 0),
        'type_total': len(denominator),
        'type_with_dividend': len(denominator & set(dividend_counts)),
    }


def _classify_qfq_degradation(code: str, rows: int, factor_col: str) -> dict[str, Any]:
    """把「因子全 1.0」按判定清单与分红事实归类，并给出级别与可读依据。

    判定清单（``no_dividend_ledger.parquet``）优先：
    * ``confirmed_no_dividend`` → INFO，计入「正常无分红」；
    * ``unconfirmed_coverage`` → WARNING，汇总里单列为「未确认覆盖」；
    * ``local_dividend_missing`` → WARNING，本地分红表缺失但接口有记录。
    清单外的标的按同类型分红覆盖率统计口径兜底。
    """
    facts = _qfq_degradation_facts(code)
    total = facts['type_total']
    with_div = facts['type_with_dividend']
    coverage = (with_div / total) if total else 0.0
    ledger = _load_dividend_ledger().get(code)
    if ledger and ledger['status'] == 'confirmed_no_dividend':
        verdict, level = 'normal', 'INFO'
        reason = (f"清单 confirmed_no_dividend（{ledger['evidence_source']} 明确返回空记录，"
                  f"{ledger['evidence_date']}），属正常无分红")
    elif ledger and ledger['status'] == 'unconfirmed_coverage':
        verdict, level = 'unconfirmed_coverage', 'WARNING'
        reason = ("清单 unconfirmed_coverage：本地分红表无记录且未取得逐只证据，"
                  "无法区分「确实未分红」与「源端未覆盖」")
    elif ledger and ledger['status'] == 'local_dividend_missing':
        verdict, level = 'local_dividend_missing', 'WARNING'
        reason = (f"清单 local_dividend_missing：{ledger['evidence_source']} 有分红记录"
                  f"（{ledger['evidence_date']}），本地分红表与因子均缺失，需补采重建")
    elif facts['dividend_rows'] > 0:
        verdict, level = 'dividend_no_factor', 'WARNING'
        reason = (f"分红表有 {facts['dividend_rows']} 条记录但 {factor_col} 未回填，"
                  "属因子回填缺口，请检查因子重建")
    elif coverage >= _QFQ_MAJORITY_THRESHOLD:
        verdict, level = 'coverage_gap', 'WARNING'
        reason = (f"{facts['kind']} 类型 {total} 只中 {with_div} 只有分红记录"
                  f"（{coverage:.1%}），本只无记录，属分红覆盖不足")
    else:
        verdict, level = 'normal', 'INFO'
        reason = (f"{facts['kind']} 类型 {total} 只中仅 {with_div} 只有分红记录"
                  f"（{coverage:.1%}），该类型普遍无分红，属正常")
    message = (f"[复权降级] {code} {facts['kind']} {factor_col} 全为 1.0（{rows} 行），"
               f"分红表 {facts['dividend_rows']} 条；{reason}；已按未复权价返回")
    return {**facts, 'ts_code': code, 'rows': rows, 'coverage': coverage,
            'verdict': verdict, 'level': level, 'message': message}


class _QfqDegradationCollector:
    """批量场景的降级收集器：一条汇总日志 + 逐只明细落盘。"""

    def __init__(self, log_dir: Path | None = None):
        self.records: list[dict[str, Any]] = []
        self.log_dir = Path(log_dir) if log_dir is not None else None

    def add(self, info: dict[str, Any]) -> None:
        self.records.append(info)

    def flush(self) -> Path | None:
        if not self.records:
            return None
        path = self._write_detail()
        counts = {'normal': 0, 'unconfirmed_coverage': 0, 'coverage_gap': 0,
                  'local_dividend_missing': 0, 'dividend_no_factor': 0}
        kinds: dict[str, int] = {}
        for rec in self.records:
            counts[rec['verdict']] = counts.get(rec['verdict'], 0) + 1
            kinds[rec['kind']] = kinds.get(rec['kind'], 0) + 1
        kind_text = ' / '.join(f'{k} {v}' for k, v in sorted(kinds.items()))
        summary = (f"[复权降级汇总] 本批命中 {len(self.records)} 只"
                   f"（正常无分红 {counts['normal']} / 未确认覆盖 "
                   f"{counts['unconfirmed_coverage']} / 覆盖不足 {counts['coverage_gap']} / "
                   f"本地分红缺失 {counts['local_dividend_missing']} / "
                   f"有分红未回填 {counts['dividend_no_factor']}），按类型：{kind_text}；"
                   f"明细：{path}")
        if any(counts[k] for k in ('unconfirmed_coverage', 'coverage_gap',
                                   'local_dividend_missing', 'dividend_no_factor')):
            logger.warning(summary)
        else:
            logger.info(summary)
        return path

    def _write_detail(self) -> Path:
        import csv

        if self.log_dir is None:
            try:
                from src.utils.config import get_config
                log_dir = Path(get_config().log.file_path).parent
            except Exception:  # noqa: BLE001 - 配置不可用时退回工作目录下的 logs/
                log_dir = Path('logs')
        else:
            log_dir = self.log_dir
        log_dir.mkdir(parents=True, exist_ok=True)
        path = log_dir / f"qfq_degradation_{datetime.now():%Y-%m-%d}.csv"
        is_new = not path.exists()
        with _QFQ_FACT_CACHE_LOCK, path.open('a', encoding='utf-8', newline='') as fh:
            writer = csv.DictWriter(fh, fieldnames=list(_QFQ_DETAIL_COLUMNS))
            if is_new:
                writer.writeheader()
            stamp = datetime.now().isoformat(timespec='seconds')
            for rec in self.records:
                writer.writerow({
                    'time': stamp,
                    'ts_code': rec['ts_code'],
                    'kind': rec['kind'],
                    'rows': rec['rows'],
                    'dividend_rows': rec['dividend_rows'],
                    'type_total': rec['type_total'],
                    'type_with_dividend': rec['type_with_dividend'],
                    'coverage': f"{rec['coverage']:.4f}",
                    'verdict': rec['verdict'],
                })
        return path


@contextmanager
def _qfq_degrade_collection(log_dir: Path | None = None):
    """批量取数期间收集复权降级记录，退出时汇总成一条日志并落明细。"""
    collector = _QfqDegradationCollector(log_dir)
    previous = getattr(_QFQ_DEGRADE_STATE, 'collector', None)
    _QFQ_DEGRADE_STATE.collector = collector
    try:
        yield collector
    finally:
        _QFQ_DEGRADE_STATE.collector = previous
        collector.flush()


class SourceResolutionMixin:
    """多源解析、按优先级串行取数与子进程隔离，由 DataFetcher 继承。"""

    if TYPE_CHECKING:
        # 宿主 DataFetcher 提供的配置、线程池与健康检查接口；此处只做静态声明，
        # 运行时不产生属性（全部由子类 __init__ 定义），仅供 mypy 检查本 mixin。
        config: Any
        source_priorities: dict[str, list[float]]
        _health_checker: DataSourceHealthChecker
        _process_executor: ProcessPoolExecutor | None
        _process_lock: threading.Lock

        def _build_source_call(
            self, source: Any, data_type: str, code: str, start_date: Any,
            end_date: Any, frequency: Any, adjustment_type: Any,
        ) -> tuple[str, dict[str, Any]] | None: ...

        def _get_executor(self) -> ThreadPoolExecutor: ...

        def _fetch_from_source(
            self, source: Any, method_name: str, **kwargs: Any,
        ) -> tuple[bool, Any, str]: ...

        @staticmethod
        def _consume_late_result(future: Any) -> None: ...

        def _get_source_priority(self, source_name: str) -> float: ...

    def _try_source_with_timeout(self, source, data_type, code, start_date, end_date,
                                  frequency, adjustment_type, timeout,
                                  attempts: _SourceAttempts | None = None):
        """调用单个源，带超时。返回 DataFrame 或 None"""
        call = self._build_source_call(source, data_type, code, start_date, end_date,
                                        frequency, adjustment_type)
        if call is None:
            return None
        method_name, kwargs = call
        source_name = getattr(source, 'name', source.__class__.__name__)

        executor = self._get_executor()
        future = executor.submit(self._fetch_from_source, source, method_name, **kwargs)
        future.add_done_callback(self._consume_late_result)
        try:
            success, result, error = future.result(timeout=timeout)
            if success and result is not None and not result.is_empty():
                logger.info(f"从{source_name}成功获取数据",
                            **{"symbol": code, "source": source_name, "rows": result.height})
                if attempts is not None:
                    attempts.record(source_name, failed=False)
                return result
            # 空结果 = 该源正常但没有这只标的的数据，不算故障
            if attempts is not None:
                attempts.record(source_name, failed=bool(error), reason=error or None)
            return None
        except concurrent.futures.TimeoutError:
            logger.warning(f"从{source_name}获取数据超时（{timeout}s）",
                           **{"symbol": code, "source": source_name, "timeout": timeout})
            future.cancel()
            if attempts is not None:
                attempts.record(source_name, failed=True, reason=f"timeout>{timeout}s")
            return None
        # 兜底理由：单数据源取数失败降级为跳过
        except Exception as e:  # noqa: BLE001
            logger.warning(f"从{source_name}获取数据失败: {e}",
                           **{"symbol": code, "source": source_name, "error": str(e)})
            if attempts is not None:
                attempts.record(source_name, failed=True, reason=str(e))
            return None

    def _try_remote_sources_sequential(self, sources, data_type, code, start_date, end_date,
                                       frequency, adjustment_type, per_source_timeout=10,
                                       attempts: _SourceAttempts | None = None) -> pl.DataFrame:
        """按既定优先级串行尝试远程源：命中即停止，失败或返回空则尝试下一个。

        串行而非并行竞速：同一请求的命中源只由优先级决定，不受网络抖动影响，
        历史数据的复权口径与缺失补齐口径因此可追溯、可复现。本层不做同源重试：
        瞬时错误与确定性失败都直接落到下一个源（重试由各 handler / rate_limit
        层负责），避免对确定性失败做无谓重试。
        """
        type_name = {'stock': '股票', 'index': '指数', 'fund': '基金'}.get(data_type, data_type)
        record = attempts if attempts is not None else _SourceAttempts()
        ordered = sorted(
            sources,
            key=lambda s: self._get_source_priority(getattr(s, 'name', s.__class__.__name__)))
        started = time.time()
        tried: List[str] = []

        for src in ordered:
            source_name = getattr(src, 'name', src.__class__.__name__)
            call = self._build_source_call(src, data_type, code, start_date, end_date,
                                            frequency, adjustment_type)
            if call is None:
                continue
            method_name, kwargs = call
            tried.append(source_name)
            future, isolated = self._submit_source_call(src, method_name, kwargs)
            try:
                result = self._resolve_source_future(
                    future, src, isolated, time.time(), record,
                    timeout=per_source_timeout, abort_pool_on_timeout=True,
                )
            finally:
                if not future.done():
                    future.cancel()

            if result is not None and not result.is_empty():
                route_metrics.record(
                    route_metrics.ROUTE_SOURCE, hit=True,
                    elapsed_ms=(time.time() - started) * 1000,
                )
                logger.info(f"从{source_name}成功获取{type_name}{code}数据",
                            **{"symbol": code, "source": source_name,
                               "data_type": data_type, "rows": result.height,
                               "tried_sources": tried})
                return result

            logger.warning(
                f"远程源{source_name}未返回{type_name}{code}数据，按优先级尝试下一个源",
                **{"symbol": code, "source": source_name, "data_type": data_type,
                   "reason": record.reasons.get(source_name, "empty")})

        route_metrics.record(
            route_metrics.ROUTE_SOURCE, hit=False,
            elapsed_ms=(time.time() - started) * 1000,
        )
        if tried:
            logger.warning(
                f"串行尝试{len(tried)}个远程源均未取到{type_name}{code}数据",
                **{"symbol": code, "data_type": data_type, "tried_sources": tried,
                   "failure_reasons": dict(record.reasons)})
        return pl.DataFrame()

    def _resolve_source_future(self, future, src, isolated: bool,
                               start_time: float,
                               attempts: _SourceAttempts | None = None,
                               *, timeout: float,
                               abort_pool_on_timeout: bool = False) -> pl.DataFrame | None:
        """解析单个取数 future，成功返回 DataFrame（可能为空），失败/超时返回 None。

        timeout 必须由调用方显式给出，不得设默认值：历史上默认 0.1s（100ms）只够
        本地毫秒级调用，远程源在网络抖动或 handler 内部重试时会被误判为超时，
        并连带 cancel future、记故障、重建进程池，故改为必填参数（审查报告第 10 条）。
        """
        source_name = getattr(src, 'name', src.__class__.__name__)
        try:
            if isolated:
                # 子进程返回 (ok, error, df)，健康统计需在主进程记账
                success, error, result = future.result(timeout=timeout)
                self._record_isolated_result(source_name, start_time, success, error)
            else:
                success, result, error = future.result(timeout=timeout)

            if success and result is not None and not result.is_empty():
                if attempts is not None:
                    attempts.record(source_name, failed=False)
                return MemoryOptimizer.optimize_dataframe(result, enable_sparse=True)
            # 源报错才算故障；空结果表示该源没有此标的的数据
            if attempts is not None:
                attempts.record(source_name, failed=bool(error), reason=error or None)
            return None
        except concurrent.futures.TimeoutError:
            logger.warning(f"从{source_name}获取数据超时（>{timeout}s）",
                           **{"symbol": source_name, "timeout": timeout})
            future.cancel()
            if attempts is not None:
                attempts.record(source_name, failed=True, reason=f"timeout>{timeout}s")
            # 子进程挂死时线程超时只能"不再等待"，必须真正终止子进程并重建池
            if isolated and abort_pool_on_timeout:
                self._abort_process_pool()
            return None
        # 兜底理由：单数据源结果处理失败降级为跳过
        except Exception as e:  # noqa: BLE001
            logger.warning(f"处理{source_name}结果时出错: {e}",
                           **{"source": source_name, "error": str(e)})
            if isolated:
                self._record_isolated_result(source_name, start_time, False, str(e))
            if attempts is not None:
                attempts.record(source_name, failed=True, reason=str(e))
            return None

    # ------------------------------------------------------------------
    # 子进程隔离（灰度）
    # ------------------------------------------------------------------

    def _process_isolation_enabled(self) -> bool:
        """读取灰度开关：默认关闭，保持原有线程路径"""
        data_cfg = getattr(self.config, 'data', None)
        return bool(getattr(data_cfg, 'use_subprocess_sources', False))

    def _can_isolate(self, source) -> bool:
        """是否允许该源走子进程：开关开启且属于受支持的远程纯网络 handler"""
        if not self._process_isolation_enabled():
            return False
        path = f"{type(source).__module__}:{type(source).__name__}"
        return path in _PROCESS_ISOLATED_HANDLERS

    def _get_process_executor(self) -> ProcessPoolExecutor:
        """获取（或懒创建）常驻子进程池

        使用 spawn 上下文：子进程不继承主进程的线程锁、数据库连接等状态。
        """
        pool = self._process_executor
        if pool is not None and not getattr(pool, '_shutdown', False):
            return pool

        with self._process_lock:
            pool = self._process_executor
            if pool is None or getattr(pool, '_shutdown', False):
                data_cfg = getattr(self.config, 'data', None)
                max_workers = getattr(data_cfg, 'max_workers', 4)
                workers = max(2, min(max_workers, 4))
                pool = ProcessPoolExecutor(
                    max_workers=workers,
                    mp_context=multiprocessing.get_context('spawn'),
                    initializer=init_worker,
                    initargs=(self.config,),
                )
                self._process_executor = pool
                # 预热一个 worker：spawn 子进程的解释器启动与模块导入不得计入
                # 首个取数的 per_source_timeout，否则高负载下首个隔离调用会被
                # 误判超时。串行 failover 一次只用 1 个 worker，无需预热全池。
                pool.submit(warmup, 0).result()
            return pool

    def _abort_process_pool(self) -> None:
        """终止子进程池并丢弃（超时/挂死场景下唯一的真正中断手段）"""
        with self._process_lock:
            pool = self._process_executor
            self._process_executor = None
        if pool is None:
            return

        processes = []
        try:
            processes = list(getattr(pool, '_processes', {}).values())
        # 兜底理由：CPython 私有属性可能变化，拿不到进程句柄时仍要关闭池
        except Exception:  # noqa: BLE001
            processes = []

        for proc in processes:
            try:
                if proc.is_alive():
                    proc.terminate()
            # 兜底理由：单个进程终止失败不阻断其余
            except Exception as e:  # noqa: BLE001
                logger.warning(f"终止子进程失败（pid={getattr(proc, 'pid', 'unknown')}）: {e}")
                continue

        try:
            pool.shutdown(wait=False, cancel_futures=True)
        # 兜底理由：旧版本不支持 cancel_futures
        except TypeError:
            pool.shutdown(wait=False)

        for proc in processes:
            try:
                proc.join(timeout=2)
            # 兜底理由：join 失败不影响主流程
            except Exception as e:  # noqa: BLE001
                logger.warning(f"回收子进程失败（pid={getattr(proc, 'pid', 'unknown')}）: {e}")
                continue

        logger.warning("远程数据源子进程池因超时被终止并重建")

    def _submit_source_call(self, source, method_name, kwargs):
        """提交单源取数

        Returns:
            (future, isolated)：isolated=True 表示在子进程池中执行
        """
        if self._can_isolate(source):
            pool = self._get_process_executor()
            payload = {
                'handler': f"{type(source).__module__}:{type(source).__name__}",
                'method': method_name,
                'kwargs': kwargs,
            }
            future = pool.submit(call_source, payload)
            future.add_done_callback(self._consume_late_result)
            return future, True

        future = self._get_executor().submit(
            self._fetch_from_source, source, method_name, **kwargs
        )
        future.add_done_callback(self._consume_late_result)
        return future, False

    def _record_isolated_result(self, source_name: str, start_time: float,
                                success: bool, error: str):
        """主进程侧记账：子进程无法直接更新监控与健康检查状态"""
        response_time = time.time() - start_time
        global_monitoring_system.record_data_source_request(source_name, response_time, success)
        # 空结果不算故障，与线程路径保持一致
        if success or error:
            self._health_checker.record_request(source_name, success, response_time, error)

        if source_name not in self.source_priorities:
            self.source_priorities[source_name] = []
        self.source_priorities[source_name].append(response_time)
        if len(self.source_priorities[source_name]) > 10:
            self.source_priorities[source_name] = self.source_priorities[source_name][-10:]

class DataFetcher(SourceResolutionMixin):
    """
    数据获取模块，负责从多个数据源获取数据
    """

    def __init__(self, config, db_manager=None):
        """
        初始化数据获取器

        Args:
            config: 配置对象
            db_manager: 数据库管理器实例
        """
        self.config = config
        self.db_manager = db_manager
        self.sources = []
        self.source_priorities = {}
        # 复用的线程池，避免每次请求都创建/销毁；上限 8 线程（本项目长驻池之一）
        self._executor = None
        # 线程池惰性创建的保护锁：_get_executor 可能被多个线程同时进入，
        # 无锁会出现 check-then-act 竞态（建出两个池，其中一个永不 shutdown）
        self._executor_lock = threading.Lock()
        # 源能力缓存：source -> {supports_stock, supports_index, is_local}
        self._source_capabilities = {}
        # 方法签名缓存：避免每次都做 inspect 反射
        self._method_sig_cache = {}
        # 数据源健康检查器（全局单例）：逐源记录成败，并在候选过滤时熔断
        self._health_checker = get_global_health_checker()
        # 熔断冷却窗口（秒）：数据源故障后仍定期放行探测，避免被永久锁死
        self._health_cooldown = 300
        # 远程纯网络源的子进程池（惰性创建，仅灰度开关开启时使用）
        self._process_executor = None
        # 子进程池的创建/终止锁：超时终止与并发取数会同时访问池
        self._process_lock = threading.Lock()
        # 本地列存滞后告警：按 (data_type, ts_code) 去重，由调用方 drain 走
        self._stale_notices: dict[tuple[str, str], StaleNotice] = {}

    def drain_stale_notices(self) -> List[StaleNotice]:
        """取走并清空本次取数累积的列存滞后告警（供回测结果/报告消费）。"""
        notices = list(self._stale_notices.values())
        self._stale_notices.clear()
        return notices

    def peek_stale_notices(self) -> List[StaleNotice]:
        """查看当前累积的列存滞后告警，不清空。"""
        return list(self._stale_notices.values())

    def _record_stale_notice(self, data_type: str, code: str,
                             local_last: date | None,
                             source_last: date | None) -> StaleNotice:
        """登记一条滞后告警并写 WARNING 日志（同一标的多次取数只留一条）。"""
        lag_days = ((source_last - local_last).days
                    if local_last is not None and source_last is not None else 0)
        notice = StaleNotice(
            ts_code=code, data_type=data_type,
            local_last=local_last, source_last=source_last, lag_days=lag_days,
        )
        self._stale_notices[(data_type, code)] = notice
        logger.warning(
            "本地列存滞后于源端，已按列存数据返回（不阻断）",
            **{"symbol": code, "data_type": data_type, "is_stale": True,
               "local_last_trade_date": notice.to_dict()['local_last_trade_date'],
               "source_last_trade_date": notice.to_dict()['source_last_trade_date'],
               "lag_days": lag_days},
        )
        return notice

    @staticmethod
    def _warn_empty_result(data_type: str, code: str, start_date: str,
                           end_date: str) -> None:
        """所有读取路径都未取到数据时的统一强告警（禁止静默返回空）。"""
        logger.warning(
            f"[data-read] {data_type} {code} {start_date}~{end_date} 无可用数据，"
            "返回空表；已尝试 缓存 → 本地列存 → 数据源 → 远程库（未启用或无命中）。"
            "调用方必须按「缺数据」处理，不得当作正常空区间",
            **{"symbol": code, "data_type": data_type, "source": "none",
               "hit": False, "start": start_date, "end": end_date},
        )

    def register_source(self, source):
        """
        注册数据源

        Args:
            source: 数据源实例
        """
        if source in self.sources:
            return

        self.sources.append(source)
        source_name = getattr(source, 'name', source.__class__.__name__)

        # 一次性识别并缓存源能力
        supports_stock = hasattr(source, 'get_stock_data') or hasattr(source, 'get_kline_data')
        supports_index = hasattr(source, 'get_index_data') or hasattr(source, 'get_kline_data')
        supports_fund = hasattr(source, 'get_fund_data') or hasattr(source, 'get_stock_data') \
            or hasattr(source, 'get_kline_data')
        is_local = bool(getattr(source, 'is_local', False))
        self._source_capabilities[source] = {
            'supports_stock': supports_stock,
            'supports_index': supports_index,
            'supports_fund': supports_fund,
            'is_local': is_local,
        }

        logger.info(
            f"注册数据源: {source_name} "
            f"(stock={supports_stock}, index={supports_index}, "
            f"fund={supports_fund}, local={is_local})"
        )

    def get_sources(self) -> List:
        """
        获取所有注册的数据源

        Returns:
            List: 数据源列表
        """
        return self.sources

    def get_available_sources(self) -> List:
        """
        获取所有可用的数据源

        Returns:
            List: 可用数据源列表
        """
        # 兼容传统处理器和插件数据源，默认所有数据源都可用
        available_sources = []
        for source in self.sources:
            # 检查是否有is_available方法
            if hasattr(source, 'is_available'):
                try:
                    if source.is_available():
                        available_sources.append(source)
                # 兜底理由：数据源可用性探测失败默认视为可用
                except Exception:  # noqa: BLE001
                    # 如果is_available方法调用失败，默认可用
                    available_sources.append(source)
            else:
                # 传统处理器没有is_available方法，默认可用
                available_sources.append(source)
        return available_sources

    # ------------------------------------------------------------------
    # 本地列存读取（主路径）
    # ------------------------------------------------------------------
    def _local_store_instance(self):
        """懒加载本地列存单例；未启用时返回禁用实例。"""
        if getattr(self, '_local_store', None) is None:
            self._local_store = get_local_quote_store(getattr(self, 'config', None))
        return self._local_store

    def _tdx_source_path(self, data_type: str, code: str) -> Path | None:
        """构造对应标的的通达信 .day 路径（用于新鲜度判断）。"""
        settings = getattr(getattr(self, 'config', None), 'data', None)
        tdx_root = str(getattr(settings, 'tdx_data_path', '') or '')
        if not tdx_root:
            return None
        try:
            symbol, market = parse_code(code)
        except ValueError:
            return None
        path = build_day_file_path(tdx_root, market.lower(), symbol)
        return path if path.exists() else None

    def _last_tdx_date(self, data_type: str, code: str) -> date | None:
        """读通达信文件末条记录日期（32 字节，成本可忽略）。"""
        path = self._tdx_source_path(data_type, code)
        if path is None:
            return None
        try:
            records = read_recent_records(path, count=1)
        except (OSError, ValueError, RuntimeError):
            return None
        if not records:
            return None
        return as_date(records[-1].get('date'))

    def _get_data_from_local_store(self, data_type: str, code: str,
                                   start_date: str, end_date: str,
                                   frequency: str,
                                   declined: List[str] | None = None) -> pl.DataFrame | None:
        """从本地列存读取；未覆盖 / 源端已更新 / 未启用时返回 None。

        ``declined`` 用于回传放弃原因（目前是 ``'stale'``），供上层把
        「列存落后于源端」与「源端解析失败」「文件不存在」区分开。
        """
        store = self._local_store_instance()
        if store is None or not store.enabled:
            return None

        started = time.perf_counter()
        # 源 .day 比列存新 → 判 stale。判据与阈值不变，但不再硬失败：
        # 直接返回列存数据，同时登记可观测告警（哪只、两边各到哪天、落后几天）。
        source_path = self._tdx_source_path(data_type, code)
        if store.is_stale(data_type, code, source_path):
            frame = store.read_daily(data_type, code, start_date, end_date, frequency)
            coverage = store.coverage(data_type, code)
            local_last = coverage.end if coverage is not None else None
            source_last = None
            if source_path is not None and source_path.exists():
                try:
                    from src.data.tdx_day_parser import read_first_last_trade_date

                    _, source_last = read_first_last_trade_date(source_path)
                # 兜底理由：源端末行读不到只影响告警里的日期字段，不影响是否返回列存
                except (OSError, ValueError) as exc:  # noqa: BLE001
                    logger.debug(f'[local-store] {code} 源端末行读取失败: {exc}')
            self._record_stale_notice(data_type, code, local_last, source_last)
            route_metrics.record(route_metrics.ROUTE_LOCAL,
                                 hit=frame is not None and not frame.is_empty(),
                                 elapsed_ms=(time.perf_counter() - started) * 1000)
            if frame is not None and not frame.is_empty():
                return frame
            # 列存在该区间没有可用数据时才放弃，转数据源兜底
            if declined is not None:
                declined.append('stale')
            return None

        frame = store.read_daily(data_type, code, start_date, end_date, frequency)
        elapsed = (time.perf_counter() - started) * 1000
        route_metrics.record(route_metrics.ROUTE_LOCAL, hit=frame is not None,
                             elapsed_ms=elapsed)
        if frame is None:
            logger.debug(f"[local-store] {code} 未覆盖 {start_date}~{end_date}，回退",
                         **{"symbol": code, "source": "local_store", "hit": False})
        else:
            # 源端无成交日 volume/amount 为 null 的坏行按台账剔除；单票回测
            # 不走组合池的 PIT 停更过滤，必须在读侧挡住，否则脏行会直接进 DataFrame
            frame = drop_quarantined(frame, code)
            # 与 TDX/远程源出口保持一致的内存压缩（pct_chg/change→Float32 等），
            # 保证同一标的在新旧路径下逐列数值完全一致
            frame = MemoryOptimizer.optimize_dataframe(frame, enable_sparse=True)
            logger.info(f"[local-store] 命中 {code} {start_date}~{end_date} "
                        f"({frame.height} 行, {elapsed:.2f} ms)",
                        **{"symbol": code, "source": "local_store", "hit": True,
                           "rows": frame.height, "elapsed_ms": round(elapsed, 3)})
        return frame

    def _db_result_is_partial(self, data_type: str, code: str,
                              start_date: str, end_date: str,
                              data: pl.DataFrame) -> bool:
        """判断数据库结果是否为"残缺命中"。

        旧逻辑只要非空就短路返回，导致部分落库（例如只有 2024-01 的 22 行）
        被当成完整历史。这里以本地列存/通达信末端日期为基准做新鲜度校验。
        """
        if data.is_empty() or 'date' not in data.columns:
            return False
        latest = as_date(data['date'].max())
        if latest is None:
            return False

        expected: date | None = None
        store = self._local_store_instance()
        if store is not None:
            coverage = store.coverage(data_type, code)
            if coverage is not None:
                expected = coverage.end
        if expected is None:
            expected = self._last_tdx_date(data_type, code)

        if expected is not None and latest < expected:
            logger.warning(
                f"[db-partial] {code} 库内最新 {latest} 落后本地/通达信 {expected}，"
                f"拒绝短路并回退完整数据源",
                **{"symbol": code, "source": "remote_db", "hit": False,
                   "db_latest": str(latest), "expected_latest": str(expected)})
            return True
        return False

    def get_stock_data(self, stock_code: str, start_date: str, end_date: str,
                       frequency: str = '1d', adjustment_type: str = 'hfq',
                       as_of: date | None = None) -> pl.DataFrame:
        """
        获取股票数据

        Args:
            stock_code: 股票代码
            start_date: 开始日期
            end_date: 结束日期
            frequency: 数据频率
            adjustment_type: 复权类型（回测默认 hfq 即后复权，PIT 安全）
            as_of: 观察基准日。仅 qfq 场景使用——截断 ex_date > as_of 的
                   除权事件，保证观察者在 as_of 时点看到的
                   [start, as_of] 段前复权价与今天完全一致。
                   hfq 天然 PIT 安全，不需要 as_of。

        Returns:
            pl.DataFrame: 股票数据
        """
        # 资产类型路由：指数代码不能按股票取数（如 000001.SH 是上证综合指数）
        if is_index_code(stock_code):
            logger.info(f"{stock_code} 为指数代码，改走指数取数路径",
                        **{"symbol": stock_code, "data_type": "index"})
            return self.get_index_data(stock_code, start_date, end_date, frequency)

        # 基金（ETF/LOF/封闭式/REITs）不能按个股取数：价格缩放为 ÷1000、
        # 复权因子来源为空，且个股前缀过滤会排除 51/15 等代码段。
        if is_fund_code(stock_code):
            logger.info(f"{stock_code} 为基金代码，改走基金取数路径",
                        **{"symbol": stock_code, "data_type": "fund"})
            return self.get_fund_data(stock_code, start_date, end_date, frequency,
                                      adjustment_type, as_of)

        # get/set 必须使用完全一致的参数，否则精确命中失效且会跨复权/as_of 串用
        cache_params = {
            'frequency': frequency,
            'adjustment_type': adjustment_type,
            'as_of': str(as_of) if as_of else None,
        }
        cached_data = global_data_cache.get('stock', stock_code, start_date, end_date,
                                         **cache_params)
        if cached_data is not None:
            logger.info(f"从缓存获取股票数据: {stock_code} {start_date} to {end_date}",
                        **{"symbol": stock_code, "start": start_date, "end": end_date,
                               "frequency": frequency, "adjustment": adjustment_type, "source": "cache"})
            return cached_data

        # 周/月线：先取日线（复用日线缓存），再聚合到目标频率后按目标频率缓存
        if frequency in ('1w', '1m'):
            daily = self.get_stock_data(stock_code, start_date, end_date,
                                        '1d', adjustment_type, as_of)
            if daily.is_empty():
                return daily
            # 聚合前先补日级换手率与流通股本：周/月 HSL 按「区间内各日 turn 求和」
            # 的逐日累计口径计算，不能把日 turn 直接左连接到周期末日期
            daily = self._attach_turn_for_aggregation(daily, stock_code)
            converted = self._convert_frequency(daily, frequency)
            global_data_cache.set(converted, 'stock', stock_code, start_date, end_date,
                                  **cache_params)
            return converted

        # 1) 本地列存（主路径，零公网往返）
        local_declined: List[str] = []
        local_data = self._get_data_from_local_store(
            'stock', stock_code, start_date, end_date, frequency, local_declined)
        if local_data is not None and not local_data.is_empty():
            adjusted = self._apply_adjustment_with_pit(
                local_data, adjustment_type, as_of, stock_code)
            global_data_cache.set(adjusted, 'stock', stock_code, start_date, end_date,
                                **cache_params)
            return adjusted

        # 2) 数据源（通达信本地 .day 兜底；数据源一般不支持 as_of，直接传 None）
        data = self._get_data_from_sources('stock', stock_code, start_date, end_date,
                                           frequency, adjustment_type,
                                           local_declined=local_declined)

        if not data.is_empty():
            data = self._apply_adjustment(data, adjustment_type, as_of=None,
                                          code=stock_code)
            # 数据源路径的复权按 as_of=None 计算，缓存键也必须是 None，避免错标
            source_cache_params = dict(cache_params)
            source_cache_params['as_of'] = None
            global_data_cache.set(data, 'stock', stock_code, start_date, end_date,
                                **source_cache_params)
            return data

        # 3) 远程数据库（仅显式允许；残缺命中不得短路）
        if remote_database_enabled(getattr(self, 'config', None)):
            started = time.perf_counter()
            db_data = self._get_data_from_database('stock', stock_code, start_date, end_date,
                                                    frequency, adjustment_type, as_of)
            route_metrics.record(route_metrics.ROUTE_DB, hit=not db_data.is_empty(),
                                 elapsed_ms=(time.perf_counter() - started) * 1000)
            if not db_data.is_empty() and not self._db_result_is_partial(
                    'stock', stock_code, start_date, end_date, db_data):
                db_data = self._apply_adjustment(db_data, adjustment_type, as_of,
                                                 code=stock_code)
                global_data_cache.set(db_data, 'stock', stock_code, start_date, end_date,
                                    **cache_params)
                return db_data

        self._warn_empty_result('stock', stock_code, start_date, end_date)
        return pl.DataFrame()

    def get_stock_batch(self, stock_codes: List[str], start_date: str, end_date: str,
                        frequency: str = '1d', adjustment_type: str = 'hfq',
                        as_of: date | None = None,
                        degradation_sink: List[dict[str, Any]] | None = None
                        ) -> dict[str, pl.DataFrame]:
        """批量取多票日线（组合回测/横截面一次加载，避免每票重复路由开销）。

        与 ``get_stock_data`` 保持同一路由优先级与同一出口复权：
        缓存 → 本地列存批量 → 逐票兜底（TDX → 远程）。
        返回只包含有数据的标的；缺失标的不会出现在 dict 中。

        跳过信息通过日志告知调用方（返回结构保持 ``dict[code, DataFrame]`` 不变）：
        退市标的按 ``meta/stock_basic.parquet`` 的 ``status != 'L'`` 在取数前剔除，
        打一条 INFO 汇总；在市标的取数失败仍逐条 WARNING。
        复权降级（因子全 1.0）在批量场景只汇总成一条日志，逐只明细落
        ``logs/qfq_degradation_<日期>.csv``；传入 ``degradation_sink`` 时把
        本次降级记录追加给调用方（供 L3 evidence 审计）。
        """
        with _qfq_degrade_collection() as collector:
            try:
                return self._get_stock_batch_impl(
                    stock_codes, start_date, end_date, frequency, adjustment_type,
                    as_of)
            finally:
                if degradation_sink is not None:
                    degradation_sink.extend(collector.records)

    def _route_batch_prefetch(self, stock_codes: List[str], start_date: str,
                              end_date: str, frequency: str, adjustment_type: str,
                              as_of: date | None, cache_params: dict[str, Any],
                              result: dict[str, pl.DataFrame]) -> List[str]:
        """批量取数第一段：指数/基金按各自路径取、个股先查缓存。

        命中的直接写进 ``result``；返回仍需走本地列存/逐票路由的个股代码。
        """
        pending: List[str] = []
        for code in stock_codes:
            if is_index_code(code) or is_fund_code(code):
                frame = (self.get_index_data(code, start_date, end_date, frequency)
                         if is_index_code(code) else
                         self.get_fund_data(code, start_date, end_date, frequency,
                                            adjustment_type, as_of))
                if not frame.is_empty():
                    result[code] = frame
                continue
            cached = global_data_cache.get('stock', code, start_date, end_date,
                                           **cache_params)
            if cached is not None:
                route_metrics.record(route_metrics.ROUTE_CACHE, hit=True, elapsed_ms=0.0)
                result[code] = cached
            else:
                pending.append(code)
        return pending

    def _get_stock_batch_impl(self, stock_codes: List[str], start_date: str,
                              end_date: str, frequency: str,
                              adjustment_type: str, as_of: date | None
                              ) -> dict[str, pl.DataFrame]:
        result: dict[str, pl.DataFrame] = {}
        cache_params = {
            'frequency': frequency,
            'adjustment_type': adjustment_type,
            'as_of': str(as_of) if as_of else None,
        }
        delisted = _delisted_codes(stock_codes)
        if delisted:
            logger.info(f"[batch] 跳过 {len(delisted)} 只退市标的"
                        f"（stock_basic.status != 'L'）：{delisted[:10]}")
            skip = set(delisted)
            stock_codes = [c for c in stock_codes if c not in skip]
        pending = self._route_batch_prefetch(
            stock_codes, start_date, end_date, frequency, adjustment_type,
            as_of, cache_params, result)

        if pending and frequency in ('1w', '1m'):
            for code in pending:
                frame = self.get_stock_data(code, start_date, end_date, frequency,
                                            adjustment_type, as_of)
                if not frame.is_empty():
                    result[code] = frame
            return result

        # 本地列存批量直读：每票一次 Parquet 读，出口统一复权
        if pending:
            local_hits, pending = self._batch_from_local_store(
                pending, start_date, end_date, frequency, adjustment_type,
                as_of, cache_params)
            result.update(local_hits)

        # 本地未覆盖的标的逐票走完整路由（TDX → 远程，仍然受显式开关约束）
        for code in pending:
            try:
                frame = self.get_stock_data(code, start_date, end_date, frequency,
                                            adjustment_type, as_of)
            # 兜底理由：单票无数据（退市/本地无文件）不应中断整批
            except (DataSourceException, OSError, ValueError) as exc:
                status = _stock_status(code)
                if status == 'D':
                    logger.info(f"[batch] {code} 已退市（stock_basic.status=D），"
                                f"跳过取数: {exc}")
                else:
                    logger.warning(f"[batch] {code} 取数失败，跳过: {exc}")
                continue
            if not frame.is_empty():
                result[code] = frame

        missing = sorted(set(stock_codes) - set(result))
        if missing:
            logger.warning(
                f"[batch] {len(missing)}/{len(stock_codes)} 只标的无可用行情，"
                f"已从结果剔除（缺数据不静默，逐只原因见上方日志）: {missing[:10]}",
                **{"data_type": "stock", "source": "batch", "hit": False,
                   "missing_count": len(missing), "requested_count": len(stock_codes)},
            )
        return result

    def _batch_from_local_store(self, codes: List[str], start_date: str,
                                end_date: str, frequency: str,
                                adjustment_type: str, as_of: date | None,
                                cache_params: dict[str, Any],
                                ) -> tuple[dict[str, pl.DataFrame], List[str]]:
        """批量读本地列存，返回 (命中结果, 仍需逐票回退的标的)。"""
        hits: dict[str, pl.DataFrame] = {}
        pending: List[str] = []
        store = self._local_store_instance()
        if store is None or not store.enabled:
            return hits, list(codes)

        for code in codes:
            started = time.perf_counter()
            if store.is_stale('stock', code, self._tdx_source_path('stock', code)):
                pending.append(code)
                continue
            frame = store.read_daily('stock', code, start_date, end_date, frequency)
            if frame is None or frame.is_empty():
                route_metrics.record(
                    route_metrics.ROUTE_LOCAL, hit=False,
                    elapsed_ms=(time.perf_counter() - started) * 1000)
                pending.append(code)
                continue
            frame = drop_quarantined(frame, code)
            frame = MemoryOptimizer.optimize_dataframe(frame, enable_sparse=True)
            adjusted = self._apply_adjustment_with_pit(frame, adjustment_type, as_of, code)
            global_data_cache.set(adjusted, 'stock', code, start_date, end_date,
                                  **cache_params)
            route_metrics.record(
                route_metrics.ROUTE_LOCAL, hit=True,
                elapsed_ms=(time.perf_counter() - started) * 1000)
            hits[code] = adjusted
        return hits, pending

    def get_index_data(self, index_code: str, start_date: str, end_date: str, frequency: str = '1d') -> pl.DataFrame:
        """
        获取指数数据

        Args:
            index_code: 指数代码
            start_date: 开始日期
            end_date: 结束日期
            frequency: 数据频率

        Returns:
            pl.DataFrame: 指数数据
        """
        # 尝试从缓存获取
        cache_params = {'frequency': frequency}
        cached_data = global_data_cache.get('index', index_code, start_date, end_date,
                                         **cache_params)
        if cached_data is not None:
            logger.info(f"从缓存获取指数数据: {index_code} {start_date} to {end_date}",
                        **{"symbol": index_code, "start": start_date, "end": end_date,
                               "frequency": frequency, "source": "cache"})
            return cached_data

        # 周/月线：先取日线（复用日线缓存），再聚合到目标频率后按目标频率缓存
        if frequency in ('1w', '1m'):
            daily = self.get_index_data(index_code, start_date, end_date, '1d')
            if daily.is_empty():
                return daily
            converted = self._convert_frequency(daily, frequency)
            global_data_cache.set(converted, 'index', index_code, start_date, end_date,
                                  **cache_params)
            return converted

        # 1) 本地列存（主路径）
        local_declined: List[str] = []
        local_data = self._get_data_from_local_store(
            'index', index_code, start_date, end_date, frequency, local_declined)
        if local_data is not None and not local_data.is_empty():
            global_data_cache.set(local_data, 'index', index_code, start_date, end_date,
                                **cache_params)
            return local_data

        # 2) 数据源（通达信本地 .day 兜底）
        data = self._get_data_from_sources('index', index_code, start_date, end_date,
                                           frequency, local_declined=local_declined)
        if not data.is_empty():
            global_data_cache.set(data, 'index', index_code, start_date, end_date,
                                **cache_params)
            return data

        # 3) 远程数据库（仅显式允许；残缺命中不得短路）
        if remote_database_enabled(getattr(self, 'config', None)):
            started = time.perf_counter()
            db_data = self._get_data_from_database('index', index_code, start_date, end_date, frequency)
            route_metrics.record(route_metrics.ROUTE_DB, hit=not db_data.is_empty(),
                                 elapsed_ms=(time.perf_counter() - started) * 1000)
            if not db_data.is_empty() and not self._db_result_is_partial(
                    'index', index_code, start_date, end_date, db_data):
                global_data_cache.set(db_data, 'index', index_code, start_date, end_date,
                                    **cache_params)
                return db_data

        self._warn_empty_result('index', index_code, start_date, end_date)
        return pl.DataFrame()

    def get_fund_data(self, fund_code: str, start_date: str, end_date: str,
                      frequency: str = '1d', adjustment_type: str = 'hfq',
                      as_of: date | None = None) -> pl.DataFrame:
        """获取基金（ETF/LOF/封闭式/REITs）行情。

        路由与个股同构：缓存 → 本地列存（``data_type='fund'``）→ 通达信
        ``.day`` 兜底 → 仅显式允许时回退远程库。基金不复用个股逻辑，
        因为两者价格缩放不同（基金 ÷1000），且基金代码不属于 ``stock_basic``
        的合法前缀。

        复权口径：本地基金因子快照已算出（``factors/fund_adj_factor.parquet``，
        覆盖有行情的场内基金，含多档 qfq/hfq 因子）；请求复权时由
        ``_apply_adjustment`` 按因子列正常乘用，因子缺失才输出显式告警，
        不会静默伪造成 1 因子。
        """
        cache_params = {
            'frequency': frequency,
            'adjustment_type': adjustment_type,
            'as_of': str(as_of) if as_of else None,
        }
        cached_data = global_data_cache.get('fund', fund_code, start_date, end_date,
                                            **cache_params)
        if cached_data is not None:
            logger.info(f"从缓存获取基金数据: {fund_code} {start_date} to {end_date}",
                        **{"symbol": fund_code, "start": start_date, "end": end_date,
                           "frequency": frequency, "adjustment": adjustment_type,
                           "source": "cache"})
            return cached_data

        # 周/月线：先取日线（复用日线缓存），再聚合到目标频率后按目标频率缓存
        if frequency in ('1w', '1m'):
            daily = self.get_fund_data(fund_code, start_date, end_date,
                                       '1d', adjustment_type, as_of)
            if daily.is_empty():
                return daily
            converted = self._convert_frequency(daily, frequency)
            global_data_cache.set(converted, 'fund', fund_code, start_date, end_date,
                                  **cache_params)
            return converted

        # 1) 本地列存（主路径，零公网往返）
        local_declined: List[str] = []
        local_data = self._get_data_from_local_store(
            'fund', fund_code, start_date, end_date, frequency, local_declined)
        if local_data is not None and not local_data.is_empty():
            adjusted = self._apply_adjustment_with_pit(
                local_data, adjustment_type, as_of, fund_code)
            global_data_cache.set(adjusted, 'fund', fund_code, start_date, end_date,
                                  **cache_params)
            return adjusted

        # 2) 数据源（通达信本地 .day 兜底；数据源路径不支持 as_of，固定 None）
        data = self._get_data_from_sources(
            'fund', fund_code, start_date, end_date, frequency, adjustment_type,
            local_declined=local_declined)
        if not data.is_empty():
            data = self._apply_adjustment(data, adjustment_type, as_of=None,
                                          code=fund_code)
            source_cache_params = dict(cache_params)
            source_cache_params['as_of'] = None
            global_data_cache.set(data, 'fund', fund_code, start_date, end_date,
                                  **source_cache_params)
            return data

        # 3) 远程数据库（仅显式允许；残缺命中不得短路）
        if remote_database_enabled(getattr(self, 'config', None)):
            started = time.perf_counter()
            db_data = self._get_data_from_database(
                'fund', fund_code, start_date, end_date, frequency)
            route_metrics.record(route_metrics.ROUTE_DB, hit=not db_data.is_empty(),
                                 elapsed_ms=(time.perf_counter() - started) * 1000)
            if not db_data.is_empty() and not self._db_result_is_partial(
                    'fund', fund_code, start_date, end_date, db_data):
                global_data_cache.set(db_data, 'fund', fund_code, start_date, end_date,
                                      **cache_params)
                return db_data

        self._warn_empty_result('fund', fund_code, start_date, end_date)
        return pl.DataFrame()

    def _convert_frequency(self, df: pl.DataFrame, frequency: str) -> pl.DataFrame:
        """将日线数据聚合到周线/月线（失败时 DataProcessor 会记录日志并返回原数据）"""
        from src.data.managers.data_processor import DataProcessor

        return DataProcessor(self.config).convert_frequency(df, frequency)

    @staticmethod
    def _attach_turn_for_aggregation(daily: pl.DataFrame, stock_code: str) -> pl.DataFrame:
        """聚合前补日级 ``turn``（股本反算优先，其次 baostock）。

        失败时保持原帧：聚合层会因缺少 turn 列而跳过 HSL 区间累计，
        由指标层回退估算口径，不影响 K 线本体。
        """
        try:
            from src.data.local_store.turnover import attach_turn
            return attach_turn(daily.lazy(), stock_code,
                               keep_float_share=True).collect()
        except (ImportError, OSError, ValueError, TypeError,
                pl.exceptions.PolarsError) as exc:
            logger.debug(f"[聚合] 附加换手率失败({stock_code}): {exc}")
            return daily

    @staticmethod
    def _parse_date_bound(value: Union[str, date, datetime, None]) -> date | None:
        """将日期字符串/对象统一转换为 date，供数据库查询使用（复用公共工具）"""
        return as_date(value)

    @staticmethod
    def _normalize_trade_date(df: pl.DataFrame) -> pl.DataFrame:
        """将数据库的 trade_date 统一转换为 date 列，兼容 Date/Datetime/字符串"""
        if 'trade_date' not in df.columns:
            return df

        dtype = df.schema['trade_date']
        if dtype == pl.Date:
            # 统一为 Datetime，保持与原有返回结构一致
            return df.with_columns(pl.col('trade_date').cast(pl.Datetime).alias('date'))
        if isinstance(dtype, pl.Datetime):
            return df.with_columns(pl.col('trade_date').alias('date'))

        return df.with_columns(
            pl.col('trade_date').cast(pl.Utf8)
            .str.strptime(pl.Datetime, format='%Y%m%d', strict=False)
            .alias('date')
        )

    def _apply_adjustment_with_pit(self, df: pl.DataFrame, adjustment_type: str,
                                   as_of: date | None = None,
                                   code: str | None = None) -> pl.DataFrame:
        """复权出口统一入口：先按 as_of 回滚 qfq，再乘复权因子。

        远程库路径原本在取数阶段单独回滚（见 _get_data_from_database），而本地
        列存主路径与批量路径完全忽略 as_of，导致 qfq 锚定最新交易日、无法回到
        观察时点。这里把同一份 _rollback_qfq_factor 下沉到出口层，三条读路径
        共用，避免各自实现漂移。hfq 不回滚：后复权天然 PIT 安全，回滚只动
        qfq_factor，不会改坏 hfq。
        """
        if (as_of is not None and adjustment_type == 'qfq' and code is not None
                and 'qfq_factor' in df.columns):
            df = self._rollback_qfq_factor(df, code, as_of)
        return self._apply_adjustment(df, adjustment_type, code=code)

    @staticmethod
    def _apply_adjustment(df: pl.DataFrame, adjustment_type: str,
                          as_of: date | None = None,
                          code: str | None = None) -> pl.DataFrame:
        """
        在数据出口应用复权价，使 open/high/low/close 即为请求的复权类型。

        统一走因子列（qfq_factor / hfq_factor）实时算——DB 层预计算的
        qfq_open/hfq_open 等 8 列已整体废弃删除。
        因子列不存在时保持原始价格。

        Args:
            df: 含原始 open/high/low/close +（可选）qfq_factor/hfq_factor 的 DataFrame
            adjustment_type: 'none' | 'qfq' | 'hfq'
            as_of: 观察基准日，仅 qfq 场景使用——截断 ex_date > as_of 的
                   除权事件，保证 [start, as_of] 段的前复权价与"今天"
                   观察到的同段价格一致（PIT 安全校验）。
                   hfq 本身 PIT 安全，不需要 as_of。
            code: 标的代码；提供时降级日志带代码与「无分红 / 覆盖不足」判定依据，
                   批量场景下由收集器聚合成一条汇总。
        """
        prefix = {'qfq': 'qfq_', 'hfq': 'hfq_'}.get(adjustment_type)
        if prefix is None:
            return df

        factor_col = f'{prefix}factor'   # qfq_factor / hfq_factor
        price_cols = ['open', 'high', 'low', 'close']

        if factor_col not in df.columns:
            logger.warning(
                f"[复权降级] 请求 {adjustment_type} 复权，但数据未提供 {factor_col} 列，"
                f"{df.height} 行已按未复权价返回")
            return df

        # 因子全为 1.0 表示没有可用的除权事件：乘以 1.0 后仍是原始价，
        # 若静默通过，上游会把未复权价当成复权结果用于回测/指标，必须显式可见。
        # 判定分级：该类型普遍无分红 → INFO；该类型多数有分红却无记录 → WARNING。
        non_null = df[factor_col].drop_nulls()
        if df.height > 0 and non_null.len() == df.height and bool((non_null == 1.0).all()):
            if code is None:
                logger.warning(
                    f"[复权降级] 请求 {adjustment_type} 复权，但 {factor_col} 全为 1.0"
                    f"（{df.height} 行），无可用除权事件，已按未复权价返回；"
                    "调用方未提供标的代码，无法判定是否属该类型常态")
            else:
                info = _classify_qfq_degradation(code, df.height, factor_col)
                collector = getattr(_QFQ_DEGRADE_STATE, 'collector', None)
                if collector is not None:
                    collector.add(info)
                elif info['level'] == 'WARNING':
                    logger.warning(info['message'])
                else:
                    logger.info(info['message'])

        # === 用因子列实时算复权价 ===
        factor_expr = pl.col(factor_col)
        exprs = []
        for col in price_cols:
            adjusted = (pl.col(col) * factor_expr).alias(col)
            exprs.append(adjusted)
        result = df.with_columns(exprs)

        # hfq 是回测/计算口径：涨跌停等交易所规则定义在原始价上，除权日
        # 因子跳变会让"复权价 / 前收复权价"的比值失真（误触发/误放行）。
        # 保留 raw_open / raw_close 双价格列：撮合内核用原始价判定涨跌停，
        # 指标与收益仍在复权空间计算。
        if adjustment_type == 'hfq':
            result = result.with_columns([
                df['open'].alias('raw_open'),
                df['close'].alias('raw_close'),
            ])
        return result

    def _get_data_from_database(self, data_type: str, code: str,
                                 start_date: str, end_date: str,
                                 frequency: str,
                                 adjustment_type: str = 'hfq',
                                 as_of: date | None = None) -> pl.DataFrame:
        """
        从数据库获取原始行情 + 复权因子，as_of 时截断 qfq_factor。

        DB 返回的 qfq_factor 是全量因子（含所有已知除权事件）。
        当 as_of 非空且 adjustment_type='qfq' 时，把 as_of 之后的除权
        事件从 qfq_factor 中回滚——保证观察者在 as_of 时点看到的
        [start, as_of] 段前复权价，与今天看到的同段价格完全一致。
        hfq_factor 永远不需要 as_of（后复权只影响 ex_date 之后的行，
        历史行天然 PIT 安全）。

        Returns:
            pl.DataFrame: 含原始 open/high/low/close + qfq_factor/hfq_factor
                          （as_of 截断后的 qfq_factor）
        """
        if not self.db_manager or not self.db_manager.is_connected():
            return pl.DataFrame()

        try:
            from sqlalchemy import select

            module_path = f"src.database.models.{data_type}"
            module = __import__(module_path, fromlist=[f"{data_type.capitalize()}Daily"])
            model_class = getattr(module, f"{data_type.capitalize()}Daily")

            engine = getattr(self.db_manager, 'engine', None)
            if engine is None:
                return pl.DataFrame()

            start_bound = self._parse_date_bound(start_date)
            end_bound = self._parse_date_bound(end_date)

            # 直接走 pl.read_database：一次 Arrow 批量拉取，替代 ORM 逐行
            # 实例化 + Python dict 组装，10 年单票（约 2500 行）由数百毫秒降到毫秒级。
            columns = [
                model_class.trade_date,
                model_class.open,
                model_class.high,
                model_class.low,
                model_class.close,
                model_class.vol.label('volume'),
                model_class.amount,
            ]
            if hasattr(model_class, 'qfq_factor'):
                columns.append(model_class.qfq_factor)
            if hasattr(model_class, 'hfq_factor'):
                columns.append(model_class.hfq_factor)

            stmt = (
                select(*columns)
                .where(model_class.ts_code == code)
                .where(model_class.trade_date >= (start_bound or start_date))
                .where(model_class.trade_date <= (end_bound or end_date))
                .order_by(model_class.trade_date)
            )

            with engine.connect() as conn:
                df = pl.read_database(stmt, conn)

            if df.is_empty():
                return pl.DataFrame()

            df = self._normalize_trade_date(df)

            # 本地快照是唯一权威因子源：库内 stock_daily 的因子列抽样几乎恒 1.0。
            # 命中快照时以快照覆盖（随后 as_of 回滚仍生效）；快照缺票且库内因子
            # 恒 1.0 时剔除因子列，避免把未复权价当作复权价返回。
            if 'qfq_factor' in df.columns or 'hfq_factor' in df.columns:
                try:
                    from src.data.local_store import get_local_factor_store
                    from src.data.local_store.store import overlay_factor_snapshot

                    store = get_local_factor_store(getattr(self, 'config', None))
                    snapshot = store.factors(code)
                    df = overlay_factor_snapshot(df, code, store)
                    if (snapshot is None or snapshot.is_empty()) and self._factors_all_one(df):
                        logger.warning(
                            f"{code} 库内因子列恒为 1.0 且本地快照无该票，"
                            "已剔除因子列（复权将回退为原始价）")
                        drop_cols = [c for c in ('qfq_factor', 'hfq_factor') if c in df.columns]
                        df = df.drop(drop_cols)
                except (ImportError, OSError, ValueError, TypeError) as exc:
                    logger.debug(f"本地因子快照覆盖失败，保留库内因子列: {exc}")

            # as_of 截断：ex_date > as_of 的事件是观察者还不知道的，从 qfq_factor 中回滚
            if as_of is not None and adjustment_type == 'qfq' and 'qfq_factor' in df.columns:
                df = self._rollback_qfq_factor(df, code, as_of)

            return MemoryOptimizer.optimize_dataframe(df, enable_sparse=True)

        # 兜底理由：数据库取数失败降级返回空表
        except Exception as e:  # noqa: BLE001
            logger.warning(f"从数据库获取{data_type}数据失败: {e}")
            return pl.DataFrame()

    @staticmethod
    def _factors_all_one(df: pl.DataFrame) -> bool:
        """判断因子列是否（在区间内）全部为 1.0，即等价于未复权。"""
        cols = [c for c in ('qfq_factor', 'hfq_factor') if c in df.columns]
        if not cols:
            return True
        return all(df[c].min() == 1.0 and df[c].max() == 1.0 for c in cols)

    def _get_dividend_events(self, code: str, as_of: date) -> pl.DataFrame:
        """读取 ``ex_date > as_of`` 的除权事件，本地分红快照优先。

        本地快照命中时零公网往返；仅在本地快照不可用/为空且显式允许远程时
        才回退 MySQL，保持 PIT 截断语义与旧路径一致。
        """
        columns = ['ex_date', 'cash_div', 'share_div',
                   'rights_issue_ratio', 'rights_issue_price']

        started = time.perf_counter()
        try:
            from src.data.local_store import get_local_factor_store
            from src.data.local_store.expectation import MissingLocalDataError

            store = get_local_factor_store(getattr(self, 'config', None))
            if getattr(store, 'enabled', False) and not store.has_dividend_snapshot():
                # 本地列存已启用却整体缺分红快照：按「无除权事件」继续会让收益
                # 系统性虚增（与 corporate_actions 的 fail-closed 同一口径）。
                raise MissingLocalDataError(
                    f'[data-fetcher] 本地分红快照不存在: '
                    f'{getattr(store, "dividend_path", None)}；'
                    '本地列存已启用，拒绝把「读不到分红」当作「无除权事件」')
            local = store.dividends(code)
        except MissingLocalDataError:
            raise
        except (ImportError, OSError, ValueError, TypeError) as exc:
            logger.warning(f"读取 {code} 本地分红快照失败，回退数据库: {exc}")
            local = None
        if local is not None and not local.is_empty():
            events = local.filter(
                pl.col('ex_date').is_not_null() & (pl.col('ex_date') > as_of)
            ).select(columns).sort('ex_date')
            route_metrics.record(route_metrics.ROUTE_LOCAL, hit=True,
                                 elapsed_ms=(time.perf_counter() - started) * 1000)
            if not events.is_empty():
                return events

        if not remote_database_enabled(getattr(self, 'config', None)):
            return pl.DataFrame()
        if not self.db_manager or not self.db_manager.is_connected():
            return pl.DataFrame()

        try:
            from sqlalchemy import select

            from src.database.models.stock import StockDividend

            stmt: Any = (
                select(
                    StockDividend.ex_date,
                    StockDividend.cash_div,
                    StockDividend.share_div,
                    StockDividend.rights_issue_ratio,
                    StockDividend.rights_issue_price,
                )
                .where(StockDividend.ts_code == code)
                .where(cast(Any, StockDividend.ex_date > as_of))
                .order_by(StockDividend.ex_date)
            )
            with self.db_manager.engine.connect() as conn:
                events = pl.read_database(stmt, conn)
            route_metrics.record(route_metrics.ROUTE_DB, hit=not events.is_empty(),
                                 elapsed_ms=(time.perf_counter() - started) * 1000)
            return events
        except Exception as exc:  # noqa: BLE001
            # 除权事件直接影响复权与收益；读取失败必须显式失败，不能伪装成「无事件」。
            logger.error(f"读取 {code} 除权事件失败: {exc}")
            raise DataSourceException(
                source='StockDividend',
                message=f"读取 {code} 除权事件失败，拒绝按「无事件」继续",
                details={'code': code, 'as_of': str(as_of)},
                cause=exc,
            ) from exc

    @staticmethod
    def _rollback_qfq_factor(df: pl.DataFrame, code: str,
                             as_of: date) -> pl.DataFrame:
        """把 qfq_factor 回滚到 as_of 观察锚点（向量化，O(N log N)）。

        因子快照以最新交易日 L 为锚：qfq[t] = ∏{ex_date > t, e <= L} f_e。
        因此 as_of 时点可见的因子为：

            qfq_asof[t] = qfq[t] / qfq[as_of]   (t <= as_of)
            qfq_asof[t] = 1.0                   (t >  as_of 的未来行)

        与旧事件连乘实现的等价关系：qfq[t] / qfq[as_of] 恰好等于
        ∏{ex_date > max(t, as_of)} f_e，但不再需要事件表，也不再依赖“事件日
        之前的收盘价”。这样请求区间早于事件日时不会用错前收；快照若提前含
        未来事件，该事件在分子分母同时出现而相互抵消，两种情形下 PIT 语义都
        精确。hfq 不在此处处理（后复权天然 PIT 安全）。

        ``code`` 保留在签名中以维持调用方接口一致（本实现不再按标的读事件）。
        """
        import numpy as np

        if df.is_empty() or 'qfq_factor' not in df.columns:
            return df

        # 本地列存帧用 date 列，远程库帧用 trade_date；统一转 Datetime 比较。
        date_col = resolve_date_column(df.columns, prefer='trade_date')
        if date_col is None:
            raise ValueError(
                '前复权快照缺少日期列：既没有 date 也没有 trade_date，'
                f'实得列 {df.columns}')
        date_series = df[date_col]
        if date_series.dtype in (pl.Date, pl.Datetime):
            trade_dates = date_series.cast(pl.Datetime).to_numpy()
        else:
            trade_dates = date_series.cast(pl.Utf8).str.strptime(
                pl.Datetime, format='%Y-%m-%d', strict=False).to_numpy()

        qfq = df['qfq_factor'].to_numpy().astype(np.float64)
        visible = trade_dates <= np.datetime64(as_of)
        if not visible.any():
            # as_of 早于区间首行：所有行都在观察日之后，前复权因子记 1.0
            return df.with_columns(
                pl.Series('qfq_factor', np.ones_like(qfq), dtype=pl.Float64))

        anchor = qfq[visible][-1]  # as_of 当日（或之前最近一行）的锚定因子
        if not np.isfinite(anchor) or anchor <= 0:
            return df

        rolled = np.where(visible, qfq / anchor, 1.0)
        return df.with_columns(pl.Series('qfq_factor', rolled, dtype=pl.Float64))

    @staticmethod
    def _dividend_event_factor(dividend) -> float | None:
        """
        从除权除息事件对象计算单次事件的复权因子。

        公式统一收口到 adj_factor_calculator.calc_dividend_event_factor，
        此处仅做 ORM 对象字段适配。

        返回值 = numerator / denominator，前复权每次乘这个值。
        """
        from src.data.adj_factor_calculator import calc_dividend_event_factor

        def _orm_number(field: str) -> float:
            """ORM 列可空：NULL 表示「该次事件无该项」，属合法口径，显式补 0.0。

            与「数据没给到」的区分收口在 ``calc_dividend_event_factor``：那里
            收到 None 直接报错，收到 0.0 视为确实无该项。
            """
            raw = getattr(dividend, field, None)
            return 0.0 if raw is None else float(raw)

        return calc_dividend_event_factor(
            prev_close=getattr(dividend, 'prev_close', None),
            cash_div=_orm_number('cash_div'),
            share_div=_orm_number('share_div'),
            rights_ratio=_orm_number('rights_issue_ratio'),
            rights_price=_orm_number('rights_issue_price'),
        )

    def _remote_sources_allowed(self) -> bool:
        """运行时是否允许调度远程数据源。

        开关位于 `config.data.allow_remote_sources`（默认 False）：
        关闭时运行时的取数链路只读本地通达信文件，不调用 Baostock/AkShare，
        也不发起任何网络请求；命令行批量同步需显式开启后才走远程。
        """
        return remote_sources_enabled(self.config)

    def _local_day_file_path(self, code: str) -> Path | None:
        """按通达信本地目录规则推导 .day 文件路径。

        配置缺少 tdx_data_path 或代码无法解析时返回 None（无法定位本地文件）。
        """
        tdx_data_path = getattr(getattr(self.config, 'data', None), 'tdx_data_path', None)
        if not tdx_data_path:
            return None
        try:
            symbol, market = parse_code(code)
        except (TypeError, ValueError):
            return None
        return build_day_file_path(tdx_data_path, market.lower(), symbol)

    @staticmethod
    def _raise_local_only_unavailable(type_name: str, code: str, data_type: str,
                                      local_file: Path | None, *,
                                      file_missing: bool,
                                      reason: str = 'no_data') -> None:
        """远程禁用且本地取不到数据时抛出可展示的结构化异常。

        UI 调用方（后台任务）会把异常转成 `task_error` 展示，因此不能再像
        以往那样静默返回空表——用户会误以为"该标的本就没有数据"。

        ``reason`` 区分四种成因，避免把「源端更新后回退失败」「文件解析失败」
        统一报成「无数据」而误导定位：
        ``file_missing`` / ``stale`` / ``parse_failed`` / ``no_sources``。
        """
        if local_file is None:
            detail = "本地通达信数据路径未配置或代码无法解析，且远程已禁用"
        elif file_missing:
            detail = f"本地无此文件且远程已禁用: {local_file}"
            reason = 'file_missing'
        elif reason == 'stale':
            detail = f"本地列存落后于源端且回退通达信后仍未取到数据: {local_file}"
        elif reason == 'parse_failed':
            detail = f"本地通达信文件解析失败且远程已禁用: {local_file}"
        elif reason == 'no_sources':
            detail = ("没有已注册的数据源（远程已禁用）："
                      f"本地列存未覆盖且无法回退通达信: {local_file}")
        else:
            detail = f"本地通达信文件无数据且远程已禁用: {local_file}"
        logger.error(f"无法获取{type_name}{code}数据（{detail}）",
                     **{"symbol": code, "data_type": data_type,
                        "local_file": str(local_file) if local_file else None,
                        "reason": reason})
        raise DataSourceException(
            source='TdxHandler',
            message=f"获取{type_name}{code}失败：{detail}",
            details={
                'code': code,
                'data_type': data_type,
                'local_file': str(local_file) if local_file else None,
                'reason': reason,
                'remote_sources_enabled': False,
            },
        )

    def _get_data_from_sources(self, data_type: str, code: str, start_date: str, end_date: str, frequency: str, adjustment_type: str = 'hfq',
                               local_declined: List[str] | None = None) -> pl.DataFrame:
        """
        从多个数据源获取数据（优化版）

        策略：
        1. 优先尝试本地源（TDX）：同步调用，5s 超时，成功即返回
        2. 本地失败后，按既定优先级串行尝试远程源：每源 10s 超时，成功即停止，
           失败或返回空才落到下一个源（并发竞速会让命中源随网络抖动漂移，
           导致复权口径不可复现）
        3. 远程开关（data.allow_remote_sources）关闭时跳过第 2 步：
           本地 .day 文件缺失立即抛错，不再等待远程超时

        Args:
            data_type: 数据类型 ('stock' | 'index')
            code: 代码
            start_date: 开始日期
            end_date: 结束日期
            frequency: 数据频率
            adjustment_type: 复权类型
            local_declined: 本地列存放弃原因（``'stale'`` 表示源端比列存新），
                用于把失败原因归到「源端更新」而不是笼统的「无数据」

        Returns:
            pl.DataFrame: 数据

        Raises:
            DataSourceException: 远程禁用时本地文件缺失，或全部数据源故障
        """
        type_name = {'stock': '股票', 'index': '指数', 'fund': '基金'}.get(data_type, data_type)
        remote_allowed = self._remote_sources_allowed()
        local_file = self._local_day_file_path(code)

        def _local_failure_reason() -> str:
            """把「为什么本地取不到」翻译成可区分的 reason。"""
            if local_declined and 'stale' in local_declined:
                return 'stale'
            if attempts.all_failed:
                return 'parse_failed'
            return 'no_data'

        # 远程禁用：本地 .day 路径是确定的，缺失即立即失败，
        # 不进入任何源调用（避免 5s 本地超时与 10s/15s 远程超时）。
        if not remote_allowed and local_file is not None and not local_file.exists():
            self._raise_local_only_unavailable(
                type_name, code, data_type, local_file, file_missing=True)

        # 按能力 + 可用性过滤数据源
        candidates = self._get_candidate_sources(data_type)
        if not candidates:
            if not remote_allowed:
                self._raise_local_only_unavailable(
                    type_name, code, data_type, local_file, file_missing=False,
                    reason='no_sources')
            logger.warning(f"没有可用的数据源来获取{data_type}数据")
            return pl.DataFrame()

        # 逐源记账：区分「源故障」与「源正常但无该标的数据」
        attempts = _SourceAttempts()

        # 分离本地与远程：未登记能力的源按「非本地」处理，与 _get_candidate_sources
        # 的 .get 口径一致，缺键不抛 KeyError
        local_sources = [
            s for s in candidates
            if self._source_capabilities.get(s, {}).get('is_local', False)]
        # 远程开关关闭时直接清空远程候选：不调度、不发网络请求
        remote_sources = (
            [s for s in candidates
             if not self._source_capabilities.get(s, {}).get('is_local', False)]
            if remote_allowed else []
        )

        # 1. 本地优先（同步尝试，命中即返回）
        if local_sources:
            local_sources.sort(key=lambda s: self._get_source_priority(getattr(s, 'name', s.__class__.__name__)))
            for src in local_sources:
                data = self._try_source_with_timeout(
                    src, data_type, code, start_date, end_date, frequency, adjustment_type,
                    timeout=5, attempts=attempts,
                )
                if data is not None and not data.is_empty():
                    source_name = getattr(src, 'name', src.__class__.__name__)
                    logger.info(f"本地源 {source_name} 命中{type_name}{code}",
                                **{"symbol": code, "source": source_name, "data_type": data_type})
                    return data

        # 2. 远程串行 failover（按优先级依次尝试，每源 10s 超时，命中即停止）
        if remote_sources:
            logger.info(f"按优先级串行从{len(remote_sources)}个远程源获取{type_name}{code}数据",
                        **{"symbol": code, "data_type": data_type, "remote_sources": len(remote_sources)})
            data = self._try_remote_sources_sequential(
                remote_sources, data_type, code, start_date, end_date, frequency, adjustment_type,
                per_source_timeout=10, attempts=attempts,
            )
            if not data.is_empty():
                return data
            self._raise_if_all_sources_failed(attempts, type_name, code, data_type)
            return data

        if not remote_allowed:
            # 远程禁用：本地取不到数据就是终态，显式报错，不静默返回空表
            self._raise_local_only_unavailable(
                type_name, code, data_type, local_file, file_missing=False,
                reason=_local_failure_reason())

        self._raise_if_all_sources_failed(attempts, type_name, code, data_type)
        logger.warning(f"无法从任何数据源获取{type_name}{code}数据",
                       **{"symbol": code, "data_type": data_type})
        return pl.DataFrame()

    @staticmethod
    def _raise_if_all_sources_failed(attempts: _SourceAttempts, type_name: str,
                                     code: str, data_type: str) -> None:
        """全部尝试过的源都故障时抛结构化异常；只要有一个源正常返回空结果就视为无数据。"""
        if not attempts.all_failed:
            return

        failed_sources = list(attempts.failed)
        logger.error(f"全部{attempts.attempted}个数据源获取{type_name}{code}均失败",
                     **{"symbol": code, "data_type": data_type, "failed_sources": failed_sources,
                        "tried_sources": list(attempts.tried),
                        "failure_reasons": dict(attempts.reasons)})
        raise DataSourceException(
            source=','.join(failed_sources),
            message=f"全部 {attempts.attempted} 个数据源获取{type_name}{code}均失败",
            details={
                'code': code,
                'data_type': data_type,
                'attempted': attempts.attempted,
                'failed_sources': failed_sources,
                'tried_sources': list(attempts.tried),
                'failure_reasons': dict(attempts.reasons),
            },
        )

    def _get_candidate_sources(self, data_type: str) -> List:
        """获取支持该数据类型、当前可用且未处于熔断期的数据源"""
        available = self.get_available_sources()
        key = f'supports_{data_type}'
        candidates = [s for s in available if self._source_capabilities.get(s, {}).get(key, False)]
        healthy = [s for s in candidates if self._is_source_usable(s)]
        # 全部熔断时回退到原始候选：健康检查用于降权而非彻底锁死取数路径
        return healthy or candidates

    def _is_source_usable(self, source) -> bool:
        """数据源是否可用：健康检查通过，或已过熔断冷却期（半开探测）。"""
        name = getattr(source, 'name', source.__class__.__name__)
        if self._health_checker.is_source_available(name):
            return True
        info = self._health_checker.get_health_info(name)
        if not info or not info.last_failure_time:
            return True
        return time.time() - info.last_failure_time > self._health_cooldown

    def _get_executor(self) -> ThreadPoolExecutor:
        """获取（或懒创建）复用的线程池

        双检锁：先用一次廉价判断挡住绝大多数已创建的调用，仅在确实需要创建时
        再持锁复查。这样既保留热路径开销，又避免多线程并发首用时建出两个线程池
        （其中一个会失去引用、线程永不回收）。
        """
        executor = self._executor
        if executor is not None and not getattr(executor, '_shutdown', False):
            return executor

        with self._executor_lock:
            executor = self._executor
            if executor is None or getattr(executor, '_shutdown', False):
                max_workers = self.config.data.max_workers if hasattr(self.config, 'data') else 5
                executor = ThreadPoolExecutor(
                    max_workers=max(2, min(max_workers, 8)),
                    thread_name_prefix='DataFetcher',
                )
                self._executor = executor
            return executor

    def close(self) -> None:
        """释放取数资源（线程池 + 子进程池），可重复调用。

        DataFetcher 是长驻对象：线程池按需创建后一直复用，不再随单次取数
        创建/销毁。进程退出或明确不再使用时调用本方法，把常驻线程真正回收，
        避免反复新建 DataFetcher 造成线程数单调增长。
        """
        with self._executor_lock:
            executor, self._executor = self._executor, None
        if executor is not None:
            try:
                executor.shutdown(wait=False, cancel_futures=True)
            # 兜底理由：旧版本 ThreadPoolExecutor 不支持 cancel_futures
            except TypeError:
                executor.shutdown(wait=False)

        with self._process_lock:
            pool, self._process_executor = self._process_executor, None
        if pool is not None:
            try:
                pool.shutdown(wait=False, cancel_futures=True)
            # 兜底理由：旧版本 ProcessPoolExecutor 不支持 cancel_futures
            except TypeError:
                pool.shutdown(wait=False)

    def __enter__(self) -> "DataFetcher":  # noqa: UP037
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> Literal[False]:
        self.close()
        return False


    def _build_source_call(self, source, data_type, code, start_date, end_date,
                            frequency, adjustment_type):
        """构造数据源调用参数

        Returns:
            (method_name, kwargs) 或 None（源不支持该数据类型）
        """
        # 日/周/月线在数据源层统一按日线获取，聚合由 _convert_frequency 负责
        freq = 'daily' if frequency in ('1d', '1w', '1m') else 'minute'

        if data_type == 'stock':
            if hasattr(source, 'get_stock_data'):
                kwargs = {
                    'ts_code': code,
                    'start_date': start_date,
                    'end_date': end_date,
                    'freq': freq,
                }
                adjust_param = self._resolve_adjust_param(source)
                if adjust_param:
                    kwargs[adjust_param] = adjustment_type
                else:
                    source_name = getattr(source, 'name', source.__class__.__name__)
                    logger.warning(
                        f"数据源 {source_name} 的 get_stock_data 不接受复权参数，"
                        f"将按源默认口径返回（可能为未复权价）"
                    )
                return 'get_stock_data', kwargs
            if hasattr(source, 'get_kline_data'):
                return 'get_kline_data', {
                    'stock_code': code,
                    'start_date': start_date,
                    'end_date': end_date,
                    'adjust': adjustment_type,
                }
        elif data_type == 'fund':
            # 基金优先专有方法；TDX 等本地源直接用 get_stock_data 读同一 .day
            if hasattr(source, 'get_fund_data'):
                kwargs = {
                    'ts_code': code,
                    'start_date': start_date,
                    'end_date': end_date,
                    'freq': freq,
                }
                adjust_param = self._resolve_adjust_param(source)
                if adjust_param:
                    kwargs[adjust_param] = adjustment_type
                return 'get_fund_data', kwargs
            if hasattr(source, 'get_stock_data'):
                kwargs = {
                    'ts_code': code,
                    'start_date': start_date,
                    'end_date': end_date,
                    'freq': freq,
                }
                adjust_param = self._resolve_adjust_param(source)
                if adjust_param:
                    kwargs[adjust_param] = adjustment_type
                return 'get_stock_data', kwargs
            if hasattr(source, 'get_kline_data'):
                return 'get_kline_data', {
                    'stock_code': code,
                    'start_date': start_date,
                    'end_date': end_date,
                    'adjust': adjustment_type,
                }
        else:  # 'index'
            if hasattr(source, 'get_index_data'):
                return 'get_index_data', {
                    'ts_code': code,
                    'start_date': start_date,
                    'end_date': end_date,
                    'freq': freq,
                }
            if hasattr(source, 'get_kline_data'):
                return 'get_kline_data', {
                    'stock_code': code,
                    'start_date': start_date,
                    'end_date': end_date,
                    'adjust': 'none',
                }

        # 源不支持该数据类型
        source_name = getattr(source, 'name', source.__class__.__name__)
        logger.debug(f"数据源 {source_name} 不支持 {data_type} 数据获取")
        return None

    def _resolve_adjust_param(self, source) -> str | None:
        """
        解析数据源 get_stock_data 接受的复权参数名

        兼容两种命名约定：adjustment_type（标准）与 adjust（历史/第三方）。
        两者都不存在时返回 None，由调用方告警，避免复权参数被静默丢弃。

        Returns:
            str | None: 'adjustment_type' / 'adjust' / None
        """
        # 以类为缓存键：id(source) 会因对象回收被复用，导致不同数据源串用解析结果
        cache_key = ('adjust_param', type(source))
        if cache_key not in self._method_sig_cache:
            try:
                params = inspect.signature(source.get_stock_data).parameters
                if 'adjustment_type' in params:
                    self._method_sig_cache[cache_key] = 'adjustment_type'
                elif 'adjust' in params:
                    self._method_sig_cache[cache_key] = 'adjust'
                else:
                    self._method_sig_cache[cache_key] = None
            except (TypeError, ValueError):
                self._method_sig_cache[cache_key] = None
        return self._method_sig_cache[cache_key]

    def _fetch_from_source(self, source, method_name, **kwargs):
        """
        从单个数据源获取数据

        Args:
            source: 数据源
            method_name: 方法名
            **kwargs: 方法参数

        Returns:
            tuple: (成功标志, 数据, 错误信息)；空结果不算故障，error 留空
        """
        start_time = time.time()
        success = False
        error_message = ""

        # 获取数据源名称，兼容传统处理器和插件数据源
        source_name = getattr(source, 'name', source.__class__.__name__)

        try:
            logger.info(f"从{source_name}获取数据")
            result = getattr(source, method_name)(**kwargs)

            if result is not None:
                # 检查是否为DataFrame
                if hasattr(result, 'is_empty'):
                    if not result.is_empty():
                        # 内存优化
                        optimized_result = MemoryOptimizer.optimize_dataframe(result, enable_sparse=True)
                        success = True
                        return True, optimized_result, ""
                elif hasattr(result, 'collect'):
                    # 处理LazyFrame
                    collected_result = result.collect()
                    if not collected_result.is_empty():
                        # 内存优化
                        optimized_result = MemoryOptimizer.optimize_dataframe(collected_result, enable_sparse=True)
                        success = True
                        return True, optimized_result, ""
                else:
                    # 处理其他类型的结果
                    try:
                        df = pl.DataFrame(result)
                        if not df.is_empty():
                            # 内存优化
                            optimized_result = MemoryOptimizer.optimize_dataframe(df, enable_sparse=True)
                            success = True
                            return True, optimized_result, ""
                    # 兜底理由：内存优化失败退回未优化数据
                    except Exception as exc:  # noqa: BLE001
                        # 内存优化失败不影响主流程，退回未优化的原始 DataFrame
                        logger.debug(f"内存优化失败，使用未优化数据: {exc}")
                return False, None, ""
            else:
                return False, None, ""
        # 兜底理由：多源取数整体兜底返回失败
        except Exception as e:  # noqa: BLE001
            error_message = str(e)
            logger.warning(f"从{source_name}获取数据失败: {e}")
            return False, None, error_message
        finally:
            # 记录监控数据
            response_time = time.time() - start_time
            global_monitoring_system.record_data_source_request(source_name, response_time, success)
            # 空结果（该源没有这只标的的数据）不算故障，否则会误熔断正常数据源
            if success or error_message:
                self._health_checker.record_request(source_name, success, response_time, error_message)

            # 更新数据源优先级
            if source_name not in self.source_priorities:
                self.source_priorities[source_name] = []
            self.source_priorities[source_name].append(response_time)
            # 只保留最近10次的响应时间
            if len(self.source_priorities[source_name]) > 10:
                self.source_priorities[source_name] = self.source_priorities[source_name][-10:]

    @staticmethod
    def _consume_late_result(future):
        """消费超时后才完成的 future。

        线程无法被中断，超时只是调用方不再等待；这里读取一次异常，
        避免 "exception was never retrieved" 泄漏，也便于排查慢源。
        """
        if future.cancelled():
            return
        try:
            future.exception()
        # 兜底理由：子进程池被终止后 exception() 会抛 BrokenProcessPool
        except Exception:  # noqa: BLE001
            return

    def _get_source_priority(self, source_name: str) -> float:
        """
        获取数据源优先级

        Args:
            source_name: 数据源名称

        Returns:
            float: 优先级值，越小优先级越高
        """
        if source_name not in self.source_priorities or not self.source_priorities[source_name]:
            return 9999  # 默认优先级
        return sum(self.source_priorities[source_name]) / len(self.source_priorities[source_name])
