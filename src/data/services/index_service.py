#!/usr/bin/env python3

"""
指数数据服务

负责指数名称/ts_code 解析、按分类过滤，以及从通达信日线文件
枚举指数最新行情。UI 层只负责展示格式化，不再直接执行 SQL。
"""

import atexit
import contextlib
import threading
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
from datetime import time as dt_time
from pathlib import Path
from typing import Any, cast

from loguru import logger

from src.data.tdx_day_parser import read_latest_quote
from src.utils.code_converter import is_index_code, to_index_ts_code, to_tdx_file_stem
from src.utils.exceptions import DataException

# 进程内复用的 HTTP 会话：避免每次采样新建连接池（Session 泄漏），
# 由 atexit 在进程退出时统一关闭。
_SHARED_HTTP_SESSION: Any = None
_SHARED_HTTP_SESSION_LOCK = threading.Lock()

# 指数列表读盘并发度：每个 .day 只读末尾两根，属 IO 密集型；
# 与行情个股页扫描保持同一取值，超过该值受磁盘与 GIL 限制反而变慢
_QUOTE_READ_WORKERS = 8


def _shared_http_session() -> Any:
    """返回进程内唯一的 ``requests.Session``（首次调用时创建并注册退出关闭）。"""
    global _SHARED_HTTP_SESSION
    with _SHARED_HTTP_SESSION_LOCK:
        if _SHARED_HTTP_SESSION is None:
            import requests  # noqa: PLC0415

            session = requests.Session()
            atexit.register(session.close)
            _SHARED_HTTP_SESSION = session
        return _SHARED_HTTP_SESSION


class IndexService:
    """指数元数据与最新行情查询服务。"""

    def __init__(self, tdx_data_path: str | None, db_manager: Any = None,
                 cache_ttl_seconds: int = 300,
                 intraday_ttl_seconds: int = 10) -> None:
        self._tdx_data_path = Path(tdx_data_path) if tdx_data_path else None
        self._db_manager = db_manager
        self._cache_ttl_seconds = cache_ttl_seconds
        self._cache_time = 0.0
        self._file_name_map: dict[str, str] = {}
        self._name_ts_code_map: dict[str, str] = {}
        self._normalized_ts_code_map: dict[str, str] = {}
        self._local_basic_loaded = False
        self._local_basic_cache: Any = None
        # 盘中实时快照：短 TTL 缓存 + 失败冷却，避免 UI 高频刷新放大外网请求
        self._intraday_ttl_seconds = intraday_ttl_seconds
        self._intraday_cache: dict[str, tuple[float, dict[str, Any]]] = {}
        self._intraday_cooldown_until = 0.0
        self._intraday_warned = False
        # 当日是否交易日的判定缓存：(交易日, 依据)。日历判定含法定节假日与临时休市，
        # 每次刷新都查会重复读盘并在未覆盖区间刷告警，按日缓存即可。
        self._session_day_cache: tuple[date, tuple[bool, str]] | None = None

    def _local_basic(self) -> Any:
        """本地 ``meta/index_basic.parquet`` 快照；缺失时返回 None。"""
        if self._local_basic_loaded:
            return self._local_basic_cache
        self._local_basic_loaded = True
        try:
            from src.data.local_store.store import resolve_store_root  # noqa: PLC0415
            from src.utils.config import get_config  # noqa: PLC0415

            path = Path(resolve_store_root(get_config())) / 'meta' / 'index_basic.parquet'
            if path.is_file():
                import polars as pl  # noqa: PLC0415

                self._local_basic_cache = pl.read_parquet(path)
                logger.info(
                    f"从本地快照加载了 {self._local_basic_cache.height} 条指数基础信息")
        # 兜底理由：快照不可用时回退远程 index_basic，不阻断服务
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"读取本地 index_basic 快照失败: {exc}")
        return self._local_basic_cache

    # ------------------------------------------------------------------
    # 指数名称 / ts_code 解析
    # ------------------------------------------------------------------

    def _load_index_maps(self) -> None:
        """从 index_basic 加载名称映射（带 TTL 缓存，失败时回退上次结果）。"""
        now_ts = time.time()
        if now_ts - self._cache_time <= self._cache_ttl_seconds:
            return

        file_name_map: dict[str, str] = {}
        name_ts_code_map: dict[str, str] = {}
        normalized_ts_code_map: dict[str, str] = {}

        local = self._local_basic()
        if local is not None:
            for ts_code, name in local.select(['ts_code', 'name']).iter_rows():
                if not ts_code or not name or not is_index_code(ts_code):
                    continue
                try:
                    file_name = to_tdx_file_stem(ts_code)
                except (TypeError, ValueError):
                    continue
                file_name_map[file_name] = name
                name_ts_code_map[name] = ts_code
                normalized_ts_code_map[self.normalize_index_name(name)] = ts_code
            self._file_name_map = file_name_map
            self._name_ts_code_map = name_ts_code_map
            self._normalized_ts_code_map = normalized_ts_code_map
            self._cache_time = now_ts
            logger.info(f"从本地快照加载了 {len(file_name_map)} 个指数名称")
            return

        try:
            if self._db_manager:
                from sqlalchemy import text

                session = self._db_manager.get_session()
                if session:
                    # 指数口径统一委托 code_converter.is_index_code，
                    # 不再在 SQL / Python 里维护一份前缀表
                    sql = text(
                        "SELECT ts_code, name FROM index_basic WHERE name IS NOT NULL"
                    )

                    result = session.execute(sql)
                    for row in result:
                        ts_code, name = row[0], row[1]
                        if not ts_code or not name or not is_index_code(ts_code):
                            continue

                        try:
                            file_name = to_tdx_file_stem(ts_code)
                        except (TypeError, ValueError):
                            continue
                        file_name_map[file_name] = name

                        name_ts_code_map[name] = ts_code
                        normalized_name = self.normalize_index_name(name)
                        if normalized_name and normalized_name not in normalized_ts_code_map:
                            normalized_ts_code_map[normalized_name] = ts_code

                    with contextlib.suppress(Exception):
                        result.close()

                logger.info(f"从数据表加载了 {len(file_name_map)} 个指数名称")
        except DataException as e:
            logger.warning(f"从数据库获取指数名称失败: {e}")
            file_name_map = self._file_name_map
            name_ts_code_map = self._name_ts_code_map
            normalized_ts_code_map = self._normalized_ts_code_map
            logger.info(f"数据库查询失败，回退使用缓存中的 {len(file_name_map)} 个指数名称")

        self._file_name_map = file_name_map
        self._name_ts_code_map = name_ts_code_map
        self._normalized_ts_code_map = normalized_ts_code_map
        self._cache_time = now_ts

    @staticmethod
    def normalize_index_name(name: str) -> str:
        """标准化指数名称，提升导航名称与表内名称的匹配成功率。"""
        if not name:
            return ""

        normalized = str(name).strip().replace(" ", "")
        for token in ("（", "）", "(", ")", "-", "_", ".", "·", "成份", "成分", "指数", "指"):
            normalized = normalized.replace(token, "")
        return normalized

    def resolve_ts_code(self, index_name_or_code: str) -> str:
        """
        根据指数名称或代码解析标准 ts_code。

        Args:
            index_name_or_code: 指数名称、纯数字代码或 ts_code

        Returns:
            str: 标准 ts_code（如 399006.SZ），无法解析时原样返回
        """
        if not index_name_or_code:
            return index_name_or_code

        if '.' in index_name_or_code:
            code_part, market_part = index_name_or_code.split('.', 1)
            if market_part.upper() in {'SH', 'SZ', 'BJ'}:
                return f"{code_part}.{market_part.upper()}"

        self._load_index_maps()
        if index_name_or_code in self._name_ts_code_map:
            return self._name_ts_code_map[index_name_or_code]

        normalized_input = self.normalize_index_name(index_name_or_code)
        if normalized_input in self._normalized_ts_code_map:
            return self._normalized_ts_code_map[normalized_input]

        # 名称不完全一致时，尝试模糊匹配（如“科创板指”匹配“上证科创板50成份指数”）
        candidates = [
            (normalized_name, ts_code)
            for normalized_name, ts_code in self._normalized_ts_code_map.items()
            if normalized_name
            and (normalized_input in normalized_name or normalized_name in normalized_input)
        ]
        if candidates:
            candidates.sort(key=lambda item: len(item[0]))
            return candidates[0][1]

        if index_name_or_code.isdigit() and len(index_name_or_code) == 6:
            try:
                return to_index_ts_code(index_name_or_code)
            except (TypeError, ValueError):
                return index_name_or_code

        return index_name_or_code

    # ------------------------------------------------------------------
    # 分类过滤
    # ------------------------------------------------------------------

    @staticmethod
    def _ts_code_to_file_name(ts_code: str) -> str | None:
        """将 ts_code 转换为通达信文件主名（如 000001.SH -> sh000001）。"""
        if not is_index_code(ts_code):
            return None
        try:
            return to_tdx_file_stem(ts_code)
        except (TypeError, ValueError):
            return None

    def _query_category_file_names(self, category: str) -> set[str]:
        """查询指定 category 的指数文件主名集合。数据库不可用时返回空集合。"""
        file_names: set[str] = set()
        local = self._local_basic()
        if local is not None:
            import polars as pl  # noqa: PLC0415

            codes = local.filter(
                pl.col('category') == category)['ts_code'].to_list()
            return {
                name for name in (self._ts_code_to_file_name(c) for c in codes)
                if name
            }
        if not self._db_manager:
            return file_names

        from sqlalchemy import text

        session = self._db_manager.get_session()
        if not session:
            return file_names

        try:
            sql = text("SELECT ts_code FROM index_basic WHERE category = :category_name")
            result = session.execute(sql, {"category_name": category})
            for row in result:
                file_name = self._ts_code_to_file_name(row[0])
                if file_name:
                    file_names.add(file_name)
            with contextlib.suppress(Exception):
                result.close()
        except DataException as e:
            logger.warning(f"按分类过滤指数时查询数据库失败: {e}")
            return set()

        return file_names

    def _query_excluded_file_names(self) -> set[str]:
        """查询需要在沪/深指数总览中排除的创业板/科创板指数。"""
        file_names: set[str] = set()
        local = self._local_basic()
        if local is not None:
            import polars as pl  # noqa: PLC0415

            codes = local.filter(pl.col('category').is_in(
                ['创业板', '科创板']))['ts_code'].to_list()
            return {
                name for name in (self._ts_code_to_file_name(c) for c in codes)
                if name
            }
        if not self._db_manager:
            return file_names

        from sqlalchemy import text

        session = self._db_manager.get_session()
        if not session:
            return file_names

        try:
            sql = text("SELECT ts_code FROM index_basic WHERE category IN ('创业板', '科创板')")
            result = session.execute(sql)
            for row in result:
                file_name = self._ts_code_to_file_name(row[0])
                if file_name:
                    file_names.add(file_name)
            with contextlib.suppress(Exception):
                result.close()
        except DataException as e:
            logger.warning(f"构建创业板/科创板排除列表失败: {e}")
            return set()

        return file_names

    # ------------------------------------------------------------------
    # 最新行情
    # ------------------------------------------------------------------

    def _iter_index_files(self, market_filter: str | None) -> Iterator[tuple[str, str, Path]]:
        """按市场枚举指数 .day 文件，产出 (market, symbol, file_path)。"""
        if self._tdx_data_path is None:
            return

        all_markets = ('sh', 'sz', 'bj')
        markets = (cast(str, market_filter),) if market_filter in all_markets else all_markets
        for market in markets:
            directory = self._tdx_data_path / market / 'lday'
            if not directory.exists():
                continue
            for file_path in sorted(directory.glob(f"{market}*.day")):
                symbol = file_path.stem[2:]
                # 指数判定统一委托 code_converter，避免各处维护前缀表
                if is_index_code(f"{symbol}.{market.upper()}"):
                    yield market, symbol, file_path

    def list_index_quotes(
        self, market_filter: str | None = None, category_filter: str | None = None
    ) -> list[dict[str, Any]]:
        """
        枚举指数并读取最新行情。

        Args:
            market_filter: 'sh' / 'sz' / 'bj'，None 表示全部
            category_filter: index_basic.category，None 表示不过滤

        Returns:
            list: 原始行情字典（date/ts_code/name/open/high/low/close/preclose/
                  volume/amount/change/pct_chg/amplitude）
        """
        self._load_index_maps()

        allowed = self._query_category_file_names(category_filter) if category_filter else None
        excluded = (
            self._query_excluded_file_names()
            if category_filter is None and market_filter in {'sh', 'sz'}
            else set()
        )

        targets: list[tuple[Path, str, str]] = []
        for market, symbol, file_path in self._iter_index_files(market_filter):
            file_name = file_path.stem
            if allowed is not None and file_name not in allowed:
                continue
            if file_name in excluded:
                continue
            targets.append((
                file_path,
                f"{symbol}.{market.upper()}",
                self._file_name_map.get(file_name, symbol),
            ))

        if not targets:
            return []

        # 每个指数要单独 open 一次 .day，磁盘延迟是这一页的主要耗时（1300+ 个文件
        # 串行约 0.5s）；按固定并发读快照、结果按原顺序回填，输出顺序与逐文件扫描一致。
        # 文件数不超过并发度时不建线程池（池的启动开销大于收益，小页面反而变慢）
        if len(targets) <= _QUOTE_READ_WORKERS:
            snapshots = [read_latest_quote(item[0]) for item in targets]
        else:
            with ThreadPoolExecutor(max_workers=_QUOTE_READ_WORKERS) as pool:
                snapshots = list(pool.map(read_latest_quote, (item[0] for item in targets)))

        return [
            self._quote_to_dict(quote, ts_code, name)
            for quote, (_, ts_code, name) in zip(snapshots, targets, strict=False)
            if quote is not None
        ]

    # ------------------------------------------------------------------
    # 盘中实时行情（新浪 hq.sinajs.cn 指数快照，单连接串行）
    # ------------------------------------------------------------------

    # A 股连续竞价时段
    _INTRADAY_SESSIONS = (
        (dt_time(9, 30), dt_time(11, 30)),
        (dt_time(13, 0), dt_time(15, 0)),
    )
    _INTRADAY_URL = 'https://hq.sinajs.cn/list={codes}'
    _INTRADAY_HEADERS = {
        'Referer': 'https://finance.sina.com.cn',
        'User-Agent': 'Mozilla/5.0',
    }
    # 失败后冷却秒数：冷却期内不再外呼，直接让调用方回退日线
    _INTRADAY_COOLDOWN_SECONDS = 60

    @staticmethod
    def _day_is_trading(day: date) -> tuple[bool, str]:
        """按项目交易日历判定 ``day`` 是否交易日，返回 ``(是否交易日, 依据)``。

        唯一入口是 ``trading_calendar.trading_status``（周末 → 法定节假日 →
        交易日历），本模块不再自写周末判断，避免节假日把上一交易日快照
        冒充成当日实时。
        """
        try:
            from src.data.trading_calendar import trading_status  # noqa: PLC0415

            return trading_status(day)
        # 兜底理由：日历不可读时只允许降级为「非实时」，不得反向假定开市
        except Exception as exc:  # noqa: BLE001
            logger.warning(f'交易日历不可用，按非交易时段处理: {exc}')
            return False, f'交易日历不可用（{type(exc).__name__}）'

    def session_status(self, now: datetime | None = None) -> tuple[bool, str]:
        """返回 ``(能否采信实时, 判定依据)``。

        只有「交易日历判定当日为交易日」且「当前时刻落在连续竞价时段」
        同时成立才为 True，依据串直接取自日历，供 UI 自证来源；
        交易日历不可用时按非交易时段处理，回退日线口径。
        """
        moment = now or datetime.now()
        day = moment.date()
        cached = self._session_day_cache
        if cached is None or cached[0] != day:
            cached = (day, self._day_is_trading(day))
            self._session_day_cache = cached
        is_trading_day, day_basis = cached[1]
        if not is_trading_day:
            return False, day_basis
        clock = moment.time()
        for start, end in self._INTRADAY_SESSIONS:
            if start <= clock <= end:
                return True, f'{day_basis}，连续竞价时段'
        return False, f'{day_basis}，非连续竞价时段'

    def is_trading_session(self, now: datetime | None = None) -> bool:
        """当前是否处于可采信实时的连续竞价时段（依据见 ``session_status``）。"""
        return self.session_status(now)[0]

    @staticmethod
    def _sina_code(ts_code: str) -> str:
        """``000001.SH`` -> ``sh000001``。"""
        code, _, market = ts_code.partition('.')
        return f'{market.lower()}{code}' if market else code

    def get_intraday_quote(self, ts_code: str,
                           now: datetime | None = None) -> dict[str, Any] | None:
        """取盘中指数快照，返回结构与 ``get_latest_quote()`` 一致。

        附加三个键便于消费方区分来源：``source``（``intraday``）、
        ``is_intraday``（True）、``time``（采样时刻 ``HH:MM:SS``）。
        「实时」的凭据是 ``session_status()`` 的判定结果（交易日历命中当日为
        交易日 + 落在连续竞价时段），不是本机时钟；传入 ``now`` 只用于判定与
        采样时刻记录。新浪指数快照不含交易所时间戳，``date`` 取经日历确认的
        当日。非交易日、非竞价时段、代码非法、请求失败或处于失败冷却期一律
        返回 None，由调用方回退本地日线（上一交易日收盘口径）。
        """
        if not is_index_code(ts_code):
            return None
        session_open, session_basis = self.session_status(now)
        if not session_open:
            return None

        now_ts = time.time()
        cached = self._intraday_cache.get(ts_code)
        if cached is not None and now_ts - cached[0] <= self._intraday_ttl_seconds:
            return dict(cached[1])
        if now_ts < self._intraday_cooldown_until:
            return None

        try:
            resp = _shared_http_session().get(
                self._INTRADAY_URL.format(codes=self._sina_code(ts_code)),
                headers=self._INTRADAY_HEADERS, timeout=(3, 5))
            if resp.status_code != 200:
                raise RuntimeError(f'HTTP {resp.status_code}')
            text = resp.content.decode('gbk', errors='replace')
        # 兜底理由：实时通道是增强项，任何失败都静默降级到日线，不阻断状态栏
        except Exception as exc:  # noqa: BLE001
            self._intraday_cooldown_until = now_ts + self._INTRADAY_COOLDOWN_SECONDS
            if not self._intraday_warned:
                self._intraday_warned = True
                logger.warning(
                    f"指数实时快照不可用，降级读日线收盘（{self._INTRADAY_COOLDOWN_SECONDS}s "
                    f"内不再重试）: {exc}")
            return None

        try:
            body = text.split('="', 1)[1].rstrip('";\r\n')
            parts = body.split(',')
            if len(parts) < 10:
                raise ValueError(f'快照字段数不足: {len(parts)}')
            open_ = float(parts[1])
            preclose = float(parts[2])
            close = float(parts[3])
            high = float(parts[4])
            low = float(parts[5])
            volume = float(parts[8] or 0)
            amount = float(parts[9] or 0)
        except (IndexError, TypeError, ValueError) as exc:
            self._intraday_cooldown_until = now_ts + self._INTRADAY_COOLDOWN_SECONDS
            logger.warning(f"指数实时快照解析失败，降级读日线收盘: {exc}")
            return None

        change = close - preclose
        sampled_at = now or datetime.now()
        quote: dict[str, Any] = {
            'date': sampled_at.strftime('%Y-%m-%d'),
            'ts_code': ts_code,
            'name': parts[0] or ts_code.split('.')[0],
            'open': open_,
            'high': high,
            'low': low,
            'close': close,
            'preclose': preclose,
            'volume': volume,
            'amount': amount,
            'change': change,
            'pct_chg': (change / preclose * 100) if preclose else 0.0,
            'amplitude': ((high - low) / preclose * 100) if preclose else 0.0,
            'source': 'intraday',
            'is_intraday': True,
            'time': sampled_at.strftime('%H:%M:%S'),
            # 实时凭据与时钟口径显式落库，UI 只在 session_basis 存在时才标「盘中」
            'session_basis': session_basis,
            'time_basis': 'local_sample_clock',
        }
        self._intraday_cooldown_until = 0.0
        self._intraday_cache[ts_code] = (now_ts, dict(quote))
        return quote

    def get_latest_quote(self, ts_code: str) -> dict[str, Any] | None:
        """读取单个指数的最新日线快照；代码非法或文件缺失返回 None。"""
        if self._tdx_data_path is None or not is_index_code(ts_code):
            return None
        try:
            file_stem = to_tdx_file_stem(ts_code)
        except (TypeError, ValueError):
            return None

        file_path = self._tdx_data_path / file_stem[:2] / 'lday' / f'{file_stem}.day'
        if not file_path.is_file():
            return None
        quote = read_latest_quote(file_path)
        if quote is None:
            return None

        self._load_index_maps()
        name = self._file_name_map.get(file_stem, ts_code.split('.')[0])
        return self._quote_to_dict(quote, ts_code, name)

    @staticmethod
    def _quote_to_dict(quote: Any, ts_code: str, name: str) -> dict[str, Any]:
        """把 ``QuoteSnapshot`` 转成 UI 消费的统一字典。"""
        return {
            'date': quote.date,
            'ts_code': ts_code,
            'name': name,
            'open': quote.open,
            'high': quote.high,
            'low': quote.low,
            'close': quote.close,
            'preclose': quote.preclose,
            'volume': quote.volume,
            'amount': quote.amount,
            'change': quote.change,
            'pct_chg': quote.pct_chg,
            'amplitude': quote.amplitude,
        }
