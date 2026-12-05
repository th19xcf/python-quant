#!/usr/bin/env python3

"""
数据服务（组合根 / 门面）

数据获取 + 更新 + 缓存的统一入口。

读取口径：``DataFetcher`` 是唯一正式数据读取实现（本地列存 → 数据源 → 远程库
的单一路由）；本模块只做装配与透传，不复制任何读取逻辑。``DataManager`` 继承
本类作为对外壳，``AsyncDataManager`` 仅为探测/并发适配，业务代码不得直接引用。

调用链（统一路径，无行为漂移）：
    get_stock_data → self.data_fetcher.get_stock_data
        ├─ 资产路由：指数 → get_index_data；基金 → get_fund_data
        ├─ global_data_cache 命中 → 返回（键含 frequency / adjustment_type / as_of）
        ├─ _get_data_from_local_store → 本地 Parquet 列存（主路径）+ PIT 复权
        ├─ _get_data_from_sources → TDX 恒注册；仅 allow_remote_sources=True 时
        │                           追加 BaoStock / AkShare，远程源并行竞速（首个成功即取）
        └─ _get_data_from_database → 仅 remote_database_enabled 时兜底，
                                     残缺命中不短路
"""

from typing import Any

import polars as pl
from loguru import logger

from src.data.data_cache import global_data_cache
from src.data.managers.data_fetcher import DataFetcher
from src.data.managers.data_updater import DataUpdater
from src.utils.event_bus import publish
from src.utils.exception_handler import configure_retry, handle_exception_with_retry


class DataService:
    """
    数据服务，整合数据获取、更新和缓存

    直接持有底层实现，不再包装 DataProvider / DataCacheService / DataUpdaterService
    这三层薄壳（已于 2026-10 重构删除）。
    """

    def __init__(self, config: Any, db_manager: Any = None,
                 plugin_manager: Any = None) -> None:
        self.config = config
        self.db_manager = db_manager
        self.plugin_manager = plugin_manager

        # 直接持有底层实现
        self.data_fetcher = DataFetcher(config, db_manager)
        self.data_updater = DataUpdater(config, db_manager)

        # 插件数据源映射
        self.plugin_datasources: dict[str, Any] = {}

        # 按配置初始化全局重试策略（指数退避）
        configure_retry(
            max_retries=self.config.data.retry_max_retries,
            retry_delay=self.config.data.retry_delay,
            backoff_factor=self.config.data.retry_backoff_factor,
            max_delay=self.config.data.retry_max_delay,
        )

        self._init_builtin_datasources()
        self._init_plugin_datasources()

    def _init_builtin_datasources(self) -> None:
        """初始化内置数据源。

        离线优先：`data.allow_remote_sources=False` 时只注册本地通达信，
        BaoStock/AkShare 不实例化、不注册，运行时取数不会发起任何网络请求。
        """
        from src.utils.config import remote_sources_enabled

        allow_remote = remote_sources_enabled(self.config)
        builtin_sources = [('通达信', 'src.data.tdx_handler', 'TdxHandler')]
        if allow_remote:
            builtin_sources.extend([
                ('BaoStock', 'src.data.baostock_handler', 'BaostockHandler'),
                ('AkShare', 'src.data.akshare_handler', 'AkShareHandler'),
            ])
        else:
            logger.info(
                "data.allow_remote_sources=false，仅注册本地通达信数据源"
                "（跳过 BaoStock/AkShare）"
            )

        for handler_name, import_path, module_name in builtin_sources:
            try:
                mod = __import__(import_path, fromlist=[module_name])
                handler_cls = getattr(mod, module_name)
                handler = handler_cls(self.config, self.db_manager)
                self.data_fetcher.register_source(handler)
                self.data_updater.register_source(handler)
            except ImportError as e:
                logger.info(f"{handler_name}模块未安装: {e}")
            # 兜底理由：单个内置数据源初始化失败不影响其余
            except Exception as e:  # noqa: BLE001
                logger.warning(f"{handler_name}数据处理器初始化失败: {e}")

        logger.info("内置数据源初始化完成")

    def _init_plugin_datasources(self) -> None:
        """初始化插件数据源"""
        if not self.plugin_manager:
            return

        datasource_plugins = self.plugin_manager.get_available_datasource_plugins()
        for plugin_name, plugin in datasource_plugins.items():
            self.plugin_datasources[plugin_name] = plugin
            self.data_fetcher.register_source(plugin)
            self.data_updater.register_source(plugin)
            logger.info(f"已注册插件数据源: {plugin_name}")

    # ------------------------------------------------------------------
    # 数据获取（直接透传 DataFetcher）
    # ------------------------------------------------------------------

    @handle_exception_with_retry(max_retries=3, retry_delay=1.0)
    def get_stock_data(self, stock_code: str, start_date: str, end_date: str,
                      frequency: str = '1d', adjustment_type: str = 'hfq',
                      as_of: Any = None) -> pl.DataFrame:
        return self.data_fetcher.get_stock_data(
            stock_code, start_date, end_date, frequency, adjustment_type, as_of
        )

    @handle_exception_with_retry(max_retries=3, retry_delay=1.0)
    def get_index_data(self, index_code: str, start_date: str, end_date: str,
                      frequency: str = '1d') -> pl.DataFrame:
        return self.data_fetcher.get_index_data(
            index_code, start_date, end_date, frequency
        )

    def get_stock_batch(self, stock_codes: list[str], start_date: str, end_date: str,
                        frequency: str = '1d', adjustment_type: str = 'hfq',
                        as_of: Any = None) -> dict[str, pl.DataFrame]:
        """批量取多票日线（组合回测/横截面一次加载）。"""
        return self.data_fetcher.get_stock_batch(
            stock_codes, start_date, end_date, frequency, adjustment_type, as_of
        )

    def get_available_sources(self) -> list[Any]:
        return self.data_fetcher.get_available_sources()

    # ------------------------------------------------------------------
    # 数据更新（直接透传 DataUpdater + 事件发布）
    # ------------------------------------------------------------------

    def _publish_updated(self, data_type: str, data_subtype: str, cache_type: str | None = None,
                         ts_codes: list[str] | None = None, status: str = "success") -> None:
        """统一的事件发布 + 缓存失效"""
        if cache_type is not None:
            if ts_codes:
                for code in ts_codes:
                    global_data_cache.invalidate(cache_type, code)
            else:
                global_data_cache.invalidate_by_type(cache_type)
        publish(
            'data_updated' if status == 'success' else 'data_error',
            data_type=data_type,
            data_subtype=data_subtype,
        )

    def update_stock_basic(self) -> bool:
        success = self.data_updater.update_stock_basic()
        if success:
            self._publish_updated('stock', 'basic', cache_type='stock_basic')
        return success

    def update_stock_daily(self, ts_codes: list[str] | None = None,
                           start_date: str | None = None,
                           end_date: str | None = None) -> bool:
        success = self.data_updater.update_stock_daily(ts_codes, start_date, end_date)
        if success:
            self._publish_updated('stock', 'daily', cache_type='stock', ts_codes=ts_codes)
        return success

    def update_fund_basic(self) -> bool:
        success = self.data_updater.update_fund_basic()
        if success:
            self._publish_updated('fund', 'basic', cache_type='fund_basic')
        return success

    def update_fund_daily(self, ts_codes: list[str] | None = None,
                          start_date: str | None = None,
                          end_date: str | None = None) -> bool:
        success = self.data_updater.update_fund_daily(ts_codes, start_date, end_date)
        if success:
            self._publish_updated('fund', 'daily', cache_type='fund', ts_codes=ts_codes)
        return success

    def update_closed_fund_basic(self) -> bool:
        success = self.data_updater.update_closed_fund_basic()
        if success:
            self._publish_updated('closed_fund', 'basic', cache_type='closed_fund_basic')
        return success

    def update_closed_fund_daily(self, ts_codes: list[str] | None = None,
                                 start_date: str | None = None,
                                 end_date: str | None = None) -> bool:
        success = self.data_updater.update_closed_fund_daily(ts_codes, start_date, end_date)
        if success:
            self._publish_updated('closed_fund', 'daily', cache_type='closed_fund', ts_codes=ts_codes)
        return success

    def update_index_basic(self) -> bool:
        success = self.data_updater.update_index_basic()
        if success:
            self._publish_updated('index', 'basic', cache_type='index_basic')
        return success

    def update_index_daily(self, ts_codes: list[str] | None = None,
                           start_date: str | None = None,
                           end_date: str | None = None) -> bool:
        success = self.data_updater.update_index_daily(ts_codes, start_date, end_date)
        if success:
            self._publish_updated('index', 'daily', cache_type='index', ts_codes=ts_codes)
        return success

    def update_macro_data(self, indicators: list[str] | None = None) -> bool:
        success = self.data_updater.update_macro_data(indicators)
        if success:
            self._publish_updated('macro', 'data')
        return success

    def update_news_data(self, sources: list[str] | None = None,
                         start_date: str | None = None,
                         end_date: str | None = None) -> bool:
        success = self.data_updater.update_news_data(sources, start_date, end_date)
        if success:
            self._publish_updated('news', 'data')
        return success

    def update_stock_dividend(self, ts_codes: list[str] | None = None) -> bool:
        success = self.data_updater.update_stock_dividend(ts_codes)
        if success:
            self._publish_updated('stock', 'dividend',
                                  cache_type='stock_dividend', ts_codes=ts_codes)
        return success

    # ------------------------------------------------------------------
    # 缓存管理（直接透传 global_data_cache）
    # ------------------------------------------------------------------

    def get_cache_stats(self) -> dict[str, Any]:
        return global_data_cache.get_stats()

    def clear_cache(self) -> None:
        global_data_cache.clear()

    def invalidate_cache(self, data_type: str, code: str, **kwargs: Any) -> None:
        global_data_cache.invalidate(data_type, code, **kwargs)

    def invalidate_cache_by_type(self, data_type: str) -> None:
        global_data_cache.invalidate_by_type(data_type)
