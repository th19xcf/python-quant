#!/usr/bin/env python3

"""
异步数据获取管理器（探测 / 并发适配层，不是正式读取入口）

只负责在 asyncio.run_in_executor 中把 data_manager 包一层异步接口；
不复刻 handler 调度或复权口径，与 DataFetcher._apply_adjustment 保持单一路径。

【定位】正式数据读取入口是 ``DataFetcher``（业务代码经 ``DataService`` /
``DataManager`` 门面调用）。本模块仅用于并发探测与性能测试；业务代码不得
直接引用，否则会绕过 ``DataFetcher`` 的缺数据语义。批量取数默认
``allow_partial=False``：任一只失败即抛 :class:`DataSourceException`，
不静默返回空表；只有显式声明可容忍缺失的探测调用才允许 ``allow_partial=True``，
此时返回 :class:`BatchFetchResult`，失败标的只出现在 ``failures`` 里。
"""

import asyncio
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Dict, List

import polars as pl
from loguru import logger

from src.data.data_cache import global_data_cache
from src.utils.exceptions import DataSourceException


@dataclass(frozen=True)
class BatchFetchResult:
    """批量取数结果：成功数据与失败原因分离，由调用方显式决定如何降级。

    失败/超时标的一律记在 ``failures``（值为原因），不会以空表混入 ``frames``；
    ``frames`` 里的空表只可能来自数据源真实返回空数据。
    """

    frames: Dict[str, pl.DataFrame]
    failures: Dict[str, str]
    requested: int

    @property
    def status(self) -> str:
        """ok=全部成功；partial=部分失败；failed=全部失败。"""
        if not self.failures:
            return 'ok'
        if len(self.failures) >= self.requested:
            return 'failed'
        return 'partial'


class AsyncDataManager:
    """
    异步数据管理器，使用asyncio实现高效的并行数据获取
    """

    def __init__(self, data_manager):
        """
        初始化异步数据管理器

        Args:
            data_manager: 同步数据管理器实例
        """
        self.data_manager = data_manager
        self.config = data_manager.config
        self.db_manager = data_manager.db_manager
        self.plugin_manager = data_manager.plugin_manager

        # 插件数据源
        self.plugin_datasources = data_manager.plugin_datasources

        # 数据源优先级缓存（基于历史响应时间）
        self.source_priorities = {}

        # 线程池用于执行同步操作（长驻 10 线程，当前仅性能测试路径使用，见模块文档）
        self.executor = ThreadPoolExecutor(max_workers=10)

    async def _get_data_from_sources_async(self, data_type: str, ts_code: str, start_date: str, end_date: str, freq: str = "daily", adjustment_type: str = "hfq"):
        """
        异步获取单标的数据。统一委托 data_manager，后者走 DataFetcher 单一路径
        （DB 查询 + DataFetcher._apply_adjustment + 数据源故障转移）。
        不复刻 handler 调度或复权口径，避免与 DataFetcher 的 _apply_adjustment 漂移。
        """
        if data_type not in ('stock', 'index'):
            raise ValueError(f"不支持的数据类型: {data_type}")

        freq_map = {'daily': '1d', 'minute': '1m'}
        frequency = freq_map.get(freq, '1d')

        def fetch_data_sync():
            if data_type == 'stock':
                return self.data_manager.get_stock_data(
                    ts_code, start_date, end_date, frequency, adjustment_type)
            return self.data_manager.get_index_data(
                ts_code, start_date, end_date, frequency)

        return await asyncio.get_event_loop().run_in_executor(self.executor, fetch_data_sync)

    async def get_stock_data_async(self, stock_code: str, start_date: str, end_date: str, frequency: str = '1d', adjustment_type: str = 'hfq') -> pl.DataFrame:
        """
        异步获取股票历史数据

        Args:
            stock_code: 股票代码
            start_date: 开始日期，格式：YYYY-MM-DD
            end_date: 结束日期，格式：YYYY-MM-DD
            frequency: 数据频率，默认：1d（日线），支持1d/1w/1m（日/周/月线）
            adjustment_type: 复权类型，qfq=前复权, hfq=后复权, none=不复权

        Returns:
            pl.DataFrame: 股票历史数据
        """
        # 尝试从缓存获取数据
        cached_data = global_data_cache.get('stock', stock_code, start_date, end_date,
                                         frequency=frequency, adjustment_type=adjustment_type)
        if cached_data is not None:
            logger.info(f"从缓存获取股票数据: {stock_code} {start_date} to {end_date}")
            return cached_data

        # 将周线和月线转换为日线获取，然后进行聚合
        if frequency in ['1w', '1m']:
            result = await self._get_resampled_stock_data(
                stock_code, start_date, end_date, frequency, adjustment_type
            )
        else:
            # 日线或分钟线，直接获取
            freq_map = {'1d': 'daily', '1m': 'minute'}
            freq = freq_map.get(frequency, 'daily')
            result = await self._get_data_from_sources_async("stock", stock_code, start_date, end_date, freq, adjustment_type)

        # 将结果存入缓存
        if not result.is_empty():
            global_data_cache.set(result, 'stock', stock_code, start_date, end_date,
                                frequency=frequency, adjustment_type=adjustment_type)
            logger.info(f"股票数据缓存已更新: {stock_code} {start_date} to {end_date}")

        return result

    async def _get_resampled_stock_data(self, stock_code: str, start_date: str,
                                        end_date: str, frequency: str,
                                        adjustment_type: str) -> pl.DataFrame:
        """获取日线数据并按周线/月线聚合。"""
        # 获取日线数据
        freq = 'daily'
        df = await self._get_data_from_sources_async("stock", stock_code, start_date, end_date, freq, adjustment_type)

        if df.is_empty():
            return df
        return self._resample_stock_frame(df, frequency)

    @staticmethod
    def _resample_stock_frame(df: pl.DataFrame, frequency: str) -> pl.DataFrame:
        """把日线 DataFrame 聚合为周线或月线（无日期列时原样返回）。"""
        # 使用惰性计算优化转换过程
        lazy_df = df.lazy()

        # 确保有日期列
        if 'trade_date' in df.columns and 'date' not in df.columns:
            lazy_df = lazy_df.with_columns(pl.col('trade_date').alias('date'))
        elif 'date' not in df.columns:
            logger.error("DataFrame中没有日期列")
            return df

        # 统一日期列为 Date，兼容 Date/Datetime/字符串
        if df.schema['date'] == pl.Utf8:
            lazy_df = lazy_df.with_columns(
                pl.coalesce([
                    pl.col('date').str.strptime(pl.Date, "%Y-%m-%d", strict=False),
                    pl.col('date').str.strptime(pl.Date, "%Y%m%d", strict=False),
                ]).alias('date')
            )
        else:
            lazy_df = lazy_df.with_columns(pl.col('date').cast(pl.Date))

        # 根据频率确定分组方式
        if frequency == '1w':
            # 周线：按周分组
            lazy_df = lazy_df.with_columns(
                pl.col('date').dt.week().alias('week'),
                pl.col('date').dt.year().alias('year')
            )
            group_cols = ['year', 'week']
        elif frequency == '1m':
            # 月线：按月分组
            lazy_df = lazy_df.with_columns(
                pl.col('date').dt.month().alias('month'),
                pl.col('date').dt.year().alias('year')
            )
            group_cols = ['year', 'month']
        else:
            return df

        # 聚合数据
        lazy_df = lazy_df.group_by(group_cols).agg([
            pl.col('date').first().alias('date'),
            pl.col('open').first().alias('open'),
            pl.col('high').max().alias('high'),
            pl.col('low').min().alias('low'),
            pl.col('close').last().alias('close'),
            pl.col('vol').sum().alias('vol'),
            pl.col('amount').sum().alias('amount'),
            pl.col('pct_chg').sum().alias('pct_chg'),
            pl.col('change').sum().alias('change')
        ])

        # 按日期排序
        lazy_df = lazy_df.sort('date')

        # 将日期转换回字符串格式
        lazy_df = lazy_df.with_columns(
            pl.col('date').dt.strftime("%Y-%m-%d").alias('date')
        )

        # 执行优化的惰性计算（lazy_exec 内部已完成 dtype 压缩，无需重复优化）
        from src.utils.lazy_optimizer import lazy_exec
        result = lazy_exec(lazy_df)
        logger.info(f"将日线数据转换为{frequency}数据，从{df.height}条转换为{result.height}条")
        return result

    async def get_index_data_async(self, index_code: str, start_date: str, end_date: str, frequency: str = '1d') -> pl.DataFrame:
        """
        异步获取指数历史数据

        Args:
            index_code: 指数代码
            start_date: 开始日期，格式：YYYY-MM-DD
            end_date: 结束日期，格式：YYYY-MM-DD
            frequency: 数据频率，默认：1d（日线）

        Returns:
            pl.DataFrame: 指数历史数据
        """
        # 尝试从缓存获取数据
        cached_data = global_data_cache.get('index', index_code, start_date, end_date,
                                         frequency=frequency)
        if cached_data is not None:
            logger.info(f"从缓存获取指数数据: {index_code} {start_date} to {end_date}")
            return cached_data

        freq_map = {'1d': 'daily', '1m': 'minute'}
        freq = freq_map.get(frequency, 'daily')
        result = await self._get_data_from_sources_async("index", index_code, start_date, end_date, freq)

        # 将结果存入缓存
        if not result.is_empty():
            global_data_cache.set(result, 'index', index_code, start_date, end_date,
                                frequency=frequency)
            logger.info(f"指数数据缓存已更新: {index_code} {start_date} to {end_date}")

        return result

    async def get_multiple_stocks_data_async(self, stock_codes: List[str], start_date: str, end_date: str, frequency: str = '1d', adjustment_type: str = 'hfq', batch_size: int = 10, timeout: int = 30, allow_partial: bool = False) -> 'BatchFetchResult':
        """
        异步并行获取多只股票数据

        Args:
            stock_codes: 股票代码列表
            start_date: 开始日期，格式：YYYY-MM-DD
            end_date: 结束日期，格式：YYYY-MM-DD
            frequency: 数据频率，默认：1d（日线）
            adjustment_type: 复权类型，qfq=前复权, hfq=后复权, none=不复权
            batch_size: 批量处理大小，默认10
            timeout: 每个任务的超时时间（秒），默认30
            allow_partial: 是否允许个别标的失败后继续。默认 False——失败/超时
                会汇总成 :class:`DataSourceException`，避免缺数据静默跑完。

        Returns:
            BatchFetchResult: 成功帧与失败原因分离；失败标的不会以空表出现。

        Raises:
            DataSourceException: ``allow_partial=False`` 且存在失败/超时标的。
        """

        stock_data = {}
        total_stocks = len(stock_codes)
        processed_stocks = 0
        failures: Dict[str, str] = {}

        logger.info(f"开始并行获取{total_stocks}只股票数据，批量大小: {batch_size}")
        start_time = time.time()

        # 分批次处理
        for i in range(0, total_stocks, batch_size):
            batch_codes = stock_codes[i:i+batch_size]
            batch_size_current = len(batch_codes)
            logger.info(f"处理批次 {i//batch_size + 1}/{(total_stocks + batch_size - 1)//batch_size}，包含{batch_size_current}只股票")

            # 创建批量任务
            tasks = {}
            for stock_code in batch_codes:
                # 创建带超时的任务：失败/超时只记录原因并返回 None，不伪造空表
                async def fetch_with_timeout(code):
                    try:
                        return await asyncio.wait_for(
                            self.get_stock_data_async(code, start_date, end_date, frequency, adjustment_type),
                            timeout=timeout
                        )
                    except TimeoutError:
                        logger.error(f"获取{code}数据超时")
                        failures[code] = 'timeout'
                        return None
                    # 兜底理由：单只失败先记录，循环结束后按 allow_partial 决定抛出或返回
                    except Exception as e:  # noqa: BLE001
                        logger.error(f"获取{code}数据失败: {e}")
                        failures[code] = str(e) or type(e).__name__
                        return None

                task = fetch_with_timeout(stock_code)
                tasks[stock_code] = task

            # 并行执行当前批次的任务
            results = await asyncio.gather(*tasks.values())

            # 处理结果：None 表示该标的失败，只在 failures 里留痕
            for j, stock_code in enumerate(tasks.keys()):
                processed_stocks += 1
                result = results[j]
                if result is not None:
                    stock_data[stock_code] = result

                # 打印进度
                if processed_stocks % 5 == 0 or processed_stocks == total_stocks:
                    progress = (processed_stocks / total_stocks) * 100
                    elapsed_time = time.time() - start_time
                    remaining_time = (elapsed_time / processed_stocks) * (total_stocks - processed_stocks)
                    logger.info(f"进度: {processed_stocks}/{total_stocks} ({progress:.1f}%)，耗时: {elapsed_time:.2f}秒，预计剩余: {remaining_time:.2f}秒")

        total_time = time.time() - start_time
        logger.info(f"并行获取{total_stocks}只股票数据完成，总耗时: {total_time:.2f}秒，失败{len(failures)}只")

        if failures and not allow_partial:
            raise DataSourceException(
                source='AsyncDataManager',
                message=(
                    f"{len(failures)}/{total_stocks} 只标的批量取数失败或超时；"
                    "拒绝返回空表（如属探测场景请显式传 allow_partial=True）"),
                details={'failed': failures, 'total': total_stocks},
            )
        return BatchFetchResult(frames=stock_data, failures=failures, requested=total_stocks)

    def close(self) -> None:
        """
        关闭线程池
        """
        self.executor.shutdown(wait=False)
        logger.info("AsyncDataManager线程池已关闭")
