#!/usr/bin/env python3

"""
数据获取与管理模块（兼容层）

DataManager 是面向外部调用者的统一门面，内部全部委托给 DataService。
DataService 在 services/data_service.py 中，直接持有 DataFetcher /
DataUpdater / global_data_cache，无中间包装层。

分层约定：**唯一正式数据读取实现是 DataFetcher**；本类与 DataService 只做
装配/透传。AsyncDataManager 仅为探测/并发适配，业务代码不得直接引用。

注：2026-10 重构删除了 services/data_provider.py / data_cache_service.py /
data_updater.py 三层薄包装，统一到 DataService 单一路径。
"""

import contextlib
import time
from typing import TYPE_CHECKING, Any, Dict, List, Union

import polars as pl
from loguru import logger
from polars.exceptions import PolarsError

from src.api.data_api import IDataProcessor, IDataProvider
from src.data.local_store.expectation import MissingLocalDataError
from src.data.services.data_service import DataService
from src.utils.code_converter import is_index_code
from src.utils.memory_optimizer import MemoryOptimizer

if TYPE_CHECKING:
    from src.data.async_data_manager import BatchFetchResult


class DataManager(DataService):
    """
    数据管理器，负责统一管理各种数据源的获取、清洗和存储
    结构上满足 IDataProvider / IDataProcessor 契约（Protocol，无需继承）

    直接继承 DataService：取数 / 更新 / 缓存方法全部由基类提供，
    本类只保留基础数据查询、本地行情读取与预处理等独有能力。
    兼容旧调用方的 ``manager.data_service`` 访问由 property 返回 self。
    """

    def __init__(self, config, db_manager, plugin_manager=None):
        """
        初始化数据管理器

        Args:
            config: 配置对象
            db_manager: 数据库管理器实例
            plugin_manager: 插件管理器实例
        """
        super().__init__(config, db_manager, plugin_manager)

        # 异步数据管理器
        self.async_data_manager = None
        self._init_async_manager()

        logger.info("DataManager 已初始化（继承 DataService，无额外透传层）")

    @property
    def data_service(self) -> "DataManager":  # noqa: UP037
        """兼容旧调用方：DataManager 自身就是 DataService。"""
        return self

    def _init_async_manager(self) -> None:
        """
        初始化异步数据管理器
        """
        try:
            from src.data.async_data_manager import AsyncDataManager
            self.async_data_manager = AsyncDataManager(self)
            logger.info("异步数据管理器初始化成功")
        except ImportError as e:
            logger.info(f"异步数据管理器初始化失败（可选功能）: {e}")
            self.async_data_manager = None
        except (OSError, RuntimeError) as e:
            logger.warning(f"异步数据管理器初始化失败: {e}")
            self.async_data_manager = None

    def _local_dividend_frame(self, ts_code: str) -> pl.DataFrame | None:
        """读本地分红快照；列存已启用却整体缺快照时抛错，其余异常回退数据库。"""
        try:
            from src.data.local_store import get_local_factor_store

            store = get_local_factor_store(getattr(self, 'config', None))
            if getattr(store, 'enabled', False) and not store.has_dividend_snapshot():
                raise MissingLocalDataError(
                    f'本地分红快照不存在: {store.root}/factors/stock_dividend.parquet；'
                    '本地列存已启用却读不到分红，拒绝静默回退数据库（DG-27）')
            return store.dividends(ts_code)
        except MissingLocalDataError:
            raise
        except (ImportError, OSError, ValueError, TypeError) as exc:
            logger.warning(f"读取本地分红快照失败，回退数据库: {exc}")
            return None

    def get_stock_dividend(self, ts_code: str) -> pl.DataFrame:
        """
        获取股票分红配股数据

        Args:
            ts_code: 股票代码

        Returns:
            pl.DataFrame: 分红配股数据
        """
        # 参数验证
        if not ts_code:
            logger.warning("股票代码不能为空")
            return pl.DataFrame()

        # 指数没有分红/送转，库里同号指数记录与个股同源，查询侧直接排除
        if is_index_code(ts_code):
            logger.debug(f"{ts_code} 为指数代码，无分红数据")
            return pl.DataFrame()

        # 本地分红快照优先：命中即零公网往返，列与 stock_dividend 表一致。
        # 列存已启用时快照缺失/不可读必须显式失败：此前这里只记一句 debug 就
        # 回退数据库，路径写错会伪装成「本地未命中」，查库拿到旧值后长期歪掉
        # （DG-27：不得把未接线当成无数据）。
        local = self._local_dividend_frame(ts_code)
        if local is not None and not local.is_empty():
            try:
                return MemoryOptimizer.optimize_dataframe(local.clone())
            except (ValueError, TypeError):
                return local.clone()

        # 检查数据库连接
        if not self.db_manager:
            logger.warning("数据库管理器未初始化，无法获取分红配股数据")
            return pl.DataFrame()

        if not self.db_manager.is_connected():
            logger.warning("数据库未连接，无法获取分红配股数据")
            return pl.DataFrame()

        try:
            from src.database.models.stock import StockDividend
        except ImportError as e:
            logger.error(f"无法导入StockDividend模型: {e}")
            return pl.DataFrame()

        session = None
        try:
            session = self.db_manager.get_session()
            if not session:
                logger.warning("无法获取数据库会话")
                return pl.DataFrame()

            # 查询分红配股数据
            try:
                dividends = session.query(StockDividend).filter_by(ts_code=ts_code).all()
            except (OSError, RuntimeError) as query_e:
                logger.error(f"查询分红配股数据失败: {query_e}")
                return pl.DataFrame()

            if not dividends:
                return pl.DataFrame()

            # 转换为Polars DataFrame
            try:
                data = [{
                    'ts_code': d.ts_code,
                    'symbol': d.symbol,
                    'name': d.name,
                    'dividend_year': d.dividend_year,
                    'report_date': d.report_date,
                    'record_date': d.record_date,
                    'ex_date': d.ex_date,
                    'pay_date': d.pay_date,
                    'cash_div': d.cash_div,
                    'share_div': d.share_div,
                    'total_div': d.total_div,
                    'rights_issue_price': d.rights_issue_price,
                    'rights_issue_ratio': d.rights_issue_ratio
                } for d in dividends]

                df = pl.DataFrame(data)
                # 内存优化：转换数据类型
                return MemoryOptimizer.optimize_dataframe(df)
            except (ValueError, TypeError) as convert_e:
                logger.error(f"转换分红配股数据失败: {convert_e}")
                return pl.DataFrame()

        except (OSError, RuntimeError) as e:
            logger.exception(f"获取股票分红配股数据失败: {e}")
            return pl.DataFrame()
        finally:
            if session:
                with contextlib.suppress(OSError, RuntimeError):
                    session.close()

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
        if self.async_data_manager:
            return await self.async_data_manager.get_stock_data_async(stock_code, start_date, end_date, frequency, adjustment_type)
        else:
            # 回退到同步方法
            return self.get_stock_data(stock_code, start_date, end_date, frequency, adjustment_type)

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
        if self.async_data_manager:
            return await self.async_data_manager.get_index_data_async(index_code, start_date, end_date, frequency)
        else:
            # 回退到同步方法
            return self.get_index_data(index_code, start_date, end_date, frequency)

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
            allow_partial: 是否允许个别标的失败后继续，默认 False 直接抛错

        Returns:
            BatchFetchResult: 成功帧（frames）与失败原因（failures）分离，失败标的
            不以空表出现；默认模式下存在失败会抛 ``DataSourceException``。

        Raises:
            DataSourceException: ``allow_partial=False`` 且存在失败/超时标的。
        """
        if self.async_data_manager:
            return await self.async_data_manager.get_multiple_stocks_data_async(stock_codes, start_date, end_date, frequency, adjustment_type, batch_size, timeout, allow_partial)
        else:
            # 回退到同步方法（串行获取）
            from src.data.async_data_manager import BatchFetchResult

            result = {}
            total_stocks = len(stock_codes)
            processed_stocks = 0
            start_time = time.time()

            logger.info(f"开始串行获取{total_stocks}只股票数据")

            for stock_code in stock_codes:
                result[stock_code] = self.get_stock_data(stock_code, start_date, end_date, frequency, adjustment_type)
                processed_stocks += 1

                # 打印进度
                if processed_stocks % 5 == 0 or processed_stocks == total_stocks:
                    progress = (processed_stocks / total_stocks) * 100
                    elapsed_time = time.time() - start_time
                    remaining_time = (elapsed_time / processed_stocks) * (total_stocks - processed_stocks)
                    logger.info(f"进度: {processed_stocks}/{total_stocks} ({progress:.1f}%)，耗时: {elapsed_time:.2f}秒，预计剩余: {remaining_time:.2f}秒")

            total_time = time.time() - start_time
            logger.info(f"串行获取{total_stocks}只股票数据完成，总耗时: {total_time:.2f}秒")

            return BatchFetchResult(frames=result, failures={}, requested=total_stocks)

    def _get_basic_data(self, model_class, model_name, exchange: str | None = None, defaults: List[dict] | None = None, supports_bj: bool = False) -> pl.DataFrame:
        """
        通用的获取基础信息方法

        Args:
            model_class: ORM模型类
            model_name: 模型名称（用于日志）
            exchange: 交易所，可选值：'sh'（上海）、'sz'（深圳）、'bj'（北京）
            defaults: 默认数据列表，为空时不插入默认数据
            supports_bj: 是否支持北京交易所

        Returns:
            pl.DataFrame: 基础信息数据
        """
        if not self.db_manager:
            logger.warning(f"数据库连接不可用，无法获取{model_name}基本信息")
            return pl.DataFrame()

        session = None
        try:
            session = self.db_manager.get_session()
            if not session:
                return pl.DataFrame()

            query = session.query(model_class)

            if exchange:
                if exchange == 'sh':
                    query = query.filter(model_class.ts_code.like('%.SH'))
                elif exchange == 'sz':
                    query = query.filter(model_class.ts_code.like('%.SZ'))
                elif exchange == 'bj' and supports_bj:
                    query = query.filter(model_class.ts_code.like('%.BJ'))

            results = query.all()

            if not results and defaults:
                logger.info(f"{model_name}表为空，插入默认数据")
                for item_info in defaults:
                    existing = session.query(model_class).filter_by(ts_code=item_info["ts_code"]).first()
                    if not existing:
                        new_item = model_class(
                            ts_code=item_info["ts_code"],
                            name=item_info["name"]
                        )
                        session.add(new_item)
                session.commit()
                results = query.all()

            if results:
                data = {
                    'ts_code': [item.ts_code for item in results],
                    'name': [item.name for item in results]
                }
                return pl.DataFrame(data)

            return pl.DataFrame()

        except (OSError, RuntimeError) as query_e:
            logger.warning(f"{model_name}查询失败: {query_e}")
            return pl.DataFrame()
        # 兜底理由：数据库查询兜底返回空表，不中断调用方
        except Exception as e:  # noqa: BLE001
            logger.exception(f"获取{model_name}失败: {e}")
            return pl.DataFrame()
        finally:
            if session and self.db_manager:
                try:
                    self.db_manager._cleanup_session()
                # 兜底理由：会话清理失败不得掩盖原异常
                except Exception as cleanup_e:  # noqa: BLE001
                    logger.debug(f"清理会话时出错: {cleanup_e}")

    def _local_stock_basic_frame(self) -> pl.DataFrame | None:
        """读本地 ``meta/stock_basic.parquet`` 名录。

        返回 ``None`` 表示本地不可用（列存未启用 / 文件缺失 / 为空 / 读取失败），
        由调用方回退 MySQL。列存已启用却读不到时必须留 ``warning``，不能把
        「未接线」伪装成「本地没数据」。
        """
        from src.data.local_store import (
            local_store_enabled,
            read_parquet_frame,
            resolve_store_root,
        )

        config = getattr(self, 'config', None)
        if not local_store_enabled(config):
            return None
        path = resolve_store_root(config) / 'meta' / 'stock_basic.parquet'
        if not path.is_file():
            logger.warning(f"本地股票名录缺失，回退 MySQL stock_basic: {path}")
            return None
        try:
            frame = read_parquet_frame(path)
        except (OSError, ValueError, TypeError, PolarsError) as exc:
            logger.warning(f"本地股票名录不可读，回退 MySQL stock_basic: {path}: {exc}")
            return None
        if frame.is_empty() or 'ts_code' not in frame.columns:
            logger.warning(f"本地股票名录为空或缺 ts_code 列，回退 MySQL stock_basic: {path}")
            return None
        return frame

    def _local_industry_map(self) -> Dict[str, str]:
        """本地行业快照的 ``ts_code -> 行业`` 映射（取每个代码最新 as_of）。

        读取失败只告警并返回空映射，由调用方把行业留空，不阻断名录查询。
        """
        from src.data.local_store import (
            local_store_enabled,
            read_parquet_frame,
            resolve_store_root,
        )

        config = getattr(self, 'config', None)
        if not local_store_enabled(config):
            return {}
        path = (resolve_store_root(config) / 'meta' / 'industry'
                / 'industry_history.parquet')
        if not path.is_file():
            logger.warning(f"本地行业快照缺失，名录行业字段留空: {path}")
            return {}
        try:
            frame = read_parquet_frame(
                path, columns=['code', 'industry_l1', 'industry_l2', 'as_of'])
            latest = frame.sort('as_of').group_by('code').agg(
                pl.col('industry_l2').last().alias('industry_l2'),
                pl.col('industry_l1').last().alias('industry_l1'),
            )
        except (OSError, ValueError, TypeError, PolarsError) as exc:
            logger.warning(f"本地行业快照不可读，名录行业字段留空: {path}: {exc}")
            return {}
        mapping: Dict[str, str] = {}
        for row in latest.iter_rows(named=True):
            value = row.get('industry_l2') or row.get('industry_l1')
            if value and value != 'unknown':
                mapping[str(row['code'])] = str(value)
        return mapping

    @staticmethod
    def _board_to_market(board: str | None) -> str:
        """把本地 ``board``（沪市主板/创业板/…）折算成库表 ``market`` 口径。"""
        value = str(board or '')
        if '主板' in value:
            return '主板'
        if value in {'创业板', '科创板', '北交所'}:
            return value
        return value

    def get_stock_basic(self, exchange: str | None = None) -> pl.DataFrame:
        """
        获取股票基本信息（本地名录优先，缺失时回退 MySQL）。

        Args:
            exchange: 交易所，可选值：'sh'（上海）、'sz'（深圳）、'bj'（北京）

        Returns:
            pl.DataFrame: 股票基本信息（列口径与原数据库实现一致：ts_code / name）
        """
        local = self._local_stock_basic_frame()
        if local is not None:
            columns = [c for c in ('ts_code', 'name') if c in local.columns]
            frame = local.select(columns)
            suffix = {'sh': '.SH', 'sz': '.SZ', 'bj': '.BJ'}.get(
                (exchange or '').lower())
            if suffix:
                frame = frame.filter(pl.col('ts_code').str.ends_with(suffix))
            return frame

        from src.database.models.stock import StockBasic
        defaults = [
            {"ts_code": "600000.SH", "name": "浦发银行"},
            {"ts_code": "000001.SZ", "name": "平安银行"},
            {"ts_code": "300001.SZ", "name": "特锐德"}
        ]
        return self._get_basic_data(StockBasic, "股票", exchange, defaults, supports_bj=True)

    def list_stock_ts_codes(self) -> List[str]:
        """
        获取 stock_basic 中登记的全部股票代码（不回填默认数据）。

        Returns:
            list: ts_code 列表；数据库不可用时返回空列表
        """
        local = self._local_stock_basic_frame()
        if local is not None:
            return [str(code) for code in local['ts_code'].to_list() if code]

        if not self.db_manager:
            return []

        session = None
        try:
            from src.database.models.stock import StockBasic

            session = self.db_manager.get_session()
            if not session:
                return []
            return [stock.ts_code for stock in session.query(StockBasic).all() if stock.ts_code]
        except ImportError as e:
            logger.error(f"无法导入StockBasic模型: {e}")
            return []
        except (OSError, RuntimeError) as e:
            logger.warning(f"查询股票代码列表失败: {e}")
            return []
        finally:
            if session and self.db_manager:
                try:
                    self.db_manager._cleanup_session()
                # 兜底理由：会话清理失败不得掩盖原异常
                except Exception as cleanup_e:  # noqa: BLE001
                    logger.debug(f"清理会话时出错: {cleanup_e}")

    def get_stock_name(self, ts_code: str) -> str | None:
        """
        按 ts_code 查询股票名称（不回填默认数据）。

        Args:
            ts_code: 标准股票代码，如 600519.SH

        Returns:
            str: 股票名称；未登记或数据库不可用时返回 None
        """
        local = self._local_stock_basic_frame()
        if local is not None and 'name' in local.columns:
            hit = local.filter(pl.col('ts_code') == ts_code).select('name')
            if hit.is_empty():
                return None
            name = hit.item(0, 0)
            return str(name) if name else None

        if not ts_code or not self.db_manager:
            return None

        session = None
        try:
            from src.database.models.stock import StockBasic

            session = self.db_manager.get_session()
            if not session:
                return None
            stock = session.query(StockBasic).filter(StockBasic.ts_code == ts_code).first()
            return stock.name if stock and stock.name else None
        except ImportError as e:
            logger.error(f"无法导入StockBasic模型: {e}")
            return None
        except (OSError, RuntimeError) as e:
            logger.warning(f"查询股票名称失败: {e}")
            return None
        finally:
            if session and self.db_manager:
                try:
                    self.db_manager._cleanup_session()
                # 兜底理由：会话清理失败不得掩盖原异常
                except Exception as cleanup_e:  # noqa: BLE001
                    logger.debug(f"清理会话时出错: {cleanup_e}")

    def list_stock_records(self) -> List[Dict[str, Any]]:
        """
        获取 stock_basic 的全部记录（供 UI 股票搜索使用）。

        Returns:
            list: [{ts_code, symbol, name, market, industry}, ...]；数据库不可用时返回空列表
        """
        local = self._local_stock_basic_frame()
        if local is not None:
            industry_map = self._local_industry_map()
            board_column = ('board' if 'board' in local.columns
                            else ('market' if 'market' in local.columns else None))
            rows: List[Dict[str, Any]] = []
            for row in local.iter_rows(named=True):
                ts_code = str(row.get('ts_code') or '')
                if not ts_code:
                    continue
                rows.append({
                    'ts_code': ts_code,
                    'symbol': ts_code.split('.')[0],
                    'name': str(row.get('name') or ''),
                    'market': self._board_to_market(
                        row.get(board_column) if board_column else ''),
                    'industry': industry_map.get(ts_code, ''),
                })
            return rows

        if not self.db_manager:
            return []

        session = None
        try:
            from src.database.models.stock import StockBasic

            session = self.db_manager.get_session()
            if not session:
                return []
            return [
                {
                    'ts_code': stock.ts_code or '',
                    'symbol': stock.symbol or '',
                    'name': stock.name or '',
                    'market': stock.market or '',
                    'industry': stock.industry or '',
                }
                for stock in session.query(StockBasic).all()
            ]
        except ImportError as e:
            logger.error(f"无法导入StockBasic模型: {e}")
            return []
        except (OSError, RuntimeError) as e:
            logger.warning(f"查询股票列表失败: {e}")
            return []
        finally:
            if session and self.db_manager:
                try:
                    self.db_manager._cleanup_session()
                # 兜底理由：会话清理失败不得掩盖原异常
                except Exception as cleanup_e:  # noqa: BLE001
                    logger.debug(f"清理会话时出错: {cleanup_e}")

    # ------------------------------------------------------------------
    # 本地通达信日线文件：UI 层的唯一入口（禁止 UI 直接 import tdx_day_parser）
    # ------------------------------------------------------------------

    def get_local_day_file_path(self, code: str, ts_code: str | None = None):
        """构造本地通达信日线文件路径；未配置数据目录时返回 None。

        UI 层构造 .day 路径必须走此入口，禁止在 UI 内重复实现
        「代码 + 市场 → 文件名」映射（历史上有三份实现分叉出
        sh600000.SH.day 这类错误文件名）。

        Args:
            code: 不带市场前缀的证券代码，如 600000
            ts_code: 可选的标准代码，如 600000.SH，优先用其后缀定市场
        """
        from src.data.tdx_day_parser import build_day_file_path, resolve_market

        if not getattr(self.config, 'data', None):
            return None

        market = resolve_market(code, ts_code)
        return build_day_file_path(self.config.data.tdx_data_path, market, code)

    def get_latest_local_quote(self, code: str, ts_code: str | None = None):
        """按证券代码读取本地通达信日线文件的最新一根 K 线快照。"""
        from src.data.tdx_day_parser import (
            build_day_file_path,
            read_latest_quote,
            resolve_market,
        )

        if not getattr(self.config, 'data', None):
            return None

        market = resolve_market(code, ts_code)
        file_path = build_day_file_path(self.config.data.tdx_data_path, market, code)
        # 不再先 exists()：read_latest_quote 对缺失文件返回 None，多一次 stat 只是白花
        # 一次元数据查询（基金页上千只、行情页上万只时会成倍放大）
        return read_latest_quote(file_path)

    def read_local_quote_file(self, file_path):
        """读取指定通达信 .day 文件的最新一根 K 线快照。"""
        from src.data.tdx_day_parser import read_latest_quote

        return read_latest_quote(file_path)

    def load_tdx_day_file(self, file_path, max_days: int | None = None) -> pl.DataFrame:
        """解析指定通达信 .day 文件为 DataFrame。"""
        from src.data.tdx_day_parser import parse_day_file

        return parse_day_file(file_path, max_days)

    def get_index_basic(self, exchange: str | None = None) -> pl.DataFrame:
        """
        获取指数基本信息

        Args:
            exchange: 交易所，可选值：'sh'（上海）、'sz'（深圳）

        Returns:
            pl.DataFrame: 指数基本信息
        """
        from src.database.models.index import IndexBasic
        return self._get_basic_data(IndexBasic, "指数", exchange)

    def get_fund_basic(self, exchange: str | None = None) -> pl.DataFrame:
        """
        获取基金基本信息

        Args:
            exchange: 交易所，可选值：'sh'（上海）、'sz'（深圳）

        Returns:
            pl.DataFrame: 基金基本信息
        """
        from src.database.models.fund import FundBasic
        return self._get_basic_data(FundBasic, "基金", exchange)

    def get_closed_fund_basic(self, exchange: str | None = None) -> pl.DataFrame:
        """
        获取封闭式基金基本信息

        Args:
            exchange: 交易所，可选值：'sh'（上海）、'sz'（深圳）

        Returns:
            pl.DataFrame: 封闭式基金基本信息
        """
        from src.database.models.fund import ClosedFundBasic
        defaults = [
            {"ts_code": "500018.SH", "name": "基金兴和"},
            {"ts_code": "500025.SH", "name": "基金汉盛"},
            {"ts_code": "500038.SH", "name": "基金通乾"}
        ]
        return self._get_basic_data(ClosedFundBasic, "封闭式基金", exchange, defaults)

    def preprocess_data(self, data: Union[pl.DataFrame, pl.LazyFrame]) -> Union[pl.DataFrame, pl.LazyFrame]:
        """
        预处理数据

        Args:
            data: 原始数据（Polars DataFrame或LazyFrame）

        Returns:
            Union[pl.DataFrame, pl.LazyFrame]: 预处理后的数据
        """
        from src.data.managers.data_processor import DataProcessor
        processor = DataProcessor(self.config)
        return processor.preprocess_data(data)

    def sample_data(self, data: Union[pl.DataFrame, pl.LazyFrame], target_points: int = 1000, strategy: str = 'adaptive') -> Union[pl.DataFrame, pl.LazyFrame]:
        """
        采样数据，减少数据量

        Args:
            data: 原始数据（Polars DataFrame或LazyFrame）
            target_points: 目标采样点数
            strategy: 采样策略，可选值：'uniform'（均匀采样）、'adaptive'（自适应采样）

        Returns:
            Union[pl.DataFrame, pl.LazyFrame]: 采样后的数据
        """
        from src.data.managers.data_processor import DataProcessor
        processor = DataProcessor(self.config)
        return processor.sample_data(data, target_points, strategy)

    def convert_data_type(self, data: Union[pl.DataFrame, pl.LazyFrame], target_type: str = 'float64') -> Union[pl.DataFrame, pl.LazyFrame]:
        """
        转换数据类型

        Args:
            data: 原始数据（Polars DataFrame或LazyFrame）
            target_type: 目标数据类型，默认：float32

        Returns:
            Union[pl.DataFrame, pl.LazyFrame]: 转换后的数据
        """
        from src.data.managers.data_processor import DataProcessor
        processor = DataProcessor(self.config)
        return processor.convert_data_type(data, target_type)

    def clean_data(self, data: Union[pl.DataFrame, pl.LazyFrame]) -> Union[pl.DataFrame, pl.LazyFrame]:
        """
        清洗数据，处理缺失值、异常值等

        Args:
            data: 原始数据（Polars DataFrame或LazyFrame）

        Returns:
            Union[pl.DataFrame, pl.LazyFrame]: 清洗后的数据
        """
        from src.data.managers.data_processor import DataProcessor
        processor = DataProcessor(self.config)
        return processor.clean_data(data)


if TYPE_CHECKING:
    def _assert_contract_conformance(manager: DataManager) -> None:
        """类型层契约校验：DataManager 必须满足两个 Protocol 的全部方法。

        不继承 Protocol 就无法在类定义处发现缺失方法，这里用赋值断言把
        结构化一致性检查前移到 mypy（缺方法或签名不符会直接报错）。
        运行时不会执行本函数。
        """
        _provider: IDataProvider = manager
        _processor: IDataProcessor = manager
