#!/usr/bin/env python3

"""
通达信数据处理器
"""

import threading
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import List, cast

import polars as pl
from loguru import logger

from src.data.sources.base import DataSourceBase
from src.data.tdx_day_parser import parse_day_file as parse_tdx_day_file
from src.data.tdx_day_parser import read_recent_records
from src.utils.code_converter import (
    is_b_share_code,
    is_fund_code,
    is_index_code,
    parse_code,
    to_symbol,
    to_tdx_market,
)


class InvalidDateArgument(ValueError):
    """日期参数非法（空值以外不可解析的取值）。

    单独成类是为了与「文件解析失败」区分：本异常必须向上抛出，
    不能被取数层的兜底 ``except ValueError`` 吞成一张空表。
    """


class TdxKlineFetchError(RuntimeError):
    """通达信本地 K 线取数链路失败（定位 / 读取 / 解析任一步没走通）。

    与「源端确实没有新数据」区分：文件存在且解析成功、只是区间内无 K 线时
    仍按合法空结果返回空 LazyFrame；只有链路失败才抛本异常，
    调用方据此区分「无新数据」与「抓取失败」，不得再混同为空表。
    """


def _parse_optional_date(value: str | None, field: str) -> date | None:
    """把 ``YYYY-MM-DD`` 解析成 ``date``；``None`` / 空串表示开放区间端点。

    与 ``LocalQuoteStore._as_date`` 口径一致：空值不是错误，而是「不限下界/上界」。
    非空但格式非法时抛 ``InvalidDateArgument``，不得静默退化成「无数据」。
    """
    if value is None or str(value).strip() == '':
        return None
    try:
        return datetime.strptime(str(value).strip(), '%Y-%m-%d').date()
    except ValueError as exc:
        raise InvalidDateArgument(
            f'{field} 日期格式非法: {value!r}（应为 YYYY-MM-DD 或留空表示不限）') from exc


def _is_valid_tdx_stock_code(code, market: str | None = None) -> bool:
    """验证通达信文件名中的代码是否有效。

    Args:
        code: 6 位数字代码
        market: 代码所属市场（'sh'/'sz'/'bj'），用于基金前缀判定；
            未提供时按统一规则推断（同名代码跨市场歧义时以传入值为准）
    """
    if len(code) != 6:
        return False
    if not code.isdigit():
        return False
    # 口径排除（非遗漏）：B 股不采集、不做分析（沪市 900xxx / 深市 200xxx），
    # 依据用户 2026-12-12 决定，见 docs/数据缺口登记.md「缺口分类口径」。
    if is_b_share_code(code):
        return False
    # 沪市指数：000001-000999
    if code.startswith('000'):
        return True
    # 沪市股票：600000-603999、605000-605999（沪主板新段）、
    # 科创板 688000-688999 与 CDR 689000-689999（如 689009 九号公司）
    elif code.startswith('6'):
        num = int(code)
        return ((600000 <= num <= 603999) or (605000 <= num <= 605999)
                or (688000 <= num <= 689999))
    # 深市指数：399001-399999
    elif code.startswith('399'):
        return True
    # 深市股票：000000-002999、003000-003999（深主板新段）、
    # 创业板 300000-302999（301 为创业板新段；302 为创业板新号段，
    # 302132.SZ 中航成飞由 300114 迁移而来，stock_basic board=创业板；
    # 截至 2026-12-11 通达信 lday 中 302 开头仅有 sz302132.day）。
    # 303xxx 及以后尚未分配，不放行。
    elif code.startswith('0') or code.startswith('3'):
        num = int(code)
        return (0 <= num <= 3999) or (300000 <= num <= 302999)
    # 北交所：800000-899999（原新三板精选层）
    # 810xxx 为北交所定向可转债号段（如 810011 优机定转），不属于股票/基金，
    # 不能进入 stock_basic 的股票撮合路径
    elif code.startswith('8'):
        num = int(code)
        return 800000 <= num <= 899999 and not 810000 <= num <= 819999
    # 北交所新股：920000-920999
    elif code.startswith('92'):
        num = int(code)
        return 920000 <= num <= 920999
    # 基金（ETF/LOF/封闭式）：前缀判定统一委托 code_converter.is_fund_code，
    # 避免此处硬编码前缀与同步流程 _is_fund_ts_code 口径分叉
    elif is_fund_code(code, market):
        return True
    return False


def _collect_tdx_market_codes(stock_codes, lday_dir, prefix, suffix, market_label,
                              *, want_index: bool):
    """扫描单个市场目录，按资产类型把有效代码追加到 stock_codes。

    want_index=True 只收集指数，False 只收集个股/基金：
    指数判定统一委托 code_converter.is_index_code，避免 sh000xxx 混入 stock_basic。
    """
    files = list(lday_dir.glob(f'{prefix}*.day'))
    for f in files:
        code = f.stem[2:]
        if not _is_valid_tdx_stock_code(code, suffix):
            continue
        if is_index_code(f"{code}.{suffix}") != want_index:
            continue
        stock_codes.append(f"{code}.{suffix}")
    logger.info(f"从{market_label}通达信数据中找到 {len(stock_codes)} 个有效"
                f"{'指数' if want_index else '股票'}文件")


class TdxHandler(DataSourceBase):
    """
    通达信数据处理器，负责解析通达信数据文件并存储到数据库

    继承 DataSourceBase 获得统一接口；DataFetcher 通过标准接口
    get_stock_data / get_index_data 调度。get_kline_data 为本地文件级
    底层方法，仍供内部与增量同步使用。提供 close() 方法（基类没有）。
    """

    def __init__(self, config, db_manager):
        """
        初始化通达信数据处理器

        Args:
            config: 配置对象
            db_manager: 数据库管理器实例
        """
        self.config = config
        self.db_manager = db_manager
        self.name = "TdxHandler"
        self.is_local = True  # 本地文件源，优先于远程源
        self.tdx_data_path = Path(config.data.tdx_data_path)

        # 检查通达信数据路径是否存在；路径缺失时标记为不可用
        self.available = self.tdx_data_path.exists()
        if not self.available:
            logger.warning(f"通达信数据路径不存在: {self.tdx_data_path}")

        # 线程本地存储，用于保存每个线程的数据库会话
        self.thread_local = threading.local()

        # 离线模式支持
        self.offline_mode = db_manager is None

    def __del__(self) -> None:
        """
        析构函数，确保线程池正确关闭
        """
        self.close()

    def close(self) -> None:
        """
        关闭处理器，清理资源
        """
        try:
            # 关闭线程本地存储的数据库会话
            if hasattr(self.thread_local, 'session') and self.thread_local.session:
                try:
                    self.thread_local.session.close()
                    logger.debug(f"线程 {threading.current_thread().name} 的数据库会话已关闭")
                except OSError as e:
                    logger.warning(f"关闭线程数据库会话时出错: {e}")
        except OSError as e:
            logger.exception(f"关闭TdxHandler时出错: {e}")

    def _get_thread_safe_session(self):
        """
        获取线程安全的数据库会话

        Returns:
            session: 当前线程的数据库会话
        """
        if not hasattr(self.thread_local, 'session') or not self.thread_local.session:
            if self.db_manager:
                try:
                    self.thread_local.session = self.db_manager.get_session()
                    logger.debug(f"线程 {threading.current_thread().name} 获取新的数据库会话")
                except (OSError, RuntimeError) as e:
                    logger.warning(f"线程 {threading.current_thread().name} 获取数据库会话失败: {e}")
                    self.thread_local.session = None
            else:
                self.thread_local.session = None
        return self.thread_local.session

    def get_stock_list(self) -> List[str]:
        """
        从通达信数据源获取所有个股/基金代码列表（不含指数）

        Returns:
            List[str]: 股票代码列表 (格式: 600000.SH, 000001.SZ 等)
        """
        return self._scan_tdx_codes(want_index=False)

    def get_index_list(self) -> List[str]:
        """
        从通达信数据源获取所有指数代码列表（不含个股）

        Returns:
            List[str]: 指数代码列表 (格式: 000001.SH, 399001.SZ 等)
        """
        return self._scan_tdx_codes(want_index=True)

    def _scan_tdx_codes(self, *, want_index: bool) -> List[str]:
        """扫描 sh/sz/bj 的 lday 目录，按资产类型收集代码。"""
        stock_codes: List[str] = []

        try:
            if not self.tdx_data_path.exists():
                logger.warning(f"通达信数据路径不存在: {self.tdx_data_path}")
                return stock_codes

            sh_lday = self.tdx_data_path / 'sh' / 'lday'
            sz_lday = self.tdx_data_path / 'sz' / 'lday'
            bj_lday = self.tdx_data_path / 'bj' / 'lday'

            if sh_lday.exists():
                _collect_tdx_market_codes(
                    stock_codes, sh_lday, 'sh', 'SH', '沪市', want_index=want_index)

            if sz_lday.exists():
                _collect_tdx_market_codes(
                    stock_codes, sz_lday, 'sz', 'SZ', '深市', want_index=want_index)

            # 北市（科创板）
            if bj_lday.exists():
                _collect_tdx_market_codes(
                    stock_codes, bj_lday, 'bj', 'BJ', '北市', want_index=want_index)

            label = '指数' if want_index else '股票'
            logger.info(f"通达信{label}代码列表获取完成，共 {len(stock_codes)} 只")

        # 兜底理由：本地文件扫描异常不可预知，降级为空代码列表
        except Exception as e:  # noqa: BLE001
            logger.exception(f"获取通达信代码列表失败: {e}")

        return stock_codes

    def parse_day_file(self, file_path: Path, max_days: int | None = None):
        """
        解析通达信日线数据文件

        Args:
            file_path: 日线数据文件路径
            max_days: 最大天数，只解析最近的max_days天数据，None表示解析所有数据

        Returns:
            polars.DataFrame: 解析后的日线数据
        """
        try:
            logger.info(f"开始解析通达信日线数据文件: {file_path}，max_days: {max_days}")
            df = parse_tdx_day_file(file_path, max_days)
            logger.info(f"成功解析通达信日线数据文件: {file_path}，获取{len(df)}条数据")
            return df
        except OSError as e:
            logger.exception(f"解析通达信日线数据文件失败: {e}")
            raise

    def _get_adj_factors(self, ts_code: str, start_date: date | None, end_date: date | None,
                         price_records=None) -> pl.DataFrame | None:
        """
        从数据库获取复权因子
        如果没有预计算的复权因子，则根据分红数据实时计算

        Args:
            ts_code: 股票代码
            start_date: 开始日期
            end_date: 结束日期
            price_records: 已解析的 .day 记录，传入时实时计算复用、不再重复解析文件

        Returns:
            Polars DataFrame包含复权因子
        """
        try:
            # 本地因子快照优先：命中后完全不发起公网往返，且结果确定（不受远程
            # 会话抖动影响，避免同一请求多次调用得到不同的因子值）
            try:
                from src.data.local_store import get_local_factor_store

                local = get_local_factor_store(getattr(self, 'config', None)).factors(ts_code)
            except (ImportError, OSError, ValueError, TypeError) as local_exc:
                logger.debug(f"读取本地因子快照失败，回退数据库: {local_exc}")
                local = None
            if local is not None and not local.is_empty():
                frame = local
                if start_date:
                    frame = frame.filter(pl.col('trade_date') >= start_date)
                if end_date:
                    frame = frame.filter(pl.col('trade_date') <= end_date)
                if not frame.is_empty():
                    logger.debug(f"{ts_code} 使用本地复权因子快照")
                    return frame.select(['trade_date', 'qfq_factor', 'hfq_factor'])

            # 按分红现场计算优先于远程预计算因子：stock_adj_factor 覆盖极少
            # （约 1.8% 的票）且其中大量恒为 1.0，先采用它会把原始价当复权价；
            # 本地分红快照是权威事件源，优先据此计算。
            computed = self._calculate_adj_factors_from_dividends(
                ts_code, start_date, end_date, price_records=price_records)
            if computed is not None and not computed.is_empty():
                logger.debug(f"{ts_code} 使用按分红现场计算的复权因子")
                return computed

            from src.data.local_store import remote_database_enabled

            if not remote_database_enabled(getattr(self, 'config', None)):
                logger.debug(f"{ts_code} 无本地分红可计算且远程已关闭，返回无因子")
                return None

            from src.database.models.stock import StockAdjFactor

            session = self._get_thread_safe_session()
            if not session:
                logger.warning("无法获取数据库会话，无法获取复权因子")
                return None

            # 远程预计算因子仅作最后兜底
            query = session.query(StockAdjFactor).filter_by(ts_code=ts_code)

            if start_date:
                query = query.filter(StockAdjFactor.trade_date >= start_date)
            if end_date:
                query = query.filter(StockAdjFactor.trade_date <= end_date)

            factors = query.order_by(StockAdjFactor.trade_date).all()

            if factors:
                if (all(f.qfq_factor == 1.0 for f in factors)
                        and all(f.hfq_factor == 1.0 for f in factors)):
                    logger.warning(
                        f"{ts_code} 远程 stock_adj_factor 恒为 1.0，已跳过"
                        "（避免把原始价当作复权价）")
                    return None
                logger.debug(f"{ts_code} 兜底使用远程预计算因子")
                data = {
                    'trade_date': [f.trade_date for f in factors],
                    'qfq_factor': [f.qfq_factor for f in factors],
                    'hfq_factor': [f.hfq_factor for f in factors],
                }
                return pl.DataFrame(data)

            logger.info(f"{ts_code} 无可用复权因子（本地快照/分红计算/远程预计算均为空）")
            return None

        except (OSError, RuntimeError, ValueError) as e:
            logger.exception(f"获取复权因子失败: {e}")
            return None

    def _load_dividend_records(self, ts_code: str):
        """读取该股票全部历史分红记录（无会话、无数据或指数代码返回 None）。"""
        from src.database.models.stock import StockDividend

        # 指数没有分红/送转，库里同号指数记录（如 000001.SH）与个股同源，
        # 混入复权因子计算会污染价格，直接跳过
        if is_index_code(ts_code):
            logger.debug(f"{ts_code} 为指数代码，忽略分红记录")
            return None

        # 本地分红快照优先：避免公网往返，同时消除远程会话导致的非确定性
        try:
            from types import SimpleNamespace

            from src.data.local_store import get_local_factor_store

            local = get_local_factor_store(getattr(self, 'config', None)).dividends(ts_code)
        except (ImportError, OSError, ValueError, TypeError) as local_exc:
            logger.debug(f"读取本地分红快照失败，回退数据库: {local_exc}")
            local = None
        if local is not None and not local.is_empty():
            rows = [
                SimpleNamespace(
                    ts_code=row['ts_code'],
                    ex_date=row['ex_date'],
                    cash_div=row.get('cash_div'),
                    share_div=row.get('share_div'),
                    rights_issue_ratio=row.get('rights_issue_ratio'),
                    rights_issue_price=row.get('rights_issue_price'),
                    # 修正列与不除权标记必须原样带出，否则有效层在传递中丢失：
                    # 601258.SH 2019-12-30 原始 share_div=0.56416、修正为 0，
                    # 只带原始列会让通达信复权按 56.4% 送转计算。
                    cash_div_fix=row.get('cash_div_fix'),
                    share_div_fix=row.get('share_div_fix'),
                    no_ex_rights=row.get('no_ex_rights'),
                )
                for row in local.filter(pl.col('ex_date').is_not_null()).to_dicts()
            ]
            if rows:
                logger.debug(f"{ts_code} 使用本地分红快照，共 {len(rows)} 条")
                return rows

        from src.data.local_store import remote_database_enabled

        if not remote_database_enabled(getattr(self, 'config', None)):
            logger.debug(f"{ts_code} 本地无分红快照且远程已关闭，按无分红处理")
            return None

        session = self._get_thread_safe_session()
        if not session:
            return None

        # 获取分红数据（获取所有历史分红数据，不限制日期范围）
        # 用 SQL 侧 IS NOT NULL 过滤：Python 的 `ex_date is not None` 恒为 True，
        # 等于没有过滤，会把除权日为空的记录也算进复权因子
        query = (
            session.query(StockDividend)
            .filter(StockDividend.ts_code == ts_code)
            .filter(StockDividend.ex_date.isnot(None))
        )

        # 注意：这里不限制日期范围，因为复权因子计算需要所有历史分红数据
        # 即使当前显示的K线范围内没有分红，历史分红也会影响当前价格的复权计算

        dividends = query.order_by(StockDividend.ex_date).all()

        if not dividends:
            logger.debug(f"{ts_code} 没有找到分红数据")
            return None

        logger.info(f"{ts_code} 找到 {len(dividends)} 条分红记录，开始计算复权因子")

        # 打印第一条和最后一条分红记录用于调试
        first_div = dividends[0]
        last_div = dividends[-1]
        logger.info(f"第一条分红: 日期={first_div.ex_date}, 现金={first_div.cash_div}, 送转={first_div.share_div}")
        logger.info(f"最后一条分红: 日期={last_div.ex_date}, 现金={last_div.cash_div}, 送转={last_div.share_div}")
        return dividends

    def _load_adj_price_records(self, ts_code: str, price_records=None):
        """读取参与复权因子计算的收盘价记录（文件缺失或无数据返回 None）。

        Args:
            price_records: 已解析的 .day 记录（同一文件的 K 线读取结果）。
                传入时直接复用，避免对同一文件做第二次完整解析；
                未传入（None）时保持原行为，自行读取文件。
        """
        if price_records is not None:
            prices = [
                {'trade_date': r['date'], 'close': r['close']}
                for r in price_records
            ]
            if not prices:
                return None
            prices.sort(key=lambda x: x['trade_date'])
            return prices

        # 获取价格数据用于计算复权因子
        symbol = to_symbol(ts_code)
        market = to_tdx_market(ts_code)
        file_name = f"{market}{symbol}.day"
        file_path = self.tdx_data_path / market / "lday" / file_name

        if not file_path.exists():
            logger.warning(f"价格数据文件不存在: {file_path}")
            return None

        # 读取价格数据（复用统一的 .day 解析器，只需日期与收盘价）
        prices = [
            {'trade_date': r['date'], 'close': r['close']}
            for r in read_recent_records(file_path)
        ]

        if not prices:
            return None

        # 按日期排序
        prices.sort(key=lambda x: x['trade_date'])
        return prices

    def _compute_adj_factor_frame(self, ts_code: str, prices, dividends) -> pl.DataFrame | None:
        """用统一复权计算器把价格与分红适配后计算复权因子。"""
        # 复权因子计算统一收口到 AdjFactorCalculator.calculate_factors
        # （向量化实现 + 含配股的统一公式），此处仅做数据适配
        from src.data.adj_factor_calculator import AdjFactorCalculator

        prices_df = pl.DataFrame({
            'ts_code': [ts_code] * len(prices),
            'trade_date': [p['trade_date'] for p in prices],
            'close': [p['close'] for p in prices],
        })
        dividends_df = pl.DataFrame({
            'ts_code': [d.ts_code for d in dividends],
            'ex_date': [d.ex_date for d in dividends],
            # 显式 Float64：None -> 0.0，避免 0.0 被当成 int 0 让 Polars 推断成 Int64，
            # 遇到 0.4 之类的浮点送转比例时报 "unexpected value while building Series"
            'cash_div': [d.cash_div if d.cash_div is not None else 0.0 for d in dividends],
            'share_div': [d.share_div if d.share_div is not None else 0.0 for d in dividends],
            'rights_issue_ratio': [
                d.rights_issue_ratio if d.rights_issue_ratio is not None else 0.0
                for d in dividends
            ],
            'rights_issue_price': [
                d.rights_issue_price if d.rights_issue_price is not None else 0.0
                for d in dividends
            ],
            # 有效层：修正列非空时覆盖原始列。DB 回退路径的 ORM 对象含这两个
            # 字段（stock_dividend 表有），本地快照路径由 _load_dividend_records 带出。
            'cash_div_fix': [getattr(d, 'cash_div_fix', None) for d in dividends],
            'share_div_fix': [getattr(d, 'share_div_fix', None) for d in dividends],
        }, schema_overrides={
            'cash_div': pl.Float64,
            'share_div': pl.Float64,
            'rights_issue_ratio': pl.Float64,
            'rights_issue_price': pl.Float64,
            'cash_div_fix': pl.Float64,
            'share_div_fix': pl.Float64,
        })
        # no_ex_rights 只存在于本地快照（stock_dividend 表无该列），全为 None 时
        # 不加列，避免把「表里没有这个标记」伪装成「没有任何不除权事件」。
        no_ex_rights = [getattr(d, 'no_ex_rights', None) for d in dividends]
        if any(value is not None for value in no_ex_rights):
            dividends_df = dividends_df.with_columns(
                pl.Series('no_ex_rights', [bool(v) if v is not None else False
                                           for v in no_ex_rights], dtype=pl.Boolean))

        result = AdjFactorCalculator.calculate_factors(prices_df, dividends_df)
        if result is None or result.is_empty():
            return None

        df = result.select(['trade_date', 'qfq_factor', 'hfq_factor'])

        # 打印复权因子统计信息用于调试
        if len(df) > 0:
            min_qfq = cast(float, df['qfq_factor'].min())
            max_qfq = cast(float, df['qfq_factor'].max())
            min_hfq = cast(float, df['hfq_factor'].min())
            max_hfq = cast(float, df['hfq_factor'].max())
            logger.info(f"{ts_code} 复权因子统计: 前复权=[{min_qfq:.6f}, {max_qfq:.6f}], 后复权=[{min_hfq:.6f}, {max_hfq:.6f}]")

        logger.info(f"{ts_code} 复权因子计算完成，共 {len(df)} 条记录")
        return df

    def _calculate_adj_factors_from_dividends(self, ts_code: str, start_date: date | None, end_date: date | None,
                                              price_records=None) -> pl.DataFrame | None:
        """
        根据分红数据实时计算复权因子

        Args:
            ts_code: 股票代码
            start_date: 开始日期
            end_date: 结束日期
            price_records: 已解析的 .day 记录，传入时复用、不再二次解析文件

        Returns:
            Polars DataFrame包含复权因子
        """
        try:
            dividends = self._load_dividend_records(ts_code)
            if not dividends:
                return None

            prices = self._load_adj_price_records(ts_code, price_records)
            if not prices:
                return None

            return self._compute_adj_factor_frame(ts_code, prices, dividends)

        except (OSError, RuntimeError, ValueError) as e:
            logger.exception(f"根据分红数据计算复权因子失败: {e}")
            return None

    def _resolve_kline_path(self, stock_code: str):
        """解析股票代码并定位 .day 文件；代码非法或文件缺失抛 TdxKlineFetchError。"""
        # 统一代码解析（支持 600000.SH / sh.600000 / sh600000 / 600000）
        try:
            code, market_upper = parse_code(stock_code)
            market = market_upper.lower()
        except ValueError as exc:
            raise TdxKlineFetchError(f"无效的股票代码格式: {stock_code}") from exc

        logger.info(f"解析后的股票代码: {code}，市场: {market}")

        # 构建通达信数据文件名
        file_name = f"{market}{code}.day"

        # 构建数据文件路径
        lday_path = self.tdx_data_path / market / "lday"
        file_path = lday_path / file_name

        logger.info(f"尝试从路径 {file_path} 读取数据")

        # 检查文件是否存在
        if not file_path.exists():
            raise TdxKlineFetchError(
                f"股票 {stock_code} 的通达信数据文件不存在: {file_path}")

        return code, market, file_path

    def _read_kline_records(self, file_path):
        """解析 .day 文件；读取失败抛 TdxKlineFetchError，空列表表示文件内确无记录。"""
        logger.info(f"开始解析文件 {file_path}")
        try:
            data = read_recent_records(file_path)
        except OSError as file_e:
            raise TdxKlineFetchError(
                f"通达信数据文件读取失败: {file_path}: {file_e}") from file_e

        logger.info(f"成功解析{len(data)}条数据")
        return data

    def _apply_adj_factors_to_kline(self, lazy_df, ts_code: str, price_records=None):
        """把复权因子对齐到 K 线日期，缺失时填充默认值 1.0。

        price_records 为本次 K 线解析得到的原始记录，传入后复权因子计算
        直接复用该记录，不再对同一 .day 文件做第二次完整解析。
        """
        # 获取复权因子（使用完整日期范围，因为复权因子计算需要所有历史数据）
        # 传入None作为日期范围，让_get_adj_factors获取所有历史数据
        factors_df = self._get_adj_factors(
            ts_code, None, None, price_records=price_records)

        if factors_df is not None and not factors_df.is_empty():
            # 转换复权因子为LazyFrame
            factors_lazy = factors_df.lazy()
            lazy_df = lazy_df.join(factors_lazy, left_on='date', right_on='trade_date', how='left')

            # 关键：join 之后不保证行序，而 fill_null(strategy='forward') 依赖行序。
            # 不排序会让同一份数据在不同次调用里填充出不同的因子值（实测可复现），
            # 因此这里显式按日期升序再前向填充。
            lazy_df = lazy_df.sort('date')

            # 填充缺失的复权因子
            for adj_type in ['qfq', 'hfq']:
                factor_col = f'{adj_type}_factor'
                lazy_df = lazy_df.with_columns([
                    pl.col(factor_col).fill_null(strategy='forward').fill_null(1.0).alias(factor_col)
                ])

            logger.info(f"{ts_code} 复权因子已对齐到K线日期，复权价由数据出口统一计算")
        else:
            logger.warning(f"{ts_code} 没有获取到复权因子，使用默认复权因子1.0")
            for adj_type in ['qfq', 'hfq']:
                lazy_df = lazy_df.with_columns([
                    pl.lit(1.0).alias(f'{adj_type}_factor')
                ])

        return lazy_df

    def get_kline_data(self, stock_code: str, start_date: str, end_date: str, adjust: str = "none"):
        """
        获取指定股票在指定日期范围内的K线数据，支持复权

        Args:
            stock_code: 股票代码，如"600000"或"sh.600000"
            start_date: 开始日期，格式：YYYY-MM-DD
            end_date: 结束日期，格式：YYYY-MM-DD
            adjust: 复权类型，"qfq"=前复权，"hfq"=后复权，"none"=不复权（默认）

        Returns:
            pl.LazyFrame: K线数据的LazyFrame，包含date, open, high, low, close, volume, amount字段
                           如果指定了adjust，还会包含复权因子（qfq_factor/hfq_factor），
                           复权价由调用方实时计算

        Raises:
            InvalidDateArgument: 日期参数非法
            TdxKlineFetchError: 取数链路失败（代码非法 / 文件缺失 / 读取或解析异常）。
                空 LazyFrame 只表示「文件解析成功但区间内无 K 线」（源端确实没有新数据，
                如休市日、上市前区间），不得再用来代表链路失败。
        """
        try:
            logger.info(f"开始获取股票 {stock_code} 在 {start_date} 到 {end_date} 期间的K线数据")

            code, market, file_path = self._resolve_kline_path(stock_code)

            # 复用统一的 .day 解析器（成交额元、成交量手）
            data = self._read_kline_records(file_path)
            if not data:
                # 文件已定位且解析成功，只是源端暂无记录：属合法空结果，留痕但不抛错
                logger.warning(
                    f"{stock_code} 的通达信文件已解析成功但无任何记录（{file_path}），按源端无数据处理")
                return pl.LazyFrame({})

            # 转换为polars DataFrame
            df = pl.DataFrame(data)

            # 转换为LazyFrame
            lazy_df = df.lazy()

            # 转换start_date和end_date为date对象；空值表示开放区间
            start_dt = _parse_optional_date(start_date, 'start_date')
            end_dt = _parse_optional_date(end_date, 'end_date')

            # 使用Lazy API过滤日期范围内的数据（开放端点不参与过滤）
            if start_dt is not None:
                lazy_df = lazy_df.filter(pl.col('date') >= start_dt)
            if end_dt is not None:
                lazy_df = lazy_df.filter(pl.col('date') <= end_dt)

            # 复权统一由 DataFetcher._apply_adjustment 在数据出口处理：
            # 此处只把复权因子对齐到 K 线日期，不再生成 qfq_*/hfq_* 预计算价格列，
            # 避免同一份复权逻辑在多处实现导致口径漂移。
            ts_code = f"{code}.{market.upper()}"
            lazy_df = self._apply_adj_factors_to_kline(
                lazy_df, ts_code, price_records=data)

            logger.info(f"成功获取股票 {stock_code} 的K线数据，返回LazyFrame")
            return lazy_df

        except InvalidDateArgument:
            raise
        except TdxKlineFetchError:
            raise
        except (OSError, ValueError, RuntimeError) as e:
            logger.exception(f"获取股票 {stock_code} 的K线数据失败: {e}")
            raise TdxKlineFetchError(
                f"获取股票 {stock_code} 的K线数据失败: {e}") from e

    # ------------------------------------------------------------------
    # 标准 DataSource 接口（统一列名/单位/复权口径，供 DataFetcher 调用）
    # ------------------------------------------------------------------

    def get_stock_data(self, ts_code: str, start_date: str, end_date: str,
                       freq: str = 'daily', adjustment_type: str = 'hfq'):
        """
        标准接口：获取股票日线数据，返回统一格式（原始价 + 复权因子）。

        复用 get_kline_data() 的本地文件解析 + 复权因子计算，
        补齐 pre_close/change/pct_chg 衍生列后归一化。

        Returns:
            pl.DataFrame: 归一化后的K线数据
        """
        try:
            # 多取一段前置数据，保证区间首根K线能拿到真实的昨收；起点为空表示不限
            start_dt = _parse_optional_date(start_date, 'start_date')
            end_dt = _parse_optional_date(end_date, 'end_date')
            fetch_start = (start_dt - timedelta(days=30)).strftime('%Y-%m-%d') if start_dt else ''

            # get_kline_data 返回 LazyFrame，含 date/open/high/low/close/volume/amount
            # 以及 qfq_factor/hfq_factor 列；链路失败已由 TdxKlineFetchError 抛出，
            # 因此这里拿到的空表只可能是「合法空」（文件解析成功但区间内无 K 线）
            lazy_df = self.get_kline_data(ts_code, fetch_start, end_date, adjust='none')
            if lazy_df is None:
                return pl.DataFrame()

            df = lazy_df.collect()
            if df.is_empty():
                return pl.DataFrame()

            df = df.sort('date')

            # 昨收按交易所口径推导：除权日需用复权因子比值还原除权参考价
            #   pre_close_t = close_{t-1} * qfq_factor_{t-1} / qfq_factor_t
            # 非除权日因子相同，退化为前一日收盘价
            prev_close = pl.col('close').shift(1)
            if 'qfq_factor' in df.columns:
                pre_close_expr = prev_close * (
                    pl.col('qfq_factor').shift(1) / pl.col('qfq_factor'))
            else:
                pre_close_expr = prev_close

            df = df.with_columns(pre_close_expr.alias('pre_close'))
            df = df.with_columns([
                (pl.col('close') - pl.col('pre_close')).alias('change'),
                pl.when(pl.col('pre_close').is_not_null() & (pl.col('pre_close') != 0))
                .then((pl.col('close') / pl.col('pre_close') - 1) * 100)
                .otherwise(None).alias('pct_chg'),
            ])

            # 丢弃为补齐昨收而多取的前置数据（开放端点不参与裁剪）
            if start_dt is not None:
                df = df.filter(pl.col('date') >= start_dt)
            if end_dt is not None:
                df = df.filter(pl.col('date') <= end_dt)

            # tdx 列名已为标准名，成交量单位为"手"
            column_map = {
                'date': 'date', 'open': 'open', 'high': 'high', 'low': 'low',
                'close': 'close', 'pre_close': 'pre_close', 'volume': 'volume',
                'amount': 'amount', 'pct_chg': 'pct_chg', 'change': 'change',
                'qfq_factor': 'qfq_factor', 'hfq_factor': 'hfq_factor',
            }
            return self._normalize_kline(
                df, column_map=column_map, ts_code=ts_code,
                volume_unit='hand', date_format=None, include_factors=True,
            )

        except InvalidDateArgument:
            raise
        # 兜底理由：本地文件 IO/解析异常不可预知，失败返回空表；参数错误已在上方抛出
        except (OSError, ValueError, RuntimeError) as e:
            logger.warning(f"tdx get_stock_data({ts_code}) 失败: {e}")
            return pl.DataFrame()

    def get_fund_data(self, ts_code: str, start_date: str, end_date: str,
                      freq: str = 'daily', adjustment_type: str = 'hfq'):
        """标准接口：获取基金（ETF/LOF/封闭式/REITs）日线数据。

        基金与个股共用通达信 lday 目录与 32 字节布局，差异只在价格缩放
        （基金 ÷1000，由 ``tdx_day_parser`` 按代码段自动处理），因此直接
        复用 ``get_stock_data`` 的解析 + 归一化出口；不复用个股语义的
        其他分支（如 stock_basic 前缀过滤、个股复权因子查询）。
        """
        return self.get_stock_data(ts_code, start_date, end_date, freq, adjustment_type)

    def get_index_data(self, ts_code: str, start_date: str, end_date: str,
                       freq: str = 'daily'):
        """
        标准接口：获取指数日线数据，返回统一格式。

        指数无复权因子，复用 get_kline_data 解析本地文件。

        Returns:
            pl.DataFrame: 归一化后的指数K线数据
        """
        try:
            start_dt = _parse_optional_date(start_date, 'start_date')
            end_dt = _parse_optional_date(end_date, 'end_date')
            fetch_start = (start_dt - timedelta(days=30)).strftime('%Y-%m-%d') if start_dt else ''

            lazy_df = self.get_kline_data(ts_code, fetch_start, end_date, adjust='none')
            if lazy_df is None:
                return pl.DataFrame()

            df = lazy_df.collect()
            if df.is_empty():
                return pl.DataFrame()

            df = df.sort('date')

            # 指数无除权，昨收即前一日收盘；多取的前置数据用于补齐区间首行
            df = df.with_columns([
                pl.col('close').shift(1).alias('pre_close'),
            ])
            df = df.with_columns([
                (pl.col('close') - pl.col('pre_close')).alias('change'),
                pl.when(pl.col('pre_close').is_not_null() & (pl.col('pre_close') != 0))
                .then((pl.col('close') / pl.col('pre_close') - 1) * 100)
                .otherwise(None).alias('pct_chg'),
            ])
            if start_dt is not None:
                df = df.filter(pl.col('date') >= start_dt)
            if end_dt is not None:
                df = df.filter(pl.col('date') <= end_dt)

            column_map = {
                'date': 'date', 'open': 'open', 'high': 'high', 'low': 'low',
                'close': 'close', 'pre_close': 'pre_close', 'volume': 'volume',
                'amount': 'amount', 'pct_chg': 'pct_chg', 'change': 'change',
            }
            return self._normalize_kline(
                df, column_map=column_map, ts_code=ts_code,
                volume_unit='hand', date_format=None, include_factors=True,
            )

        except InvalidDateArgument:
            raise
        # 兜底理由：本地文件 IO/解析异常不可预知，失败返回空表；参数错误已在上方抛出
        except (OSError, ValueError, RuntimeError) as e:
            logger.warning(f"tdx get_index_data({ts_code}) 失败: {e}")
            return pl.DataFrame()
