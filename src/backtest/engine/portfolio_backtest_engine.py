#!/usr/bin/env python3

"""
组合回测引擎，撮合逻辑全部委托给 execution_core 统一内核
"""

from collections.abc import Mapping
from typing import Any, Dict

import polars as pl
from loguru import logger

from src.backtest.engine.base_engine import BaseBacktestEngine
from src.backtest.engine.corporate_actions import CorporateActionSchedule
from src.backtest.engine.execution_constants import (
    DEFAULT_PENDING_TTL_DAYS,
    DEFAULT_POOLED_CASH,
)
from src.backtest.engine.execution_core import EventBacktestRunner
from src.backtest.engine.execution_types import StStatus
from src.backtest.strategies.base_strategy import BaseStrategy


class PortfolioBacktestEngine(BaseBacktestEngine):
    """
    组合回测引擎类，提供多股票组合策略回测功能

    交易规则（遵循A股制度，实现见 execution_core）：
    1. t日信号延迟到该股票下一交易日以开盘价成交（避免收盘价未来函数）
    2. 买入股数按lot_size（默认100股）整数倍取整，买入时即扣除买方成本
    3. 开盘触及涨停不可买入、触及跌停不可卖出、停牌（成交量为0）不可交易
    4. 初始资金按标的等权分配

    风控层（可选）：
    - 设置 self.risk_engine 后，每笔 buy/sell 先过 gate()
    - 被拒的单子记进 self.rejected_orders，包含规则名和原因
    """

    def __init__(self, data_dict: Dict[str, Any]):
        """
        初始化组合回测引擎

        Args:
            data_dict: 股票数据字典，键为股票代码，值为Polars DataFrame、LazyFrame或Pandas DataFrame
        """
        super().__init__()
        self.data_dict = {
            stock_code: self.convert_to_polars(data)
            for stock_code, data in data_dict.items()
        }
        # positions 由基类统一声明（回测结束后从账本回填）
        self.strategies: Dict[str, BaseStrategy] = {}
        # 横截面（组合级）策略：一次性看到全部标的，可表达轮动/截面排序等
        # 单标的策略实例无法表达的逻辑（A11）
        self.portfolio_strategy: Any = None

    def set_strategy(self, strategy: BaseStrategy | str, code: str | BaseStrategy = '') -> None:
        """
        为特定股票设置策略，签名与基类 BaseBacktestEngine.set_strategy 对齐。

        同时支持两种调用风格：
            基类契约：engine.set_strategy(MAStrategy(...), '600000.SH')
            旧位置风格：engine.set_strategy('600000.SH', MAStrategy(...))

        code 留空时：
          - 多标的 Portfolio 无法确定归属，抛 ValueError 提示歧义；
          - 单标的 Portfolio 自动取唯一标的。
        """
        # 旧位置风格 (stock_code, strategy) → 交换两个参数
        if isinstance(strategy, str):
            strategy, code = code, strategy

        if not isinstance(strategy, BaseStrategy):
            raise TypeError("set_strategy 必须传入策略对象")

        # 交换与类型校验后 code 只可能是标的字符串，否则视为未传标的
        stock_code = code if isinstance(code, str) else ''
        if not stock_code:
            codes = list(self.data_dict.keys())
            if len(codes) != 1:
                raise ValueError(
                    f"PortfolioBacktestEngine.set_strategy 未传 stock_code，"
                    f"但当前有 {len(codes)} 个标的 {codes}，歧义"
                )
            stock_code = codes[0]
        self.set_strategies({stock_code: strategy})

    def set_strategies(self, mapping: Dict[str, BaseStrategy]) -> None:
        """主入口：一次性设置多标的策略映射。"""
        self.strategies.update(mapping)

    def set_portfolio_strategy(self, strategy: Any) -> None:
        """设置横截面（组合级）策略。

        策略对象需覆写 ``generate_signals_vectorized(universe)``（返回
        {ts_code: 信号序列}），或逐日提供 ``generate_signal(universe_rows, index)``
        （返回 {ts_code: 信号}，走慢速路径并记入 slow_path_strategies）。
        与单标的策略同时存在时，组合级信号优先。
        """
        self.portfolio_strategy = strategy

    def _portfolio_strategy_name(self) -> str:
        """组合级策略名称（用于结果元信息）。"""
        return (getattr(self.portfolio_strategy, 'name', None)
                or type(self.portfolio_strategy).__name__)

    def run_backtest(self, initial_capital: float = 1000000.0, allocation_strategy: str = 'equal', lot_size: int = 100,
                     industry_map: Dict[str, str] | None = None,
                     industry_map_provider: Any = None,
                     st_status: StStatus | None = None,
                     pending_ttl_days: int = DEFAULT_PENDING_TTL_DAYS,
                     dividends: Mapping[str, pl.DataFrame] | None = None,
                     dividend_tax_rate: float | None = None,
                     dividend_tax: Any = None,
                     rights_policy: str = 'partial',
                     pooled_cash: bool = DEFAULT_POOLED_CASH,
                     cash_annual_rate: float = 0.0,
                     tick_size: float | None = None,
                     **params: Any) -> Dict[str, Any]:
        """
        运行组合回测

        Args:
            initial_capital: 初始资金
            allocation_strategy: 资金分配方式（当前统一为等权，保留参数以兼容既有调用）
            lot_size: 最小交易单位（股）
            industry_map: 行业映射 {ts_code: industry}
            industry_map_provider: 逐日行业映射提供者
                ``(trade_day, codes) -> {ts_code: industry}``；非空时每个交易日
                用当日 PIT 归属更新账本与风控视图（None 时沿用固定映射，
                行为与接入前逐位一致）
            st_status: ST 三态映射 {ts_code: True/False/None}，未给出的标的视为
                未知，涨跌停按板块默认幅度判定，结果 st_unknown=True 且逐笔
                fill_confidence=low（数据质量提示，不改变成交判定）
            pending_ttl_days: 挂单最长顺延天数，超过即作废（默认 1 个交易日），
                避免停牌标的复牌后仍按数日前的信号成交
            dividends: 标的 → 除权除息记录（列同 stock_dividend 表），
                None/空表表示不记账分红；只在原始价口径下启用
            dividend_tax_rate: 现金分红税率（0~1），默认 0；仅在未传
                ``dividend_tax`` 时作为单一税率使用
            dividend_tax: 按持股期限分档的分红税策略（``DividendTaxPolicy``）；
                传入后个股按 FIFO 批次分档、基金分配免税，优先于
                ``dividend_tax_rate``
            rights_policy: 配股现金不足处置，'partial'（默认）或 'abandon'
            pooled_cash: 是否使用组合级共享现金池，默认 False（逐票等额分桶，
                与既有结果逐位一致）。True 时初始资金一次性入池、卖出回款 /
                分红 / 配股写池，target_weight 相对组合总权益计算，用于
                「全市场单账户等权、月度再平衡」这类需要跨标的划转的策略
            cash_annual_rate: 现金年化收益率，默认 0（不计息，既有结果不变）；
                每个交易日按 ``cash_annual_rate/365`` 对现金余额计提
            tick_size: 最小变动价位（元）覆盖，默认 None 表示按标的类型自动
                推断（股票 0.01、场内基金与债券 0.001，见 ``price_tick``）

        Returns:
            Dict[str, Any]: 回测结果
        """
        if not self.strategies and self.portfolio_strategy is None:
            logger.error("未设置策略")
            return {}

        # 指标预计算：每只标的只算一次（策略读取 ma_* / macd / rsi 等预计算列，
        # 若缺失则 generate_signal 恒返回 hold，回测会静默空跑）
        prepared_data = {}
        for stock_code, data in self.data_dict.items():
            strategy = self.strategies.get(stock_code)
            prepared_data[stock_code] = (
                self._precompute_indicators(data, strategy) if strategy else data
            )

        self.dividends = dict(dividends) if dividends else None
        self.dividend_tax_rate = dividend_tax_rate
        self.dividend_tax = dividend_tax
        self.rights_policy = rights_policy
        schedule = CorporateActionSchedule.from_frames(dividends)

        runner = EventBacktestRunner(
            cost_model=self.cost_model,
            performance_analyzer=self.performance_analyzer,
            risk_engine=self.risk_engine,
            on_missing_risk=self.risk_gate_policy,
            input_contract=self.input_contract,
            price_basis=self.price_basis,
            blocked_sell_ttl_days=self.blocked_sell_ttl_days,
            limit_table=self.limit_table,
            constraints=self.execution_constraints,
        )
        result = runner.run(
            universe=prepared_data,
            strategies=self.strategies,
            initial_capital=initial_capital,
            lot_size=lot_size,
            industry_map=industry_map or {},
            industry_map_provider=industry_map_provider,
            result_meta={
                'strategy_names': {stock: strategy.name for stock, strategy in self.strategies.items()},
                **({'portfolio_strategy_name': self._portfolio_strategy_name()}
                   if self.portfolio_strategy is not None else {}),
            },
            st_status=st_status,
            portfolio_strategy=self.portfolio_strategy,
            pending_ttl_days=pending_ttl_days,
            corporate_actions=schedule,
            dividend_tax_rate=dividend_tax_rate,
            dividend_tax=dividend_tax,
            rights_policy=rights_policy,
            pooled_cash=pooled_cash,
            cash_annual_rate=cash_annual_rate,
            tick_size=tick_size,
        )

        self.trades = result.get('trades', [])
        self.equity_curve = result.get('equity_curve', [])
        self.rejected_orders = result.get('rejected_orders', [])
        self.expired_orders = result.get('expired_orders', [])
        self.overwritten_orders = result.get('overwritten_orders', [])
        self.filtered_signals = result.get('filtered_signals', [])
        # 最终持仓直接取自回测账本（result['positions']），
        # 不用 trades 的最后一笔反推：账本是唯一真源，且不依赖 trade 是否带
        # position 字段（外部注入或第三方 trades 会因缺键抛 KeyError）
        self.positions = result.get('positions', {})

        self.backtest_results = result
        return result
