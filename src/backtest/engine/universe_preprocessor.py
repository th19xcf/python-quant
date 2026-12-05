"""标的预处理协作对象（拆分自 execution_core，行为逐位不变）。"""

from __future__ import annotations

from typing import Any, Dict

import polars as pl
from loguru import logger

from src.backtest.engine.input_contract import (
    ROLE_ADV20,
    ROLE_ADV_VOLUME,
    ROLE_AMOUNT,
    ROLE_CATEGORY,
    ROLE_DATE,
    ROLE_TOTAL_MV,
    ROLE_TOTAL_MV_YI,
    ROLE_VOLUME,
    FrameContract,
    validate_universe,
)
from src.risk.execution_rules import ExecutionRules


class UniversePreprocessor:
    """标的预处理职责：契约校验、排序与按列导出 Python list。

    只读行情面板并产出 prepared / column_data，不参与策略信号、撮合或账本；
    列契约与价格口径由构造函数注入，换源只改契约。
    """

    def __init__(self, input_contract: FrameContract, price_basis: str) -> None:
        self.input_contract = input_contract
        self.price_basis = price_basis

    def prepare_universe(
        self, universe: Dict[str, pl.DataFrame], strategies: Dict[str, Any],
        portfolio_strategy: Any | None = None,
    ) -> tuple[Dict[str, pl.DataFrame], Dict[str, Dict[str, list]],
               Dict[str, Dict[str, str]]] | None:
        """校验 universe 与策略配置，按日期排序并批量导出各列为 Python list。

        universe 为空或没有任何标的配置策略（且无组合级策略）时返回 None，
        由调用方提前返回空结果。

        列契约在 ``input_contract`` 里统一声明：缺必需列、列名不符、
        raw_open/raw_close 不成对、复权因子恒为 1.0 时一律抛
        ``BacktestInputContractError``，不再回填 close 静默降级。
        """
        if not universe:
            logger.error("回测数据为空")
            return None

        codes = list(universe.keys())
        if portfolio_strategy is None and not any(code in strategies for code in codes):
            logger.error("未设置策略")
            return None

        # 契约校验放在任何计算之前：错误信息带标的与缺失列，避免算完才报
        resolved_by_code = validate_universe(
            universe, contract=self.input_contract,
            price_basis=self.price_basis, context='行情输入 ',
        )
        prepared = {code: self._ensure_sorted(universe[code]) for code in codes}

        column_data: Dict[str, Dict[str, list]] = {
            code: {name: df[name].to_list() for name in df.columns}
            for code, df in prepared.items()
        }
        # ADV 列：20 日均成交量（手）。min_samples=1，避免上市初期整段为空。
        # 契约保证 volume 列存在；成交量为空/0 的 bar 由停牌判定与
        # MaxAdvParticipation 逐笔拒单，不再有"缺列即跳过"的隐式路径。
        # 注意：风控用的是成交量（手），成本模型用的是成交额（元），两者量纲不同，
        # 因此下面单独构造 adv20（成交额）列，不能复用 adv_volume。
        volume_col = self.input_contract.column(ROLE_VOLUME)
        amount_col = self.input_contract.column(ROLE_AMOUNT)
        mv_yi_col = self.input_contract.column(ROLE_TOTAL_MV_YI)
        mv_col = self.input_contract.column(ROLE_TOTAL_MV)
        category_col = self.input_contract.column(ROLE_CATEGORY)
        for code, df in prepared.items():
            adv = (
                df[volume_col].cast(pl.Float64, strict=False)
                .rolling_mean(window_size=ExecutionRules.ADV_WINDOW, min_samples=1)
                .to_list()
            )
            column_data[code][ROLE_ADV_VOLUME] = adv

            # ---- 分档滑点输入（P0-1）----
            # 关键因果约束：订单在 t 日**开盘**成交，而 t 日 amount / total_mv
            # 要等当日收盘才知道。因此分档输入一律 shift(1)，只用 t-1 及之前
            # 的信息；否则等于用未来数据给成交成本定价（前视偏差）。
            # 可选列不存在时**不创建占位列**：给 12.7M 行面板造 3 份 [None]*N
            # 纯属浪费；bar_columns 用 .get() 得到 None，热路径自动跳过。
            if amount_col in df.columns:
                column_data[code][ROLE_ADV20] = (
                    df[amount_col].cast(pl.Float64, strict=False)
                    .shift(1)
                    .rolling_mean(window_size=ExecutionRules.ADV_WINDOW, min_samples=1)
                    .to_list()
                )

            if mv_yi_col in df.columns:
                # 调用方已按「亿元」口径提供，直接使用
                mv_expr = pl.col(mv_yi_col).cast(pl.Float64, strict=False)
                column_data[code][ROLE_TOTAL_MV_YI] = (
                    df.select(mv_expr.shift(1)).to_series().to_list())
            elif mv_col in df.columns:
                # 估值快照的 total_mv 常见单位是「元」；兼容已是「亿元」的输入：
                # 量级 < 1e8 时视为亿元原样使用，否则按 1e8 换算。
                mv_raw = pl.col(mv_col).cast(pl.Float64, strict=False)
                mv_yi = (
                    pl.when(mv_raw >= 1e8).then(mv_raw / 1e8)
                    .otherwise(mv_raw)
                )
                column_data[code][ROLE_TOTAL_MV_YI] = (
                    df.select(mv_yi.shift(1)).to_series().to_list())

            # category 是品种静态属性（如行业/主题 ETF），不是行情，无需滞后
            if category_col in df.columns:
                column_data[code][ROLE_CATEGORY] = df[category_col].to_list()
        return prepared, column_data, resolved_by_code

    def _ensure_sorted(self, df: pl.DataFrame) -> pl.DataFrame:
        """按日期升序，保证日期索引与执行顺序一致（日期列名取自契约）。"""
        date_column = self.input_contract.column(ROLE_DATE)
        if date_column in df.columns and not df[date_column].is_sorted():
            return df.sort(date_column)
        return df
