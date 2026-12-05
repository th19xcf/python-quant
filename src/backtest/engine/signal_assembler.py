"""信号装配协作对象（拆分自 execution_core，行为逐位不变）。"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Dict, List

import polars as pl
from loguru import logger

from src.backtest.engine.execution_dates import build_date_index
from src.backtest.engine.input_contract import OUT_TS_CODE, ROLE_DATE, FrameContract


class SignalAssembler:
    """信号装配职责：批量预生成单标的信号并合并组合级（横截面）信号。

    只读取策略对象、行情面板与列数据并写回 ``signal_columns``，不触碰
    交易、账本或撮合状态；所有降级路径只在此处聚合一条 warning（A9）。
    """

    def __init__(self, input_contract: FrameContract) -> None:
        self.input_contract = input_contract

    def build(
        self, codes: List[str], strategies: Dict[str, Any],
        prepared: Dict[str, pl.DataFrame],
        column_data: Dict[str, Dict[str, list]],
        portfolio_strategy: Any | None = None,
    ) -> tuple[Dict[str, list], List[Dict[str, str]]]:
        """按行序批量预生成各标的信号，返回 (signal_columns, slow_path_strategies)。

        三段路径：
            1. 向量化：策略实现了 generate_signals_vectorized 且非 BaseStrategy 兜底；
            2. BaseStrategy 的默认兜底实现（is_fallback_impl=True），逐行调用；
            3. 鸭子类型策略对象没有向量化接口，逐行适配 generate_signal。

        组合级策略（A11）产出的信号优先覆盖同标的的单标的信号。所有降级路径
        只在此处聚合一条 warning（A9：原实现逐标的打一条，5000 标的即 5000 条）。
        """
        signal_columns: Dict[str, list] = {}
        slow_path_strategies: List[Dict[str, str]] = []
        for code in codes:
            strategy = strategies.get(code)
            if strategy is None:
                continue
            vec = getattr(strategy, 'generate_signals_vectorized', None)
            # BaseStrategy 的默认实现内部就是逐行循环调 generate_signal，
            # 性能与降级路径同级，不能因为方法存在就当成向量化快路径。
            is_fallback = vec is not None and getattr(
                getattr(vec, '__func__', vec), 'is_fallback_impl', False)
            if vec is not None and not is_fallback:
                signal_columns[code] = vec(prepared[code]).to_list()
                continue

            strategy_name = getattr(strategy, 'name', None) or type(strategy).__name__
            slow_path_strategies.append({OUT_TS_CODE: code, 'strategy': strategy_name})
            if vec is not None:
                # BaseStrategy 的逐行兜底实现，语义等价于下方的鸭子类型适配
                signal_columns[code] = vec(prepared[code]).to_list()
            else:
                cols = column_data[code]
                height = len(next(iter(cols.values()), []))
                signal_columns[code] = [
                    strategy.generate_signal(
                        {name: col[i] for name, col in cols.items()}, i
                    )
                    for i in range(height)
                ]

        if portfolio_strategy is not None:
            self._merge_portfolio_signals(
                codes, portfolio_strategy, prepared, column_data,
                signal_columns, slow_path_strategies,
            )

        if slow_path_strategies:
            logger.warning(
                "{} 个策略未覆写 generate_signals_vectorized，信号生成退化为逐 bar "
                "Python 调用（slow_path_strategies）：{}",
                len(slow_path_strategies), slow_path_strategies[:5],
            )
        return signal_columns, slow_path_strategies

    def _merge_portfolio_signals(
        self, codes: List[str], portfolio_strategy: Any,
        prepared: Dict[str, pl.DataFrame],
        column_data: Dict[str, Dict[str, list]],
        signal_columns: Dict[str, list],
        slow_path_strategies: List[Dict[str, str]],
    ) -> None:
        """把组合级（横截面）策略的信号合并进 signal_columns（A11）。

        - 向量化路径：``generate_signals_vectorized(universe)`` 返回
          {ts_code: 与行序对齐的信号序列}；未返回的标的保留原信号。
        - 兜底路径：逐日调用 ``generate_signal(universe_rows, index)``，返回
          {ts_code: 信号}；计入 slow_path_strategies。
        """
        name = getattr(portfolio_strategy, 'name', None) or type(portfolio_strategy).__name__
        vec = getattr(portfolio_strategy, 'generate_signals_vectorized', None)
        is_fallback = vec is not None and getattr(
            getattr(vec, '__func__', vec), 'is_fallback_impl', False)

        if vec is not None and not is_fallback:
            produced = vec(prepared)
            if not isinstance(produced, Mapping):
                raise TypeError(
                    f"组合级策略 {name} 的 generate_signals_vectorized 必须返回 "
                    f"{{ts_code: 信号序列}}，实际 {type(produced).__name__}"
                )
            for code in codes:
                series = produced.get(code)
                if series is None:
                    continue
                expected = self._height(
                    column_data[code], self.input_contract.column(ROLE_DATE))
                values = list(series)
                if len(values) != expected:
                    raise ValueError(
                        f"组合级策略 {name} 给 {code} 的信号长度 {len(values)} "
                        f"与行情行数 {expected} 不一致"
                    )
                signal_columns[code] = values
            return

        if not hasattr(portfolio_strategy, 'generate_signal'):
            raise TypeError(
                f"组合级策略 {name} 缺少 generate_signals_vectorized 或 generate_signal"
            )

        slow_path_strategies.append({OUT_TS_CODE: '__portfolio__', 'strategy': name})
        heights = {
            code: self._height(column_data[code],
                               self.input_contract.column(ROLE_DATE))
            for code in codes
        }
        # 原地改写调用方传入的字典，避免局部重绑定导致合并结果丢失
        for code in codes:
            signal_columns[code] = ['hold'] * heights[code]
        day_codes, day_positions, sorted_dates = build_date_index(
            column_data, self.input_contract.column(ROLE_DATE))
        for day_index in range(len(sorted_dates)):
            pos_by_code = dict(zip(day_codes[day_index], day_positions[day_index], strict=True))
            rows = {
                code: {name: col[pos] for name, col in column_data[code].items()}
                for code, pos in pos_by_code.items()
            }
            produced = portfolio_strategy.generate_signal(rows, day_index) or {}
            if not isinstance(produced, Mapping):
                raise TypeError(
                    f"组合级策略 {name} 的 generate_signal 必须返回 "
                    f"{{ts_code: 信号}}，实际 {type(produced).__name__}"
                )
            for code, signal in produced.items():
                pos = pos_by_code.get(code)
                if pos is not None:
                    signal_columns[code][pos] = signal

    @staticmethod
    def _height(cols: Dict[str, list], date_column: str) -> int:
        """返回该标的的行数（优先用契约声明的日期列，缺失时用任一列）。"""
        if date_column in cols:
            return len(cols[date_column])
        return len(next(iter(cols.values()), []))
