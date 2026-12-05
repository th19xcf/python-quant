"""池模式同日资金预分配协作对象（拆分自 execution_core，行为逐位不变）。"""

from __future__ import annotations

from typing import TYPE_CHECKING, Dict, List, Tuple

from src.risk.execution_rules import finite_float

if TYPE_CHECKING:
    from src.backtest.engine.execution_types import Bar, RunContext


class PooledAllocator:
    """池模式同日资金预分配：只读账本与挂单，产出各买单缺口预算与缩放比例。

    非池模式预扫描返回 None，主循环保持改动前的单趟路径（逐位不变）。
    """

    @staticmethod
    def prescan_target_buys(
        ctx: RunContext, codes: List[str], positions: List[int],
        bar_columns: Dict[str, tuple],
    ) -> Dict[str, float] | None:
        """池模式同日预扫描：算出当日 target_weight 买单各自的缺口预算。

        只收集 ``action='buy'`` 且带 ``target_weight`` 的挂单，按当日开盘
        成交价计算 ``desired_i = max(0, 目标市值 - 已持仓市值)``；目标市值的
        权益基数取当日撮合开始前的组合总权益（同日唯一，不随代码序漂移）。
        返回 {code: desired}；无符合条件的买单或非池模式时返回 None。
        """
        if not ctx.book.pooled_cash:
            return None
        equity_basis = ctx.book.total_equity()
        desired: Dict[str, float] = {}
        for code, pos in zip(codes, positions, strict=True):
            intent = ctx.pending.get(code)
            if (intent is None or intent.action != 'buy'
                    or intent.target_weight is None):
                continue
            _close, open_col, _high, _low, _vol, raw_open_col = bar_columns[code][:6]
            price = (finite_float(raw_open_col[pos])
                     if raw_open_col is not None else None)
            if price is None or price <= 0:
                price = finite_float(open_col[pos]) if open_col is not None else None
            # 成交价缺失的买单交给原路径按 price_missing 作废，不参与资金分配
            if price is None or price <= 0:
                continue
            gap = (equity_basis * intent.target_weight
                   - ctx.book.position(code) * price)
            if gap > 0:
                desired[code] = gap
        return desired or None

    @staticmethod
    def scale_ratio(ctx: RunContext, deferred: List[Tuple[str, int, Bar]],
                    desired: Dict[str, float]) -> float:
        """``scale = min(1, 池现金 / 总缺口)``：同一开盘内全部标的共用同一比例。"""
        total_desired = sum(desired.get(code, 0.0) for code, _pos, _bar in deferred)
        return (min(1.0, ctx.book.total_cash / total_desired)
                if total_desired > 0 else 1.0)
