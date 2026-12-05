"""成交成本计算协作对象（拆分自 execution_core，行为逐位不变）。"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from src.backtest.engine.execution_constants import CASH_EPS

if TYPE_CHECKING:
    from src.backtest.costs.cost_model import CostModel
    from src.backtest.engine.execution_types import Bar, SlippageInputs


class ExecutionCostCalculator:
    """成交成本的唯一计算入口（纯计算，不读写订单与账本）。

    把原先散在 ``_execute_buy`` / ``_execute_sell`` 里的滑点输入组装、
    费率估算、可负担股数估算、逐手回退与最终费用收敛到一处，确保
    「估算 → 回退 → 扣费 → 记录」四处口径同源。
    """

    def __init__(self, cost_model: CostModel) -> None:
        self.cost_model = cost_model

    @staticmethod
    def slippage_inputs(bar: Bar) -> SlippageInputs:
        """P0-1：分档滑点输入，估算/回退/扣费/记录必须共用同一份。"""
        return {
            'adv20': bar.adv20,
            'total_mv_yi': bar.total_mv_yi,
            'category': bar.category,
        }

    def buy_cost_rate(self, *, trade_date: Any, ts_code: str,
                      slip_inputs: SlippageInputs) -> float:
        """买入费率估算（不含冲击项与最低佣金下限）。"""
        return self.cost_model.get_buy_cost_rate(
            trade_date=trade_date, ts_code=ts_code, **slip_inputs)

    @staticmethod
    def affordable_shares(*, budget: float, price: float,
                          cost_rate: float, lot_size: int) -> int:
        """按预算与费率估算整手股数；目标权重已满足时为 0 而不是负股数。"""
        affordable = (
            budget / (price * (1 + cost_rate)) if price > 0 else 0.0)
        affordable = max(affordable, 0.0)
        return int(affordable // lot_size) * lot_size

    def fit_to_cash(self, *, shares: int, price: float, available: float,
                    trade_date: Any, ts_code: str, bar: Bar,
                    slip_inputs: SlippageInputs, lot_size: int) -> int:
        """费率估算不含最低佣金下限，小单实际成本可能超估算：逐手回退。"""
        while shares > 0:
            cost = self.buy_cost(
                shares=shares, price=price, trade_date=trade_date,
                ts_code=ts_code, bar=bar, slip_inputs=slip_inputs)
            if shares * price + cost <= available + CASH_EPS:
                break
            shares -= lot_size
        return shares

    def buy_cost(self, *, shares: int, price: float, trade_date: Any,
                 ts_code: str, bar: Bar,
                 slip_inputs: SlippageInputs) -> float:
        """买入实际成本；V-36：bar.adv20（20 日均成交额，元）为冲击成本分母。"""
        return self.cost_model.calculate_buy_cost(
            shares, price, trade_date=trade_date, ts_code=ts_code,
            adv_amount=bar.adv20, **slip_inputs)

    def sell_cost(self, *, shares: int, price: float, trade_date: Any,
                  ts_code: str, bar: Bar,
                  slip_inputs: SlippageInputs) -> float:
        """卖出实际成本，与买入侧同源（V-36 同上）。"""
        return self.cost_model.calculate_sell_cost(
            shares, price, trade_date=trade_date, ts_code=ts_code,
            adv_amount=bar.adv20, **slip_inputs)

    def slippage_rate(self, code: str,
                      slip_inputs: SlippageInputs) -> float:
        """逐笔记录实际生效的滑点档位，可与 cost_model 直接对账。"""
        return self.cost_model.slippage_rate(code, **slip_inputs)
