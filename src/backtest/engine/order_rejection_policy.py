"""订单拒单判定协作对象（拆分自 execution_core，行为逐位不变）。"""

from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING, Any

from src.risk.execution_rules import finite_float

if TYPE_CHECKING:
    from typing_extensions import TypeIs

    from src.backtest.engine.execution_types import Bar, SignalIntent
    from src.risk.execution_rules import ExecutionRules


class OrderRejectionPolicy:
    """订单拒单判定的唯一入口：把「不成交」分支收敛到一处。

    只负责判定与归因（返回原因字符串），不改订单、账本或持仓状态。
    判定顺序与订单生命周期一致（持仓前置 → 行情 → 涨跌停/停牌 → 成交价），
    不可调换；状态维护仍由订单簿职责承担。
    """

    def __init__(self, *, blocked_sell_ttl_days: int) -> None:
        self.blocked_sell_ttl_days = blocked_sell_ttl_days

    @staticmethod
    def is_valid_price(price: Any) -> TypeIs[float]:
        """价格是否有效：None / NaN / inf / ≤0 / 非数值均视为缺失（A24）。"""
        number = finite_float(price)
        return number is not None and number > 0

    @staticmethod
    def select_check_prices(
        open_price: float | None, prev_close: float | None, close: float | None,
        open_raw: float | None, prev_close_raw: float | None,
        close_raw: float | None, pre_close: float | None = None,
    ) -> tuple[float | None, float | None, float | None]:
        """涨跌停判定用价：有原始价（hfq 输入）时优先原始价，否则用主列价。

        前收取交易所口径：``pre_close`` 是已按除权除息调整的参考价，优先级
        最高，避免把除权日跳空误判成涨跌停；缺失/非正时回退上一根 bar 收盘。
        """
        check_open = open_raw if open_raw is not None else open_price
        check_prev: float | None
        if pre_close is not None and pre_close > 0:
            check_prev = pre_close
        else:
            check_prev = prev_close_raw if prev_close_raw is not None else prev_close
        check_close = close_raw if close_raw is not None else close
        return check_open, check_prev, check_close

    def executable_reason(
        self, *, code: str, intent: SignalIntent, position: int,
        rules: ExecutionRules, bar: Bar, exec_price: float | None,
        trade_date: date | None = None,
    ) -> str | None:
        """按固定顺序校验订单可执行性，返回作废原因；None 表示可继续撮合。

        判定顺序（与订单生命周期一致，不可调换）：
            1. 持仓前置：状态型买入已持仓 → already_holding；卖出无持仓 → no_position；
               显式买入允许持仓上加仓（A12），不做 this 过滤；
            2. close 缺失 / 非有限 / ≤0 → price_missing；
            3. 涨跌停 / 停牌（零成交量）→ not_tradable；
            4. 成交价缺失 / 非有限 / ≤0 → price_missing（不得用 close 伪造成交价）。

        交易所规则定义在原始价上：携带 raw_* 列（hfq 复权输入）时用原始价判定，
        除权日因子跳变会让复权比值失真；high == low 的一字板等式判断在线性
        缩放下不变，可直接透传。
        """
        # 持仓前置条件不满足：状态型买入已持仓、无持仓的卖出
        if intent.action == 'buy' and position > 0 and not intent.explicit:
            return 'already_holding'
        if intent.action == 'sell' and position == 0:
            return 'no_position'

        # close 缺失 = 无有效行情，挂单作废（主循环已 continue 跳过整行，
        # 此处防御性守卫，确保 bar.close=None 不会漏进来）
        if not self.is_valid_price(bar.close):
            return 'price_missing'

        check_open, check_prev, check_close = self.select_check_prices(
            bar.open_price, bar.prev_close, bar.close,
            bar.raw_open, bar.prev_close_raw, bar.raw_close,
            bar.pre_close)
        if not rules.is_tradable(intent.action, prev_close=check_prev,
                                 open_price=check_open, high=bar.high, low=bar.low,
                                 close=check_close, volume=bar.volume,
                                 ts_code=code, is_st=bar.is_st,
                                 trade_date=trade_date):
            return 'not_tradable'

        # P0-2 修复：开盘价是集合竞价成交价。open_price 为 None（列存在但值缺失，
        # 如停牌复牌日、除权日）时，不能用 close 伪造成交价——回测不应发明价格。
        # open 列整体缺失已由输入契约直接抛错，不会再走到"回填 close"的路径。
        if not self.is_valid_price(exec_price):
            return 'price_missing'
        return None

    def retainable_block_reason(
        self, *, intent: SignalIntent, code: str, bar: Bar,
        trade_day: date | None, rules: ExecutionRules,
    ) -> str | None:
        """卖单因跌停/停牌卖不出且 TTL 开关打开时返回受阻原因，否则 None。"""
        if self.blocked_sell_ttl_days <= 0 or intent.action != 'sell':
            return None

        check_open, check_prev, check_close = self.select_check_prices(
            bar.open_price, bar.prev_close, bar.close,
            bar.raw_open, bar.prev_close_raw, bar.raw_close,
            bar.pre_close)
        detail = rules.block_reason(
            intent.action, prev_close=check_prev, open_price=check_open,
            high=bar.high, low=bar.low, close=check_close, volume=bar.volume,
            ts_code=code, is_st=bar.is_st, trade_date=trade_day,
        )
        # 只接管「卖不出」的两种市场状态；其余不可成交原因照旧当日作废
        return detail if detail in ('limit_down', 'suspended') else None

    @staticmethod
    def unaffordable_buy_reason(budget: float) -> str:
        """买入估算出零股时区分「目标权重已满足」与「资金不足」。"""
        return 'zero_order' if budget <= 0 else 'insufficient_cash'
