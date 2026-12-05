"""挂单与受阻重试状态维护协作对象（拆分自 execution_core，行为逐位不变）。"""

from __future__ import annotations

import bisect
import heapq
from datetime import date
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Tuple

from loguru import logger

from src.backtest.engine.input_contract import OUT_DATE, OUT_SIDE, OUT_TS_CODE
from src.backtest.engine.order_rejection_policy import OrderRejectionPolicy

if TYPE_CHECKING:
    from src.backtest.engine.execution_types import Bar, RunContext, SignalIntent


def append_expired_record(
    expired_orders: List[Dict[str, Any]], *, date: Any,
    side: str, code: str, reason: str,
    fill_confidence: str, qty: int = 0,
    blocked_by: str | None = None,
    blocked_days: int = 0,
) -> None:
    """追加一条作废订单记录（字段与顺序固定，供对账使用）。

    ``blocked_by`` / ``blocked_days`` 只在「卖单因跌停/停牌卖不出」
    导致作废时写入，供 ``expired_reason_counts`` 之外再做原因归因。
    """
    record = {
        OUT_DATE: date, OUT_SIDE: side, OUT_TS_CODE: code,
        'reason': reason, 'qty': qty,
        'fill_confidence': fill_confidence,
    }
    if blocked_by is not None:
        record['blocked_by'] = blocked_by
        record['blocked_days'] = blocked_days
    expired_orders.append(record)


class PendingOrderBook:
    """挂单与受阻重试状态的维护职责。

    负责 ``RunContext`` 中 pending / heap / blocked_* 等订单簿字段的生命周期：
    下单登记到期、逐日到期作废、消费挂单、清理受阻状态，以及跌停/停牌
    卖单的保留重试。只做状态维护，不判定能否成交（判定见
    ``OrderRejectionPolicy``），不读写账本（持仓与现金见 ``AccountBook``）。
    """

    def __init__(self, *, blocked_sell_ttl_days: int,
                 rejection: OrderRejectionPolicy,
                 append_expired: Callable[..., None] = append_expired_record) -> None:
        self.blocked_sell_ttl_days = blocked_sell_ttl_days
        self.rejection = rejection
        self.append_expired = append_expired

    @staticmethod
    def consume(ctx: RunContext, code: str) -> SignalIntent | None:
        """取出并消费挂单；堆中对应到期条目转为惰性失效。"""
        intent = ctx.pending.get(code)
        ctx.pending[code] = None
        ctx.pending_age[code] = 0
        ctx.pending_scheduled_expiry.pop(code, None)
        return intent

    @staticmethod
    def clear_block_tracking(ctx: RunContext, code: str) -> None:
        """清理某标的的受阻重试状态（挂单已成交 / 已作废 / 已被新信号替换）。"""
        ctx.blocked_days.pop(code, None)
        ctx.blocked_by.pop(code, None)

    @staticmethod
    def schedule_expiry(ctx: RunContext, code: str, day_index: int) -> None:
        """A11：挂单产生时一次性算出到期日，推入最小堆。

        旧实现每天遍历 ``ctx.pending`` 的全部槽位（含大量空槽），对当日无
        行情的标的 age+1，复杂度 O(D×N)。这里用 ``code_days`` 二分找到下一次
        行情日：只有「连续无行情天数 > ttl」的挂单才需要登记过期，其余会
        在下一次行情日被撮合消费，无需每日检查。

        ``pending_scheduled_expiry`` 保存当前有效登记，旧堆条目在弹出时因
        日期不匹配被惰性丢弃（挂单成交/被覆盖/重新登记都会改变该值）。
        """
        ctx.pending_scheduled_expiry.pop(code, None)
        if day_index < 0 or ctx.code_days is None:
            return
        ttl = ctx.pending_ttl_days
        days = ctx.code_days.get(code) or []
        next_pos = bisect.bisect_right(days, day_index)
        next_bar = days[next_pos] if next_pos < len(days) else None
        # 没有后续行情行视为「无行情天数无限」，必然到期
        gap = (next_bar - day_index - 1) if next_bar is not None else ttl + 1
        if gap > ttl:
            expire_day = day_index + ttl + 1
            heapq.heappush(ctx.pending_heap, (expire_day, code))
            ctx.pending_scheduled_expiry[code] = expire_day

    def expire_due(self, ctx: RunContext, day_index: int, trade_day: Any) -> None:
        """A11：只处理当日到期的挂单，复杂度 O(到期订单数 × log M)。"""
        while ctx.pending_heap and ctx.pending_heap[0][0] <= day_index:
            expire_day, code = heapq.heappop(ctx.pending_heap)
            if ctx.pending_scheduled_expiry.get(code) != expire_day:
                continue
            intent = ctx.pending.get(code)
            if intent is None:
                ctx.pending_scheduled_expiry.pop(code, None)
                continue
            ctx.pending[code] = None
            ctx.pending_age[code] = 0
            ctx.pending_scheduled_expiry.pop(code, None)
            # 数据空洞到期：若该挂单同时处于「跌停卖不出」重试中，一并记录原因，
            # 否则这类作废会以 pending_ttl 掩盖真实成因
            blocked_by = ctx.blocked_by.get(code)
            blocked_days = ctx.blocked_days.get(code, 0)
            PendingOrderBook.clear_block_tracking(ctx, code)
            self.append_expired(
                ctx.expired_orders, date=trade_day,
                side=intent.action, code=code,
                reason='pending_ttl', fill_confidence='low',
                blocked_by=blocked_by, blocked_days=blocked_days,
            )

    def retain_blocked_sell(
        self, ctx: RunContext, *, intent: SignalIntent, code: str, date: Any,
        bar: Bar, trade_day: date | None, day_index: int,
        order_confidence: str,
    ) -> bool:
        """3b：卖单因跌停/停牌卖不出时保留 intent，返回是否已处理。

        返回 True 表示「已保留（次日重试）」或「已按超限作废并记账」，
        调用方不得再走通用作废分支（否则同一天重复记一笔 expired）。
        ``blocked_sell_ttl_days=0`` 时直接返回 False，退回旧语义。
        """
        detail = self.rejection.retainable_block_reason(
            intent=intent, code=code, bar=bar, trade_day=trade_day,
            rules=ctx.rules)
        if detail is None:
            return False

        blocked_days = ctx.blocked_days.get(code, 0) + 1
        ctx.blocked_orders.append({
            OUT_DATE: date, OUT_SIDE: 'sell', OUT_TS_CODE: code,
            'reason': 'sell_locked', 'blocked_by': detail,
            'blocked_days': blocked_days,
            'fill_confidence': order_confidence,
        })
        if blocked_days > self.blocked_sell_ttl_days:
            PendingOrderBook.clear_block_tracking(ctx, code)
            self.append_expired(
                ctx.expired_orders, date=date, side='sell', code=code,
                reason='limit_locked_ttl', fill_confidence=order_confidence,
                blocked_by=detail, blocked_days=blocked_days,
            )
            return True

        # 保留 intent：次日行情 bar 继续尝试；同时重新登记数据空洞到期，
        # 避免该标的此后长期无行情时挂单永久滞留
        ctx.pending[code] = intent
        ctx.blocked_days[code] = blocked_days
        ctx.blocked_by[code] = detail
        PendingOrderBook.schedule_expiry(ctx, code, day_index)
        return True
