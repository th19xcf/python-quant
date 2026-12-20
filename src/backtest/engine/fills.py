"""部分成交撮合（``fill_model='partial'``）的状态与纯计算。

本模块只负责「剩余委托状态」与「当日可成交股数」等纯计算，不读写账本、
不调用风控；撮合入口仍在 ``execution_core.EventBacktestRunner``。
默认 ``fill_model='all_or_none'`` 时本模块不会被调用，旧结果逐位不变。

口径：
    - 当日可成交额 = ``bar.adv20``（20 日均成交额，元，t-1 可得）；
      缺失时退回 ``bar.volume × 成交价``；两者都缺失时不做参与率限制。
    - 当日可成交股数 = floor(当日可成交额 × max_participation / 成交价 / 整手) × 整手。
    - 剩余委托逐日续做，累计存活天数超过 ``max_days`` 仍未成交则撤单并计入
      ``unfilled``。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List

#: 默认撮合模式：整笔成交或整笔不成交（与改动前逐位一致）
FILL_MODEL_ALL_OR_NONE = 'all_or_none'
#: 部分成交：按当日可成交额 × 参与率上限切片，剩余转次日
FILL_MODEL_PARTIAL = 'partial'
FILL_MODELS = (FILL_MODEL_ALL_OR_NONE, FILL_MODEL_PARTIAL)

DEFAULT_FILL_MODEL = FILL_MODEL_ALL_OR_NONE
DEFAULT_MAX_PARTICIPATION = 0.1
DEFAULT_MAX_DAYS = 5

#: 成交比例分档（左开右闭，端点单列），用于 partial_fill_stats 的分布
_FILL_RATIO_BUCKETS = (
    (0.0, 0.0, '0'),
    (0.0, 0.25, '(0,0.25]'),
    (0.25, 0.5, '(0.25,0.5]'),
    (0.5, 0.75, '(0.5,0.75]'),
    (0.75, 1.0, '(0.75,1)'),
    (1.0, 1.0, '1'),
)


@dataclass
class PartialOrder:
    """一笔部分成交委托的剩余状态（跨交易日续做）。"""

    code: str
    action: str
    target_shares: int
    start_date: Any = None
    filled_shares: int = 0
    #: 已尝试的交易日数（含受限不可成交日），用于 max_days 撤单判定
    days: int = 0
    last_date: Any = None
    last_price: float | None = None
    status: str = 'open'
    cancel_reason: str | None = None

    @property
    def remaining(self) -> int:
        return max(int(self.target_shares) - int(self.filled_shares), 0)

    @property
    def fill_ratio(self) -> float:
        if self.target_shares <= 0:
            return 0.0
        return self.filled_shares / self.target_shares

    def to_record(self, *, date: Any = None) -> Dict[str, Any]:
        """导出为可汇总/可落盘的订单级记录。"""
        return {
            'date': date,
            'stock_code': self.code,
            'side': self.action,
            'target_shares': int(self.target_shares),
            'filled_shares': int(self.filled_shares),
            'remaining_qty': self.remaining,
            'fill_ratio': self.fill_ratio,
            'fill_days': int(self.days),
            'status': self.status,
            'cancel_reason': self.cancel_reason,
        }


def daily_turnover_amount(bar: Any, exec_price: float | None) -> float | None:
    """当日可成交额的基准（元）：优先 adv20，其次成交量 × 成交价。"""
    adv20 = getattr(bar, 'adv20', None)
    if adv20 is not None and adv20 > 0:
        return float(adv20)
    volume = getattr(bar, 'volume', None)
    if volume is not None and volume > 0 and exec_price is not None and exec_price > 0:
        return float(volume) * float(exec_price)
    return None


def daily_capacity_shares(
    *, turnover: float | None, exec_price: float | None,
    max_participation: float, lot_size: int,
) -> int | None:
    """当日可成交股数（整手向下取整）；无容量输入时返回 None 表示不限量。"""
    if turnover is None or turnover <= 0:
        return None
    if exec_price is None or exec_price <= 0 or lot_size <= 0:
        return 0
    amount = float(turnover) * float(max_participation)
    return max(int(amount / float(exec_price) // lot_size) * lot_size, 0)


def plan_fill(
    *, remaining: int, capacity: int | None, lot_size: int,
    allow_odd_close: bool = False,
) -> int:
    """当日实际可成交股数：不超过剩余量，按整手取整。

    ``allow_odd_close=True``（卖出清掉剩余持仓）时，最后一次成交允许零股，
    与 ``AccountBook.sell`` 的全数卖出语义一致。
    """
    if remaining <= 0:
        return 0
    if capacity is None:
        return remaining
    fill = min(int(remaining), int(capacity))
    if allow_odd_close and fill == remaining:
        return fill
    if lot_size <= 0:
        return 0
    return (fill // lot_size) * lot_size


def participation_used(
    *, shares: int, exec_price: float | None, turnover: float | None,
) -> float | None:
    """本次成交金额占当日可成交额的比例（用于逐笔核对参与率上限）。"""
    if turnover is None or turnover <= 0:
        return None
    if exec_price is None or exec_price <= 0:
        return None
    return shares * exec_price / float(turnover)


def summarize_partial_fills(
    records: List[Dict[str, Any]], *, max_participation: float, max_days: int,
) -> Dict[str, Any]:
    """汇总部分成交统计：成交比例分布、平均成交天数、撤单数。"""
    orders = len(records)
    ratios = [float(r.get('fill_ratio', 0.0)) for r in records]
    days = [int(r.get('fill_days', 0)) for r in records]
    buckets = dict.fromkeys([label for _, _, label in _FILL_RATIO_BUCKETS], 0)
    for ratio in ratios:
        buckets[_bucket_label(ratio)] += 1
    cancelled = [r for r in records if r.get('status') == 'cancelled']
    return {
        'orders': orders,
        'fully_filled': sum(1 for r in records if r.get('status') == 'filled'),
        'partially_filled': sum(
            1 for r in records if 0 < float(r.get('fill_ratio', 0.0)) < 1),
        'cancelled': len(cancelled),
        'open': sum(1 for r in records if r.get('status') == 'open'),
        'fill_ratio_mean': sum(ratios) / orders if orders else 0.0,
        'fill_ratio_min': min(ratios) if ratios else 0.0,
        'fill_ratio_max': max(ratios) if ratios else 0.0,
        'fill_ratio_buckets': buckets,
        'avg_fill_days': sum(days) / orders if orders else 0.0,
        'buy_orders': sum(1 for r in records if r.get('side') == 'buy'),
        'sell_orders': sum(1 for r in records if r.get('side') == 'sell'),
        'max_participation': max_participation,
        'max_days': max_days,
    }


def _bucket_label(ratio: float) -> str:
    if ratio <= 0:
        return '0'
    if ratio >= 1:
        return '1'
    for low, high, label in _FILL_RATIO_BUCKETS:
        if label in ('0', '1'):
            continue
        if low < ratio <= high:
            return label
    return '(0.75,1)'
