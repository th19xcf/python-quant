"""L8 引擎侧直出：把一次回测结果导出为订单/成交明细与 R4 目标持仓股数。

背景：L8 三方对账（模型 / 实际 / R4）此前 R4 一侧靠人工整理 CSV——引擎
结果里的 ``trades`` 只有成交腿、没有订单号，也没有「调仓后目标持仓」视图。
本模块只读 ``pipeline.run_engine`` 的结果字典，不重算撮合、成本与整手
取整，也不引入默认资金 / 价格 / 容差：R4 口径由调用方实际跑的哪一次 run
决定（``cost=full`` / ``timing=t1_open`` / ``constraints=full``）。

两个视图：

- :func:`export_orders`：逐笔订单明细（订单号 / 日期 / 代码 / 方向 /
  目标股数 / 成交价 / 成交股数 / 现金 / 状态 / 原因）。成交单与非成交单
  （作废 / 受阻 / 拒单 / 被覆盖）同一张表，便于解释「少的那几笔去哪了」；
- :func:`target_shares_rows`：按「决策日 × 标的」给出调仓后目标持仓股数，
  列结构与 ``tools/live_order_reconcile.py --r4`` 读取的
  ``date,ts_code,shares`` 完全一致，可直接喂给现有对账工具。

日期口径：引擎在信号日的次一交易日开盘成交（R4 档 ``timing=t1_open``），
因此决策日 D 的目标持仓取 ``fill_day_of[D]`` 收盘后的累计持仓；未成交的
标的照样出行（持仓不变），避免对账把「零单」误判成缺数据。成交日映射由
调用方用同一次 run 的交易日历给出，本模块不按自然日猜测平移。
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any

#: 订单明细列（顺序固定；前八列即施工图要求的对账字段）
ORDER_COLUMNS = ('order_id', 'date', 'ts_code', 'side', 'target_shares',
                 'fill_price', 'fill_shares', 'cash', 'status', 'reason')
#: R4 目标股数列，与 ``live_order_reconcile._read_shares`` 的输入一致
R4_COLUMNS = ('date', 'ts_code', 'shares')


def _day(value: Any) -> str:
    """统一成 ``YYYY-MM-DD`` 字符串（引擎里是 ``datetime.date``）。"""
    if value is None:
        return ''
    iso = getattr(value, 'isoformat', None)
    return iso()[:10] if callable(iso) else str(value)[:10]


def _unfilled(row: Mapping[str, Any], status: str) -> dict[str, Any]:
    """未成交订单行：成交价 / 现金留空，成交股数记 0，不伪造目标股数。"""
    reason = row.get('reason') or ''
    blocked = row.get('blocked_by')
    if blocked:
        reason = f'{reason}:{blocked}' if reason else str(blocked)
    return {
        'date': _day(row.get('date')),
        'ts_code': str(row.get('ts_code') or ''),
        'side': str(row.get('side') or ''),
        'target_shares': '',
        'fill_price': '',
        'fill_shares': 0,
        'cash': '',
        'status': status,
        'reason': str(reason),
    }


def export_orders(result: Mapping[str, Any]) -> list[dict[str, Any]]:
    """把回测结果导出为逐笔订单明细（成交 + 未成交同一张表）。

    ``target_shares`` 取账本成交后的持仓股数（``trade['position']``，唯一
    真源），不按成交股数反推；未成交订单的目标持仓在结果里不存在，留空而
    不填 0。订单号按「日期-代码-方向-序号」稳定生成，同一结果重复导出逐字
    一致。
    """
    rows: list[dict[str, Any]] = []
    for trade in result.get('trades') or []:
        rows.append({
            'date': _day(trade.get('date')),
            'ts_code': str(trade.get('stock_code') or ''),
            'side': str(trade.get('signal') or ''),
            'target_shares': int(trade.get('position') or 0),
            'fill_price': float(trade.get('price') or 0.0),
            'fill_shares': int(trade.get('shares') or 0),
            'cash': float(trade.get('capital') or 0.0),
            'status': 'filled',
            'reason': '',
        })
    for status, key in (('expired', 'expired_orders'),
                        ('blocked', 'blocked_orders'),
                        ('rejected', 'rejected_orders'),
                        ('overwritten', 'overwritten_orders')):
        for item in result.get(key) or []:
            rows.append(_unfilled(item, status))
    rows.sort(key=lambda r: (r['date'], r['ts_code'], r['side'], r['status']))
    out: list[dict[str, Any]] = []
    for index, row in enumerate(rows, start=1):
        order_id = f"{row['date']}-{row['ts_code']}-{row['side']}-{index:05d}"
        out.append({'order_id': order_id,
                    **{col: row[col] for col in ORDER_COLUMNS[1:]}})
    return out


def target_shares_rows(
    result: Mapping[str, Any], *,
    dates: Sequence[Any],
    codes: Iterable[str],
    fill_day_of: Mapping[Any, Any],
) -> list[dict[str, Any]]:
    """按「决策日 × 标的」给出调仓后目标持仓股数（R4 口径）。

    ``fill_day_of`` 为决策日 → 成交日（同一次 run 的交易日历次一交易日），
    缺失映射的决策日说明其后没有成交日，调用方应延长回测区间而不是让本
    函数猜日期。持仓取账本记录的 ``position``（成交后的累计股数），不在
    本层用成交股数相加反推。
    """
    trades = sorted((t for t in (result.get('trades') or [])
                     if _day(t.get('date'))),
                    key=lambda t: _day(t.get('date')))
    code_list = list(dict.fromkeys(str(c) for c in codes))
    positions: dict[str, int] = {}
    cursor = 0
    out: list[dict[str, Any]] = []
    for day in sorted(dates):
        fill_day = fill_day_of.get(day)
        if fill_day is None:
            raise ValueError(f'决策日 {_day(day)} 之后没有成交日，无法给出目标持仓')
        limit = _day(fill_day)
        while cursor < len(trades) and _day(trades[cursor].get('date')) <= limit:
            trade = trades[cursor]
            cursor += 1
            positions[str(trade.get('stock_code'))] = int(trade.get('position') or 0)
        for code in code_list:
            out.append({'date': _day(day), 'ts_code': code,
                        'shares': positions.get(code, 0)})
    return out
