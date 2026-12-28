"""L8 订单适配层：回测结果直出订单簿，并做目标 / 成交 / 持仓三方自动对账。

边界
----
- 只读 ``pipeline.run_engine`` 的结果字典与调用方给出的目标股数，不重算撮合、
  不改成本与阈值、不写 ``data/``，也不要求先导出手工 CSV。
- 目标侧缺价（调用方对 ``(日, 标的)`` 显式传 ``None``）时整体判
  ``requires_data``，不按 0 股补齐：伪订单会污染三方对账。
- 空订单返回 ``empty`` 且不判通过，避免「没有数据」被误读成「全部一致」。

三方口径（同一 ``(交易日, 标的)`` 行）
--------------------------------------
- 目标 ``target_shares``：模型该日应达到的目标股数，由调用方给出；
- 成交 ``fill_shares``：引擎当日成交股数，买正卖负；
- 持仓 ``position_shares``：当日成交后账本持仓（``position_snapshots`` 为
  唯一真源，缺失时才退回成交记录的 ``position``）。

判定
----
- ``position_shares == position_before + fill_shares`` 是记账恒等式，破缺记
  ``position_mismatch``；
- 提供目标时要求 ``position_shares == target_shares``，差额记 ``target_diff``；
  若同一键有未成交订单（作废 / 受阻 / 拒单 / 被覆盖），原因写该订单原因，
  否则写 ``target_mismatch``；
- 只有全部行 ``match`` 才算通过，解释过的差额仍计入未匹配（对账不放宽）。
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, cast

STATUS_OK = 'ok'
STATUS_EMPTY = 'empty'
STATUS_REQUIRES_DATA = 'requires_data'

#: 对账表列（顺序固定，可直接落 CSV）
RECON_COLUMNS = ('date', 'ts_code', 'target_shares', 'fill_shares',
                 'position_shares', 'target_diff', 'position_diff',
                 'match', 'reason')
#: 未成交订单状态：用于解释「目标没到位」的原因
UNFILLED_STATUSES = ('expired', 'blocked', 'rejected', 'overwritten')
#: 区分「未给该行目标」与「给了但缺价（``None``）」
_ABSENT = object()


def _day(value: Any) -> str:
    """统一成 ``YYYY-MM-DD`` 字符串（引擎里是 ``datetime.date``）。"""
    if value is None:
        return ''
    iso = getattr(value, 'isoformat', None)
    return iso()[:10] if callable(iso) else str(value)[:10]


def _signed_fill(order: Mapping[str, Any]) -> int:
    """成交股数按方向带符号：买入为正，卖出为负。"""
    shares = int(order.get('fill_shares') or 0)
    return -shares if str(order.get('side')) == 'sell' else shares


def _snapshots(result: Mapping[str, Any]) -> dict[str, dict[str, int]]:
    """成交日 → ``{标的: 收盘持仓}``（只含有成交的日子与正持仓）。"""
    out: dict[str, dict[str, int]] = {}
    for item in result.get('position_snapshots') or []:
        day = _day(item.get('date'))
        if not day:
            continue
        out[day] = {str(code): int(qty)
                    for code, qty in (item.get('positions') or {}).items()}
    return out


def _order_rows(result: Mapping[str, Any],
                orders: Sequence[Mapping[str, Any]] | None) -> list[dict[str, Any]]:
    """订单行：调用方已导出则直接用，否则按引擎结果现导一份（不落盘）。"""
    if orders is not None:
        return [dict(order) for order in orders]
    from ..runner.order_export import export_orders

    return export_orders(result)


def _position_after(day: str, code: str, *, filled: list[dict[str, Any]],
                    snapshots: Mapping[str, Mapping[str, int]],
                    carry: int) -> int:
    """成交后持仓：优先取当日持仓快照，缺失时退回最后一笔成交的账本持仓。"""
    if day in snapshots:
        return int(snapshots[day].get(code, 0))
    last = [int(order.get('target_shares') or 0) for order in filled
            if str(order.get('ts_code')) == code]
    return last[-1] if last else carry


def _unfilled_reason(day_orders: Sequence[Mapping[str, Any]]) -> str:
    """同一 ``(日, 标的)`` 上未成交订单的状态与原因（取第一条）。"""
    for order in day_orders:
        status = str(order.get('status') or '')
        if status in UNFILLED_STATUSES:
            reason = str(order.get('reason') or '')
            return f'{status}:{reason}' if reason else status
    return ''


def reconcile_result(
    result: Mapping[str, Any], *,
    targets: Mapping[tuple[str, str], int | None] | None = None,
    orders: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """回测结果 → 目标 / 成交 / 持仓三方对账（全程内存，不读手工 CSV）。

    Args:
        result: ``pipeline.run_engine`` 的结果字典（用 ``trades``、
            ``position_snapshots`` 与各类未成交订单）。
        targets: ``(交易日, 标的)`` → 目标股数；值为 ``None`` 表示该行缺价、
            无法给出目标股数（判 ``requires_data``）。不传则不比对目标侧。
        orders: 已由 ``export_orders`` 导出的订单行；不传则按 ``result`` 现导。

    Returns:
        含 ``status`` / ``rows`` / ``pass`` / ``matched`` / ``missing`` 的字典。
    """
    order_rows = _order_rows(result, orders)
    target_map = dict(targets or {})
    keys = {(_day(order.get('date')), str(order.get('ts_code') or ''))
            for order in order_rows}
    keys |= set(target_map)
    keys.discard(('', ''))
    missing = sorted(key for key in target_map if target_map[key] is None)

    snapshots = _snapshots(result)
    carry: dict[str, int] = {}
    rows: list[dict[str, Any]] = []
    for day, code in sorted(keys):
        day_orders = [order for order in order_rows
                      if _day(order.get('date')) == day
                      and str(order.get('ts_code') or '') == code]
        filled = [order for order in day_orders
                  if str(order.get('status')) == 'filled']
        fill = sum(_signed_fill(order) for order in filled)
        before = carry.get(code, 0)
        position = _position_after(day, code, filled=filled,
                                   snapshots=snapshots, carry=before)
        carry[code] = position
        raw_target = target_map.get((day, code), _ABSENT)
        target = None if raw_target is _ABSENT else cast('int | None', raw_target)
        target_diff = None if target is None else position - target
        position_diff = position - (before + fill)
        reason = ''
        matched = position_diff == 0
        if raw_target is None:
            matched = False
            reason = 'missing_price'
        elif target_diff:
            matched = False
            explained = _unfilled_reason(day_orders)
            reason = f'unfilled:{explained}' if explained else 'target_mismatch'
        elif position_diff:
            matched = False
            reason = 'position_mismatch'
        rows.append({
            'date': day, 'ts_code': code,
            'target_shares': '' if target is None else target,
            'fill_shares': fill,
            'position_shares': position,
            'target_diff': '' if target_diff is None else target_diff,
            'position_diff': position_diff,
            'match': matched,
            'reason': reason,
        })

    matched_count = sum(1 for row in rows if row['match'])
    if missing:
        status = STATUS_REQUIRES_DATA
    elif not rows:
        status = STATUS_EMPTY
    else:
        status = STATUS_OK
    total = len(rows)
    return {
        'schema': 'l8-order-reconcile-v1',
        'status': status,
        'rows': rows,
        'order_count': total,
        'matched': matched_count,
        'mismatch_count': total - matched_count,
        'match_rate': (matched_count / total) if total else float('nan'),
        'pass': status == STATUS_OK and total > 0 and matched_count == total,
        'missing': [{'date': day, 'ts_code': code} for day, code in missing],
        'explained': sum(1 for row in rows if row['reason'].startswith('unfilled:')),
    }
