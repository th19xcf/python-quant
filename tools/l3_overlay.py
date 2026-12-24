#!/usr/bin/env python3
# [LEGACY] P2-1 登记：判据侧 overlay 形态库，无命令行入口，不单独对外提供入口。
"""L3 判据侧 overlay 形态：满仓基准 × 五档乘子 + 现金余项（纯增量）。

形态名 ``ts_etf_overlay_multiplier``。基准 = 指定标的满仓（后复权即分红再投，
成本与现金口径沿用既有冻结值），组合 = 基准收益 × 五档乘子
（0 / 0.25 / 0.5 / 0.75 / 1.0），现金余项按 0 计息。乘子在 T 日收盘确定、
T+1 开盘生效；调仓成本沿用冻结往返 16.5bp（单边 = 往返一半），叠加在基准
自身换手成本之上。

既有 ``ts_long_flat`` / ``cs_top_decile_long`` 形态不经过本模块，默认调用
路径与结果逐位不变。

逐日口径::

    exec[0]     = initial_multiplier                   # 窗内首日持仓
    exec[t]     = multipliers[t-1]  (t >= 1)           # T+1 开盘生效
    turnover[0] = 0.0                                  # 建仓不计入窗内首日
    turnover[t] = |exec[t] - exec[t-1]|  (t >= 1)
    cost[t]     = turnover[t] * round_trip_bp / 2 / 1e4
    net[t]      = exec[t]*r[t] + (1-exec[t])*cash_return - cost[t]
    equity[t]   = ∏(1 + net[k])  (k <= t)

输入校验一律抛 ``OverlayError``，消息里点名字段与交易日下标，不静默补值。
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Mapping, Sequence

from tools import l3_contract as contract

OVERLAY_LINE = 'ts_etf_overlay_multiplier'
MULTIPLIERS: tuple[float, ...] = tuple(contract.OVERLAY_MULTIPLIERS)
CASH_RETURN = contract.OVERLAY_CASH_RETURN
DEFAULT_ROUND_TRIP_BP = 16.5
TOLERANCE = 1e-12

__all__ = [
    'CASH_RETURN',
    'DEFAULT_ROUND_TRIP_BP',
    'MULTIPLIERS',
    'OVERLAY_LINE',
    'OverlayError',
    'benchmark_full_hold_returns',
    'multipliers_from_levels',
    'overlay_curve',
]


class OverlayError(ValueError):
    """新形态输入非法：字段名、交易日下标与原因写在消息里。"""


def _check_dates(dates: Sequence[Any]) -> list[date]:
    if not isinstance(dates, (list, tuple)) or not dates:
        raise OverlayError('dates 必须是非空交易日序列')
    normalized: list[date] = []
    for index, raw in enumerate(dates):
        if isinstance(raw, datetime):
            day = raw.date()
        elif isinstance(raw, date):
            day = raw
        elif isinstance(raw, str):
            try:
                day = date.fromisoformat(raw.strip()[:10])
            except ValueError as exc:
                raise OverlayError(
                    f'dates[{index}] 不是合法日期：{raw!r}') from exc
        else:
            raise OverlayError(f'dates[{index}] 不是合法日期：{raw!r}')
        if normalized and day <= normalized[-1]:
            raise OverlayError(
                f'dates[{index}] 必须按交易日严格升序且不重复：{day}')
        normalized.append(day)
    return normalized


def _as_float(value: Any, where: str) -> float:
    if value is None:
        raise OverlayError(f'{where} 缺数（标的缺数据），不得静默补值')
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise OverlayError(f'{where} 必须是数值，实际 {value!r}')
    number = float(value)
    if number != number or number in (float('inf'), float('-inf')):
        raise OverlayError(f'{where} 必须是有限数值，实际 {value!r}')
    return number


def _match_multiplier(value: Any, where: str) -> float:
    number = _as_float(value, where)
    for allowed in MULTIPLIERS:
        if abs(number - allowed) <= TOLERANCE:
            return allowed
    if number < MULTIPLIERS[0] or number > MULTIPLIERS[-1]:
        raise OverlayError(
            f'{where} 乘子越界：{number!r} 不在 [{MULTIPLIERS[0]}, '
            f'{MULTIPLIERS[-1]}]')
    raise OverlayError(
        f'{where} 乘子 {number!r} 不是五档之一 {list(MULTIPLIERS)}')


def benchmark_full_hold_returns(
    dates: Sequence[Any],
    prices: Sequence[Any],
) -> dict[str, Any]:
    """满仓基准收益：``r[t] = close[t]/close[t-1] - 1``，首日为锚点不计收益。

    ``prices`` 为后复权收盘价（分红再投口径），与 ``dates`` 逐日对齐。返回的
    ``dates`` 去掉锚点日，直接可作为 ``overlay_curve`` 的交易日输入。
    """
    days = _check_dates(dates)
    if len(prices) != len(days):
        raise OverlayError(
            f'prices 长度 {len(prices)} 与交易日 {len(days)} 不齐')
    values: list[float] = []
    for day, price in zip(days, prices, strict=True):
        value = _as_float(price, f'prices[{day}]')
        if value <= 0:
            raise OverlayError(f'prices[{day}] 必须 >0，实际 {value!r}')
        values.append(value)
    if len(values) < 2:
        raise OverlayError('prices 至少需要 2 个交易日才能形成收益序列')
    returns = [values[index] / values[index - 1] - 1.0
               for index in range(1, len(values))]
    return {
        'dates': days[1:],
        'returns': returns,
        'anchor_date': days[0],
        'anchor_price': values[0],
    }


def multipliers_from_levels(
    dates: Sequence[Any],
    levels: Sequence[Any],
) -> list[float]:
    """把逐日档位（0..4）映射为乘子；档位缺失、非整数或越界即报错。"""
    days = _check_dates(dates)
    if len(levels) != len(days):
        raise OverlayError(
            f'levels 长度 {len(levels)} 与交易日 {len(days)} 不齐')
    mapped: list[float] = []
    for day, level in zip(days, levels, strict=True):
        if level is None:
            raise OverlayError(f'levels[{day}] 缺数（乘子序列与交易日不齐）')
        if isinstance(level, bool) or not isinstance(level, int):
            raise OverlayError(
                f'levels[{day}] 必须是 0..{len(MULTIPLIERS) - 1} 的整数档位，'
                f'实际 {level!r}')
        if not 0 <= level < len(MULTIPLIERS):
            raise OverlayError(
                f'levels[{day}] 档位越界：{level} 不在 '
                f'0..{len(MULTIPLIERS) - 1}')
        mapped.append(MULTIPLIERS[level])
    return mapped


def overlay_curve(  # noqa: C901
    dates: Sequence[Any],
    benchmark_returns: Sequence[Any],
    multipliers: Sequence[Any],
    *,
    round_trip_bp: float = DEFAULT_ROUND_TRIP_BP,
    cash_return: float = CASH_RETURN,
    initial_multiplier: float = 0.0,
) -> dict[str, Any]:
    """按「基准收益 × 乘子 + 现金余项 − 调仓成本」生成组合逐日净值。

    ``benchmark_returns[t]`` 是满仓基准在 t 日的收益；``multipliers[t]`` 是 t
    日收盘确定的乘子，t+1 开盘生效。返回 ``rows``（逐日明细）与 ``totals``。
    """
    days = _check_dates(dates)
    if len(benchmark_returns) != len(days):
        raise OverlayError(
            f'benchmark_returns 长度 {len(benchmark_returns)} 与交易日 '
            f'{len(days)} 不齐')
    if len(multipliers) != len(days):
        raise OverlayError(
            f'multipliers 长度 {len(multipliers)} 与交易日 {len(days)} 不齐'
            '（乘子序列与交易日不齐）')
    round_trip = _as_float(round_trip_bp, 'round_trip_bp')
    if round_trip <= 0:
        raise OverlayError(f'round_trip_bp 必须 >0，实际 {round_trip!r}')
    cash = _as_float(cash_return, 'cash_return')
    initial = _match_multiplier(initial_multiplier, 'initial_multiplier')
    returns = [_as_float(value, f'benchmark_returns[{day}]')
               for day, value in zip(days, benchmark_returns, strict=True)]
    mults = [_match_multiplier(value, f'multipliers[{day}]')
             for day, value in zip(days, multipliers, strict=True)]

    from tools.l3_portfolio_returns import period_gross_return

    single_side = round_trip / 2.0 / 10_000.0
    rows: list[dict[str, Any]] = []
    equity = 1.0
    cost_sum = 0.0
    turnover_sum = 0.0
    rebalance_days = 0
    previous_exec = initial
    for index, day in enumerate(days):
        exec_multiplier = initial if index == 0 else mults[index - 1]
        turnover = 0.0 if index == 0 else abs(exec_multiplier - previous_exec)
        cost = turnover * single_side
        # 组合逐期收益统一走 tools/l3_portfolio_returns.py：满仓基准权重 +
        # 现金权重（可为负＝杠杆），毛收益＝Σw·r，成本按期初权益线性扣减。
        net = period_gross_return(
            {'benchmark': exec_multiplier, '__CASH__': 1.0 - exec_multiplier},
            {'benchmark': returns[index], '__CASH__': cash},
            allow_leverage=True, label=f'overlay {day}') - cost
        equity *= 1.0 + net
        if turnover > 0.0:
            rebalance_days += 1
        cost_sum += cost
        turnover_sum += turnover
        rows.append({
            'date': day,
            'exec_multiplier': exec_multiplier,
            'turnover': turnover,
            'benchmark_return': returns[index],
            'gross_return': exec_multiplier * returns[index],
            'cost': cost,
            'net_return': net,
            'equity': equity,
        })
        previous_exec = exec_multiplier
    return {
        'line': OVERLAY_LINE,
        'dates': days,
        'rows': rows,
        'totals': {
            'equity_end': equity,
            'cost_sum': cost_sum,
            'cost_bp': cost_sum * 10_000.0,
            'turnover_sum': turnover_sum,
            'rebalance_days': rebalance_days,
            'multiplier_mean': sum(row['exec_multiplier'] for row in rows)
            / len(rows),
        },
    }


def curve_from_levels(
    dates: Sequence[Any],
    benchmark_returns: Sequence[Any],
    levels: Sequence[Any],
    **kwargs: Any,
) -> dict[str, Any]:
    """档位序列直入：``multipliers_from_levels`` + ``overlay_curve`` 的组合。"""
    mapped = multipliers_from_levels(dates, levels)
    return overlay_curve(dates, benchmark_returns, mapped, **kwargs)


def form_definition() -> Mapping[str, Any]:
    """新形态在 ``spec.nominal_portfolio`` / ``benchmark_definition`` 的填法。"""
    return {
        'nominal_portfolio': {
            'name': OVERLAY_LINE,
            'etf_code': '510300.SH',
            'etf_round_trip_bp': DEFAULT_ROUND_TRIP_BP,
            'multiplier': 'level_position(level)',
            'cash_residual': True,
        },
        'benchmark_definition': dict(contract.BENCHMARK_FIXED[OVERLAY_LINE]),
        'multipliers': list(MULTIPLIERS),
        'cash_return': CASH_RETURN,
    }
