#!/usr/bin/env python3
"""撮合规则（纸上交易切片 A）：T+1 开盘成交、涨跌停/停牌顺延、整手、费用。

口径冻结见同目录 ``规则卡.md``。判据与 ``src/backtest`` 撮合层一致（T+1
开盘、涨跌停不可成交、停牌顺延、100 股整手），但**不复用引擎对象**：本模块
只读既有表 ``meta/limit/daily``（``can_buy`` / ``can_sell`` / ``suspended``）
与 ``quotes/stock`` 日线，按同一判据重写一版可单测的最小实现，不新造判定。

缺必需输入（行情文件、当日行情行、当日开盘价、涨跌停日表行）一律抛
:class:`SpecError` 点名缺失项，不静默跳过、不填占位。
"""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any, Iterable, Mapping

import pandas as pd

#: 切片 A 账户口径：单账户、单 tier、日频、起始资金 100 万、整手 100 股。
INITIAL_CAPITAL = 1_000_000.0
LOT_SIZE = 100
ENGINE_VERSION = 'paper-account-v1'

#: 单边成本：佣金 2.5bp（最低 5 元）+ 滑点 5.75bp = 8.25bp，往返 16.5bp。
#: 与 ``tools/execution_ladder.BASE_COST``（``RESEARCH_COMMISSION_BPS`` /
#: ``RESEARCH_SLIPPAGE_BPS``）同源；该口径免印花税，paper 层同样不收。
COMMISSION_RATE = 0.00025
MIN_COMMISSION = 5.0
SLIPPAGE_BPS = 5.75

SIDES = ('buy', 'sell')
MARKET_DIRS = {'SH': 'sh', 'SZ': 'sz', 'BJ': 'bj'}
LIMIT_COLUMNS = ['trade_date', 'ts_code', 'can_buy', 'can_sell', 'suspended']


class SpecError(ValueError):
    """必需输入缺失或字段不全：点名缺失项后抛出，禁止静默跳过或填占位。"""


def quote_file(store_root: str | Path, code: str) -> Path:
    market = MARKET_DIRS.get(code.rsplit('.', 1)[-1].upper())
    if market is None:
        raise SpecError(f'{code} 市场后缀无法识别（须 .SH/.SZ/.BJ）')
    return Path(store_root) / 'quotes' / 'stock' / market / f'{code}.parquet'


def load_bar(store_root: str | Path, code: str, day: str) -> dict[str, Any]:
    """读 ``day`` 的原始日线（未复权 open/close）；缺件缺行缺价一律抛错。"""
    path = quote_file(store_root, code)
    if not path.is_file():
        raise SpecError(f'{code} 缺行情文件：{path}')
    frame = pd.read_parquet(path, columns=['date', 'open', 'close'])
    sub = frame[frame['date'].astype(str).str.slice(0, 10) == day]
    if sub.empty:
        raise SpecError(f'{code} 缺 {day} 行情行：{path}')
    row = sub.iloc[-1]
    open_px = _positive(row.get('open'))
    close_px = _positive(row.get('close'))
    if open_px is None:
        raise SpecError(f'{code} {day} 开盘价缺失/非正：{row.get("open")!r}（{path}）')
    if close_px is None:
        raise SpecError(f'{code} {day} 收盘价缺失/非正：{row.get("close")!r}（{path}）')
    return {'ts_code': code, 'date': day, 'open': open_px, 'close': close_px}


def limit_file(store_root: str | Path, day: str) -> Path:
    return (Path(store_root) / 'meta' / 'limit' / 'daily'
            / f"limit_daily_{day[:7].replace('-', '')}.parquet")


def load_limit_status(store_root: str | Path, code: str, day: str) -> dict[str, bool]:
    """读既有涨跌停/停牌日表：``can_buy`` / ``can_sell`` / ``suspended``。"""
    path = limit_file(store_root, day)
    if not path.is_file():
        raise SpecError(f'{day} 缺涨跌停/停牌日表：{path}')
    frame = pd.read_parquet(path, columns=LIMIT_COLUMNS)
    sub = frame[(frame['trade_date'].astype(str).str.slice(0, 10) == day)
                & (frame['ts_code'] == code)]
    if sub.empty:
        raise SpecError(f'{day} 涨跌停/停牌日表缺 {code}：{path}')
    row = sub.iloc[-1]
    return {'can_buy': bool(row['can_buy']), 'can_sell': bool(row['can_sell']),
            'suspended': bool(row['suspended'])}


def round_lot(shares: int, lot_size: int = LOT_SIZE) -> int:
    """按整手向下取整（零头留现金）。"""
    if shares <= 0:
        return 0
    return int(shares) // lot_size * lot_size


def trade_cost(side: str, shares: int, price: float) -> dict[str, float]:
    """单笔成本拆分（元）：佣金含最低 5 元，滑点按成交额 5.75bp。"""
    if side not in SIDES:
        raise SpecError(f'未知方向 {side!r}（只允许 buy/sell）')
    notional = float(price) * int(shares)
    fee = max(notional * COMMISSION_RATE, MIN_COMMISSION) if notional > 0 else 0.0
    slip = notional * SLIPPAGE_BPS / 1e4
    return {'notional': round(notional, 4), 'fee': round(fee, 4),
            'slip': round(slip, 4), 'cost': round(fee + slip, 4)}


def match_order(order: Mapping[str, Any], market: Mapping[str, Any]) -> dict[str, Any]:
    """单笔订单在 ``market`` 下撮合。

    ``status``：``filled`` 成交 / ``carry`` 顺延（``reason`` 为
    ``suspended`` / ``limit_up`` / ``limit_down``）/ ``skipped`` 不足一手。
    顺延行的 ``shares`` 是待成交股数（次日按原方向原股数重下）。
    """
    side = str(order['side'])
    if side not in SIDES:
        raise SpecError(f'未知方向 {side!r}（只允许 buy/sell）')
    shares = round_lot(int(order['shares']))
    fill = {'trade_date': market['date'], 'ts_code': str(order['ts_code']),
            'side': side, 'shares': shares, 'price': 0.0, 'fee': 0.0,
            'slip': 0.0, 'notional': 0.0, 'status': 'carry', 'reason': ''}
    if shares <= 0:
        fill.update({'status': 'skipped', 'reason': 'below_lot'})
        return fill
    limit = market['limit']
    if limit['suspended']:
        fill['reason'] = 'suspended'
        return fill
    if side == 'buy' and not limit['can_buy']:
        fill['reason'] = 'limit_up'
        return fill
    if side == 'sell' and not limit['can_sell']:
        fill['reason'] = 'limit_down'
        return fill
    cost = trade_cost(side, shares, market['open'])
    fill.update({'status': 'filled', 'price': float(market['open']),
                 'fee': cost['fee'], 'slip': cost['slip'],
                 'notional': cost['notional']})
    return fill


def match_orders(orders: Iterable[Mapping[str, Any]],
                 markets: Mapping[str, Mapping[str, Any]]) -> list[dict[str, Any]]:
    """批量撮合；任一标缺市场状态即抛 :class:`SpecError`（不默认可成交）。"""
    fills: list[dict[str, Any]] = []
    for order in orders:
        code = str(order['ts_code'])
        market = markets.get(code)
        if market is None:
            raise SpecError(f'{code} 缺撮合所需行情/限价状态，拒绝默认可成交')
        fills.append(match_order(order, market))
    return fills


def carry_orders(fills: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """顺延队列：``status=carry`` 的订单进入下一交易日重下。"""
    return [{'ts_code': str(f['ts_code']), 'side': str(f['side']),
             'shares': int(f['shares'])}
            for f in fills if f['status'] == 'carry' and int(f['shares']) > 0]


def _positive(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number) or number <= 0:
        return None
    return number
