#!/usr/bin/env python
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/dataset_health_check.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""L1 玩具策略手算对账：独立重算成交价 / 逐项费用 / 股数，与引擎逐笔对照。

不 import 引擎或 CostModel，只按文档口径独立实现：

- 成交价 = 当日原始开盘价（T+1，信号次日开盘成交）；
- 买入预算（池模式）= 目标权重缺口 × 统一缩放比例 min(1, 现金/总缺口)；
  可买股数 = floor(预算 / (开盘价 × (1+买入费率)) / 100) × 100，再逐手回退到
  「成交额 + 实际费用 ≤ 可用现金」；
- 卖出股数（目标权重口径）= floor((持仓市值 − 权益×目标权重)/开盘价/100)×100；
- 费用：佣金 max(成交额×0.00025, 5) + 过户费 成交额×0.00002
  + 印花税（卖出 成交额×0.0005）+ 滑点 成交额×0.001。

样本：3 只等权、月频调仓、2025-01-02 ~ 2026-01-30（263 个交易日）。

复跑::

    .venv\\Scripts\\python.exe tools/l1_toy_manual_check.py \
        --trades docs/evidence/engine_repro_20261130/toy_engine_trades.csv \
        --out docs/evidence/engine_repro_20261130/toy_reconcile.csv
"""
from __future__ import annotations

import argparse
import csv
import math
from datetime import date
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
COMMISSION_RATE = 0.00025
MIN_COMMISSION = 5.0
TRANSFER_RATE = 0.00002
STAMP_SELL_RATE = 0.0005      # 2023-08-28 起卖出印花税 0.05%
SLIP_RATE = 0.001             # 规格滑点 10bp/边
LOT = 100
BUY_COST_RATE = COMMISSION_RATE + TRANSFER_RATE + SLIP_RATE  # 估算用（不含最低佣金）
CASH_EPS = 1e-9
INITIAL_CAPITAL = 1_000_000.0
CASH_BUFFER = 0.01


def load_quotes(codes, start: date, end: date):
    out = {}
    for code in codes:
        path = ROOT / 'data/local_store/quotes/stock' / code[-2:].lower() / f'{code}.parquet'
        frame = (pl.read_parquet(path)
                 .filter((pl.col('date') >= start) & (pl.col('date') <= end))
                 .select(['date', 'open', 'close'])
                 .sort('date'))
        out[code] = {row['date']: (row['open'], row['close'])
                     for row in frame.iter_rows(named=True)}
    return out


def fees(amount: float, *, sell: bool) -> tuple[float, dict]:
    commission = max(amount * COMMISSION_RATE, MIN_COMMISSION)
    transfer = amount * TRANSFER_RATE
    stamp = amount * STAMP_SELL_RATE if sell else 0.0
    slip = amount * SLIP_RATE
    return commission + transfer + stamp + slip, {
        'commission': commission, 'transfer': transfer,
        'stamp': stamp, 'slippage': slip,
    }


def simulate(quotes, codes, start: date, end: date):
    calendar = sorted({d for series in quotes.values() for d in series
                       if start <= d <= end})
    month_end: dict[tuple[int, int], date] = {}
    for day in calendar:
        month_end[(day.year, day.month)] = day
    month_ends = sorted(month_end.values())
    prev_day = {day: calendar[i - 1] for i, day in enumerate(calendar) if i}
    rebalance_days = [d for d in month_ends if d >= date(2025, 1, 2)]
    weight = (1.0 - CASH_BUFFER) / len(codes)

    sell_signal_days = {prev_day[d]: d for d in rebalance_days}
    buy_signal_days = {d for d in rebalance_days}

    cash = INITIAL_CAPITAL
    positions = {c: 0 for c in codes}
    last_close = {}
    pending: dict[str, tuple[str, float]] = {}
    trades = []
    curve = []

    def prices_of(day):
        return {c: quotes[c][day] for c in codes if day in quotes[c]}

    def buy_shares(budget: float, open_price: float) -> int:
        affordable = max(budget / (open_price * (1 + BUY_COST_RATE)), 0.0)
        shares = int(affordable // LOT) * LOT
        while shares > 0:
            cost, _parts = fees(shares * open_price, sell=False)
            if shares * open_price + cost <= cash + CASH_EPS:
                break
            shares -= LOT
        return max(shares, 0)

    for day in calendar:
        today = prices_of(day)
        opens = {c: today[c][0] for c in today}
        # 1) 当日开盘前权益（池模式买入缺口统一用这一刻的权益）
        equity = cash + sum(positions[c] * last_close.get(c, 0.0) for c in codes)
        equity_open = equity
        # 2) 池模式预扫描：只把「开盘前缺口>0」的目标权重买单延后到卖出腿之后，
        #    缺口≤0 的买单留在原位按执行时点权益走普通 target_weight 路径。
        desired = {}
        for code in codes:
            if code not in today:
                continue
            intent = pending.get(code)
            if intent is None or intent[0] != 'buy':
                continue
            gap = equity_open * weight - positions[code] * opens[code]
            if gap > 0:
                desired[code] = gap
        deferred: list[str] = []
        # 3) 与引擎主循环同序：逐代码「执行挂单 → 记信号 → 当日收盘盯市」，
        #    后序代码的权益基数里，前序代码已按当日收盘盯市。
        for code in codes:
            if code not in today:
                continue
            open_price, close_price = today[code]
            intent = pending.get(code)
            if intent is not None and intent[0] == 'buy' and code in desired:
                deferred.append(code)
            else:
                if intent is not None and intent[0] == 'sell':
                    pending.pop(code, None)
                    pos = positions[code]
                    excess = pos * open_price - equity * weight
                    shares = (int(math.floor(excess / open_price / LOT + CASH_EPS)) * LOT
                              if excess > 0 else 0)
                    shares = min(shares, pos)
                    if shares > 0:
                        cost, parts = fees(shares * open_price, sell=True)
                        baseline = last_close.get(code, open_price)
                        cash += shares * open_price - cost
                        positions[code] = pos - shares
                        equity += shares * (open_price - baseline) - cost
                        trades.append({'date': day, 'code': code, 'side': 'sell',
                                       'price': open_price, 'shares': shares,
                                       'cost': cost, 'capital': cash,
                                       'fees': parts})
                elif intent is not None and intent[0] == 'buy':
                    pending.pop(code, None)
                    budget = min(equity * weight - positions[code] * open_price,
                                 cash)
                    shares = buy_shares(max(budget, 0.0), open_price)
                    if shares > 0:
                        cost, parts = fees(shares * open_price, sell=False)
                        baseline = last_close.get(code, open_price)
                        cash -= shares * open_price + cost
                        positions[code] += shares
                        equity += shares * (baseline - open_price) - cost
                        trades.append({'date': day, 'code': code, 'side': 'buy',
                                       'price': open_price, 'shares': shares,
                                       'cost': cost, 'capital': cash,
                                       'fees': parts})
                if day in sell_signal_days and positions[code] > 0:
                    pending[code] = ('sell', weight)
                if day in buy_signal_days:
                    pending[code] = ('buy', weight)
            # 收盘盯市（引擎在每代码循环末尾 mark，先于下一代码的撮合）
            baseline = last_close.get(code)
            if baseline is not None:
                equity += positions[code] * (close_price - baseline)
            last_close[code] = close_price
        # 4) 延后买入：按 min(1, 现金/总缺口) 统一缩放后逐笔执行
        total_desired = sum(desired.values())
        scale = min(1.0, cash / total_desired) if total_desired > 0 else 1.0
        for code in deferred:
            pending.pop(code, None)
            open_price = opens[code]
            budget = min(desired[code] * scale, cash)
            shares = buy_shares(budget, open_price)
            if shares <= 0:
                continue
            cost, parts = fees(shares * open_price, sell=False)
            baseline = last_close.get(code, open_price)
            cash -= shares * open_price + cost
            positions[code] += shares
            equity += shares * (baseline - open_price) - cost
            trades.append({'date': day, 'code': code, 'side': 'buy',
                           'price': open_price, 'shares': shares, 'cost': cost,
                           'capital': cash, 'fees': parts})
            if day in sell_signal_days and positions[code] > 0:
                pending[code] = ('sell', weight)
            if day in buy_signal_days:
                pending[code] = ('buy', weight)
        curve.append((day, equity))
    return trades, curve, cash, positions


def read_engine_trades(path: Path):
    rows = []
    with open(path, encoding='utf-8', newline='') as fh:
        for row in csv.DictReader(fh):
            rows.append({
                'date': date.fromisoformat(row['date'][:10]),
                'code': row['stock_code'],
                'side': row['signal'],
                'price': float(row['price']),
                'shares': int(row['shares']),
                'cost': float(row['cost']),
                'capital': float(row['capital']),
            })
    return rows


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--trades', type=Path, required=True, help='引擎逐笔 CSV')
    parser.add_argument('--out', type=Path, required=True, help='对照表 CSV')
    parser.add_argument('--nav', type=Path, help='引擎净值 CSV（hex），用于尾差校验')
    args = parser.parse_args()
    codes = ['601012.SH', '601727.SH', '601933.SH']
    quotes = load_quotes(codes, date(2024, 11, 1), date(2026, 1, 30))
    manual, curve, cash, positions = simulate(
        quotes, codes, date(2024, 11, 1), date(2026, 1, 30))
    engine = read_engine_trades(args.trades)

    header = ['seq', 'date', 'code', 'side',
              'eng_price', 'man_price', 'price_diff',
              'eng_shares', 'man_shares', 'shares_diff',
              'eng_cost', 'man_cost', 'cost_diff',
              'man_commission', 'man_transfer', 'man_stamp', 'man_slippage',
              'eng_capital', 'man_cash_after', 'capital_diff', 'status']
    n = max(len(engine), len(manual))
    max_cost = max_price = max_cap = 0.0
    bad = 0
    with open(args.out, 'w', encoding='utf-8', newline='') as fh:
        writer = csv.writer(fh)
        writer.writerow(header)
        for i in range(n):
            eng = engine[i] if i < len(engine) else None
            man = manual[i] if i < len(manual) else None
            price_diff = shares_diff = cost_diff = cap_diff = None
            price_diff = abs(eng['price'] - man['price']) if eng and man else None
            shares_diff = (eng['shares'] - man['shares']) if eng and man else None
            cost_diff = abs(eng['cost'] - man['cost']) if eng and man else None
            cap_diff = abs(eng['capital'] - man['capital']) if eng and man else None
            ok = (eng and man and shares_diff == 0 and price_diff <= 1e-9
                  and cost_diff <= 0.01 and cap_diff <= 0.01)
            if eng and man:
                max_price = max(max_price, price_diff)
                max_cost = max(max_cost, cost_diff)
                max_cap = max(max_cap, cap_diff)
            if not ok:
                bad += 1
            writer.writerow([
                i + 1,
                (eng or man)['date'], (eng or man)['code'], (eng or man)['side'],
                '' if not eng else repr(eng['price']),
                '' if not man else repr(man['price']),
                '' if price_diff is None else f'{price_diff:.10f}',
                '' if not eng else eng['shares'],
                '' if not man else man['shares'],
                '' if shares_diff is None else shares_diff,
                '' if not eng else repr(eng['cost']),
                '' if not man else repr(man['cost']),
                '' if cost_diff is None else f'{cost_diff:.10f}',
                '' if not man else f"{man['fees']['commission']:.6f}",
                '' if not man else f"{man['fees']['transfer']:.6f}",
                '' if not man else f"{man['fees']['stamp']:.6f}",
                '' if not man else f"{man['fees']['slippage']:.6f}",
                '' if not eng else repr(eng['capital']),
                '' if not man else repr(man['capital']),
                '' if cap_diff is None else f'{cap_diff:.10f}',
                'PASS' if ok else 'MISMATCH',
            ])
    print(f'engine={len(engine)} manual={len(manual)} mismatched={bad}')
    print(f'max_price_diff={max_price:.3e} max_cost_diff={max_cost:.6f} '
          f'max_capital_diff={max_cap:.6f}')
    print(f'final equity manual={curve[-1][1]:.2f} cash={cash:.2f} '
          f'positions={positions}')
    if args.nav and args.nav.is_file():
        with open(args.nav, encoding='utf-8', newline='') as fh:
            rows = list(csv.DictReader(fh))
        eng_last = float.fromhex(rows[-1]['equity_hex'])
        print(f'engine final equity={eng_last:.2f} '
              f'equity_diff={abs(eng_last - curve[-1][1]):.6f}')
    return 0 if bad == 0 else 1


if __name__ == '__main__':
    raise SystemExit(main())
