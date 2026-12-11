#!/usr/bin/env python
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/dataset_health_check.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""L1 分红税按持股期限分档逐笔手算对账（个股 FIFO + 基金免税）。

沿用 ``tools/l1_dividend_reconcile_check.py`` 的独立手算成交口径，把现金分红
从「统一税率」升级为 A 股政策分档，并逐笔对账税前分红、代扣税额、税后净额：

- 成交：T+1 开盘成交、原始价口径、整手向下取整、逐手回退、费用与滑点同前；
- 现金分红：在**除权日**（撮合前）按 ``每股派息 × 持仓股数`` 计算税前金额；
- 个股红利税：按**先进先出**批次，买入日至除权日的自然月/年边界判定档位，
  持股 ≤1 个月 20%、1~12 个月 10%、>1 年 0%（财税〔2015〕101 号）；
- 基金分配：``cash_amount`` 口径、统一免税（财税〔2002〕128 号）；
- 送转/配股新增股份按除权日作为新批次，不继承原股份持股期限；
- 对账判据：成交价差 ≤1e-9、股数差 0、费用/现金差 ≤0.01 元；税前分红、
  税额、税后净额差 ≤0.01 元；期末净值差 ≤0.01 元。

手算侧只读本地原始行情与分红快照，不 import 引擎账本/撮合/成本/税模块代码。

用法::

    .venv\\Scripts\\python.exe tools/l1_dividend_tax_reconcile_check.py \
        --spec docs/evidence/engine_dividend_tax_20261130/spec_dividend_tax3.json \
        --out-dir docs/evidence/engine_dividend_tax_20261130
"""
from __future__ import annotations

import argparse
import calendar
import csv
import json
import math
import os
import sys
from collections import deque
from datetime import date
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
os.environ.setdefault('LOGURU_LEVEL', 'WARNING')

COMMISSION_RATE = 0.00025
MIN_COMMISSION = 5.0
TRANSFER_RATE = 0.00002
STAMP_SELL_RATE = 0.0005      # 2023-08-28 起卖出印花税 0.05%
STAMP_SELL_RATE_PRE = 0.001   # 2023-08-28 之前卖出印花税 0.1%
STAMP_SWITCH = date(2023, 8, 28)
SLIP_RATE = 0.001             # 规格滑点 10bp/边
LOT = 100
BUY_COST_RATE = COMMISSION_RATE + TRANSFER_RATE + SLIP_RATE
CASH_EPS = 1e-9
INITIAL_CAPITAL = 1_000_000.0
CASH_BUFFER = 0.01
# 财税〔2015〕101 号：个人投资者股息红利差别化个人所得税
SHORT_RATE = 0.20
MID_RATE = 0.10
LONG_RATE = 0.00
SHORT_MAX_MONTHS = 1
LONG_MIN_YEARS = 1

QUOTES = ROOT / 'data' / 'local_store' / 'quotes' / 'stock'
DIVIDENDS = ROOT / 'data' / 'local_store' / 'factors' / 'stock_dividend.parquet'


def add_months(value: date, months: int) -> date:
    """自然月加法，月末按目标月最后一天截断（与引擎分档边界同口径）。"""
    total = value.year * 12 + (value.month - 1) + months
    year, month_index = divmod(total, 12)
    month = month_index + 1
    day = min(value.day, calendar.monthrange(year, month)[1])
    return date(year, month, day)


def tax_rate_for_lot(buy_date: date, ex_date: date) -> tuple[float, str]:
    """独立实现的持股期限分档：边界日仍算前一档（“含”）。"""
    if ex_date <= add_months(buy_date, SHORT_MAX_MONTHS):
        return SHORT_RATE, 'short'
    if ex_date <= add_months(buy_date, 12 * LONG_MIN_YEARS):
        return MID_RATE, 'mid'
    return LONG_RATE, 'long'


def _quote_path(code: str) -> Path:
    return QUOTES / code[-2:].lower() / f'{code}.parquet'


def load_quotes(codes, start: date, end: date):
    out = {}
    for code in codes:
        frame = (pl.read_parquet(_quote_path(code))
                 .filter((pl.col('date') >= start) & (pl.col('date') <= end))
                 .select(['date', 'open', 'close', 'pre_close', 'volume'])
                 .sort('date'))
        out[code] = {row['date']: row for row in frame.iter_rows(named=True)}
    return out


def _finite_positive(value) -> float:
    """与引擎 ``_non_negative`` 同语义：非法值归 0，0 表示无该事件。"""
    if value is None:
        return 0.0
    try:
        number = float(value)
    except (TypeError, ValueError):
        return 0.0
    if not math.isfinite(number) or number <= 0:
        return 0.0
    return number


def load_manual_events(codes, path: Path):
    """读有效层分红口径（``*_fix`` 覆盖原始列、``no_ex_rights=True`` 剔除）。"""
    frame = pl.read_parquet(path).filter(pl.col('ts_code').is_in(list(codes)))
    frame = frame.with_columns([
        pl.when(pl.col('no_ex_rights').fill_null(False)).then(1).otherwise(0).alias('_no'),
        pl.coalesce([pl.col('cash_div_fix'), pl.col('cash_div')]).alias('_cash'),
        pl.coalesce([pl.col(c) for c in (
            'share_div_effective', 'share_div_fix', 'share_div')
            if c in frame.columns]).alias('_share'),
        pl.col('rights_issue_ratio').cast(pl.Float64).alias('_rights_ratio'),
        pl.col('rights_issue_price').cast(pl.Float64).alias('_rights_price'),
    ])
    events: dict[str, dict[date, tuple[float, float, float, float]]] = {}
    for row in frame.iter_rows(named=True):
        if row['_no']:
            continue
        ex_date = row['ex_date']
        if ex_date is None:
            continue
        cash = _finite_positive(row['_cash'])
        share = _finite_positive(row['_share'])
        rights_ratio = _finite_positive(row['_rights_ratio'])
        rights_price = _finite_positive(row['_rights_price'])
        if cash <= 0 and share <= 0 and rights_ratio <= 0:
            continue
        bucket = events.setdefault(row['ts_code'], {})
        old_cash, old_share, old_rr, old_rp = bucket.get(
            ex_date, (0.0, 0.0, 0.0, 0.0))
        # 同日多笔按经济口径加总，配股价按配股比例加权（与引擎一致）
        total_rr = old_rr + rights_ratio
        weighted_rp = (old_rr * old_rp + rights_ratio * rights_price) / total_rr \
            if total_rr > 0 else 0.0
        bucket[ex_date] = (old_cash + cash, old_share + share, total_rr, weighted_rp)
    return events


def stamp_rate(trade_date: date) -> float:
    return STAMP_SELL_RATE if trade_date >= STAMP_SWITCH else STAMP_SELL_RATE_PRE


def fees(amount: float, *, sell: bool, trade_date: date) -> tuple[float, dict]:
    commission = max(amount * COMMISSION_RATE, MIN_COMMISSION)
    transfer = amount * TRANSFER_RATE
    stamp = amount * stamp_rate(trade_date) if sell else 0.0
    slip = amount * SLIP_RATE
    return commission + transfer + stamp + slip, {
        'commission': commission, 'transfer': transfer,
        'stamp': stamp, 'slippage': slip,
    }


def simulate(quotes, codes, events, warm_start: date, trade_start: date,
             end: date, path: dict, cash_buffer: float = CASH_BUFFER):
    """独立重算：月频两腿调仓 + 除权日撮合前记账（现金分红 / 送转 / 配股）。

    ``warm_start`` 只用于预热日历（与引擎读入区间一致）；调仓日与当日成分
    取自引擎实际成分路径 ``path``（只由「当日是否有行情行」决定，不是策略
    选择），避免手算侧把停牌标的按全成分等权重复计入。
    """
    calendar = sorted({d for series in quotes.values() for d in series
                       if warm_start <= d <= end})
    prev_day = {day: calendar[i - 1] for i, day in enumerate(calendar) if i}
    # 用引擎实际成分路径（按当日是否有行情行决定）构造两腿信号：
    # 停牌标的当日不进入成分，权重按实际成分数重算，避免手算侧把停牌标的
    # 仍按「全成分等权」计入目标权重。语义与 build_schedules 一致。
    schedules: dict[str, dict[date, tuple[str, float]]] = {}
    prev_members: set[str] = set()
    for day in sorted(path):
        members = set(path[day])
        if not members:
            continue
        weight = (1.0 - cash_buffer) / len(members)
        sell_day = prev_day.get(day)
        for code in members:
            sig = schedules.setdefault(code, {})
            if sell_day is not None:
                sig[sell_day] = ('sell', weight)
            sig[day] = ('buy', weight)
        for code in prev_members - members:
            if sell_day is not None:
                schedules.setdefault(code, {})[sell_day] = ('sell', 0.0)
        prev_members = members

    cash = INITIAL_CAPITAL
    positions = {c: 0 for c in codes}
    lots: dict[str, deque] = {c: deque() for c in codes}
    last_close: dict[str, float] = {}
    pending: dict[str, tuple[str, float]] = {}
    trades: list[dict] = []
    ca_log: list[dict] = []
    curve: list[tuple[date, float]] = []
    done_events: dict[str, set[date]] = {c: set() for c in codes}

    def prices_of(day):
        return {c: quotes[c][day] for c in codes if day in quotes[c]}

    def buy_shares(budget: float, open_price: float, day: date) -> int:
        affordable = max(budget / (open_price * (1 + BUY_COST_RATE)), 0.0)
        shares = int(affordable // LOT) * LOT
        while shares > 0:
            cost, _parts = fees(shares * open_price, sell=False, trade_date=day)
            if shares * open_price + cost <= cash + CASH_EPS:
                break
            shares -= LOT
        return max(shares, 0)

    for day in calendar:
        today = prices_of(day)
        opens = {c: row['open'] for c, row in today.items()}
        equity = cash + sum(positions[c] * last_close.get(c, 0.0) for c in codes)

        # 0) 除权除息：撮合前按 ex_date <= 当日 记账，持仓为 0 只推进游标
        for code in codes:
            for ex_date in sorted(events.get(code, {})):
                if ex_date > day or ex_date in done_events[code]:
                    continue
                done_events[code].add(ex_date)
                pos = positions[code]
                if pos <= 0:
                    continue
                cash_per_share, share_ratio, rights_ratio, rights_price = \
                    events[code][ex_date]
                gross_dividend = cash_per_share * pos
                dividend_tax = 0.0
                tiers: dict[str, int] = {}
                remaining = pos
                for lot in lots[code]:
                    if remaining <= 0:
                        break
                    lot_shares = min(int(lot[1]), remaining)
                    if lot_shares <= 0:
                        continue
                    rate, basis = tax_rate_for_lot(lot[0], ex_date)
                    dividend_tax += cash_per_share * lot_shares * rate
                    tiers[basis] = tiers.get(basis, 0) + lot_shares
                    remaining -= lot_shares
                if remaining > 0:
                    dividend_tax += cash_per_share * remaining * SHORT_RATE
                    tiers['assumed_short'] = tiers.get('assumed_short', 0) + remaining
                dividend = gross_dividend - dividend_tax
                bonus = int(math.floor(share_ratio * pos + 1e-6))
                bonus = max(bonus, 0)
                baseline = last_close.get(code)
                cash += dividend
                # 配股：应配股数 floor(比例 × 持仓)，按撮合前现金池可承受股数部分认购
                rights_entitled = max(0, int(math.floor(rights_ratio * pos + CASH_EPS)))
                rights_shares = 0
                rights_cost = 0.0
                if rights_entitled > 0:
                    available_cash = max(0.0, cash)
                    affordable = (
                        int(math.floor(available_cash / rights_price + CASH_EPS))
                        if rights_price > 0 else rights_entitled)
                    rights_shares = min(rights_entitled, max(0, affordable))
                    rights_cost = rights_shares * rights_price
                    cash -= rights_cost
                positions[code] = pos + bonus + rights_shares
                # 送转/配股新增股份按除权日作为新批次
                if bonus > 0:
                    lots[code].append([ex_date, bonus])
                if rights_shares > 0:
                    lots[code].append([ex_date, rights_shares])
                if baseline is not None:
                    equity += dividend + bonus * baseline \
                        + rights_shares * baseline - rights_cost
                else:
                    equity += dividend - rights_cost
                ca_log.append({
                    'date': day, 'ex_date': ex_date, 'code': code,
                    'shares_before': pos, 'cash_per_share': cash_per_share,
                    'share_ratio': share_ratio, 'rights_ratio': rights_ratio,
                    'rights_price': rights_price,
                    'cash_dividend_gross': gross_dividend,
                    'dividend_tax': dividend_tax,
                    'cash_dividend': dividend,
                    'tax_tiers': tiers,
                    'bonus_shares': bonus, 'rights_entitled': rights_entitled,
                    'rights_shares': rights_shares, 'rights_cost': rights_cost,
                    'rights_abandoned_shares': rights_entitled - rights_shares,
                    'shares_after': positions[code],
                })

        equity_open = equity
        # 上一交易日挂单先于当日撮合执行；标的当日无行情行时按引擎
        # pending_ttl_days=1 直接作废（不把停牌前的信号拖到复牌日成交）
        for code in list(pending):
            if code not in today:
                pending.pop(code, None)
        desired: dict[str, float] = {}
        for code, (side, target) in pending.items():
            if side != 'buy' or code not in today:
                continue
            gap = equity_open * target - positions[code] * opens[code]
            if gap > 0:
                desired[code] = gap
        deferred: list[str] = []
        for code in codes:
            if code not in today:
                continue
            open_price, close_price = today[code]['open'], today[code]['close']
            entry = pending.get(code)
            if entry is not None and entry[0] == 'buy' and code in desired:
                deferred.append(code)
            else:
                if entry is not None and entry[0] == 'sell':
                    pending.pop(code, None)
                    target = entry[1]
                    pos = positions[code]
                    if target <= 0:
                        shares = pos
                    else:
                        excess = pos * open_price - equity * target
                        shares = (int(math.floor(excess / open_price / LOT + CASH_EPS)) * LOT
                                  if excess > 0 else 0)
                        shares = min(shares, pos)
                    if shares > 0:
                        cost, parts = fees(shares * open_price, sell=True, trade_date=day)
                        baseline = last_close.get(code, open_price)
                        cash += shares * open_price - cost
                        positions[code] = pos - shares
                        remaining = shares
                        while remaining > 0 and lots[code]:
                            lot = lots[code][0]
                            take = min(int(lot[1]), remaining)
                            lot[1] = int(lot[1]) - take
                            remaining -= take
                            if lot[1] <= 0:
                                lots[code].popleft()
                        equity += shares * (open_price - baseline) - cost
                        trades.append({'date': day, 'code': code, 'side': 'sell',
                                       'price': open_price, 'shares': shares,
                                       'cost': cost, 'capital': cash,
                                       'fees': parts})
                elif entry is not None and entry[0] == 'buy':
                    pending.pop(code, None)
                    budget = min(equity * entry[1] - positions[code] * open_price, cash)
                    shares = buy_shares(max(budget, 0.0), open_price, day)
                    if shares > 0:
                        cost, parts = fees(shares * open_price, sell=False, trade_date=day)
                        baseline = last_close.get(code, open_price)
                        cash -= shares * open_price + cost
                        positions[code] += shares
                        lots[code].append([day, shares])
                        equity += shares * (baseline - open_price) - cost
                        trades.append({'date': day, 'code': code, 'side': 'buy',
                                       'price': open_price, 'shares': shares,
                                       'cost': cost, 'capital': cash,
                                       'fees': parts})
            # 收盘后登记当日信号，次日开盘撮合（与引擎 T+1 一致）
            signal = schedules.get(code, {}).get(day)
            if signal is not None:
                pending[code] = signal
            baseline = last_close.get(code)
            if baseline is not None:
                equity += positions[code] * (close_price - baseline)
            last_close[code] = close_price
        # 池模式延后买入：按 min(1, 现金/总缺口) 统一缩放
        total_desired = sum(desired.values())
        scale = min(1.0, cash / total_desired) if total_desired > 0 else 1.0
        for code in deferred:
            pending.pop(code, None)
            open_price = opens[code]
            budget = min(desired[code] * scale, cash)
            shares = buy_shares(budget, open_price, day)
            if shares > 0:
                cost, parts = fees(shares * open_price, sell=False, trade_date=day)
                baseline = last_close.get(code, open_price)
                cash -= shares * open_price + cost
                positions[code] += shares
                lots[code].append([day, shares])
                equity += shares * (baseline - open_price) - cost
                trades.append({'date': day, 'code': code, 'side': 'buy',
                               'price': open_price, 'shares': shares,
                               'cost': cost, 'capital': cash, 'fees': parts})
            signal = schedules.get(code, {}).get(day)
            if signal is not None:
                pending[code] = signal
        curve.append((day, equity))
    return trades, ca_log, curve, cash, positions


def run_engine(spec):
    """与 pipeline.execute 同一条装配链，但保留 result['corporate_actions']。"""
    from src.backtest.runner import compute, pipeline
    from src.data.services.panel_inputs import load_local_dividends, load_st_status

    resolved = spec['_resolved']
    period = resolved['period']
    data = compute.load_universe(period, resolved['universe'])
    data, violations = compute.drop_contract_violations(data)
    _, month_ends, prev_day = compute.build_calendar(data)
    days = compute.rebalance_days(
        month_ends, resolved['rebalance']['frequency'],
        date.fromisoformat(resolved['rebalance']['first_date']))
    quoted = compute.quoted_sets(data, days)
    st_status = load_st_status(None, data, None, period['warmup_start'],
                               period['end'], None, None)
    allowed = (set(resolved['universe']['codes'])
               if resolved['universe']['mode'] == 'explicit' else None)
    ctx = compute.Context(data=data, days=days, quoted=quoted,
                          st_status=st_status or {}, allowed=allowed)
    path, skipped = pipeline.build_path(ctx, spec, None)
    schedules = pipeline.build_schedules(path, prev_day,
                                         resolved['portfolio']['cash_buffer'])
    dividends = load_local_dividends(list(data), None, None)
    industry_map = compute.load_industry_map(list(data), period['start'])
    result, used, seconds = pipeline.run_engine(
        data, schedules, spec, dividends, st_status, industry_map)
    return result, data, path, skipped, violations, seconds


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--spec', type=Path, required=True)
    parser.add_argument('--out-dir', type=Path, required=True)
    args = parser.parse_args()

    from src.backtest.runner import spec as spec_mod

    spec_path = args.spec if args.spec.is_absolute() else ROOT / args.spec
    out_dir = args.out_dir if args.out_dir.is_absolute() else ROOT / args.out_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    spec = spec_mod.load_spec(spec_path)
    codes = list(spec['_resolved']['universe']['codes'])
    period = spec['_resolved']['period']
    warm_start = date.fromisoformat(period['warmup_start'])
    start = date.fromisoformat(period['start'])
    end = date.fromisoformat(period['end'])

    result, data, path, skipped, violations, seconds = run_engine(spec)
    ca_engine = [{
        'date': r['date'], 'ex_date': r['ex_date'], 'code': r['ts_code'],
        'shares_before': int(r['shares_before']),
        'cash_per_share': float(r['cash_per_share']),
        'share_ratio': float(r['share_ratio']),
        'rights_ratio': float(r['rights_ratio']),
        'rights_price': float(r['rights_price']),
        'cash_dividend_gross': float(r.get('cash_dividend_gross', 0.0)),
        'dividend_tax': float(r.get('dividend_tax', 0.0)),
        'cash_dividend': float(r['cash_dividend']),
        'tax_tiers': r.get('dividend_tax_tiers') or {},
        'tax_basis': r.get('tax_basis'),
        'is_fund': bool(r.get('is_fund', False)),
        'bonus_shares': int(r['bonus_shares']),
        'rights_shares': int(r['rights_shares']),
        'rights_cost': float(r['rights_cost']),
        'rights_abandoned_shares': int(r['rights_abandoned_shares']),
        'shares_after': int(r['shares_after']),
    } for r in result['corporate_actions']]
    trades = [{
        'date': t['date'], 'code': t['stock_code'], 'side': t['signal'],
        'price': float(t['price']), 'shares': int(t['shares']),
        'cost': float(t['cost']), 'capital': float(t['capital']),
        'position': t.get('position'),
    } for t in result['trades']]

    quotes = load_quotes(codes, warm_start, end)
    events = load_manual_events(codes, DIVIDENDS)
    man_trades, man_ca, man_curve, man_cash, man_pos = simulate(
        quotes, codes, events, warm_start, start, end, path,
        cash_buffer=float(spec['_resolved']['portfolio']['cash_buffer']))

    # ---------------- 落引擎原始输出 ----------------
    with open(out_dir / 'engine_trades.csv', 'w', encoding='utf-8', newline='') as fh:
        w = csv.writer(fh)
        w.writerow(['date', 'code', 'side', 'price', 'shares', 'cost', 'capital', 'position'])
        for t in trades:
            w.writerow([t['date'], t['code'], t['side'], repr(t['price']),
                        t['shares'], repr(t['cost']), repr(t['capital']),
                        t.get('position')])
    with open(out_dir / 'engine_corporate_actions.csv', 'w', encoding='utf-8', newline='') as fh:
        w = csv.writer(fh)
        w.writerow(['date', 'ex_date', 'code', 'shares_before', 'cash_per_share',
                    'share_ratio', 'rights_ratio', 'rights_price',
                    'cash_dividend_gross', 'dividend_tax', 'cash_dividend',
                    'tax_tiers', 'tax_basis',
                    'bonus_shares', 'rights_shares', 'rights_cost',
                    'rights_abandoned_shares', 'shares_after'])
        for r in ca_engine:
            w.writerow([r['date'], r['ex_date'], r['code'], r['shares_before'],
                        repr(r['cash_per_share']), repr(r['share_ratio']),
                        repr(r['rights_ratio']), repr(r['rights_price']),
                        repr(r['cash_dividend_gross']), repr(r['dividend_tax']),
                        repr(r['cash_dividend']), json.dumps(r['tax_tiers'], sort_keys=True),
                        r['tax_basis'], r['bonus_shares'],
                        r['rights_shares'], repr(r['rights_cost']),
                        r['rights_abandoned_shares'], r['shares_after']])
    curve_engine = [(r['date'], float(r['equity'])) for r in result['equity_curve']]
    with open(out_dir / 'engine_nav.csv', 'w', encoding='utf-8', newline='') as fh:
        w = csv.writer(fh)
        w.writerow(['date', 'equity', 'equity_hex'])
        for d, eq in curve_engine:
            w.writerow([d, repr(eq), float.hex(eq)])

    # ---------------- 成交逐笔对账 ----------------
    def trade_key(t):
        return (t['date'] if isinstance(t['date'], date) else date.fromisoformat(str(t['date'])[:10]),
                t['code'], t['side'])

    eng_map = {trade_key(t): t for t in trades}
    man_map = {trade_key(t): t for t in man_trades}
    keys = sorted(set(eng_map) | set(man_map))
    max_price = max_shares = max_cost = max_cap = 0.0
    trade_bad = 0
    with open(out_dir / 'reconcile_trades.csv', 'w', encoding='utf-8', newline='') as fh:
        w = csv.writer(fh)
        w.writerow(['seq', 'date', 'code', 'side', 'eng_price', 'man_price', 'price_diff',
                    'eng_shares', 'man_shares', 'shares_diff', 'eng_cost', 'man_cost',
                    'cost_diff', 'eng_capital', 'man_cash_after', 'capital_diff',
                    'man_commission', 'man_transfer', 'man_stamp', 'man_slippage', 'status'])
        for i, key in enumerate(keys, 1):
            eng = eng_map.get(key)
            man = man_map.get(key)
            if eng is None or man is None:
                trade_bad += 1
                w.writerow([i, key[0], key[1], key[2], '' if not eng else repr(eng['price']),
                            '' if not man else repr(man['price']), '',
                            '' if not eng else eng['shares'], '' if not man else man['shares'],
                            '', '' if not eng else repr(eng['cost']),
                            '' if not man else repr(man['cost']), '',
                            '' if not eng else repr(eng['capital']),
                            '' if not man else repr(man['capital']), '',
                            '', '', '', '', 'MISSING'])
                continue
            price_diff = abs(eng['price'] - man['price'])
            shares_diff = eng['shares'] - man['shares']
            cost_diff = abs(eng['cost'] - man['cost'])
            cap_diff = abs(eng['capital'] - man['capital'])
            max_price = max(max_price, price_diff)
            max_shares = max(max_shares, abs(shares_diff))
            max_cost = max(max_cost, cost_diff)
            max_cap = max(max_cap, cap_diff)
            ok = (shares_diff == 0 and price_diff <= 1e-9
                  and cost_diff <= 0.01 and cap_diff <= 0.01)
            if not ok:
                trade_bad += 1
            w.writerow([i, key[0], key[1], key[2], repr(eng['price']), repr(man['price']),
                        f'{price_diff:.10f}', eng['shares'], man['shares'], shares_diff,
                        repr(eng['cost']), repr(man['cost']), f'{cost_diff:.10f}',
                        repr(eng['capital']), repr(man['capital']), f'{cap_diff:.10f}',
                        f"{man['fees']['commission']:.6f}", f"{man['fees']['transfer']:.6f}",
                        f"{man['fees']['stamp']:.6f}", f"{man['fees']['slippage']:.6f}",
                        'PASS' if ok else 'MISMATCH'])

    # ---------------- 除权事件逐笔对账 ----------------
    def ca_key(r):
        return (r['date'] if isinstance(r['date'], date) else date.fromisoformat(str(r['date'])[:10]),
                r['code'])

    eng_ca_map = {ca_key(r): r for r in ca_engine}
    man_ca_map = {ca_key(r): r for r in man_ca}
    ca_keys = sorted(set(eng_ca_map) | set(man_ca_map))
    max_gross = max_tax = max_div = 0.0
    max_rights_cost = 0.0
    rights_events = full_subscription = partial_subscription = 0
    ca_bad = 0
    ca_header = [
        'seq', 'booking_date', 'ex_date', 'code', 'eng_shares_before',
        'man_shares_before', 'eng_cash_per_share', 'man_cash_per_share',
        'eng_share_ratio', 'man_share_ratio', 'eng_rights_ratio',
        'man_rights_ratio', 'eng_rights_price', 'man_rights_price',
        'eng_cash_dividend_gross', 'man_cash_dividend_gross', 'gross_diff',
        'eng_dividend_tax', 'man_dividend_tax', 'tax_diff',
        'eng_cash_dividend', 'man_cash_dividend', 'cash_diff',
        'eng_tax_tiers', 'man_tax_tiers',
        'eng_bonus_shares', 'man_bonus_shares', 'eng_rights_entitled',
        'man_rights_entitled', 'eng_rights_shares', 'man_rights_shares',
        'eng_rights_cost', 'man_rights_cost', 'rights_cost_diff',
        'eng_shares_after', 'man_shares_after', 'status']
    with open(out_dir / 'reconcile_corporate_actions.csv', 'w', encoding='utf-8', newline='') as fh:
        w = csv.writer(fh)
        w.writerow(ca_header)
        for i, key in enumerate(ca_keys, 1):
            eng = eng_ca_map.get(key)
            man = man_ca_map.get(key)
            if eng is None or man is None:
                ca_bad += 1
                w.writerow([i, key[0], '', key[1]]
                           + [''] * (len(ca_header) - 4) + ['MISSING'])
                continue
            gross_diff = abs(eng['cash_dividend_gross'] - man['cash_dividend_gross'])
            tax_diff = abs(eng['dividend_tax'] - man['dividend_tax'])
            div_diff = abs(eng['cash_dividend'] - man['cash_dividend'])
            rights_cost_diff = abs(eng['rights_cost'] - man['rights_cost'])
            max_gross = max(max_gross, gross_diff)
            max_tax = max(max_tax, tax_diff)
            max_div = max(max_div, div_diff)
            max_rights_cost = max(max_rights_cost, rights_cost_diff)
            eng_entitled = eng['rights_shares'] + eng['rights_abandoned_shares']
            man_entitled = man['rights_shares'] + man['rights_abandoned_shares']
            if eng_entitled > 0:
                rights_events += 1
                if eng['rights_shares'] == eng_entitled:
                    full_subscription += 1
                elif eng['rights_shares'] > 0:
                    partial_subscription += 1
            ok = (eng['shares_before'] == man['shares_before']
                  and eng['bonus_shares'] == man['bonus_shares']
                  and eng['rights_shares'] == man['rights_shares']
                  and eng['shares_after'] == man['shares_after']
                  and gross_diff <= 0.01
                  and tax_diff <= 0.01
                  and div_diff <= 0.01
                  and rights_cost_diff <= 0.01
                  and eng['ex_date'] == man['ex_date'])
            if not ok:
                ca_bad += 1
            w.writerow([i, key[0], eng['ex_date'], key[1], eng['shares_before'],
                        man['shares_before'], repr(eng['cash_per_share']),
                        repr(man['cash_per_share']), repr(eng['share_ratio']),
                        repr(man['share_ratio']), repr(eng['rights_ratio']),
                        repr(man['rights_ratio']), repr(eng['rights_price']),
                        repr(man['rights_price']),
                        repr(eng['cash_dividend_gross']),
                        repr(man['cash_dividend_gross']), f'{gross_diff:.10f}',
                        repr(eng['dividend_tax']), repr(man['dividend_tax']),
                        f'{tax_diff:.10f}',
                        repr(eng['cash_dividend']),
                        repr(man['cash_dividend']), f'{div_diff:.10f}',
                        json.dumps(eng['tax_tiers'], sort_keys=True),
                        json.dumps(man['tax_tiers'], sort_keys=True),
                        eng['bonus_shares'], man['bonus_shares'], eng_entitled,
                        man_entitled, eng['rights_shares'], man['rights_shares'],
                        repr(eng['rights_cost']), repr(man['rights_cost']),
                        f'{rights_cost_diff:.10f}', eng['shares_after'],
                        man['shares_after'], 'PASS' if ok else 'MISMATCH'])

    # ---------------- 除权前后价格手算校验 ----------------
    price_rows = []
    for code in codes:
        for ex_date in sorted(events.get(code, {})):
            cash_ps, ratio, rights_ratio, rights_price = events[code][ex_date]
            series = quotes[code]
            if ex_date not in series:
                continue
            prev_days = [d for d in series if d < ex_date]
            if not prev_days:
                continue
            prev_day = max(prev_days)
            prev_close = series[prev_day]['close']
            # 含配股的除权参考价：(前收 - 派息 + 配股比例 × 配股价) / (1 + 送转 + 配股)
            theoretical = ((prev_close - cash_ps + rights_ratio * rights_price)
                           / (1.0 + ratio + rights_ratio))
            actual_pre_close = series[ex_date]['pre_close']
            gap = abs(theoretical - actual_pre_close)
            before = [t for t in man_trades
                      if t['code'] == code and t['date'] < ex_date]
            after = [t for t in man_trades
                     if t['code'] == code and t['date'] >= ex_date]
            price_rows.append({
                'code': code, 'ex_date': ex_date, 'prev_date': prev_day,
                'prev_close': prev_close, 'cash_per_share': cash_ps,
                'share_ratio': ratio, 'rights_ratio': rights_ratio,
                'rights_price': rights_price,
                'theoretical_ex_price': theoretical,
                'exchange_pre_close': actual_pre_close, 'price_gap': gap,
                'open': series[ex_date]['open'], 'close': series[ex_date]['close'],
                'last_trade_before': (before[-1]['date'].isoformat()
                                      if before else ''),
                'last_trade_before_price': (before[-1]['price'] if before else ''),
                'first_trade_after': (after[0]['date'].isoformat() if after else ''),
                'first_trade_after_price': (after[0]['price'] if after else ''),
            })
    with open(out_dir / 'ex_rights_price_check.csv', 'w', encoding='utf-8', newline='') as fh:
        w = csv.DictWriter(fh, fieldnames=list(price_rows[0]) if price_rows else ['code'])
        w.writeheader()
        for row in price_rows:
            w.writerow(row)

    # ---------------- 尾部净值与汇总 ----------------
    final_engine = curve_engine[-1][1]
    final_manual = man_curve[-1][1]
    equity_diff = abs(final_engine - final_manual)
    max_price_gap = max((r['price_gap'] for r in price_rows), default=0.0)

    trading_days = len([d for d, _eq in man_curve if start <= d <= end])
    summary = {
        'spec': str(spec_path.relative_to(ROOT)),
        'codes': codes,
        'period': {'start': start.isoformat(), 'end': end.isoformat(),
                   'trading_days': trading_days},
        'engine': {
            'trades': len(trades),
            'corporate_actions': len(ca_engine),
            'final_equity': final_engine,
            'dividend_cash_gross_total': result.get('dividend_cash_gross_total'),
            'dividend_tax_total': result.get('dividend_tax_total'),
            'dividend_cash_total': result.get('dividend_cash_total'),
            'rebalance_days': len(path),
            'skipped': skipped,
            'contract_violations': violations,
            'engine_seconds': round(seconds, 2),
        },
        'manual': {
            'trades': len(man_trades),
            'corporate_actions': len(man_ca),
            'final_equity': final_manual,
            'final_cash': man_cash,
            'final_positions': man_pos,
            'dividend_cash_gross_total': sum(
                r['cash_dividend_gross'] for r in man_ca),
            'dividend_tax_total': sum(r['dividend_tax'] for r in man_ca),
            'dividend_cash_total': sum(r['cash_dividend'] for r in man_ca),
        },
        'trades_reconcile': {
            'checked': len(keys), 'mismatched': trade_bad,
            'max_price_diff': max_price, 'max_shares_diff': max_shares,
            'max_cost_diff': max_cost, 'max_capital_diff': max_cap,
        },
        'corporate_actions_reconcile': {
            'checked': len(ca_keys), 'mismatched': ca_bad,
            'max_cash_dividend_gross_diff': max_gross,
            'max_dividend_tax_diff': max_tax,
            'max_cash_dividend_diff': max_div,
            'rights_events': rights_events,
            'rights_full_subscription': full_subscription,
            'rights_partial_subscription': partial_subscription,
            'max_rights_cost_diff': max_rights_cost,
        },
        'ex_rights_price_check': {
            'events': len(price_rows), 'max_theoretical_vs_exchange_gap': max_price_gap,
        },
        'final_equity_diff': equity_diff,
        'verdict': ('PASS' if trade_bad == 0 and ca_bad == 0 and equity_diff <= 0.01
                    and max_gross <= 0.01 and max_tax <= 0.01
                    and trading_days >= 250 else 'FAIL'),
    }
    (out_dir / 'summary.json').write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')

    print(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
    return 0 if summary['verdict'] == 'PASS' else 1


if __name__ == '__main__':
    raise SystemExit(main())
