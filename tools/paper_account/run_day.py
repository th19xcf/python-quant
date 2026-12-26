#!/usr/bin/env python3
"""纸上交易前向记录层 · 日频入口（切片 A）。

一天一次、单向推进：读 ``reports/advice/daily/{YYYYMMDD}.json`` 的 tier 目标
→ 派生订单（复用 ``tools.live_order_reconcile.derive_orders``）→ T+1 开盘
撮合（涨跌停不可成交、停牌顺延、整手、16.5bp 往返）→ T+1 收盘估值入账。

用法::

    python tools/paper_account/run_day.py --date 2026-11-16 --tier mid
    python tools/paper_account/run_day.py --mode settle --date 2026-11-17 \\
        --actual live/paper/paper_mid/actual_20261117.csv

``--mode settle`` 只把券商回报整理成的 ``actual_{date}.csv``（列：ts_code,
side, shares, price[, fee][, time]）与 paper 成交逐笔对账，按固定六类偏差
（not_filled / partial / price_slip / manual_override / no_quote / timing）
记 ``diff_class``，不写 ``ledger`` 以外的任何目录。
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
from datetime import date as _date
from datetime import timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.utils.idempotency import write_csv_if_changed  # noqa: E402
from src.utils.run_state import RunState  # noqa: E402
from tools.live_order_reconcile import derive_orders  # noqa: E402
from tools.paper_account import ledger, matching  # noqa: E402
from tools.paper_account.matching import SpecError  # noqa: E402

ADVICE_DIR = ROOT / 'reports' / 'advice' / 'daily'
STORE_ROOT = ROOT / 'data' / 'local_store'
LEDGER_ROOT = ROOT / 'live' / 'paper'
ACCOUNT_ID = 'paper_mid'
TIER = 'mid'
CAPITAL = matching.INITIAL_CAPITAL

TARGET_COLUMNS = ['account_id', 'signal_date', 'tier', 'ts_code',
                  'target_weight', 'target_shares', 'ref_price']
ORDER_COLUMNS = ['signal_date', 'ts_code', 'side', 'shares']
FILL_COLUMNS = ['trade_date', 'ts_code', 'side', 'shares', 'price', 'fee',
                'slip', 'notional', 'status', 'reason']
RECON_COLUMNS = ['ts_code', 'side', 'paper_shares', 'real_shares',
                 'paper_price', 'real_price', 'price_bp', 'fee_diff',
                 'match', 'diff_class']
#: 偏差固定枚举，不新增（口径见 ``规则卡.md`` 第 6 节）
DIFF_CLASSES = ('not_filled', 'partial', 'price_slip', 'manual_override',
                'no_quote', 'timing')
OPEN_TIMES = {'', 'open', 't_open', '0930', '093000', '09:30', '09:30:00'}


def _norm(day: str) -> str:
    text = str(day).strip()
    if len(text) == 8 and text.isdigit():
        return f'{text[:4]}-{text[4:6]}-{text[6:]}'
    try:
        return _date.fromisoformat(text).isoformat()
    except ValueError as exc:
        raise SpecError(f'日期格式无法识别：{day!r}（须 YYYY-MM-DD 或 YYYYMMDD）') from exc


def load_advice(path: Path) -> dict[str, Any]:
    """读目标持仓 json；缺文件 / 缺 tiers / 缺 tier / 无 items 一律抛错点名。"""
    if not path.is_file():
        raise SpecError(f'缺目标持仓文件：{path}')
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except json.JSONDecodeError as exc:
        raise SpecError(f'目标持仓文件不是合法 JSON：{path}（{exc}）') from exc
    if not payload.get('tiers'):
        raise SpecError(f'{path} 缺 tiers 字段（目标持仓不可用）')
    return payload


def build_targets(advice: Mapping[str, Any], tier: str, capital: float,
                  *, account_id: str = ACCOUNT_ID) -> dict[str, Any]:
    """advice 的 ``target_weight_pct`` → 目标股数（100 股整手向下取整）。

    缺 ``ts_code`` / ``target_weight_pct`` / 非零权重缺 ``ref_price`` 时抛
    :class:`SpecError`；权重合计 > 1 视为口径错误（现金约束无法满足）。
    """
    tiers = advice.get('tiers') or []
    block = next((t for t in tiers if t.get('tier') == tier), None)
    if block is None:
        available = [str(t.get('tier')) for t in tiers]
        raise SpecError(f'{tier} 不在目标持仓的 tier 列表（可用：{available}）')
    items = block.get('items') or []
    if not items:
        raise SpecError(f'{tier} 的 items 为空，无法生成目标持仓')
    signal_date = str(advice.get('trade_date') or advice.get('signal_date') or '')
    if not signal_date:
        raise SpecError('目标持仓缺 trade_date / signal_date，无法定位决策日')

    weights: dict[str, float] = {}
    prices: dict[str, float] = {}
    for item in items:
        code = str(item.get('ts_code') or '').strip()
        if not code:
            raise SpecError(f'{signal_date} 目标持仓存在空 ts_code 行')
        if item.get('target_weight_pct') is None:
            raise SpecError(f'{signal_date} {code} 缺字段 target_weight_pct')
        weights[code] = float(item['target_weight_pct']) / 100.0
        px = item.get('ref_price')
        if weights[code] > 0:
            if px is None or float(px) <= 0:
                raise SpecError(f'{signal_date} {code} 非零权重但 ref_price 缺失/非正：{px!r}')
            prices[code] = float(px)
    total = sum(weights.values())
    if total > 1.0 + 1e-9:
        raise SpecError(f'{signal_date} 目标权重合计 {total:.6f} > 1，'
                        f'超出单账户现金约束（拒绝静默缩量）')

    signals = [{'date': signal_date, 'ts_code': code, 'weight': weight,
                'sleeve': tier} for code, weight in sorted(weights.items())]
    try:
        orders = derive_orders(signals, capital=capital,
                               price_of=lambda c, d: prices.get(c),
                               lot_size=matching.LOT_SIZE)
    except ValueError as exc:  # derive_orders 的缺价保护，统一折算为 SpecError
        raise SpecError(str(exc)) from exc
    rows = [{'account_id': account_id, 'signal_date': signal_date, 'tier': tier,
             'ts_code': o['ts_code'], 'target_weight': o['target_weight'],
             'target_shares': o['target_shares'],
             'ref_price': o['model_price']} for o in orders]
    return {'signal_date': signal_date, 'rows': rows}


def derive_day_orders(targets: Iterable[Mapping[str, Any]],
                      positions: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """目标股数与当前持仓之差 → 买卖订单（先卖后买，同日资金可复用）。"""
    target = {str(r['ts_code']): int(r['target_shares']) for r in targets}
    held = {str(p['ts_code']): int(p['shares']) for p in positions}
    orders: list[dict[str, Any]] = []
    for code in sorted(set(target) | set(held)):
        delta = target.get(code, 0) - held.get(code, 0)
        if delta > 0:
            orders.append({'ts_code': code, 'side': 'buy', 'shares': delta})
        elif delta < 0:
            orders.append({'ts_code': code, 'side': 'sell', 'shares': -delta})
    orders.sort(key=lambda o: (o['side'] != 'sell', o['ts_code']))
    return orders


def next_trade_day(store_root: str | Path, day: str) -> str:
    """``day`` 之后第一个交易日（权威日历）；40 天内无交易日即抛错。"""
    from src.data.trading_calendar import get_calendar

    anchor = _date.fromisoformat(day)
    calendar = get_calendar(store_root)
    sessions = calendar.between(anchor + timedelta(days=1),
                                anchor + timedelta(days=40))
    if not sessions:
        raise SpecError(f'{day} 之后 40 天内无交易日（日历覆盖至 '
                        f'{calendar.coverage_end}），拒绝空跑')
    return sessions[0].isoformat()


def load_markets(store_root: str | Path, codes: Iterable[str],
                 day: str) -> dict[str, dict[str, Any]]:
    markets: dict[str, dict[str, Any]] = {}
    for code in sorted(set(codes)):
        bar = matching.load_bar(store_root, code, day)
        limit = matching.load_limit_status(store_root, code, day)
        markets[code] = {'date': day, 'open': bar['open'], 'close': bar['close'],
                         'limit': limit}
    return markets


def load_pending(root: str | Path, account_id: str) -> list[dict[str, Any]]:
    path = ledger.account_dir(root, account_id) / 'pending.json'
    if not path.is_file():
        return []
    payload = json.loads(path.read_text(encoding='utf-8'))
    return [dict(row) for row in payload.get('orders', [])]


def run_day(day: str, *, tier: str = TIER, account_id: str = ACCOUNT_ID,
            advice_dir: str | Path = ADVICE_DIR,
            store_root: str | Path = STORE_ROOT, root: str | Path = LEDGER_ROOT,
            capital: float = CAPITAL) -> dict[str, Any]:
    """跑一天：T 收盘目标 → T+1 开盘成交 → T+1 收盘估值入账（按日幂等）。"""
    signal_date = _norm(day)
    advice_path = Path(advice_dir) / f"{signal_date.replace('-', '')}.json"
    advice = load_advice(advice_path)
    targets = build_targets(advice, tier, capital, account_id=account_id)

    book = ledger.load_positions(root, account_id)
    nav = ledger.load_nav(root, account_id)
    cash = float(nav['cash'].iloc[-1]) if len(nav) else capital
    prev_equity = float(nav['equity'].iloc[-1]) if len(nav) else capital

    state_path = ledger.account_dir(root, account_id) / 'run_state.json'
    state = RunState.load(state_path, subject=f'paper:{account_id}')
    orders = derive_day_orders(targets['rows'], book)
    pending = load_pending(root, account_id)
    if not pending:
        # 崩溃恢复：pending.json 尚未落盘时，退回状态文件里的队列（TODO-0080）
        pending = state.pending_rows()
    orders = _merge_orders(orders, pending)

    fill_date = next_trade_day(store_root, signal_date)
    codes = sorted({o['ts_code'] for o in orders} | {p['ts_code'] for p in book})
    markets = load_markets(store_root, codes, fill_date)
    fills = matching.match_orders(orders, markets)
    closes = {code: markets[code]['close'] for code in codes}

    applied = ledger.apply_fills(book, cash, fills, closes,
                                 account_id=account_id, trade_date=fill_date)
    nav_row = ledger.nav_row(fill_date, applied['cash'], applied['mv'],
                             applied['traded'], prev_equity,
                             len(applied['positions']))
    manifest = ledger.write_ledger(
        root, account_id, fill_date, applied['positions'], nav_row,
        engine_version=matching.ENGINE_VERSION,
        input_digest={'advice': _rel(advice_path),
                      'advice_sha256': _sha256(advice_path),
                      'signal_date': signal_date},
        expected_days=len(nav) + 1)

    base = ledger.account_dir(root, account_id)
    _write_json(base / f'targets_{signal_date.replace("-", "")}.json',
                {'account_id': account_id, 'signal_date': signal_date,
                 'tier': tier, 'rows': targets['rows']})
    _write_csv(base / f'orders_{signal_date.replace("-", "")}.csv',
               [{'signal_date': signal_date, **o} for o in orders], ORDER_COLUMNS)
    _write_csv(base / f'fills_{fill_date.replace("-", "")}.csv', fills, FILL_COLUMNS)
    carry = matching.carry_orders(fills)
    _write_json(base / 'pending.json', {'signal_date': signal_date,
                                        'next_trade_date': fill_date,
                                        'orders': carry})
    state.mark_step(f'day:{fill_date}', detail={
        'orders': len(orders),
        'filled': sum(f['status'] == 'filled' for f in fills)})
    state.set_pending(carry)
    return {
        'signal_date': signal_date, 'fill_date': fill_date,
        'orders': len(orders), 'filled': sum(f['status'] == 'filled' for f in fills),
        'carried': len(carry), 'equity': nav_row['equity'],
        'ret_d': nav_row['ret_d'], 'nav_rows': manifest['coverage']['actual_days'],
        'manifest': _rel(base / 'manifest.json'),
    }


def classify_reconciliation(paper_fills: Iterable[Mapping[str, Any]],
                            actual_rows: Iterable[Mapping[str, Any]],
                            *, slip_bp: float = 20.0) -> list[dict[str, Any]]:
    """paper 成交与外部真实成交逐笔对账，按固定六类归因。

    判定优先序：``no_quote`` → ``manual_override`` → ``not_filled`` →
    ``partial`` → ``timing`` → ``price_slip`` → 一致。
    """
    paper = {(str(f['ts_code']), str(f['side'])): f
             for f in paper_fills if f.get('status') == 'filled'}
    actual: dict[tuple[str, str], Mapping[str, Any]] = {}
    for row in actual_rows:
        side = str(row['side']).strip().lower()
        if side not in matching.SIDES:
            raise SpecError(f"实际成交 side 非法：{row['side']!r}（只允许 buy/sell）")
        actual[(str(row['ts_code']), side)] = row

    rows: list[dict[str, Any]] = []
    for key in sorted(set(paper) | set(actual)):
        p = paper.get(key)
        a = actual.get(key)
        paper_shares = int(p['shares']) if p else ''
        paper_price = float(p['price']) if p else ''
        real_shares = _as_int(a.get('shares')) if a else ''
        real_price = _as_float(a.get('price')) if a else ''
        price_bp: float | str = ''
        fee_diff: float | str = ''
        match = False
        cls = ''
        if p is None:
            cls = 'manual_override'
        elif a is None:
            cls = 'not_filled'
        elif real_price is None or real_price <= 0:
            cls = 'no_quote'
        else:
            price_bp = round((real_price / float(p['price']) - 1.0) * 1e4, 2)
            paper_fee = float(p.get('fee') or 0.0) + float(p.get('slip') or 0.0)
            real_fee = _as_float(a.get('fee'))
            fee_diff = (round(real_fee - paper_fee, 2) if real_fee is not None else '')
            if real_shares != int(p['shares']):
                cls = 'partial'
            elif str(a.get('time') or '').strip().lower() not in OPEN_TIMES:
                cls = 'timing'
            elif abs(price_bp) > slip_bp:
                cls = 'price_slip'
            else:
                match = True
        rows.append({'ts_code': key[0], 'side': key[1],
                     'paper_shares': paper_shares, 'real_shares': real_shares,
                     'paper_price': paper_price, 'real_price': real_price,
                     'price_bp': price_bp, 'fee_diff': fee_diff,
                     'match': match, 'diff_class': cls})
    return rows


def settle(fill_date: str, actual_path: str | Path, *,
           account_id: str = ACCOUNT_ID, root: str | Path = LEDGER_ROOT,
           slip_bp: float = 20.0) -> dict[str, Any]:
    """``--mode settle``：回填真实成交并出对账表（不写账本、不改历史）。"""
    day = _norm(fill_date)
    base = ledger.account_dir(root, account_id)
    fills_path = base / f'fills_{day.replace("-", "")}.csv'
    if not fills_path.is_file():
        raise SpecError(f'缺 {day} 的 paper 成交文件：{fills_path}')
    actual_file = Path(actual_path)
    if not actual_file.is_file():
        raise SpecError(f'缺实际成交文件：{actual_file}')
    paper_rows, _ = _read_csv(fills_path)
    actual_rows, actual_cols = _read_csv(actual_file)
    required = {'ts_code', 'side', 'shares', 'price'}
    missing = sorted(required - set(actual_cols))
    if missing:
        raise SpecError(f'实际成交文件缺必需列：{missing}（{actual_file}）')
    rows = classify_reconciliation(paper_rows, actual_rows, slip_bp=slip_bp)
    out = base / f'reconciliation_{day.replace("-", "")}.csv'
    _write_csv(out, rows, RECON_COLUMNS)
    counts = {cls: sum(1 for r in rows if r['diff_class'] == cls)
              for cls in DIFF_CLASSES}
    return {'fill_date': day, 'rows': len(rows),
            'matched': sum(1 for r in rows if r['match']),
            'deviations': {k: v for k, v in counts.items() if v},
            'reconciliation': _rel(out)}


def _merge_orders(orders: list[dict[str, Any]],
                  pending: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """本日新订单与上一日顺延队列合并：同标的同方向股数相加。"""
    merged: dict[tuple[str, str], int] = {}
    for order in list(orders) + [dict(p) for p in pending]:
        key = (str(order['ts_code']), str(order['side']))
        merged[key] = merged.get(key, 0) + int(order['shares'])
    out = [{'ts_code': code, 'side': side, 'shares': shares}
           for (code, side), shares in sorted(merged.items()) if shares > 0]
    out.sort(key=lambda o: (o['side'] != 'sell', o['ts_code']))
    return out


def _read_csv(path: Path) -> tuple[list[dict[str, Any]], list[str]]:
    with path.open(encoding='utf-8', newline='') as handle:
        reader = csv.DictReader(handle)
        rows = [dict(row) for row in reader]
        return rows, list(reader.fieldnames or [])


def _write_csv(path: Path, rows: Iterable[Mapping[str, Any]],
               columns: list[str]) -> None:
    """整行去重后写 CSV；内容未变即跳过（同日重跑不产生重复行，见 TODO-0079）。"""
    write_csv_if_changed(path, rows, columns)


def _write_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + '\n',
                    encoding='utf-8')


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b''):
            digest.update(chunk)
    return digest.hexdigest()


def _as_int(value: Any) -> int | None:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def _as_float(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _rel(path: Path) -> str:
    try:
        return Path(path).relative_to(ROOT).as_posix()
    except ValueError:
        return Path(path).as_posix()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='纸上交易前向记录层 · 日频入口（切片 A）')
    parser.add_argument('--mode', choices=['run', 'settle'], default='run')
    parser.add_argument('--date', required=True, help='run: 决策日 T；settle: 成交日')
    parser.add_argument('--tier', default=TIER)
    parser.add_argument('--account', default=ACCOUNT_ID)
    parser.add_argument('--actual', help='settle 的实际成交 csv（ts_code,side,shares,price[,fee][,time]）')
    parser.add_argument('--advice-dir', default=str(ADVICE_DIR))
    parser.add_argument('--store', default=str(STORE_ROOT))
    parser.add_argument('--root', default=str(LEDGER_ROOT))
    parser.add_argument('--capital', type=float, default=CAPITAL)
    parser.add_argument('--slip-bp', type=float, default=20.0,
                        help='判定 price_slip 的价格偏离阈值（bp）')
    args = parser.parse_args(argv)
    try:
        if args.mode == 'settle':
            if not args.actual:
                parser.error('--mode settle 需 --actual')
            payload = settle(args.date, args.actual, account_id=args.account,
                             root=args.root, slip_bp=args.slip_bp)
        else:
            payload = run_day(args.date, tier=args.tier, account_id=args.account,
                              advice_dir=args.advice_dir, store_root=args.store,
                              root=args.root, capital=args.capital)
    except SpecError as exc:
        print(f'[SpecError] {exc}')
        return 2
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    from src.utils.fail_closed import fail_closed_main

    raise SystemExit(fail_closed_main(main))
