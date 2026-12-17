#!/usr/bin/env python3
"""L8 订单文件与三方对账骨架（施工图 P2）。

不改动 ``tools/oos_forward_monthly.py``（LEGACY 冻结）与 README 规定的
前向记录七列：本工具**只读** ``work/oos_forward/records.csv``，从中派生
订单文件与对账表，落到独立目录 ``live/``。

三方对账：模型理论值（records 的目标权重）/ 实际成交（外部导入 csv）/
R4 回测值（execution_ladder 的 R4 口径，或外部导入）。

用法::

    python tools/live_order_reconcile.py --mode signal --date 2026-12-10 --capital 1000000
    python tools/live_order_reconcile.py --mode settle --date 2026-12-10 --actual <csv> --r4 <csv>
    python tools/live_order_reconcile.py --mode selfcheck
    python tools/live_order_reconcile.py --status --date 2026-12-10
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
RECORD = ROOT / 'work' / 'oos_forward' / 'records.csv'
LIVE = ROOT / 'live'
ORDERS = LIVE / 'orders'
RECON = LIVE / 'reconciliation'

ORDER_COLS = ['date', 'ts_code', 'sleeve', 'target_weight',
              'model_price', 'target_shares']
RECON_COLS = ['date', 'ts_code', 'sleeve', 'model_shares', 'actual_shares',
              'r4_shares', 'share_diff', 'match']


def load_signals(path: Path = RECORD, *, on_date: str | None = None) -> list[dict[str, Any]]:
    """只读前向记录，返回信号行（不修改源 csv）。"""
    import csv

    if not path.is_file():
        return []
    with path.open(encoding='utf-8', newline='') as f:
        rows = [dict(r) for r in csv.DictReader(f)]
    if on_date:
        rows = [r for r in rows if r.get('date') == on_date]
    # 只取目标权重非空的行（settle 回填后实际收益列有值，不影响）
    return [r for r in rows if r.get('weight') not in (None, '')]


def derive_orders(signals: list[dict[str, Any]], *, capital: float,
                  price_of: Callable[[str, str], float | None],
                  lot_size: int = 100) -> list[dict[str, Any]]:
    """从信号派生订单：目标股数按 lot 向下取整，零头留现金。

    非零权重而价格缺失（``None`` / ``<=0``）时直接抛错：缺价若是静默按 0 股
    处理，会生成伪订单并污染月度三方对账。零权重行表示目标空仓，缺价仍给
    0 股。
    """
    out: list[dict[str, Any]] = []
    for r in signals:
        code = r['ts_code']
        day = r['date']
        px = price_of(code, day)
        weight = float(r['weight'])
        if weight != 0 and (px is None or px <= 0):
            raise ValueError(
                f'{day} {code} 缺成交价（price={px!r}），拒绝生成 0 股伪订单')
        price = float(px) if px else 0.0
        shares = int((capital * weight / price) // lot_size) * lot_size if price > 0 else 0
        out.append({
            'date': day, 'ts_code': code, 'sleeve': r.get('sleeve', ''),
            'target_weight': f'{weight:.6f}', 'model_price': f'{price:.4f}',
            'target_shares': shares,
        })
    return out


def reconcile(orders: list[dict[str, Any]],
              actual: dict[tuple[str, str], int],
              r4: dict[tuple[str, str], int]) -> dict[str, Any]:
    """三方对账：模型 / 实际 / R4，逐笔比对股数，汇总撮合率与差异。"""
    rows: list[dict[str, Any]] = []
    matched = 0
    for o in orders:
        key = (o['date'], o['ts_code'])
        model = int(o['target_shares'])
        act = actual.get(key)
        back = r4.get(key)
        ok = act is not None and back is not None and act == model and back == model
        matched += 1 if ok else 0
        rows.append({
            'date': o['date'], 'ts_code': o['ts_code'], 'sleeve': o['sleeve'],
            'model_shares': model,
            'actual_shares': '' if act is None else act,
            'r4_shares': '' if back is None else back,
            'share_diff': '' if act is None else act - model,
            'match': ok,
        })
    n = len(rows)
    return {
        'rows': rows,
        'order_count': n,
        'matched': matched,
        'match_rate': (matched / n) if n else float('nan'),
        'pass': bool(n) and matched == n,  # 份额对账差异必须为 0
    }


def _write_csv(path: Path, rows: list[dict[str, Any]], cols: list[str]) -> None:
    import csv

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8', newline='') as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow({c: r.get(c, '') for c in cols})


def _read_shares(path: Path) -> dict[tuple[str, str], int]:
    import csv

    out: dict[tuple[str, str], int] = {}
    if not path.is_file():
        return out
    with path.open(encoding='utf-8', newline='') as f:
        for r in csv.DictReader(f):
            out[(r['date'], r['ts_code'])] = int(r['shares'])
    return out


def _fund_price(code: str, day: str) -> float | None:
    """生产价格来源：fund 前复权收盘（只读）。缺文件 / 缺当日行返回 ``None``。"""
    import pandas as pd

    mkt = 'sh' if code.endswith('.SH') else 'sz'
    p = ROOT / 'data' / 'local_store' / 'quotes' / 'fund' / mkt / f'{code}.parquet'
    if not p.is_file():
        return None
    df = pd.read_parquet(p)
    dcol = next((c for c in df.columns if 'date' in c.lower()), None)
    if dcol is None:
        return None
    sub = df[df[dcol].astype(str).str.startswith(day)]
    if sub.empty:
        return None
    if 'open' in sub.columns:
        return float(sub['open'].iloc[0])
    return None


def selfcheck() -> list[dict[str, Any]]:
    """离线自检：派生 + 三方对账的通过/失败分支。"""
    signals = [
        {'date': '2026-12-10', 'ts_code': '510300.SH', 'weight': '0.333333', 'sleeve': 'etf_base'},
        {'date': '2026-12-10', 'ts_code': '510880.SH', 'weight': '0.000000', 'sleeve': 'dividend'},
    ]
    px = {('510300.SH', '2026-12-10'): 4.0, ('510880.SH', '2026-12-10'): 3.0}
    orders = derive_orders(signals, capital=100_000,
                           price_of=lambda c, d: px.get((c, d), 0.0))
    model = {(o['date'], o['ts_code']): o['target_shares'] for o in orders}
    ok = reconcile(orders, model, model)
    bad = reconcile(orders, {(k): v + 100 for k, v in model.items()}, model)
    try:
        derive_orders(signals, capital=100_000, price_of=lambda c, d: 0.0)
        missing_price_rejected = False
    except ValueError:
        missing_price_rejected = True
    return [
        {'case': '订单派生按 lot 取整', 'pass': orders[0]['target_shares'] == 8300
         and orders[1]['target_shares'] == 0},
        {'case': '三方完全一致 → 通过', 'pass': ok['pass'] and ok['match_rate'] == 1.0},
        {'case': '实际与模型差 100 股 → 拒绝', 'pass': bad['pass'] is False},
        {'case': '缺价拒绝生成 0 股伪订单', 'pass': missing_price_rejected},
    ]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='L8 订单与三方对账骨架')
    ap.add_argument('--mode', choices=['signal', 'settle', 'selfcheck'], default='selfcheck')
    ap.add_argument('--status', action='store_true',
                    help='输出对账就绪状态（不编造未回填数据）')
    ap.add_argument('--date', help='决策日 YYYY-MM-DD')
    ap.add_argument('--capital', type=float, default=1_000_000.0)
    ap.add_argument('--actual', help='实际成交 csv（列：date,ts_code,shares）')
    ap.add_argument('--r4', help='R4 回测 csv（列：date,ts_code,shares）')
    ap.add_argument('--json', action='store_true')
    args = ap.parse_args(argv)

    if args.status:
        signals = load_signals(on_date=args.date) if args.date else load_signals()
        import csv as _csv
        filled = 0
        if RECORD.is_file():
            with RECORD.open(encoding='utf-8', newline='') as f:
                filled = sum(1 for r in _csv.DictReader(f) if r.get('actual_return'))
        order_file = (ORDERS / f'{args.date}.csv') if args.date else None
        report = {
            'schema': 'l8-reconcile-status-v1',
            'state': 'awaiting_settlement' if filled == 0 else 'ready',
            'date': args.date,
            'signals': len(signals),
            'filled_actual_rows': filled,
            'order_file': str(order_file) if order_file and order_file.is_file() else None,
            'backfill_policy': 'README: 次月末回填 actual_return/benchmark_return/diff；'
                               '只允许回填收益列，不得改 date/ts_code/weight/sleeve。',
            'settle_requires': ['--actual <实际成交csv: date,ts_code,shares>',
                                '--r4 <R4回测csv: date,ts_code,shares>'],
            'note': '未回填真实收益/实际成交前，不做三方对账、不编造份额与收益数字。',
        }
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0

    if args.mode == 'selfcheck':
        rows = selfcheck()
        ok = all(r['pass'] for r in rows)
        if args.json:
            print(json.dumps({'all_pass': ok, 'checks': rows}, ensure_ascii=False, indent=2))
        else:
            for r in rows:
                print(f"[{'OK' if r['pass'] else 'FAIL'}] {r['case']}")
        return 0 if ok else 1

    if not args.date:
        ap.error('--signal/--settle 需 --date')

    signals = load_signals(on_date=args.date)
    if not signals:
        print(f'[warn] {args.date} 无信号行')
        return 1

    if args.mode == 'signal':
        try:
            orders = derive_orders(signals, capital=args.capital, price_of=_fund_price)
        except ValueError as exc:
            print(f'[error] {exc}')
            return 1
        _write_csv(ORDERS / f'{args.date}.csv', orders, ORDER_COLS)
        print(f'[signal] {args.date} 派生 {len(orders)} 笔订单 → {ORDERS / (args.date + ".csv")}')
        return 0

    # settle：需要实际与 R4 两侧
    if not args.actual or not args.r4:
        ap.error('--settle 需 --actual 与 --r4')
    try:
        orders = derive_orders(signals, capital=args.capital, price_of=_fund_price)
    except ValueError as exc:
        print(f'[error] {exc}')
        return 1
    result = reconcile(orders, _read_shares(Path(args.actual)), _read_shares(Path(args.r4)))
    _write_csv(RECON / f'{args.date}.csv', result['rows'], RECON_COLS)
    print(f'[settle] {args.date} 对账 {result["order_count"]} 笔，'
          f'匹配 {result["matched"]}，撮合率 {result["match_rate"]:.2%}，'
          f'判定 {"PASS" if result["pass"] else "FAIL"}')
    return 0 if result['pass'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
