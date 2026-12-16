#!/usr/bin/env python3
"""纸面前向记录结算：对 forward/signals.csv 中 status=pending 且 T+2 已收盘的样本回填。

口径：open_hfq[T+1] 买入、close_hfq[T+2] 卖出、扣 16.5bp；hit2 = 净收益 ≥2%。
T+1 停牌或一字涨停（high==low 且涨幅≥4.8%）记为 skip 并写原因。只记录，不交易。
用法：python settle.py
"""
from __future__ import annotations

import csv
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(r'e:\code\python\quant')
DATA = ROOT / 'data' / 'local_store'
BASE = Path(__file__).resolve().parent
CSV = BASE / 'forward' / 'signals.csv'
COST = 0.00165
COLS = ['signal_date', 'ts_code', 'close_T', 'vol20', 'rs20', 'pct', 'planned_amount',
        'status', 'entry_open', 'exit_close', 'net_ret', 'hit2', 'reason']


def load_calendar():
    cal = (pl.read_parquet(DATA / 'quotes' / 'index' / 'sh' / '000300.SH.parquet', columns=['date'])
           .filter(pl.col('date') >= pl.date(2009, 1, 1))['date']
           .to_numpy().astype('datetime64[D]'))
    return np.unique(cal)


def load_quote(code):
    fs = list((DATA / 'quotes' / 'stock').glob(f'*/{code}.parquet'))
    if not fs:
        return None
    return pl.read_parquet(fs[0], columns=['date', 'open', 'high', 'low', 'close', 'pct_chg', 'hfq_factor']).sort('date')


def main() -> int:
    if not CSV.exists():
        print(f'[空转] {CSV} 不存在，无待结算样本')
        return 0
    with CSV.open('r', encoding='utf-8', newline='') as fh:
        rows = list(csv.DictReader(fh))
    cal = load_calendar()
    n_settled = n_skip = n_pending = 0
    for r in rows:
        if r.get('status') != 'pending':
            continue
        day = r['signal_date']
        T = np.datetime64(day, 'D')
        pos = int(np.searchsorted(cal, T))
        if pos >= len(cal) or cal[pos] != T:
            r['status'] = 'skip'; r['reason'] = 'T 非交易日'; n_skip += 1; continue
        if pos + 2 >= len(cal):
            n_pending += 1; continue
        t1, t2 = cal[pos + 1], cal[pos + 2]
        q = load_quote(r['ts_code'])
        if q is None:
            r['status'] = 'skip'; r['reason'] = '无行情文件'; n_skip += 1; continue
        d = q['date'].to_numpy().astype('datetime64[D]')
        i1 = np.flatnonzero(d == t1)
        i2 = np.flatnonzero(d == t2)
        if i1.size == 0:
            r['status'] = 'skip'; r['reason'] = f'{t1} 停牌'; n_skip += 1; continue
        i1 = int(i1[0])
        fac = float(q['hfq_factor'][i1])
        o1 = float(q['open'][i1]) * fac
        if float(q['high'][i1]) == float(q['low'][i1]) and float(q['pct_chg'][i1]) >= 4.8:
            r['status'] = 'skip'; r['reason'] = f'{t1} 一字涨停，无法买入'; n_skip += 1; continue
        if i2.size == 0:
            r['status'] = 'skip'; r['reason'] = f'{t2} 停牌，无法卖出'; n_skip += 1; continue
        i2 = int(i2[0])
        c2 = float(q['close'][i2]) * float(q['hfq_factor'][i2])
        if not (o1 > 0 and c2 > 0):
            r['status'] = 'skip'; r['reason'] = '价格缺失'; n_skip += 1; continue
        net = c2 / o1 - 1.0 - COST
        r['entry_open'] = round(o1, 4)
        r['exit_close'] = round(c2, 4)
        r['net_ret'] = round(net, 6)
        r['hit2'] = '1' if net >= 0.02 else '0'
        r['status'] = 'settled'; r['reason'] = ''
        n_settled += 1
    with CSV.open('w', encoding='utf-8', newline='') as fh:
        w = csv.DictWriter(fh, fieldnames=COLS)
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, '') for k in COLS})
    print(f'[结算] settled={n_settled} skip={n_skip} 仍pending={n_pending} 总行数={len(rows)}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
