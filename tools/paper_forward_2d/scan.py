#!/usr/bin/env python3
"""纸面前向记录：给定交易日 T，输出/记录当日拐点信号。只读 data/local_store，不写行情数据。

用法：
  python scan.py 2026-11-20                  # 只打印
  python scan.py --date 2026-11-20 --append  # 追加写入 forward/signals.csv

口径见同目录 规则卡.md：T 日收盘出信号（3 日累计≥5% 事件），事件池内 vol20≥0.03944
且 rs20≤0.06249 的组合命中，按 vol20 降序最多 40 只；T+1 开盘买、T+2 收盘卖。
本工具只记录，不交易、不下单。
"""
from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl

ROOT = Path(r'e:\code\python\quant')
DATA = ROOT / 'data' / 'local_store'
BASE = Path(__file__).resolve().parent
FWD = BASE / 'forward'
OUT = FWD / 'signals.csv'
SIG_START = np.datetime64('2010-01-01')
MIN_LISTED = 60
C1, C2 = 0.03943660110235214, 0.0624915286898613
MAX_NAMES = 40
AMT = 25000.0
ST_LOOKBACK = 25
EVENT_MIN = 20
COLS = ['signal_date', 'ts_code', 'close_T', 'vol20', 'rs20', 'pct', 'planned_amount',
        'status', 'entry_open', 'exit_close', 'net_ret', 'hit2', 'reason']


def d2i(x):
    return int(np.datetime64(x).astype('datetime64[D]').astype('int64'))


def load_calendar():
    cal = (pl.read_parquet(DATA / 'quotes' / 'index' / 'sh' / '000300.SH.parquet', columns=['date'])
           .filter(pl.col('date') >= pl.date(2009, 1, 1))['date']
           .to_numpy().astype('datetime64[D]'))
    return np.unique(cal)


def load_st():
    st = pl.read_parquet(DATA / 'meta' / 'st' / 'st_intervals.parquet',
                         columns=['ts_code', 'start_date', 'end_date'])
    out = {}
    for code, s, e in zip(st['ts_code'].to_list(), st['start_date'].to_list(), st['end_date'].to_list()):
        out.setdefault(code, []).append((d2i(s), d2i(e) if e is not None else 10**9))
    return out


def load_listing():
    li = (pl.read_parquet(DATA / 'meta' / 'universe' / 'listing_intervals.parquet')
          .filter(pl.col('data_type') == 'stock').to_dicts())
    return {r['ts_code']: (r['first_trade_date'], r['last_trade_date']) for r in li}


def load_industry():
    ip = (pl.scan_parquet(DATA / 'factors' / 'factor_panel.parquet')
          .select(['ts_code', 'industry_l1']).drop_nulls().unique().collect())
    ip = ip.group_by('ts_code').agg(pl.col('industry_l1').last())
    return {r['ts_code']: r['industry_l1'] for r in ip.to_dicts()}


def scan_day(day: str):
    """返回 (状态, 行列表, 说明)；状态 ∈ {non_trading, skip, ok}。"""
    T = np.datetime64(day, 'D')
    cal = load_calendar()
    cal_i32 = cal.astype('int32')
    if not np.any(cal == T):
        return 'non_trading', [], f'{day} 不是交易日'
    st_map = load_st()
    listing = load_listing()
    ind_map = load_industry()
    rows = []
    for f in sorted((DATA / 'quotes' / 'stock').glob('*/*.parquet')):
        code = f.stem
        try:
            df = pl.read_parquet(f, columns=['date', 'open', 'high', 'low', 'close',
                                             'pct_chg', 'hfq_factor']).sort('date')
        except (OSError, pl.exceptions.PolarsError):
            continue
        dd = df['date'].to_numpy().astype('datetime64[D]')
        m = dd <= T
        if not m.any():
            continue
        dd = dd[m]
        if dd.size < MIN_LISTED + 1:
            continue
        fac = df['hfq_factor'].to_numpy().astype(float)[m]
        o = df['open'].to_numpy().astype(float)[m] * fac
        c = df['close'].to_numpy().astype(float)[m] * fac
        hi = df['high'].to_numpy().astype(float)[m] * fac
        lo = df['low'].to_numpy().astype(float)[m] * fac
        pct = df['pct_chg'].to_numpy().astype(float)[m]
        rawc = df['close'].to_numpy().astype(float)[m]
        di = dd.astype('int32')
        pos = np.searchsorted(cal_i32, di)
        posc = np.clip(pos, 0, len(cal_i32) - 1)
        on = (pos < len(cal_i32)) & (cal_i32[posc] == di)
        if not on[-1]:
            continue  # T 日停牌
        fd, ltd = listing.get(code, (None, None))
        if ltd is not None:
            ltd_i = d2i(ltd)
            if ltd_i > d2i(T) and (ltd_i - d2i(T)) <= 45:
                continue  # 退市整理期代理
        dp = pos.astype(np.int32)
        n = dd.size
        w0 = di[max(0, n - ST_LOOKBACK)]
        st_win = 0
        for (si, ei) in st_map.get(code, []):
            if si <= di[-1] and ei >= w0:
                st_win = 1
                break
        eligible = (dd[-1] >= SIG_START) and (n >= MIN_LISTED) and (st_win == 0)
        if not eligible:
            continue
        r = np.full(n, np.nan)
        adj = (dp[1:] - dp[:-1]) == 1
        r[1:] = np.where(adj & (c[:-1] > 0), c[1:] / np.maximum(c[:-1], 1e-9) - 1.0, np.nan)
        if n < 22 or not np.all(np.isfinite(r[-20:])):
            continue
        vol20 = float(pd.Series(r[-20:]).std(ddof=1))
        if not np.isfinite(vol20):
            continue
        past20 = np.nan
        if dp[-1] - dp[-21] == 20:
            past20 = float(c[-1] / np.maximum(c[-21], 1e-9) - 1.0)
        up3 = (c[-1] > c[-2]) and (c[-2] > c[-3]) and (c[-3] > c[-4])
        gap3 = (dp[-1] - dp[-4]) == 3
        cum3 = float(c[-1] / np.maximum(c[-4], 1e-9) - 1.0)
        ev = bool(up3 and gap3 and cum3 >= 0.05)
        rows.append({'ts_code': code, 'close': float(rawc[-1]), 'vol20': vol20,
                     'past20': past20, 'ind': ind_map.get(code), 'event': ev})

    df = pd.DataFrame(rows)
    df = df[np.isfinite(df['past20']) & df['ind'].notna()].copy()
    ind_mean = df.groupby('ind')['past20'].mean()
    df['rs20'] = df['past20'] - df['ind'].map(ind_mean)
    df = df[np.isfinite(df['rs20'])]
    nev = int(df['event'].sum())
    if nev < EVENT_MIN:
        return 'skip', [], f'事件池 {nev} 只 < {EVENT_MIN}'
    ev = df[df['event']].copy()
    ev['vol_pct'] = ev['vol20'].rank(pct=True)
    hit = ev[(ev['vol20'] >= C1) & (ev['rs20'] <= C2)].sort_values('vol20', ascending=False)
    out = []
    for _, x in hit.head(MAX_NAMES).iterrows():
        out.append({'signal_date': day, 'ts_code': x['ts_code'], 'close_T': round(x['close'], 2),
                    'vol20': round(x['vol20'], 6), 'rs20': round(x['rs20'], 6),
                    'pct': round(float(x['vol_pct']), 4), 'planned_amount': AMT})
    return 'ok', out, f'合格 {len(df)} 只，事件 {nev} 只，组合命中 {len(out)} 只'


def read_rows():
    if not OUT.exists():
        return []
    with OUT.open('r', encoding='utf-8', newline='') as fh:
        return list(csv.DictReader(fh))


def append_rows(new_rows):
    FWD.mkdir(parents=True, exist_ok=True)
    old = read_rows()
    with OUT.open('w', encoding='utf-8', newline='') as fh:
        w = csv.DictWriter(fh, fieldnames=COLS)
        w.writeheader()
        for r in old:
            w.writerow({k: r.get(k, '') for k in COLS})
        for r in new_rows:
            w.writerow({k: r.get(k, '') for k in COLS})


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('day', nargs='?')
    ap.add_argument('--date', dest='date_opt')
    ap.add_argument('--append', action='store_true')
    a = ap.parse_args(argv)
    day = a.date_opt or a.day
    if not day:
        print('用法：python scan.py --date YYYY-MM-DD [--append]')
        return 2
    status, rows, msg = scan_day(day)
    if status == 'non_trading':
        print(f'[跳过] {msg}，退出码 0')
        return 0
    print(f'[扫描] T={day} {msg}')
    if status == 'skip':
        rows = [{'signal_date': day, 'ts_code': '', 'close_T': '', 'vol20': '', 'rs20': '',
                 'pct': '', 'planned_amount': 0, 'status': f'note:{msg}'}]
    for r in rows:
        if not r.get('status'):
            r['status'] = 'pending'
        r['entry_open'] = r['exit_close'] = r['net_ret'] = r['hit2'] = r['reason'] = ''
    if not a.append:
        if status == 'ok' and rows:
            print('| ts_code | 收盘价 | vol20 | rs20 | 分位 | 计划金额 |')
            print('|---|---:|---:|---:|---:|---:|')
            for r in rows:
                print('| %s | %.2f | %.4f | %+.4f | %.3f | %.0f |'
                      % (r['ts_code'], r['close_T'], r['vol20'], r['rs20'], r['pct'], r['planned_amount']))
        print(f'[合计] {len(rows)} 行；未写文件（加 --append 追加到 forward/signals.csv）')
        return 0
    old = read_rows()
    if any(r.get('signal_date') == day for r in old):
        print(f'[已存在] {day} 已在 forward/signals.csv，跳过追加')
        return 0
    append_rows(rows)
    print(f'[追加] {len(rows)} 行 → {OUT}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
