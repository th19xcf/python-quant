# ruff: noqa: T201
"""13 个弱证据分红键的公告取证（巨潮 stock_dividend_cninfo）。

只读取证：不写 data/local_store，不改任何正式表。
输入：docs/evidence/20261217/分红金额冲突44行.csv 中 final_verdict=成品正确(主仓总额倒算一致) 的 13 键。
输出：work/dividend13_cninfo/raw_<symbol>.csv + matched.csv（同名键全部候选行）。
约束：单连接串行、相邻代码节流 3s；遇 403/429/限流立即停止并记录，不重试加压。
"""
from __future__ import annotations

import csv
import time
from pathlib import Path

ROOT = Path(r'E:\code\python\quant')
SRC = ROOT / 'docs' / 'evidence' / '20261217' / '分红金额冲突44行.csv'
OUT = ROOT / 'work' / 'dividend13_cninfo'
WEAK = '成品正确(主仓总额倒算一致)'
RATE_HINTS = ('403', '429', '频率', '限流', '频繁', 'too many', 'block', 'forbidden')
CNINFO_EMPTY_KEYS = {'实施方案公告日期', '派息比例', '送股比例', '转增比例'}


def _col(df, *keys):
    for c in df.columns:
        if any(k in c for k in keys):
            return c
    return None


def _f(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def fetch(symbol: str):
    import akshare as ak  # noqa: PLC0415

    try:
        df = ak.stock_dividend_cninfo(symbol=symbol)
    except KeyError as exc:
        if CNINFO_EMPTY_KEYS & {str(exc).strip("'\"")}:
            return 'empty', None, ''
        return 'error', None, f'cninfo KeyError: {exc}'
    except Exception as exc:  # noqa: BLE001 - 源端异常类型不稳定
        return 'error', None, f'cninfo {type(exc).__name__}: {exc}'
    if df is None or len(df) == 0:
        return 'empty', None, ''
    return 'rows', df, ''


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    keys = [r for r in csv.DictReader(SRC.open(encoding='utf-8')) if r['final_verdict'] == WEAK]
    syms = sorted({r['symbol'] for r in keys})
    frames, abort, states = {}, [], {}
    for s in syms:
        state, df, err = fetch(s)
        states[s] = (state, err)
        if df is not None:
            df.to_csv(OUT / f'raw_{s}.csv', index=False, encoding='utf-8')
            frames[s] = df
        if err:
            print(f'{s}\t{state}\t{err}'[:300])
            if any(h in err for h in RATE_HINTS):
                abort.append(err[:120])
                break
        else:
            print(f'{s}\t{state}\trows={0 if df is None else len(df)}')
        time.sleep(3)

    fields = ['symbol', 'name', 'ex_date', 'cash_div_main', 'cninfo_ann_date', 'cninfo_type',
              'cninfo_cash_per10', 'cninfo_cash_per_share', 'cninfo_ex_date', 'cninfo_progress',
              'exact_ex_date', 'same_year', 'diff_per_share']
    out_rows = []
    for r in keys:
        s = r['symbol']
        df = frames.get(s)
        if df is None:
            out_rows.append({'symbol': s, 'name': r['name'], 'ex_date': r['ex_date'],
                             'cash_div_main': r['cash_div_main'],
                             'cninfo_progress': 'no_data'})
            continue
        c_ex, c_pay, c_ann = _col(df, '除权', '除息'), _col(df, '派息比例'), _col(df, '实施方案公告日期')
        c_type = _col(df, '分红类型')
        year = r['ex_date'][:4]
        cand = []
        for rec in df.to_dict('records'):
            ex = str(rec.get(c_ex) or '')[:10]
            if str(rec.get(c_ann) or '')[:4] == year or ex[:4] == year:
                cand.append((rec, ex))
        exact = [x for x in cand if x[1] == r['ex_date']]
        picked = exact or cand
        if not picked:
            out_rows.append({'symbol': s, 'name': r['name'], 'ex_date': r['ex_date'],
                             'cash_div_main': r['cash_div_main'], 'cninfo_progress': 'no_year_row'})
        for rec, ex in picked:
            per10 = _f(rec.get(c_pay))
            per = per10 / 10.0 if per10 is not None else None
            main = _f(r['cash_div_main'])
            diff = round(per - main, 6) if per is not None and main is not None else None
            out_rows.append({
                'symbol': s, 'name': r['name'], 'ex_date': r['ex_date'],
                'cash_div_main': r['cash_div_main'],
                'cninfo_ann_date': str(rec.get(c_ann) or '')[:10],
                'cninfo_type': rec.get(c_type), 'cninfo_cash_per10': per10,
                'cninfo_cash_per_share': per, 'cninfo_ex_date': ex,
                'cninfo_progress': 'rows', 'exact_ex_date': ex == r['ex_date'],
                'same_year': True, 'diff_per_share': diff,
            })
    with (OUT / 'matched.csv').open('w', encoding='utf-8', newline='') as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        w.writerows(out_rows)

    matched = {r['symbol'] for r in out_rows if r.get('cninfo_progress') == 'rows'}
    print(f'SUMMARY keys={len(keys)} symbols={len(syms)} cninfo_rows_sym={len(matched)} '
          f'matched_rows={sum(1 for r in out_rows if r.get("cninfo_progress") == "rows")} '
          f'abort={1 if abort else 0}')
    print('DETAIL symbol|ex_date|main|per10|per_share|exdate|ann_date|type|exact|diff')
    for r in out_rows:
        print('|'.join(str(r.get(k, '')) for k in
                       ('symbol', 'ex_date', 'cash_div_main', 'cninfo_cash_per10',
                        'cninfo_cash_per_share', 'cninfo_ex_date', 'cninfo_ann_date',
                        'cninfo_type', 'exact_ex_date', 'diff_per_share')))


if __name__ == '__main__':
    main()
