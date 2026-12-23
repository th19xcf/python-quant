"""A5 残差 8 条公司行为：东财 F10 + 巨潮 逐条取证（除权参考价 / 涨跌停可复现性）。

沿用 docs/evidence/exref_evidence_20261212/fetch_evidence.py 的写法：
单连接串行 + 2s 节流，原始响应落 docs/evidence/exref_evidence_20261223/sources/。
只读取证，不写 data/、不改 limit_daily、不改口径、不重算分区。
参考价两条独立口径：
  ① 分量口径 ref_comp = (前收未复权 - 每股现金) / (1 + 每股送转)，分量取巨潮，缺则取东财 F10；
  ② 复权口径 ref_adj  由东财前复权 K 线当日涨跌幅反推 close/(1+pct/100)。
"""
from __future__ import annotations

import json
import re
import time
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import pandas as pd
import requests

SRC = Path(__file__).resolve().parent / 'sources'
OUT = Path(__file__).resolve().parent / 'exref_records_20261223.csv'
THROTTLE = 2.0
STAMP = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

# (ts_code, ex_date, limit_pct, 现有 limit_up_price, 现有 limit_down_price, 当日 close)
TARGETS = [
    ('002592.SZ', '2015-06-02', 0.10, 56.78, 46.46, 56.83),
    ('603661.SH', '2022-07-14', 0.10, 30.95, 25.33, 31.19),
    ('002919.SZ', '2023-05-31', 0.10, 39.20, 32.08, 39.23),
    ('002908.SZ', '2023-06-07', 0.10, 16.64, 13.62, 16.67),
    ('002975.SZ', '2026-05-11', 0.10, 105.30, 86.16, 105.44),
    ('002560.SZ', '2026-05-13', 0.10, 12.88, 10.54, 12.90),
    ('688368.SH', '2026-06-09', 0.20, 172.12, 114.74, 172.43),
    ('300873.SZ', '2026-07-01', 0.20, 28.67, 19.11, 28.72),
]

EM_URL = 'https://emweb.securities.eastmoney.com/PC_HSF10/BonusFinancing/PageAjax'
EM_HEADERS = {'Referer': 'https://emweb.securities.eastmoney.com/',
              'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0'}
KLINE_URL = 'https://push2his.eastmoney.com/api/qt/stock/kline/get'


def em_code(ts: str) -> str:
    code, mkt = ts.split('.')
    return f'{mkt}{code}'


def secid(ts: str) -> str:
    code, mkt = ts.split('.')
    return f'{1 if mkt == "SH" else 0}.{code}'


def r2(x: float) -> Decimal:
    return Decimal(str(x)).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)


def fetch_em_f10(ts: str) -> tuple[dict | None, str]:
    try:
        r = requests.get(EM_URL, params={'code': em_code(ts)}, headers=EM_HEADERS, timeout=25)
    except Exception as exc:  # noqa: BLE001
        return None, f'network_error {type(exc).__name__}: {exc}'[:160]
    if r.status_code != 200:
        tag = 'rate_limited' if r.status_code in (403, 429) else 'http_error'
        return None, f'{tag} http_{r.status_code}'
    try:
        return r.json(), ''
    except Exception as exc:  # noqa: BLE001
        return None, f'json_error {exc}'[:160]


def fetch_cninfo(code: str) -> tuple[pd.DataFrame | None, str]:
    import akshare as ak  # noqa: PLC0415
    try:
        df = ak.stock_dividend_cninfo(symbol=code)
    except KeyError as exc:
        return None, f'cninfo_empty KeyError {exc}'[:160]
    except Exception as exc:  # noqa: BLE001
        return None, f'cninfo_error {type(exc).__name__}: {exc}'[:160]
    if df is None or len(df) == 0:
        return None, 'cninfo_empty 0 rows'
    return df, ''


def fetch_kline(ts: str, ex_date: str, fqt: int) -> tuple[dict[str, list[str]], str]:
    beg = (datetime.strptime(ex_date, '%Y-%m-%d') - timedelta(days=25)).strftime('%Y%m%d')
    end = (datetime.strptime(ex_date, '%Y-%m-%d') + timedelta(days=3)).strftime('%Y%m%d')
    params = {'secid': secid(ts), 'fields1': 'f1,f2,f3,f4,f5,f6',
              'fields2': 'f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61',
              'klt': 101, 'fqt': fqt, 'beg': beg, 'end': end}
    try:
        r = requests.get(KLINE_URL, params=params, headers=EM_HEADERS, timeout=25)
    except Exception as exc:  # noqa: BLE001
        return {}, f'network_error {type(exc).__name__}: {exc}'[:160]
    if r.status_code != 200:
        tag = 'rate_limited' if r.status_code in (403, 429) else 'http_error'
        return {}, f'{tag} http_{r.status_code}'
    try:
        data = r.json().get('data') or {}
    except Exception as exc:  # noqa: BLE001
        return {}, f'json_error {exc}'[:160]
    kl = data.get('klines') or []
    return ({l.split(',')[0]: l.split(',') for l in kl},
            '' if kl else 'kline_empty 0 bars')


def walk_hits(node, ex_date: str, path: str = '') -> list[tuple[str, dict]]:
    hits: list[tuple[str, dict]] = []
    if isinstance(node, dict):
        if any(isinstance(v, str) and v.startswith(ex_date) for v in node.values()):
            hits.append((path, node))
        for k, v in node.items():
            hits += walk_hits(v, ex_date, f'{path}.{k}' if path else k)
    elif isinstance(node, list):
        for i, v in enumerate(node):
            hits += walk_hits(v, ex_date, f'{path}[{i}]')
    return hits


def parse_plan(text: str) -> tuple[float, float]:
    """从「10转4派10元」式方案串取 (每股现金, 每股送转)。"""
    t = str(text or '')
    cash = sum(float(m) for m in re.findall(r'派([\d.]+)元', t)) / 10
    bonus = (sum(float(m) for m in re.findall(r'转[增]?([\d.]+)股', t))
             + sum(float(m) for m in re.findall(r'送([\d.]+)股', t))) / 10
    return round(cash, 6), round(bonus, 6)


def main() -> int:
    SRC.mkdir(parents=True, exist_ok=True)
    rows = []
    for ts, ex_date, pct, up_old, dn_old, close in TARGETS:
        code = ts.split('.')[0]
        rec = {'code': ts, 'ex_date': ex_date, 'limit_pct': pct, 'close': close,
               'limit_up_old': up_old, 'limit_down_old': dn_old,
               'fetch_time': STAMP, 'fetch_time_cninfo': '', 'fetch_time_kline': ''}

        # ---- 1) 东财 F10 分红送转 ----
        payload, em_err = fetch_em_f10(ts)
        rec['em_status'] = 'ok' if payload is not None else f'unavailable: {em_err}'
        rec['em_url'] = f'{EM_URL}?code={em_code(ts)}'
        em_cash = em_bonus = None
        if payload is not None:
            (SRC / f'em_f10_{code}.json').write_text(
                json.dumps(payload, ensure_ascii=False), encoding='utf-8')
            hits = walk_hits(payload, ex_date)
            rec['em_hit_count'] = len(hits)
            if hits:
                path, node = max(hits, key=lambda h: len(h[1]))
                rec['em_hit_path'] = path
                rec['em_record'] = json.dumps(node, ensure_ascii=False)[:500]
                em_cash, em_bonus = parse_plan(node.get('IMPL_PLAN_PROFILE', ''))
            else:
                rec['em_hit_path'] = ''
                rec['em_record'] = 'F10 返回 200 且含分红数据结构，但无该 ex_date 记录'
        else:
            rec['em_hit_count'] = -1
            rec['em_hit_path'] = ''
            rec['em_record'] = ''
        time.sleep(THROTTLE)

        # ---- 2) 巨潮（akshare stock_dividend_cninfo）----
        rec['fetch_time_cninfo'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        df, cn_err = fetch_cninfo(code)
        cn_cash = cn_bonus = None
        if df is not None:
            df.to_csv(SRC / f'cninfo_{code}.csv', index=False, encoding='utf-8')
            rec['cninfo_status'] = f'ok rows={len(df)}'
            dcol = next((c for c in df.columns if '除权' in str(c)), None)
            rec['cninfo_date_col'] = dcol or ''
            if dcol:
                m = df[df[dcol].astype(str).str.startswith(ex_date)]
                rec['cninfo_hit_count'] = len(m)
                if len(m):
                    row0 = m.iloc[0]
                    rec['cninfo_record'] = json.dumps(
                        row0.to_dict(), ensure_ascii=False, default=str)[:500]
                    num = lambda c: 0.0 if pd.isna(row0.get(c)) else float(row0.get(c))  # noqa: E731
                    cn_cash = round(num('派息比例') / 10, 6)
                    cn_bonus = round((num('送股比例') + num('转增比例')) / 10, 6)
                else:
                    rec['cninfo_record'] = '巨潮返回非空但无该除权日记录'
            else:
                rec['cninfo_hit_count'] = -1
                rec['cninfo_record'] = '未找到含「除权」的日期列（字段未接线）'
        else:
            rec['cninfo_status'] = f'unavailable: {cn_err}'
            rec['cninfo_date_col'] = ''
            rec['cninfo_hit_count'] = -1
            rec['cninfo_record'] = ''
        time.sleep(THROTTLE)

        # ---- 3) 东财 K 线：未复权取前收，前复权取当日涨跌幅 ----
        rec['fetch_time_kline'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        raw, raw_err = fetch_kline(ts, ex_date, 0)
        rec['kline_status'] = 'ok' if raw else f'unavailable: {raw_err}'
        rec['kline_url'] = f'{KLINE_URL}?secid={secid(ts)}&klt=101&fqt=0|1&beg..{ex_date}'
        prev_raw = high = None
        if raw:
            prev = [d for d in sorted(raw) if d < ex_date]
            if prev:
                prev_raw = float(raw[prev[-1]][2])
            if ex_date in raw:
                high = float(raw[ex_date][3])
        time.sleep(THROTTLE)
        adj, adj_err = fetch_kline(ts, ex_date, 1)
        rec['kline_adj_status'] = 'ok' if adj else f'unavailable: {adj_err}'
        pct_adj = None
        if adj and ex_date in adj:
            pct_adj = float(adj[ex_date][8])
        time.sleep(THROTTLE)

        rec['prev_close_raw'] = prev_raw if prev_raw is not None else ''
        rec['day_high'] = high if high is not None else ''
        rec['pct_chg_adj'] = pct_adj if pct_adj is not None else ''
        cash = cn_cash if cn_cash is not None else em_cash
        bonus = cn_bonus if cn_bonus is not None else em_bonus
        rec['cash_per_share'] = cash if cash is not None else ''
        rec['bonus_per_share'] = bonus if bonus is not None else ''

        # ---- 4) 两条口径的除权参考价与涨跌停 ----
        ref_comp = ref_adj = None
        if prev_raw is not None and cash is not None and bonus is not None:
            ref_comp = (prev_raw - cash) / (1 + bonus)
        if pct_adj is not None:
            ref_adj = close / (1 + pct_adj / 100)
        for tag, ref in (('comp', ref_comp), ('adj', ref_adj)):
            if ref is None:
                rec[f'ref_{tag}'] = ''
                rec[f'limit_up_{tag}'] = ''
                rec[f'limit_down_{tag}'] = ''
                rec[f'up_match_{tag}'] = 'NA'
                continue
            # 交易所口径：除权(息)参考价本身按 0.01 取整后作为前收盘，再乘涨跌幅档位取整
            up = float(r2(float(r2(ref)) * (1 + pct)))
            dn = float(r2(float(r2(ref)) * (1 - pct)))
            rec[f'ref_{tag}'] = round(ref, 4)
            rec[f'limit_up_{tag}'] = up
            rec[f'limit_down_{tag}'] = dn
            rec[f'up_match_{tag}'] = 'Y' if abs(up - up_old) < 0.005 else 'N'
            rec[f'dn_match_{tag}'] = 'Y' if abs(dn - dn_old) < 0.005 else 'N'

        # 实际最高价在两条口径下是否越界
        def legal(ref):  # noqa: ANN001
            if ref is None or high is None:
                return 'NA'
            return 'Y' if high <= float(r2(float(r2(ref)) * (1 + pct))) + 0.005 else 'N'

        rec['high_legal_comp'] = legal(ref_comp)
        rec['high_legal_adj'] = legal(ref_adj)
        rec['ref_comp_minus_adj'] = (round(ref_comp - ref_adj, 4)
                                    if ref_comp is not None and ref_adj is not None else '')

        # ---- 5) 结果状态 ----
        src_hit = (rec['em_hit_count'] > 0) + (rec['cninfo_hit_count'] > 0)
        if ref_adj is None:
            st = 'no_exchange_reference'
        elif rec['high_legal_adj'] == 'Y' and rec['up_match_adj'] == 'N':
            st = 'closed_adj_ref_explains_day'
        elif rec['high_legal_adj'] == 'Y' and rec['up_match_adj'] == 'Y':
            st = 'closed_both_agree'
        else:
            st = 'open_high_still_exceeds_adj_limit'
        rec['result_status'] = f'{st}|src_hit={src_hit}/2'
        rows.append(rec)
        print(f'[{ts} {ex_date}] {rec["result_status"]} ref_comp={rec.get("ref_comp")} '
              f'ref_adj={rec.get("ref_adj")} up_old={up_old} up_adj={rec.get("limit_up_adj")} '
              f'high_legal_adj={rec["high_legal_adj"]}')

    cols = ['code', 'ex_date', 'limit_pct', 'close', 'day_high', 'prev_close_raw',
            'pct_chg_adj', 'cash_per_share', 'bonus_per_share',
            'ref_comp', 'limit_up_comp', 'limit_down_comp', 'up_match_comp', 'dn_match_comp',
            'ref_adj', 'limit_up_adj', 'limit_down_adj', 'up_match_adj', 'dn_match_adj',
            'ref_comp_minus_adj', 'high_legal_comp', 'high_legal_adj',
            'limit_up_old', 'limit_down_old',
            'em_status', 'em_hit_count', 'em_hit_path', 'em_record', 'em_url',
            'cninfo_status', 'cninfo_date_col', 'cninfo_hit_count', 'cninfo_record',
            'kline_status', 'kline_adj_status', 'kline_url',
            'fetch_time', 'fetch_time_cninfo', 'fetch_time_kline', 'result_status']
    df_out = pd.DataFrame(rows).reindex(columns=cols)
    df_out.to_csv(OUT, index=False, encoding='utf-8-sig')
    print(f'written {OUT} rows={len(rows)}')
    print(df_out['result_status'].value_counts().to_string())
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
