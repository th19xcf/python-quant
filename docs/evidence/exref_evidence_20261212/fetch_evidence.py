"""600317.SH 2014-06-16 / 601258.SH 2019-12-30 权益分派实施公告取证。
单连接串行 + 节流 2s。原始响应落 docs/evidence/limit_ex_reference_20261212/sources/。
"""
from __future__ import annotations

import json
import time
from pathlib import Path

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / 'docs' / 'evidence' / 'limit_ex_reference_20261212' / 'sources'
THROTTLE = 2.0
TARGETS = ['600317.SH', '601258.SH']
EM_URL = 'https://emweb.securities.eastmoney.com/PC_HSF10/BonusFinancing/PageAjax'
EM_HEADERS = {'Referer': 'https://emweb.securities.eastmoney.com/',
              'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0'}


def em_code(ts: str) -> str:
    code, mkt = ts.split('.')
    return f'{mkt}{code}'


def fetch_em(ts: str) -> tuple[dict | None, str, int]:
    try:
        r = requests.get(EM_URL, params={'code': em_code(ts)}, headers=EM_HEADERS, timeout=25)
    except Exception as exc:  # noqa: BLE001
        return None, f'network_error {type(exc).__name__}: {exc}'[:200], -1
    if r.status_code != 200:
        tag = 'rate_limited' if r.status_code in (403, 429) else ''
        return None, f'http_{r.status_code} {tag}'.strip(), r.status_code
    try:
        return r.json(), '', r.status_code
    except Exception as exc:  # noqa: BLE001
        return None, f'json_error {exc}'[:200], r.status_code


def fetch_cninfo(symbol: str) -> tuple[pd.DataFrame | None, str]:
    import akshare as ak  # noqa: PLC0415
    try:
        df = ak.stock_dividend_cninfo(symbol=symbol)
    except KeyError as exc:
        return None, f'cninfo_empty KeyError {exc}'[:200]
    except Exception as exc:  # noqa: BLE001
        return None, f'cninfo_error {type(exc).__name__}: {exc}'[:200]
    return df, ''


def main() -> int:
    SRC.mkdir(parents=True, exist_ok=True)
    for ts in TARGETS:
        code = ts.split('.')[0]
        payload, em_err, status = fetch_em(ts)
        if payload is not None:
            (SRC / f'em_f10_{code}.json').write_text(
                json.dumps(payload, ensure_ascii=False), encoding='utf-8')
        print(f'[EM] {ts} status={status} err={em_err!r} keys={list(payload) if payload else None}')
        time.sleep(THROTTLE)
        df, cn_err = fetch_cninfo(code)
        if df is not None:
            df.to_csv(SRC / f'cninfo_{code}.csv', index=False, encoding='utf-8')
        print(f'[CNINFO] {ts} rows={None if df is None else len(df)} err={cn_err!r}')
        time.sleep(THROTTLE)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
