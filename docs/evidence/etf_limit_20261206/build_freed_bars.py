"""量化 be1fe9c 涨跌停口径修正对 ETF K 线成交的影响（bar 级反事实）。

对每个 ETF、每根有成交的 bar：
- 旧口径（10%）下是否封涨停 / 跌停（不可买 / 不可卖）；
- 新口径（20%）下是否仍封板；
- 统计「旧封板、新放开」的 bar 数，并按标的分组。

上限/下限价用与引擎相同的 resolve_limit_price（分位四舍五入）。
"""
from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path

import polars as pl

from src.core.fund_limit_universe import CHINEXT_CODES, KECHUANG_CODES
from src.core.market_rules import ExecutionRules

ROOT = Path(__file__).resolve().parents[2]
FUND = ROOT / 'data/local_store/quotes/fund'

OLD_WHITELIST = frozenset({
    '159107.SZ', '159205.SZ', '159242.SZ', '159246.SZ', '159256.SZ',
    '159279.SZ', '159363.SZ', '159368.SZ', '159369.SZ', '159381.SZ',
    '159382.SZ', '159387.SZ', '159388.SZ', '159597.SZ', '159681.SZ',
    '159682.SZ', '159782.SZ', '159908.SZ', '159915.SZ', '159948.SZ',
    '159949.SZ', '159952.SZ', '159955.SZ', '159957.SZ', '159967.SZ',
    '159971.SZ', '159977.SZ',
})

NEW20 = frozenset(CHINEXT_CODES) | frozenset(KECHUANG_CODES)


def _old_limit(code: str) -> float:
    c = code.split('.')[0]
    if c.startswith(('588', '589')) or code in OLD_WHITELIST:
        return 0.20
    return 0.10


def _new_limit(code: str) -> float:
    c = code.split('.')[0]
    if c.startswith(('588', '589')) or code in NEW20:
        return 0.20
    return 0.10


def _freed(code: str):
    old_pct, new_pct = _old_limit(code), _new_limit(code)
    market = 'sh' if code.endswith('SH') else 'sz'
    path = FUND / market / f'{code}.parquet'
    if not path.exists():
        return None, {'missing': True}
    df = pl.read_parquet(path).select(
        ['date', 'open', 'high', 'low', 'close', 'pre_close', 'volume', 'pct_chg'])
    df = df.filter(pl.col('volume') > 0)
    buy_free = sell_free = 0
    up_open = up_close = up_high = 0
    up_pct = up_maxoc = 0
    for row in df.iter_rows(named=True):
        prev = row['pre_close']
        if prev is None or prev <= 0:
            continue
        o, c, h = row['open'], row['close'], row['high']
        old_up = ExecutionRules.resolve_limit_price(prev, old_pct, 'buy')
        new_up = ExecutionRules.resolve_limit_price(prev, new_pct, 'buy')
        old_dn = ExecutionRules.resolve_limit_price(prev, old_pct, 'sell')
        new_dn = ExecutionRules.resolve_limit_price(prev, new_pct, 'sell')
        # 旧封涨停、新不封 → 买单放开（以开盘价判定，与撮合一致）
        if o is not None and o >= old_up - 1e-9 and o < new_up - 1e-9:
            buy_free += 1
        # 旧封跌停、新不封 → 卖单放开
        if o is not None and o <= old_dn + 1e-9 and o > new_dn + 1e-9:
            sell_free += 1
        # 「越过旧 10% 上限」的三种口径（用于对齐 167/63 的既有提法）
        if o is not None and o >= old_up - 1e-9:
            up_open += 1
        if c is not None and c >= old_up - 1e-9:
            up_close += 1
        if h is not None and h >= old_up - 1e-9:
            up_high += 1
        pc = row['pct_chg']
        if pc is not None and pc > 10.0:
            up_pct += 1
        m = max(v for v in (o, c) if v is not None) if (o or c) else None
        if m is not None and m >= old_up - 1e-9:
            up_maxoc += 1
    return (buy_free, sell_free, up_open, up_close, up_high, up_pct,
            up_maxoc), {'old_pct': old_pct, 'new_pct': new_pct}


def main() -> None:
    changed = sorted(c for c in NEW20 if _old_limit(c) != _new_limit(c))
    print(f'新 20% 集合 {len(NEW20)} 只；其中旧口径 10% → 新 20% 有差异 {len(changed)} 只')
    per_code = {}
    totals = defaultdict(int)
    missing = []
    for code in changed:
        stat, meta = _freed(code)
        if stat is None:
            missing.append(code)
            continue
        bf, sf, uo, uc, uh, upct, umax = stat
        per_code[code] = {
            'buy_freed': bf, 'sell_freed': sf,
            'up_open': uo, 'up_close': uc, 'up_high': uh,
            'up_pct': upct, 'up_maxoc': umax}
        totals['buy_freed'] += bf
        totals['sell_freed'] += sf
        totals['up_open'] += uo
        totals['up_close'] += uc
        totals['up_high'] += uh
        totals['up_pct'] += upct
        totals['up_maxoc'] += umax
        if bf or sf or uo or uc or uh:
            totals['codes_with_effect'] += 1
        if uc or upct or umax:
            totals['codes_up_close'] += 1
        if upct:
            totals['codes_up_pct'] += 1
        if umax:
            totals['codes_up_maxoc'] += 1
    print('汇总:', dict(totals), 'missing:', len(missing))
    # 按「旧10%上限 bar 数(open口径)」降序，取前 10 贡献标的
    top = sorted(per_code.items(), key=lambda kv: (kv[1]['buy_freed'],
                                                   kv[1]['up_open']), reverse=True)
    out = {
        'changed_codes': len(changed),
        'totals': dict(totals),
        'missing_codes': missing,
        'top_by_buy_freed': [
            {'code': c, **v} for c, v in top[:15]],
        'per_code': per_code,
    }
    (ROOT / 'docs/evidence/etf_limit_20261206/freed_bars.json').write_text(
        json.dumps(out, ensure_ascii=False, indent=2), encoding='utf-8')
    print('top15:')
    for c, v in top[:15]:
        print(' ', c, v)


if __name__ == '__main__':
    main()
