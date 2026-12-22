#!/usr/bin/env python3
"""两融情绪买点研究（2026-11-21）。

第一步先做数据审计：确认本地两融表的维度。
    - data/local_store/meta/macro/cn_market_margin_daily.parquet：只有 sh/sz 两个市场
      级序列（date, market, fin_buy, fin_balance, ...），无个股维度。
    - 全仓库无个股两融表；akshare 的 stock_margin_detail_sse/szse 为「单日全市场」接口，
      需逐交易日串行请求，本次预算内不可采集。

因此任务原定的「个股横截面分位」无法执行。本脚本只做能做的部分：
    A. 数据审计（字段 / 覆盖 / 行数 / 市场数）
    B. 市场级（沪深合计）两融情绪的时序分位 → 指数未来 5/20 日收益
       —— 仅供判断该方向是否值得补个股数据，不构成对原问题的回答。

口径：信号日 t 收盘可得数据 → t+1 开盘买入 → t+1+h 收盘卖出，往返成本 0.13%。
分位阈值固定 10/30/70/90，不做参数搜索。
"""

from __future__ import annotations

import json
import math
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[2]
OUT = Path(__file__).resolve().parent
MARGIN = ROOT / 'data' / 'local_store' / 'meta' / 'macro' / 'cn_market_margin_daily.parquet'
INDEX = ROOT / 'data' / 'local_store' / 'quotes' / 'index' / 'sh' / '000001.SH.parquet'
AMOUNT = ROOT / '_staging' / 'state_inputs_20261110' / 'market_amount.parquet'
COST = 0.0013
HORIZONS = (5, 20)
BUCKETS = (10, 30, 70, 90)


# ---------------------------------------------------------------- 数据审计
def audit_margin() -> dict:
    m = pl.read_parquet(MARGIN)
    per_market = {r['market']: {'rows': r['len'], 'start': str(r['start']), 'end': str(r['end'])}
                  for r in m.group_by('market').agg(
                      pl.len().alias('len'), pl.col('date').min().alias('start'),
                      pl.col('date').max().alias('end')).iter_rows(named=True)}
    return {
        'path': str(MARGIN.relative_to(ROOT)),
        'columns': m.columns,
        'rows': m.height,
        'unique_dates': m['date'].n_unique(),
        'n_markets': m['market'].n_unique(),
        'markets': per_market,
        'nulls': {c: int(m[c].null_count()) for c in m.columns if c not in ('date', 'market', 'source')},
        'has_stock_dimension': False,
        'verdict': '市场级（沪/深两个序列），无个股横截面，无法计算个股分位',
    }


# ---------------------------------------------------------------- 统计工具
def nw_t(x: np.ndarray, lag: int) -> float:
    """Newey-West t（均值是否为 0），lag 取持有期长度。"""
    x = np.asarray(x, dtype=float)
    n = x.size
    if n < 3:
        return float('nan')
    e = x - x.mean()
    var = float(e @ e) / n
    for j in range(1, min(lag, n - 1) + 1):
        w = 1.0 - j / (lag + 1.0)
        var += 2.0 * w * float(e[:-j] @ e[j:]) / n
    se = np.sqrt(var / n)
    return float(x.mean() / se) if se > 0 else float('nan')


def bh_fdr(p: list[float]) -> list[float]:
    p = np.asarray(p, dtype=float)
    m = p.size
    order = np.argsort(p)
    adj = np.empty(m)
    prev = 1.0
    for rank, idx in enumerate(order[::-1], start=1):
        val = min(prev, p[idx] * m / (m - rank + 1))
        adj[idx] = val
        prev = val
    return adj.tolist()


# ---------------------------------------------------------------- 市场级替代检验
def build_panel() -> pl.DataFrame:
    m = pl.read_parquet(MARGIN)
    agg = (m.group_by('date')
           .agg(pl.col('fin_buy').sum().alias('fin_buy'),
                pl.col('fin_balance').sum().alias('fin_balance'))
           .sort('date'))
    amt = pl.read_parquet(AMOUNT).sort('date')
    idx = (pl.read_parquet(INDEX, columns=['date', 'open', 'close'])
           .unique(subset='date', keep='last').sort('date'))
    df = (agg.join(amt, on='date', how='inner')
          .join(idx, on='date', how='inner').sort('date'))
    df = df.with_columns(
        (pl.col('fin_balance') / pl.col('fin_balance').shift(5) - 1).alias('bal_chg5'),
        (pl.col('fin_balance') / pl.col('fin_balance').shift(20) - 1).alias('bal_chg20'),
        (pl.col('fin_buy') / pl.col('amount')).alias('buy_ratio'),
    )
    # 扩展窗口分位（min_periods=250，只用当日及之前的信息）
    def expanding_pct(v: np.ndarray, min_periods: int = 250) -> np.ndarray:
        out = np.full(v.shape, np.nan)
        for i in range(min_periods - 1, v.size):
            hist = v[:i + 1]
            hist = hist[~np.isnan(hist)]
            if hist.size >= min_periods and not np.isnan(v[i]):
                out[i] = float((hist <= v[i]).sum()) / hist.size * 100.0
        return out

    for col in ('bal_chg5', 'bal_chg20', 'buy_ratio'):
        df = df.with_columns(pl.Series(f'{col}_pct',
                                       expanding_pct(df[col].to_numpy())))
    # 前瞻收益：t+1 开盘买，t+1+h 收盘卖
    n = df.height
    for h in HORIZONS:
        o1 = df['open'].shift(-1).to_numpy()
        c1h = df['close'].shift(-1 - h).to_numpy()
        fwd = c1h / o1 - 1.0 - COST
        df = df.with_columns(pl.Series(f'fwd{h}', fwd))
    return df


def run_events(df: pl.DataFrame) -> pl.DataFrame:
    rows = []
    for sig in ('bal_chg5', 'bal_chg20', 'buy_ratio'):
        pct = df[f'{sig}_pct'].to_numpy()
        up = df[sig].to_numpy() > df[sig].shift(1).to_numpy()
        up = np.nan_to_num(up, nan=False).astype(bool)
        for b in BUCKETS:
            if b < 50:   # 低分位：处于该档且当日环比上行（分位内转升）
                ev = (pct <= b) & up
                name = f'{sig}|低{b}%转升'
            else:        # 高分位：处于该档且当日环比上行（分位内突增）
                ev = (pct >= b) & up
                name = f'{sig}|高{b}%突增'
            ev = np.nan_to_num(ev, nan=False).astype(bool)
            for h in HORIZONS:
                r = df[f'fwd{h}'].to_numpy()[ev]
                r = r[~np.isnan(r)]
                if r.size < 5:
                    continue
                rows.append({'signal': name, 'horizon': h, 'n': int(r.size),
                             'mean_pct': round(float(r.mean()) * 100, 3),
                             'median_pct': round(float(np.median(r)) * 100, 3),
                             'hit_rate': round(float((r > 0).mean()), 3),
                             't_nw': round(nw_t(r, h), 2)})
    res = pl.DataFrame(rows)
    if res.height:
        p = [2 * (1 - 0.5 * (1 + math.erf(abs(t) / np.sqrt(2)))) for t in res['t_nw'].to_list()]
        res = res.with_columns(pl.Series('p', p))
        res = res.with_columns(pl.Series('p_bh', bh_fdr(p)))
        res = res.with_columns((pl.col('p_bh') < 0.05).alias('sig_bh05'))
    return res


def main() -> None:
    audit = audit_margin()
    (OUT / 'audit.json').write_text(
        json.dumps(audit, ensure_ascii=False, indent=2), encoding='utf-8', newline='\n')
    print(json.dumps(audit, ensure_ascii=False))

    df = build_panel()
    df.select(['date', 'fin_balance', 'fin_buy', 'amount', 'buy_ratio',
               'bal_chg5', 'bal_chg20', 'fwd5', 'fwd20']).write_parquet(
        OUT / 'market_panel.parquet')
    print('panel', df.shape, df['date'].min(), df['date'].max())
    print('ratio quantiles', df.select(
        pl.col('buy_ratio').quantile(q, 'linear').round(5).alias(f'q{int(q * 100)}')
        for q in (0.05, 0.5, 0.95)).to_dicts(),
        'fin_balance(亿) latest', round(df['fin_balance'][-1] / 1e8, 1))
    res = run_events(df)
    res.write_csv(OUT / 'market_level_results.csv')
    print(res.sort('t_nw', descending=True).head(10))


if __name__ == '__main__':
    main()
