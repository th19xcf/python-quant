#!/usr/bin/env python3
"""D0 拐点预测（预注册：同目录 预注册.md，2026-11-24 20:10 冻结）。

用法（项目根目录、venv）::

    python docs/evidence/D0拐点预测_2026-11-24/run.py --stage val       # 训练 + 验证；早停则到此为止
    python docs/evidence/D0拐点预测_2026-11-24/run.py --stage holdout   # 留出段，只允许运行一次

实现口径说明（预注册未写死的细节，在此固定）：
- F1 vol20 在自身 250 日中的分位：用 9 个滚动分位点（10%~90%）近似，分辨率 1/9。
- 退市整理期：stock_basic 有 delist_date 的股票，其最后 15 根 bar 视为整理期。
- 「成交过热」的 20 日平均换手率：用 20 日均成交额 / 流通市值近似（横截面排序与换手率等价）。
- 停牌顺延：D1~D4 取该股自身的后续交易 bar；卖出日开盘跌停顺延 1 根 bar。
- D1 与 D0 间隔超过 10 个交易日（长停牌复牌）的样本剔除。
- 组合曲线：每日对在持各笔的当日收益等权平均（近似每日再平衡），空仓日收益 0。
"""
from __future__ import annotations

import argparse
import json
import math
import sys
import time
from datetime import date
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
DATA = ROOT / 'data' / 'local_store'
OUT = Path(__file__).resolve().parent
LOCK = OUT / 'holdout_opened.json'

LOAD_START = date(2014, 1, 1)
TRAIN = (date(2015, 1, 1), date(2020, 12, 31))
VAL = (date(2021, 1, 1), date(2023, 12, 31))
HOLD = (date(2024, 1, 1), date(2026, 10, 31))
THR, TP, SL = 0.05, 0.05, -0.03
KS = (2.0, 3.0)
MIN_AMT20, SMALL_PCT, HOT_PCT = 5e7, 0.30, 0.05
MIN_LISTED, MAX_SUSP20, DELIST_TAIL, MAX_ENTRY_GAP = 60, 5, 15, 10
BUY_COST = (2.5 + 5.75 + 0.2) / 1e4
SELL_BASE = (2.5 + 5.75 + 0.2) / 1e4
STAMP_SWITCH = date(2023, 8, 28)
FEATS = ['f1_volpct', 'f2_range60', 'f3_dist_high60', 'f4_amt_ratio', 'f5_shrink',
         'f6_ret_d0', 'f7_close_pos', 'f8_ret20', 'f9_ind_rs20']
RAW_FEAT = 'f10_breadth20'
N_PLACEBO, SEED, N_TRIALS_DSR, NW_LAG = 200, 20261124, 200, 3
G = 'ts_code'
LOG_FH = None


def log(*a: object) -> None:
    s = ' '.join(str(x) for x in a)
    print(s, flush=True)
    if LOG_FH:
        LOG_FH.write(s + '\n')
        LOG_FH.flush()


def nw_t(x: np.ndarray, lag: int = NW_LAG) -> float:
    x = np.asarray(x, float)
    x = x[np.isfinite(x)]
    n = x.size
    if n < 10:
        return float('nan')
    e = x - x.mean()
    var = float(e @ e) / n
    for k in range(1, lag + 1):
        var += 2.0 * (1.0 - k / (lag + 1.0)) * float(e[k:] @ e[:-k]) / n
    se = math.sqrt(max(var, 0.0) / n)
    return float(x.mean() / se) if se > 0 else float('nan')


# ---------------------------------------------------------------------------
# 数据装载与面板
# ---------------------------------------------------------------------------

def load_calendar() -> pl.DataFrame:
    cal = (pl.read_parquet(DATA / 'quotes' / 'index' / 'sh' / '000300.SH.parquet', columns=['date'])
           .with_columns(pl.col('date').cast(pl.Date))
           .filter(pl.col('date') >= LOAD_START).unique().sort('date'))
    return cal.with_columns(pl.int_range(pl.len()).cast(pl.Int32).alias('cidx'))


def build_panel() -> tuple[pl.DataFrame, pl.DataFrame]:
    t0 = time.perf_counter()
    cal = load_calendar()
    df = (pl.scan_parquet(str(DATA / 'quotes' / 'stock' / '*' / '*.parquet'))
          .select(['date', 'ts_code', 'open', 'high', 'low', 'close', 'pre_close',
                   'volume', 'amount', 'hfq_factor'])
          .with_columns(pl.col('date').cast(pl.Date))
          .filter((pl.col('date') >= LOAD_START)
                  & ~pl.col('ts_code').str.ends_with('.BJ')
                  & ~pl.col('ts_code').str.slice(0, 1).is_in(['2', '9']))
          .collect())
    df = df.join(cal, on='date', how='inner').sort([G, 'date'])
    log(f'[load] quotes {df.height:,} 行 / {df[G].n_unique():,} 只 ({time.perf_counter() - t0:.0f}s)')

    df = df.with_columns(pl.col('hfq_factor').fill_null(strategy='forward').over(G).fill_null(1.0))
    fac = pl.col('hfq_factor')
    df = df.with_columns([(pl.col(c) * fac).cast(pl.Float64).alias(f'a_{c}')
                          for c in ('open', 'high', 'low', 'close')])
    ac = pl.col('a_close')
    df = df.with_columns([
        (ac / ac.shift(1).over(G) - 1).alias('ret'),
        pl.int_range(pl.len()).over(G).alias('bar'),
        (pl.len().over(G) - 1 - pl.int_range(pl.len()).over(G)).alias('bar_rev'),
    ])
    df = df.with_columns([
        pl.col('ret').rolling_std(20, min_samples=15).over(G).alias('vol20'),
        pl.col('a_high').rolling_max(60, min_samples=40).over(G).alias('hi60'),
        pl.col('a_low').rolling_min(60, min_samples=40).over(G).alias('lo60'),
        pl.col('amount').shift(1).rolling_mean(20, min_samples=15).over(G).alias('amt20'),
        pl.col('amount').shift(1).rolling_mean(5, min_samples=4).over(G).alias('amt5'),
        pl.col('amount').shift(1).rolling_mean(60, min_samples=40).over(G).alias('amt60'),
        (ac / ac.shift(20).over(G) - 1).alias('ret20'),
        ((pl.col('cidx') - pl.col('cidx').shift(20).over(G)) - 20).alias('gap20'),
        (pl.col('volume') <= 0).cast(pl.Int32).rolling_sum(20, min_samples=1).over(G).alias('zero20'),
    ])
    qcols = [f'_q{q}' for q in range(1, 10)]
    df = df.with_columns([pl.col('vol20').rolling_quantile(q / 10, window_size=250, min_samples=120)
                          .over(G).alias(f'_q{q}') for q in range(1, 10)])
    df = df.with_columns((pl.sum_horizontal([(pl.col('vol20') > pl.col(c)).cast(pl.Float64)
                                             for c in qcols]) / 9.0)
                         .alias('f1_volpct')).drop(qcols)
    # sum_horizontal 会把 null 当 0：vol20 或分位点缺失时置回 null
    df = df.with_columns(pl.when(pl.col('vol20').is_null() | pl.col('hi60').is_null())
                         .then(None).otherwise(pl.col('f1_volpct')).alias('f1_volpct'))
    df = df.with_columns([
        (pl.col('hi60') / pl.col('lo60') - 1).alias('f2_range60'),
        (ac / pl.col('hi60') - 1).alias('f3_dist_high60'),
        (pl.col('amount') / pl.col('amt20')).alias('f4_amt_ratio'),
        (pl.col('amt5') / pl.col('amt60')).alias('f5_shrink'),
        pl.col('ret').alias('f6_ret_d0'),
        pl.when(pl.col('high') > pl.col('low'))
        .then((pl.col('close') - pl.col('low')) / (pl.col('high') - pl.col('low')))
        .otherwise(0.5).alias('f7_close_pos'),
        pl.col('ret20').alias('f8_ret20'),
    ])

    # 涨跌停（原始价）
    head = pl.col('ts_code').str.slice(0, 3)
    lim = (pl.when(head.is_in(['688', '689'])).then(0.2)
           .when(head.is_in(['300', '301']) & (pl.col('date') >= date(2020, 8, 24))).then(0.2)
           .otherwise(0.1))
    df = df.with_columns(lim.alias('lim'))
    up_px = (pl.col('pre_close') * (1 + pl.col('lim')) + 1e-7).round(2)
    dn_px = (pl.col('pre_close') * (1 - pl.col('lim')) + 1e-7).round(2)
    one = pl.col('high') == pl.col('low')
    df = df.with_columns([
        (one & (pl.col('close') >= up_px - 0.001)).fill_null(False).alias('lock_up'),
        (one & (pl.col('close') <= dn_px + 0.001)).fill_null(False).alias('lock_dn'),
        (pl.col('open') <= dn_px + 0.001).fill_null(False).alias('open_dn'),
    ])

    # 未来路径（只用于标签与收益）
    def nxt(c: str, k: int) -> pl.Expr:
        return pl.col(c).shift(-k).over(G)
    df = df.with_columns(
        [nxt('a_open', k).alias(f'o{k}') for k in (1, 2, 3, 4, 5)]
        + [nxt('a_close', k).alias(f'c{k}') for k in (1, 2, 3)]
        + [nxt('cidx', k).alias(f'x{k}') for k in (1, 2, 3, 4, 5)]
        + [nxt('lock_up', 1).alias('lockup1')]
        + [nxt('open_dn', k).alias(f'dn{k}') for k in (2, 3, 4)]
        + [nxt('date', 1).alias('d1')])
    # 释放中间列，控制内存（全市场 ~1,500 万行）
    df = df.drop(['a_high', 'a_low', 'hi60', 'lo60', 'amt5', 'amt60', 'high', 'low',
                  'pre_close', 'open', 'close', 'hfq_factor', 'open_dn', 'lim'], strict=False)
    log(f'[panel] 特征与路径完成 ({time.perf_counter() - t0:.0f}s)')
    return df, cal


def attach_reference(df: pl.DataFrame) -> pl.DataFrame:
    t0 = time.perf_counter()
    val = (pl.scan_parquet(DATA / 'meta' / 'financials' / 'valuation_daily.parquet')
           .select(['ts_code', 'trade_date', 'circ_mv'])
           .with_columns(pl.col('trade_date').cast(pl.Date))
           .filter(pl.col('trade_date') >= LOAD_START).collect()
           .unique(['ts_code', 'trade_date'], keep='last')
           .rename({'trade_date': 'date'}))
    df = df.join(val, on=['ts_code', 'date'], how='left')
    ind = (pl.scan_parquet(DATA / 'factors' / 'factor_panel.parquet')
           .select(['ts_code', 'signal_date', 'industry_l1'])
           .with_columns(pl.col('signal_date').cast(pl.Date))
           .filter(pl.col('signal_date') >= LOAD_START).collect()
           .unique(['ts_code', 'signal_date'], keep='last')
           .rename({'signal_date': 'date'}))
    df = (df.join(ind, on=['ts_code', 'date'], how='left').sort([G, 'date'])
          .with_columns(pl.col('industry_l1').fill_null(strategy='forward').over(G)))
    st = (pl.read_parquet(DATA / 'meta' / 'st' / 'st_intervals.parquet',
                          columns=['ts_code', 'start_date', 'end_date'])
          .with_columns([pl.col('start_date').cast(pl.Date), pl.col('end_date').cast(pl.Date)])
          .sort('start_date'))
    df = df.sort('date').join_asof(st, left_on='date', right_on='start_date', by='ts_code',
                                   strategy='backward', check_sortedness=False)
    df = df.with_columns((pl.col('start_date').is_not_null()
                          & (pl.col('end_date').is_null() | (pl.col('date') <= pl.col('end_date'))))
                         .alias('is_st')).drop(['start_date', 'end_date'])
    sb = pl.read_parquet(DATA / 'meta' / 'stock_basic.parquet', columns=['ts_code', 'delist_date'])
    delisted = set(sb.filter(pl.col('delist_date').is_not_null())['ts_code'].to_list())
    df = df.sort([G, 'date']).with_columns(
        (pl.col('ts_code').is_in(list(delisted)) & (pl.col('bar_rev') < DELIST_TAIL)).alias('delist_tail'))
    log(f'[ref] 市值/行业/ST/退市 完成 ({time.perf_counter() - t0:.0f}s); '
        f'circ_mv 覆盖 {df["circ_mv"].is_not_null().mean():.1%}, 行业覆盖 {df["industry_l1"].is_not_null().mean():.1%}')
    return df


def build_universe(df: pl.DataFrame) -> pl.DataFrame:
    base = (~pl.col('is_st') & ~pl.col('delist_tail') & (pl.col('bar') >= MIN_LISTED - 1)
            & (pl.col('volume') > 0) & ~pl.col('lock_up') & ~pl.col('lock_dn')
            & ((pl.col('gap20').fill_null(99) + pl.col('zero20')) <= MAX_SUSP20)
            & (pl.col('amt20') >= MIN_AMT20) & pl.col('circ_mv').is_not_null()
            & pl.col('o1').is_not_null() & ((pl.col('x1') - pl.col('cidx')) <= MAX_ENTRY_GAP))
    df = df.with_columns(base.fill_null(False).alias('u_base'))
    df = df.with_columns((pl.col('amt20') / pl.col('circ_mv')).alias('turn20'))

    def pct(col: str) -> pl.Expr:
        m = pl.when(pl.col('u_base')).then(pl.col(col))
        return (m.rank('average').over('cidx') - 1) / (m.count().over('cidx') - 1)
    df = df.with_columns([pct('circ_mv').alias('mv_pct'), pct('turn20').alias('turn_pct')])
    small = pl.col('mv_pct') < SMALL_PCT
    hot = pl.col('turn_pct') > 1 - HOT_PCT
    df = df.with_columns([
        (pl.col('u_base') & ~small & ~hot).fill_null(False).alias('u_main'),
        (pl.col('u_base') & ~hot).fill_null(False).alias('u_keep_small'),
        (pl.col('u_base') & ~small).fill_null(False).alias('u_keep_hot'),
    ])
    # 环境特征（在 u_base 上计算）
    r20 = pl.when(pl.col('u_base')).then(pl.col('ret20'))
    df = df.with_columns((r20.mean().over(['cidx', 'industry_l1']) - r20.mean().over('cidx'))
                         .alias('f9_ind_rs20'))
    br = (df.filter(pl.col('u_base')).group_by('cidx')
          .agg((pl.col('ret') > 0).mean().alias('_up')).sort('cidx')
          .with_columns(pl.col('_up').rolling_mean(20, min_samples=10).alias(RAW_FEAT)).drop('_up'))
    df = df.join(br, on='cidx', how='left')
    return df


def add_trades(df: pl.DataFrame) -> pl.DataFrame:
    o1 = pl.col('o1')
    r = {k: pl.col(f'c{k}') / o1 - 1 for k in (1, 2, 3)}
    sell = SELL_BASE + pl.when(pl.col('d1') < STAMP_SWITCH).then(0.001).otherwise(0.0005)

    def sim(tp: bool, sl: bool, tag: str) -> list[pl.Expr]:
        def hit(e: pl.Expr) -> pl.Expr:
            cond = pl.lit(False)
            if tp:
                cond = cond | (e >= TP)
            if sl:
                cond = cond | (e <= SL)
            return cond.fill_null(False)
        k = pl.when(hit(r[1])).then(1).when(hit(r[2])).then(2).otherwise(3)
        px = (pl.when(k == 1).then(pl.when(pl.col('dn2')).then(pl.col('o3')).otherwise(pl.col('o2')))
              .when(k == 2).then(pl.when(pl.col('dn3')).then(pl.col('o4')).otherwise(pl.col('o3')))
              .otherwise(pl.when(pl.col('dn4')).then(pl.col('o5')).otherwise(pl.col('o4'))))
        xe = (pl.when(k == 1).then(pl.when(pl.col('dn2')).then(pl.col('x3')).otherwise(pl.col('x2')))
              .when(k == 2).then(pl.when(pl.col('dn3')).then(pl.col('x4')).otherwise(pl.col('x3')))
              .otherwise(pl.when(pl.col('dn4')).then(pl.col('x5')).otherwise(pl.col('x4'))))
        ck = pl.when(k == 1).then(pl.col('c1')).when(k == 2).then(pl.col('c2')).otherwise(pl.col('c3'))
        rk = pl.when(k == 1).then(r[1]).when(k == 2).then(r[2]).otherwise(r[3])
        why = (pl.when((k < 3) | hit(r[3])).then(
            pl.when(rk >= TP).then(pl.lit('tp')).otherwise(pl.lit('sl'))).otherwise(pl.lit('exp')))
        return [(px / o1 - 1 - BUY_COST - sell).alias(f'net_{tag}'), k.alias(f'k_{tag}'),
                xe.alias(f'xe_{tag}'), ck.alias(f'ck_{tag}'), why.alias(f'why_{tag}')]

    df = df.with_columns(sim(True, True, 'main') + sim(True, False, 'nostop')
                         + sim(False, False, 'plain')
                         + [((pl.col('c3') / o1 - 1) >= THR).alias('hit'),
                            sell.alias('sell_cost'),
                            pl.col('lockup1').fill_null(False).alias('unfilled')])
    return df


# ---------------------------------------------------------------------------
# 特征矩阵与模型
# ---------------------------------------------------------------------------

def design(df: pl.DataFrame, ucol: str) -> pl.DataFrame:
    exprs = []
    for f in FEATS:
        m = pl.when(pl.col(ucol)).then(pl.col(f))
        exprs.append(((m.rank('average').over('cidx') - 1) / (m.count().over('cidx') - 1))
                     .fill_null(0.5).fill_nan(0.5).alias(f'z_{f}'))
    exprs.append(pl.col(RAW_FEAT).fill_null(0.5).alias(f'z_{RAW_FEAT}'))
    return df.with_columns(exprs)


def xmat(df: pl.DataFrame) -> np.ndarray:
    cols = [f'z_{f}' for f in FEATS] + [f'z_{RAW_FEAT}']
    x = df.select(cols).to_numpy().astype(np.float64)
    return np.column_stack([np.ones(len(x)), x])


def fit_logit(x: np.ndarray, y: np.ndarray, l2: float = 1e-6) -> np.ndarray:
    w = np.zeros(x.shape[1])
    n = len(y)
    for _ in range(60):
        p = 1.0 / (1.0 + np.exp(-(x @ w)))
        g = x.T @ (p - y) / n + l2 * w
        h = (x.T * (p * (1 - p))) @ x / n + l2 * np.eye(len(w))
        step = np.linalg.solve(h, g)
        w -= step
        if np.abs(step).max() < 1e-9:
            break
    return w


def seg(df: pl.DataFrame, s: tuple[date, date]) -> pl.DataFrame:
    return df.filter((pl.col('date') >= s[0]) & (pl.col('date') <= s[1]))


# ---------------------------------------------------------------------------
# 评估
# ---------------------------------------------------------------------------

def evaluate(d: pl.DataFrame, tag: str = 'main') -> dict:
    """d：某段、某可交易域内全部行（含 sel 列）；收益只用已成交（非 unfilled）行。"""
    out: dict = {}
    sig = d.filter(pl.col('sel'))
    out['signals'] = sig.height
    out['unfilled_rate'] = float(sig['unfilled'].mean()) if sig.height else float('nan')
    t = d.filter(~pl.col('unfilled') & pl.col(f'net_{tag}').is_not_null() & pl.col('hit').is_not_null())
    a, b = t.filter(pl.col('sel')), t.filter(~pl.col('sel'))
    n_hit = int(t['hit'].sum())
    out['table_2x2'] = {'A_hit': int(a['hit'].sum()), 'A_miss': int((~a['hit']).sum()),
                        'B_hit': int(b['hit'].sum()), 'B_miss': int((~b['hit']).sum())}
    out['hit_A'] = float(a['hit'].mean()) if a.height else float('nan')
    out['hit_B'] = float(b['hit'].mean()) if b.height else float('nan')
    out['hit_C'] = float(t['hit'].mean()) if t.height else float('nan')
    out['lift'] = out['hit_A'] / out['hit_C'] if out['hit_C'] else float('nan')
    out['B_miss_rate'] = 1 - out['hit_B']
    out['C_miss_rate'] = 1 - out['hit_C']
    out['recall'] = out['table_2x2']['A_hit'] / n_hit if n_hit else float('nan')
    col = f'net_{tag}'
    for name, x in (('A', a), ('B', b)):
        out[f'net_{name}_mean'] = float(x[col].mean()) if x.height else float('nan')
        out[f'net_{name}_median'] = float(x[col].median()) if x.height else float('nan')
        out[f'win_{name}'] = float((x[col] > 0).mean()) if x.height else float('nan')
    out['diff_AB'] = out['net_A_mean'] - out['net_B_mean']
    daily = (t.group_by('cidx').agg([
        pl.when(pl.col('sel')).then(pl.col(col)).mean().alias('a'),
        pl.when(~pl.col('sel')).then(pl.col(col)).mean().alias('b'),
        pl.when(pl.col('sel')).then(pl.col('hit').cast(pl.Float64)).mean().alias('ha'),
        pl.col('hit').cast(pl.Float64).mean().alias('hc'),
        pl.col('sel').sum().alias('na')]).filter(pl.col('na') > 0).sort('cidx'))
    out['days_with_signal'] = daily.height
    out['t_diff_AB'] = nw_t((daily['a'] - daily['b']).to_numpy()) if daily.height else float('nan')
    out['t_lift'] = nw_t((daily['ha'] - daily['hc']).to_numpy()) if daily.height else float('nan')
    if a.height:
        out['exit_mix'] = {k: float(v) for k, v in
                           a[f'why_{tag}'].value_counts(normalize=True).iter_rows()}
        per_day = sig.group_by('cidx').len()['len']
        out['signals_per_day'] = {'mean': float(per_day.mean()), 'median': float(per_day.median()),
                                  'max': int(per_day.max())}
    return out


def yearly(d: pl.DataFrame, tag: str = 'main') -> dict:
    res = {}
    for y in sorted(d['date'].dt.year().unique().to_list()):
        e = evaluate(d.filter(pl.col('date').dt.year() == y), tag)
        res[str(y)] = {k: e[k] for k in ('signals', 'hit_A', 'hit_C', 'lift', 'net_A_mean',
                                         'net_B_mean', 'diff_AB', 'unfilled_rate')}
    return res


def placebo(t: pl.DataFrame, col: str, rng: np.random.Generator) -> dict:
    t = t.filter(~pl.col('unfilled') & pl.col(col).is_not_null()).sort('cidx')
    cidx = t['cidx'].to_numpy()
    val = t[col].to_numpy()
    sel = t['sel'].to_numpy()
    bounds = np.flatnonzero(np.r_[True, cidx[1:] != cidx[:-1], True])
    groups = [(val[s:e], int(sel[s:e].sum())) for s, e in zip(bounds[:-1], bounds[1:]) if sel[s:e].any()]
    means = []
    for _ in range(N_PLACEBO):
        tot, cnt = 0.0, 0
        for v, n in groups:
            pick = rng.choice(v.size, size=min(n, v.size), replace=False)
            tot += float(v[pick].sum())
            cnt += pick.size
        means.append(tot / cnt if cnt else float('nan'))
    arr = np.array(means)
    return {'p95': float(np.nanpercentile(arr, 95)), 'p50': float(np.nanmedian(arr))}


def exposure_residual(t: pl.DataFrame, col: str) -> dict:
    t = (t.filter(~pl.col('unfilled') & pl.col(col).is_not_null() & pl.col('circ_mv').is_not_null()
                  & pl.col('vol20').is_not_null() & pl.col('ret20').is_not_null()
                  & pl.col('f9_ind_rs20').is_not_null())
         .with_columns(pl.col('circ_mv').log().alias('lmv')).sort('cidx'))
    cidx = t['cidx'].to_numpy()
    y = t[col].to_numpy()
    x = np.column_stack([np.ones(t.height), t['sel'].cast(pl.Float64).to_numpy(),
                         t['lmv'].to_numpy(), t['vol20'].to_numpy(), t['ret20'].to_numpy(),
                         t['f9_ind_rs20'].to_numpy()])
    bounds = np.flatnonzero(np.r_[True, cidx[1:] != cidx[:-1], True])
    betas = []
    for s, e in zip(bounds[:-1], bounds[1:]):
        if e - s < 30 or x[s:e, 1].sum() < 1:
            continue
        coef, *_ = np.linalg.lstsq(x[s:e], y[s:e], rcond=None)
        betas.append(coef[1])
    b = np.array(betas)
    return {'resid_diff_mean': float(b.mean()) if b.size else float('nan'),
            't': nw_t(b), 'days': int(b.size)}


def portfolio(a: pl.DataFrame, bench_daily: pl.DataFrame, cal: pl.DataFrame, s: tuple[date, date]) -> dict:
    """在持各笔当日收益等权（近似），空仓日 0；基准 = u_main 全体等权日收益。"""
    a = a.filter(~pl.col('unfilled') & pl.col('net_main').is_not_null())
    k = pl.col('k_main')
    legs = [
        a.select([pl.col('x1').alias('cidx'), (pl.col('c1') / pl.col('o1') - 1 - BUY_COST).alias('r')]),
        a.filter(k >= 2).select([pl.col('x2').alias('cidx'), (pl.col('c2') / pl.col('c1') - 1).alias('r')]),
        a.filter(k >= 3).select([pl.col('x3').alias('cidx'), (pl.col('c3') / pl.col('c2') - 1).alias('r')]),
        a.select([pl.col('xe_main').alias('cidx'),
                  (((pl.col('net_main') + 1 + BUY_COST + pl.col('sell_cost')) * pl.col('o1'))
                   / pl.col('ck_main') - 1 - pl.col('sell_cost')).alias('r')]),
    ]
    lg = pl.concat(legs).drop_nulls()
    held = lg.group_by('cidx').agg([pl.col('r').mean().alias('p'), pl.len().alias('n')])
    days = cal.filter((pl.col('date') >= s[0]) & (pl.col('date') <= s[1]))
    j = (days.join(held, on='cidx', how='left').join(bench_daily, on='cidx', how='left')
         .with_columns([pl.col('p').fill_null(0.0), pl.col('n').fill_null(0), pl.col('bm').fill_null(0.0)])
         .sort('cidx'))
    p, bm = j['p'].to_numpy(), j['bm'].to_numpy()
    yrs = len(p) / 252

    def stats(r: np.ndarray) -> tuple[float, float]:
        nav = np.cumprod(1 + r)
        return float(nav[-1] ** (1 / yrs) - 1), float((nav / np.maximum.accumulate(nav) - 1).min())
    ap, mp = stats(p)
    ab, mb = stats(bm)
    mon = (j.with_columns([(1 + pl.col('p')).alias('gp'), (1 + pl.col('bm')).alias('gb'),
                           pl.col('date').dt.strftime('%Y-%m').alias('m')])
           .group_by('m').agg([pl.col('gp').product() - 1, pl.col('gb').product() - 1]).sort('m'))
    from src.backtest.performance.benchmark_eval import excess_deflated_sharpe
    dsr = excess_deflated_sharpe(mon['gp'].to_list(), mon['gb'].to_list(), n_trials=N_TRIALS_DSR)
    return {'annual': ap, 'mdd': mp, 'bench_annual': ab, 'bench_mdd': mb,
            'excess_annual': ap - ab, 'excess_dsr': float(dsr),
            'max_positions': int(j['n'].max()), 'avg_positions': float(j['n'].mean()),
            'invested_days_ratio': float((j['n'] > 0).mean())}


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------

def prepare() -> tuple[pl.DataFrame, pl.DataFrame]:
    df, cal = build_panel()
    df = attach_reference(df)
    df = build_universe(df)
    df = add_trades(df)
    keep = (['date', 'cidx', 'ts_code', 'circ_mv', 'vol20', 'ret20', 'ret', 'industry_l1',
             'u_base', 'u_main', 'u_keep_small', 'u_keep_hot', 'hit', 'unfilled', 'sell_cost',
             'o1', 'c1', 'c2', 'c3', 'x1', 'x2', 'x3'] + FEATS + [RAW_FEAT]
            + [f'{p}_{t}' for t in ('main', 'nostop', 'plain') for p in ('net', 'k', 'xe', 'ck', 'why')])
    df = df.filter(pl.col('u_base') & (pl.col('date') >= TRAIN[0])).select(keep)
    log(f'[universe] u_base {df.height:,} 行；u_main {int(df["u_main"].sum()):,} 行')
    return df, cal


def fit_model(df: pl.DataFrame) -> tuple[np.ndarray, float, pl.DataFrame]:
    m = design(df.filter(pl.col('u_main')), 'u_main')
    tr = seg(m, TRAIN).filter(~pl.col('unfilled') & pl.col('hit').is_not_null())
    x, y = xmat(tr), tr['hit'].cast(pl.Float64).to_numpy()
    w = fit_logit(x, y)
    p0 = float(y.mean())
    m = m.with_columns(pl.Series('prob', 1.0 / (1.0 + np.exp(-(xmat(m) @ w)))))
    return w, p0, m


def single_feature_lift(tr: pl.DataFrame, p0: float) -> dict:
    res = {}
    t = tr.filter(~pl.col('unfilled') & pl.col('hit').is_not_null())
    for f in FEATS + [RAW_FEAT]:
        q = t.with_columns((pl.col(f'z_{f}') * 5).floor().clip(0, 4).cast(pl.Int8).alias('q'))
        g = q.group_by('q').agg(pl.col('hit').mean()).sort('q')
        res[f] = {f'Q{int(r[0]) + 1}': round(float(r[1]) / p0, 3) for r in g.iter_rows()}
    return res


def stage_val() -> int:
    t0 = time.perf_counter()
    df, _cal = prepare()
    w, p0, m = fit_model(df)
    names = ['intercept'] + FEATS + [RAW_FEAT]
    log(f'[model] p0={p0:.4%}; 系数 ' + ', '.join(f'{n}={v:+.3f}' for n, v in zip(names, w)))
    res = {'p0': p0, 'coef': dict(zip(names, map(float, w))),
           'train_single_feature_lift': single_feature_lift(seg(m, TRAIN), p0), 'configs': {}}
    for k in KS:
        mk = m.with_columns((pl.col('prob') >= k * p0).alias('sel'))
        res['configs'][str(k)] = {'train': evaluate(seg(mk, TRAIN)), 'val': evaluate(seg(mk, VAL)),
                                  'val_yearly': yearly(seg(mk, VAL))}
        v = res['configs'][str(k)]['val']
        log(f'[val k={k:g}] 信号 {v["signals"]:,}; 命中 A {v["hit_A"]:.2%} / C {v["hit_C"]:.2%} '
            f'(提升 {v["lift"]:.2f}x); 净 A {v["net_A_mean"]:+.3%} / B {v["net_B_mean"]:+.3%}; '
            f'A−B {v["diff_AB"]:+.3%} (t={v["t_diff_AB"]:.2f})')
    diffs = {k: res['configs'][str(k)]['val']['diff_AB'] for k in KS}
    early_stop = all(not (d > 0) for d in diffs.values())
    chosen = max(diffs, key=lambda k: diffs[k]) if not early_stop else None
    res.update({'early_stop': early_stop, 'chosen_k': chosen,
                'elapsed_s': round(time.perf_counter() - t0, 1)})
    (OUT / 'val_result.json').write_text(json.dumps(res, ensure_ascii=False, indent=2, default=float),
                                         encoding='utf-8')
    log('[val] 早停：两个配置 A−B 均 ≤ 0 → 判「不可用」，不打开留出段' if early_stop
        else f'[val] 选定 k={chosen:g}；可运行 --stage holdout（只允许一次）')
    return 0


def stage_holdout() -> int:
    vr_path = OUT / 'val_result.json'
    if not vr_path.is_file():
        log('[holdout] 缺 val_result.json，先跑 --stage val')
        return 2
    vr = json.loads(vr_path.read_text(encoding='utf-8'))
    if vr.get('early_stop'):
        log('[holdout] 验证段已早停，按预注册不打开留出段')
        return 2
    if LOCK.exists():
        log(f'[holdout] 留出段已打开过（{LOCK.name}），按预注册不得重跑')
        return 2
    LOCK.write_text(json.dumps({'opened_at': time.strftime('%Y-%m-%d %H:%M:%S'),
                                'chosen_k': vr['chosen_k']}, ensure_ascii=False), encoding='utf-8')
    t0 = time.perf_counter()
    k = float(vr['chosen_k'])
    df, cal = prepare()
    w, p0, m = fit_model(df)
    m = m.with_columns((pl.col('prob') >= k * p0).alias('sel'))
    h = seg(m, HOLD)
    res: dict = {'k': k, 'p0': p0}
    res['holdout'] = evaluate(h)
    res['holdout_yearly'] = yearly(h)
    res['segments_diff_AB'] = {n: evaluate(seg(m, s))['diff_AB']
                               for n, s in (('train', TRAIN), ('val', VAL), ('holdout', HOLD))}
    res['placebo'] = placebo(h, 'net_main', np.random.default_rng(SEED))
    res['exposure'] = exposure_residual(h, 'net_main')
    bench = (df.filter(pl.col('u_main')).group_by('cidx').agg(pl.col('ret').mean().alias('bm')))
    res['portfolio'] = portfolio(h.filter(pl.col('sel')), bench, cal, HOLD)
    res['variants'] = {t: {kk: evaluate(h, t)[kk] for kk in ('net_A_mean', 'net_B_mean', 'diff_AB', 't_diff_AB')}
                       for t in ('nostop', 'plain')}
    rob = {}
    for ucol in ('u_keep_small', 'u_keep_hot'):
        mm = design(df.filter(pl.col(ucol)), ucol)
        mm = mm.with_columns(pl.Series('prob', 1.0 / (1.0 + np.exp(-(xmat(mm) @ w)))))
        mm = seg(mm, HOLD).with_columns((pl.col('prob') >= k * p0).alias('sel'))
        e = evaluate(mm)
        rob[ucol] = {kk: e[kk] for kk in ('lift', 't_lift', 'diff_AB', 't_diff_AB', 'signals')}
    res['robustness'] = rob

    ho, pf, yr = res['holdout'], res['portfolio'], res['holdout_yearly']
    seg_ok = all(v > 0 for v in res['segments_diff_AB'].values())
    yr_ok = all(yr.get(y, {}).get('diff_AB', -1) > 0 for y in ('2024', '2025', '2026'))
    j = {
        'J1_lift': ho['lift'] >= 2.0 and ho['t_lift'] >= 2,
        'J2_diff': ho['diff_AB'] >= 0.005 and ho['t_diff_AB'] >= 2,
        'J3_placebo': ho['net_A_mean'] > res['placebo']['p95'],
        'J4_stable': seg_ok and yr_ok,
        'J5_portfolio': (pf['excess_annual'] >= 0.02 and pf['excess_dsr'] >= 0.95
                         and pf['mdd'] >= pf['bench_mdd'] - 0.05),
        'J6_exposure': res['exposure']['resid_diff_mean'] >= 0.003 and res['exposure']['t'] >= 2,
    }
    res['criteria'] = j
    res['passed'] = all(j.values())
    res['elapsed_s'] = round(time.perf_counter() - t0, 1)
    (OUT / 'holdout_result.json').write_text(json.dumps(res, ensure_ascii=False, indent=2, default=float),
                                             encoding='utf-8')
    h.filter(pl.col('sel')).write_parquet(OUT / 'holdout_signals.parquet')
    log('[holdout] 判据 ' + ', '.join(f'{k2}={"✅" if v else "❌"}' for k2, v in j.items()))
    log(f'[holdout] 结论：{"通过" if res["passed"] else "不可用"}')
    return 0


def main() -> int:
    global LOG_FH
    ap = argparse.ArgumentParser()
    ap.add_argument('--stage', choices=['val', 'holdout'], default='val')
    args = ap.parse_args()
    LOG_FH = open(OUT / f'run_{args.stage}.log', 'w', encoding='utf-8')
    return stage_val() if args.stage == 'val' else stage_holdout()


if __name__ == '__main__':
    raise SystemExit(main())
