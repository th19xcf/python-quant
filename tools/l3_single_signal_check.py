#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/dataset_health_check.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""L3 单信号/单因子检验（只读）：510880 PB 五年分位时序择时 + 拐点纸面 2 日信号。

预注册见 docs/evidence/L3_单信号检验_20261130/预注册.md（运行前冻结）。
本脚本只读 data/ 与 work/，输出写到 docs/evidence/L3_单信号检验_20261130/。
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl
from scipy.stats import rankdata, spearmanr

ROOT = Path(__file__).resolve().parents[1]
VAL_CSV = ROOT / 'work' / '宽基beta_2026-11-21' / 'official_valuation_monthly.csv'
ETF_PARQUET = ROOT / 'data' / 'local_store' / 'quotes' / 'fund' / 'sh' / '510880.SH.parquet'
PAPER_CSV = ROOT / 'work' / '纸面验证_2日_2026-11-22' / 'forward' / 'signals.csv'
OUT_DIR = ROOT / 'docs' / 'evidence' / 'L3_单信号检验_20261130'

SEED = 20261130
N_PLACEBO = 200
GROUPS = 5
ROLL_IC_WIN = 36
NW_LAG = 3
PASS = {'rank_ic': 0.02, 'icir': 0.3, 'nw_t': 2.0, 'mono': 0.8, 'half_life': 1.0,
        'year_pos': 0.60, 'placebo_pct': 0.95, 'max_corr': 0.70, 'min_windows': 30}


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open('rb') as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b''):
            h.update(chunk)
    return h.hexdigest()


def nw_t(y: np.ndarray, x: np.ndarray, lag: int = NW_LAG) -> float:
    """OLS y = a + b*x 的 Newey-West(Bartlett) 斜率 t 值。"""
    X = np.column_stack([np.ones(len(x)), x])
    beta = np.linalg.lstsq(X, y, rcond=None)[0]
    e = y - X @ beta
    xinv = np.linalg.inv(X.T @ X)
    s = np.zeros((2, 2))
    for l in range(lag + 1):
        w = 1.0 - l / (lag + 1.0)
        if l == 0:
            g = (X * e[:, None]).T @ (X * e[:, None])
            s += w * g
        else:
            g = (X[l:] * e[l:, None]).T @ (X[:-l] * e[:-l, None])
            s += w * (g + g.T)
    v = xinv @ s @ xinv
    return float(beta[1] / np.sqrt(v[1, 1]))


def sp(a, b) -> float:
    a = np.asarray(a, dtype=float)
    b = np.asarray(b, dtype=float)
    m = np.isfinite(a) & np.isfinite(b)
    if m.sum() < 3:
        return float('nan')
    return float(spearmanr(a[m], b[m]).statistic)


def load_monthly():
    v = pd.read_csv(VAL_CSV, parse_dates=['signal_date'])
    a = (v[v['index_code'] == '000015.SH'][['signal_date', 'pb', 'pb_pct_60']]
         .sort_values('signal_date').drop_duplicates('signal_date').copy())
    a['ym'] = a['signal_date'].dt.to_period('M')

    q = pl.read_parquet(ETF_PARQUET).to_pandas()
    q['date'] = pd.to_datetime(q['date'])
    q = q.sort_values('date')
    q['close_hfq'] = q['close'].astype(float) * q['hfq_factor'].astype(float)
    q['ma200'] = q['close_hfq'].rolling(200, min_periods=200).mean()
    q['ym'] = q['date'].dt.to_period('M')
    m = q.groupby('ym', group_keys=False).tail(1).set_index('ym')[['date', 'close_hfq', 'ma200']]
    px = m['close_hfq']

    df = a.merge(m, left_on='ym', right_index=True, how='left').sort_values('ym').reset_index(drop=True)
    df['f'] = 1.0 - df['pb_pct_60']
    df['close_next'] = [px.get(p + 1, np.nan) for p in df['ym']]
    df['r_next'] = df['close_next'] / df['close_hfq'] - 1.0
    df['mom12_1'] = [px.get(p - 1, np.nan) / px.get(p - 12, np.nan) - 1.0 for p in df['ym']]
    df['mom3'] = [px.get(p, np.nan) / px.get(p - 3, np.nan) - 1.0 for p in df['ym']]
    df['rev1'] = [px.get(p, np.nan) / px.get(p - 1, np.nan) - 1.0 for p in df['ym']]
    df['ma200_dev'] = df['close_hfq'] / df['ma200'] - 1.0
    return df, px, a


def object_a(df: pd.DataFrame, px: pd.Series):
    lo, hi = pd.Period('2017-01', 'M'), pd.Period('2026-09', 'M')
    s = df[(df['ym'] >= lo) & (df['ym'] <= hi) & df['f'].notna() & df['r_next'].notna()].copy()
    s = s.sort_values('ym').reset_index(drop=True)
    n = len(s)
    f, r = s['f'].to_numpy(), s['r_next'].to_numpy()

    ic = sp(f, r)
    x = rankdata(f) / n
    t_nw = nw_t(r, x)

    roll = [sp(f[i:i + ROLL_IC_WIN], r[i:i + ROLL_IC_WIN])
            for i in range(0, n - ROLL_IC_WIN + 1)]
    roll = np.array([v for v in roll if np.isfinite(v)])
    icir = float(roll.mean() / roll.std(ddof=1)) if roll.size > 2 and roll.std(ddof=1) > 0 else float('nan')

    grp = pd.qcut(s['f'].rank(method='first'), GROUPS, labels=False)
    gmean = [float(r[grp.to_numpy() == k].mean()) for k in range(GROUPS)]
    gcnt = [int((grp.to_numpy() == k).sum()) for k in range(GROUPS)]
    mono = sp(np.arange(1, GROUPS + 1), gmean)

    ics = {}
    for h in range(1, 7):
        idx = list(range(0, n - h, h))
        fh = f[idx]
        rh = np.array([px.get(s['ym'].iloc[i] + h, np.nan) / px.get(s['ym'].iloc[i], np.nan) - 1.0
                       for i in idx])
        ics[h] = sp(fh, rh)
    ic1 = ics[1]
    half_life = 0.0
    if np.isfinite(ic1) and ic1 > 0:
        half_life = 6.0
        for h in range(2, 7):
            if np.isfinite(ics[h]) and ics[h] <= 0.5 * ic1:
                prev = ics[h - 1]
                half_life = (h - 1) + (prev - 0.5 * ic1) / (prev - ics[h]) if prev != ics[h] else h
                break

    years = {}
    for y, g in s.groupby(s['ym'].astype(str).str[:4]):
        if len(g) >= 6:
            years[y] = sp(g['f'], g['r_next'])
    ypos = float(np.mean([v > 0 for v in years.values()])) if years else float('nan')

    segs = {'2017-01~2021-12': (pd.Period('2017-01', 'M'), pd.Period('2021-12', 'M')),
            '2022-01~2026-09': (pd.Period('2022-01', 'M'), pd.Period('2026-09', 'M'))}
    seg_ic = {}
    for name, (a, b) in segs.items():
        g = s[(s['ym'] >= a) & (s['ym'] <= b)]
        seg_ic[name] = sp(g['f'], g['r_next'])

    rng = np.random.default_rng(SEED)
    placebo = np.array([sp(rng.permutation(f), r) for _ in range(N_PLACEBO)])
    placebo = placebo[np.isfinite(placebo)]
    placebo_pct = float((placebo < ic).mean()) if np.isfinite(ic) else float('nan')

    corr = {}
    for col in ['mom12_1', 'mom3', 'rev1', 'ma200_dev']:
        corr[col] = sp(s['f'], s[col])
    max_corr = float(np.nanmax(np.abs(list(corr.values())))) if corr else float('nan')

    crit = {
        'rank_ic': {'value': ic, 'threshold': PASS['rank_ic'], 'pass': bool(ic >= PASS['rank_ic'])},
        'icir': {'value': icir, 'threshold': PASS['icir'], 'pass': bool(icir >= PASS['icir'])},
        'nw_t': {'value': t_nw, 'threshold': PASS['nw_t'], 'pass': bool(t_nw >= PASS['nw_t'])},
        'mono': {'value': mono, 'threshold': PASS['mono'], 'pass': bool(mono >= PASS['mono'])},
        'half_life': {'value': half_life, 'threshold': PASS['half_life'],
                      'pass': bool(half_life >= PASS['half_life'])},
        'year_pos': {'value': ypos, 'threshold': PASS['year_pos'], 'pass': bool(ypos >= PASS['year_pos'])},
        'segments_same_sign': {'value': seg_ic,
                               'pass': bool(all(np.isfinite(v) and v > 0 for v in seg_ic.values()))},
        'placebo_pct': {'value': placebo_pct, 'threshold': PASS['placebo_pct'],
                        'pass': bool(placebo_pct >= PASS['placebo_pct'])},
        'max_corr': {'value': max_corr, 'threshold': PASS['max_corr'],
                     'pass': bool(max_corr <= PASS['max_corr'])},
        'windows': {'value': n, 'threshold': PASS['min_windows'], 'pass': bool(n >= PASS['min_windows'])},
    }
    return {
        'sample': {'start': str(s['ym'].iloc[0]), 'end': str(s['ym'].iloc[-1]), 'n_pairs': n,
                   'independent_windows': n, 'holding_days_approx': 21},
        'rank_ic': ic, 'icir': icir, 'nw_t': t_nw, 'nw_lag': NW_LAG,
        'rolling_ic': {'window': ROLL_IC_WIN, 'n': int(roll.size), 'mean': float(roll.mean()),
                       'std': float(roll.std(ddof=1))},
        'groups': {'n_groups': GROUPS, 'counts': gcnt, 'mean_next_ret': gmean, 'spearman': mono},
        'ic_by_horizon': {str(k): v for k, v in ics.items()}, 'half_life_months': half_life,
        'by_year_ic': years, 'year_positive_share': ypos,
        'segments_ic': seg_ic,
        'placebo': {'n': int(placebo.size), 'seed': SEED, 'actual_ic': ic,
                    'p95': float(np.quantile(placebo, 0.95)) if placebo.size else float('nan'),
                    'percentile': placebo_pct},
        'corr_existing': corr, 'max_abs_corr': max_corr,
        'criteria': crit,
        'overall_pass': bool(all(v['pass'] for v in crit.values())),
    }


def trading_days():
    q = pl.read_parquet(ETF_PARQUET, columns=['date']).to_pandas()
    return np.array(sorted(pd.to_datetime(q['date']).unique()))


def object_b():
    p = pd.read_csv(PAPER_CSV, dtype=str)
    if 'status' not in p.columns or p.empty:
        return {'applicable': True, 'overall_pass': False, 'reason': '纸面记录为空'}
    p['net_ret'] = pd.to_numeric(p['net_ret'], errors='coerce')
    settled = p[p['status'] == 'settled'].copy()
    n_trades = int(len(settled))
    n_days = int(settled['signal_date'].nunique()) if n_trades else 0
    net = settled['net_ret'].astype(float)
    total = float(net.sum())
    by_day = settled.groupby('signal_date')['net_ret'].sum()
    by_stock = settled.groupby('ts_code')['net_ret'].sum()

    cal = trading_days()
    windows = []
    for d in sorted(settled['signal_date'].unique()):
        t = np.datetime64(d, 'D')
        pos = int(np.searchsorted(cal, t))
        if pos + 2 >= len(cal):
            continue
        windows.append((cal[pos + 1], cal[pos + 2]))
    windows.sort()
    indep, last_exit = 0, None
    for en, ex in windows:
        if last_exit is None or en > last_exit:
            indep += 1
            last_exit = ex

    metrics = {
        'n_trades': n_trades, 'n_signal_days': n_days, 'independent_windows': indep,
        'mean_net': float(net.mean()) if n_trades else float('nan'),
        'median_net': float(net.median()) if n_trades else float('nan'),
        'hit_rate_net_ge_2pct': float((net >= 0.02).mean()) if n_trades else float('nan'),
        'sum_net': total,
        'max_day_share': float(by_day.max() / total) if n_trades and total > 0 else float('nan'),
        'max_stock_share': float(by_stock.max() / total) if n_trades and total > 0 else float('nan'),
    }
    rule_card = {
        'hit_rate_ge_37pct': bool(metrics['hit_rate_net_ge_2pct'] >= 0.37),
        'mean_net_gt_0': bool(metrics['mean_net'] > 0),
        'max_day_share_le_25pct': bool(metrics['max_day_share'] <= 0.25),
        'max_stock_share_le_25pct': bool(metrics['max_stock_share'] <= 0.25),
    }
    unavailable = ['rank_ic', 'icir', 'nw_t', 'mono', 'half_life', 'year_pos',
                   'segments_same_sign', 'placebo_pct', 'corr_existing']
    crit = {k: {'value': None, 'pass': False,
                'reason': '纸面记录只登记选中标的，无逐日横截面与非选中对照，不可计算'}
            for k in unavailable}
    return {
        'applicable': True,
        'source': str(PAPER_CSV.relative_to(ROOT)),
        'as_of': datetime.fromtimestamp(PAPER_CSV.stat().st_mtime).strftime('%Y-%m-%d'),
        'window_note': '持有期 2 个交易日 ≤20，不触发 RD-6 的独立窗口 ≥30 强制门槛；独立窗口数仅报告。',
        'paper_metrics': metrics,
        'rule_card_criteria': rule_card,
        'criteria': crit,
        'overall_pass': bool(all(v['pass'] for v in crit.values())),
        'historical_closed_evidence': 'RD-4：上涨启动拐点与拐点后 2 日持有 + vol20/rs20 组合已关闭；'
                                      '5% 档 5/10/20 日超额均值 −0.43%/−0.40%/−0.56%，逐年正比例 0%/8%/0%，'
                                      '三段全负，安慰剂分位 0.00（docs/上涨启动拐点_2026-11-22.md）。',
    }


def main() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    df, px, a = load_monthly()
    res_a = object_a(df, px)
    res_b = object_b()
    res_c = {
        'applicable': False,
        'object': '固定权重 ETF 底仓（510300.SH/511010.SH/518880.SH 各 1/3，月频调回等权）',
        'reason': '静态权重配置，无随时间变化的信号值、无排序、无信号→次期收益的预测关系；'
                  'RankIC/ICIR/分组单调性/半衰期/安慰剂均以可排序信号为前提，静态权重下无定义。'
                  '底仓是基准/风险预算载体，不属于单信号 alpha 候选，L3 判据不适用。',
    }
    pct60 = a['pb_pct_60'].dropna()
    out = {
        'generated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        'script': str(Path(__file__).resolve().relative_to(ROOT)),
        'script_sha256': sha256(Path(__file__).resolve()),
        'data_basis': {
            'valuation_csv': str(VAL_CSV.relative_to(ROOT)),
            'valuation_sha256': sha256(VAL_CSV),
            'index': '000015.SH', 'index_rows': int(len(a)),
            'first_month': str(a['signal_date'].min().date()), 'last_month': str(a['signal_date'].max().date()),
            'pct60_first_month': str(a.loc[a['pb_pct_60'].notna(), 'signal_date'].min().date()),
            'pct60_nonnull': int(pct60.size),
            'etf': '510880.SH', 'etf_parquet': str(ETF_PARQUET.relative_to(ROOT)),
            'etf_sha256': sha256(ETF_PARQUET),
            'paper_csv': str(PAPER_CSV.relative_to(ROOT)), 'paper_sha256': sha256(PAPER_CSV),
        },
        'object_A_pb_timing': res_a,
        'object_B_paper_2d': res_b,
        'object_C_fixed_weight_etf': res_c,
    }
    (OUT_DIR / 'metrics.json').write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding='utf-8')
    print(json.dumps({
        'A_pass': res_a['overall_pass'], 'A_ic': res_a['rank_ic'], 'A_icir': res_a['icir'],
        'A_t': res_a['nw_t'], 'A_mono': res_a['groups']['spearman'], 'A_year_pos': res_a['year_positive_share'],
        'A_placebo_pct': res_a['placebo']['percentile'], 'A_max_corr': res_a['max_abs_corr'],
        'B_pass': res_b['overall_pass'], 'B_metrics': res_b['paper_metrics'],
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
