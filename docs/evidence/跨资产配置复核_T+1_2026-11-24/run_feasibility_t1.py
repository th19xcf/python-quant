"""跨资产配置可行性检验（预注册对应实现，只读数据、不写库）。"""
import json
import numpy as np
import pandas as pd
from pathlib import Path
from scipy.stats import norm

ROOT = Path(__file__).resolve().parents[2]
OUT = Path(__file__).resolve().parent  # 输出到复核目录，不覆盖 11-22 冻结结果
STORE = ROOT / 'data' / 'local_store'

CODES = {
    '510300.SH': '沪深300', '511010.SH': '国债', '518880.SH': '黄金',
    '513500.SH': '标普500', '159920.SZ': '恒生', '513300.SH': '纳指',
}
ADJ = pd.read_parquet(STORE / 'factors' / 'fund_adj_factor.parquet')
ADJ = ADJ[['ts_code', 'trade_date', 'qfq_factor']]
ADJ['trade_date'] = pd.to_datetime(ADJ['trade_date'])

px = {}
for code in CODES:
    mkt = 'sh' if code.endswith('.SH') else 'sz'
    df = pd.read_parquet(STORE / f'quotes/fund/{mkt}/{code}.parquet')
    dcol = 'trade_date' if 'trade_date' in df.columns else df.columns[0]
    df = df[[dcol, 'close']].rename(columns={dcol: 'trade_date', 'close': 'close'})
    df['trade_date'] = pd.to_datetime(df['trade_date'])
    df = df.merge(ADJ[ADJ.ts_code == code], on='trade_date', how='left')
    df['qfq_factor'] = df['qfq_factor'].ffill()
    df['nav'] = df['close'] * df['qfq_factor']
    px[code] = df.set_index('trade_date')['nav'].sort_index()

nav = pd.DataFrame(px)
cal = nav['510300.SH'].dropna().index
nav = nav.reindex(cal).ffill()
ret = nav.pct_change()

# 月度末（用 510300 日历）
me = pd.Series(cal, index=cal).groupby([cal.year, cal.month]).max().values
me = pd.DatetimeIndex(me)
month_idx = {d: i for i, d in enumerate(cal)}

COST = 0.000825  # 16.5bp 往返（含冲击），按单边权重计

def form_weights(kind, asof, assets, params):
    r = ret.loc[:asof, assets]
    avail = [a for a in assets if nav.loc[:asof, a].dropna().shape[0] > 260]
    if not avail:
        return {}
    if kind == 'ew':
        return {a: 1 / len(avail) for a in avail}
    if kind == 'rp':
        win = r[avail].tail(params['rp_win'])
        vol = win.std() * np.sqrt(252)
        vol = vol.replace(0, np.nan).dropna()
        if len(vol) < 2:
            return {a: 1 / len(avail) for a in avail}
        w = (1 / vol); w = w / w.sum()
        cap = params['cap']
        for _ in range(10):
            over = w[w > cap]
            if over.empty:
                break
            excess = (over - cap).sum()
            w[over.index] = cap
            rest = w[w < cap]
            w[rest.index] += excess * rest / rest.sum()
        return w.to_dict()
    if kind == 'tsm':
        look = params['mom_win']
        mom = {}
        for a in avail:
            s = nav.loc[:asof, a].dropna()
            if len(s) > look:
                mom[a] = s.iloc[-1] / s.iloc[-1 - look] - 1
        mom = pd.Series(mom).dropna()
        pos = mom[mom > 0].sort_values(ascending=False).head(params['k'])
        if pos.empty:
            return {}
        return {a: 1 / len(pos) for a in pos.index}
    raise ValueError(kind)

def backtest(kind, assets, start, end, params):
    dates = cal[(cal >= start) & (cal <= end)]
    if len(dates) < 60:
        return None
    w = pd.Series(0.0, index=assets)
    port = pd.Series(index=dates, dtype=float)
    navv = 1.0
    turnover = 0.0
    cost_total = 0.0
    cur_w = None
    rebal_days = set(pd.DatetimeIndex(me[(me >= start) & (me <= end)]))
    pending = None
    for d in dates:
        # 复核修正（2026-11-24）：先用旧权重结算当日收益，再执行上一月末生成的目标权重
        # （T+1 收盘成交）。原实现在月末当天先换权重再吃当日收益，属前视。
        if cur_w is not None and cur_w.sum() > 0:
            r = ret.loc[d, assets].fillna(0.0)
            navv *= (1 + float((cur_w * r).sum()))
            cur_w = cur_w * (1 + r)
            if cur_w.sum() > 0:
                cur_w = cur_w / cur_w.sum()
        if pending is not None:
            tgt = pd.Series(0.0, index=assets)
            for a, wt in pending.items():
                tgt[a] = wt
            prev = pd.Series(0.0, index=assets) if cur_w is None else cur_w
            trade = (tgt - prev).abs().sum()
            c = trade * COST
            navv *= (1 - c)
            turnover += trade
            cost_total += c
            cur_w = tgt
            pending = None
        if d in rebal_days:
            pending = form_weights(kind, d, assets, params)
        port[d] = navv
    port = port.dropna()
    years = len(port) / 252
    cagr = port.iloc[-1] ** (1 / years) - 1
    dd = (port / port.cummax() - 1).min()
    r = port.pct_change().dropna()
    sharpe = r.mean() / r.std(ddof=1) * np.sqrt(252) if r.std() else 0
    return dict(nav=port, cagr=cagr, mdd=dd, sharpe=sharpe,
                calmar=cagr / abs(dd) if dd else np.nan,
                turnover=turnover / years, cost_drag=cost_total / years,
                years=years, r=r)

def bench(assets, start, end):
    d0 = cal[cal >= start][0]
    dates = cal[(cal >= start) & (cal <= end)]
    if len(dates) < 5:
        return None
    r = ret.loc[dates, '510300.SH'].fillna(0)
    navv = (1 - COST) * (1 + r).cumprod()
    years = len(dates) / 252
    cagr = navv.iloc[-1] ** (1 / years) - 1
    dd = (navv / navv.cummax() - 1).min()
    sh = r.mean() / r.std(ddof=1) * np.sqrt(252)
    return dict(nav=navv, cagr=cagr, mdd=dd, sharpe=sh,
                calmar=cagr / abs(dd), r=r, years=years)

def random_ports(assets, start, end, n=100):
    res = []
    for seed in range(n):
        rng = np.random.default_rng(seed)
        dates = cal[(cal >= start) & (cal <= end)]
        reb = pd.DatetimeIndex(me[(me >= start) & (me <= end)])
        navv = 1.0; w = None; out = []
        pend = None
        for d in dates:
            rr = ret.loc[d, assets].fillna(0.0)
            if w is not None:
                navv *= (1 + float((w * rr).sum()))
                w = w * (1 + rr); w = w / w.sum()
            if pend is not None:
                old = pd.Series(np.zeros(len(assets)), index=assets) if w is None else w
                navv *= (1 - COST * (pend - old).abs().sum())
                w = pend; pend = None
            if d in reb:
                pend = pd.Series(rng.dirichlet(np.ones(len(assets))), index=assets)
            out.append(navv)
        s = pd.Series(out, index=dates)
        years = len(s) / 252
        res.append(s.iloc[-1] ** (1 / years) - 1)
    return np.array(res)

def dsr(r, sr_trials, n_trials):
    T = len(r)
    sr = r.mean() / r.std(ddof=1)
    g3 = r.skew(); g4 = r.kurt() + 3
    v = np.var(sr_trials, ddof=1)
    g = 0.5772156649
    sr0 = np.sqrt(v) * ((1 - g) * norm.ppf(1 - 1 / n_trials) + g * norm.ppf(1 - 1 / (n_trials * np.e)))
    denom = np.sqrt(1 - g3 * sr + (g4 - 1) / 4 * sr ** 2)
    return norm.cdf((sr - sr0) * np.sqrt(T - 1) / denom), sr0

ARMS = {
    'main': (['510300.SH', '511010.SH', '518880.SH'], '2013-07-29'),
    'short': (['510300.SH', '511010.SH', '518880.SH', '513500.SH', '159920.SZ'], '2014-01-15'),
    'full': (['510300.SH', '511010.SH', '518880.SH', '513500.SH', '159920.SZ', '513300.SH'], '2020-11-05'),
}
END = pd.Timestamp('2026-10-31')
SEGS = [('S1_2014_2015', '2013-07-29', '2015-12-31'),
        ('S2_2016_2020', '2016-01-01', '2020-12-31'),
        ('S3_2021_2026', '2021-01-01', '2026-10-31')]

params_list = {
    'EW': ('ew', {}),
    'RP36': ('rp', {'rp_win': 756, 'cap': 0.60}),
    'TSM12': ('tsm', {'mom_win': 252, 'k': None}),
    'TSM6': ('tsm', {'mom_win': 126, 'k': None}),
    'TSM12K1': ('tsm', {'mom_win': 252, 'k': 1}),
}

rows = []
trials = []  # (name, daily r)
results = {}
for arm, (assets, start) in ARMS.items():
    b = bench(assets, pd.Timestamp(start), END)
    results[f'{arm}_BENCH'] = b
    rows.append(dict(arm=arm, form='BENCH', start=start, end='2026-10-31',
                     cagr=b['cagr'], mdd=b['mdd'], sharpe=b['sharpe'], calmar=b['calmar'],
                     turnover=0, cost_drag=0, years=b['years']))
    for pname, (kind, p) in params_list.items():
        p = dict(p)
        if p.get('k') is None:
            p['k'] = max(1, int(np.ceil(len(assets) / 2)))
        bt = backtest(kind, assets, pd.Timestamp(start), END, p)
        if bt is None:
            continue
        rows.append(dict(arm=arm, form=pname, start=start, end='2026-10-31',
                         cagr=bt['cagr'], mdd=bt['mdd'], sharpe=bt['sharpe'],
                         calmar=bt['calmar'], turnover=bt['turnover'],
                         cost_drag=bt['cost_drag'], years=bt['years']))
        results[f'{arm}_{pname}'] = bt
        trials.append(bt['r'])
        for sname, s0, s1 in SEGS:
            s0 = pd.Timestamp(max(pd.Timestamp(s0), pd.Timestamp(start)))
            s1 = pd.Timestamp(s1)
            sb = backtest(kind, assets, s0, s1, p)
            bb = bench(assets, s0, s1)
            if sb is None or sb['years'] < 2:
                rows.append(dict(arm=arm, form=pname + '@' + sname, start=str(s0.date()),
                                 end=str(s1.date()), cagr=np.nan, mdd=np.nan, sharpe=np.nan,
                                 calmar=np.nan, turnover=np.nan, cost_drag=np.nan, years=0))
                continue
            rows.append(dict(arm=arm, form=pname + '@' + sname, start=str(s0.date()),
                             end=str(s1.date()), cagr=sb['cagr'], mdd=sb['mdd'],
                             sharpe=sb['sharpe'], calmar=sb['calmar'],
                             turnover=sb['turnover'], cost_drag=sb['cost_drag'],
                             years=sb['years']))

# 随机对照（主臂）
assets, start = ARMS['main']
rnd = random_ports(assets, pd.Timestamp(start), END, 100)
p95 = float(np.percentile(rnd, 95))

# DSR（N=12，trial 池 = 本次实跑形态的日收益）
sr_trials = [(t.mean() / t.std(ddof=1)) for t in trials if len(t) > 60]
n_trials = 12
sr_trials_ex = {}
for _arm in ARMS:
    _b = results[f'{_arm}_BENCH']['r']
    _xs = [(results[f'{_arm}_{p}']['r'] - _b.reindex(results[f'{_arm}_{p}']['r'].index).fillna(0.0)).dropna()
           for p in params_list if f'{_arm}_{p}' in results]
    sr_trials_ex[_arm] = [x.mean() / x.std(ddof=1) for x in _xs if len(x) > 60]
verdict = {}
for arm in ARMS:
    b = results[f'{arm}_BENCH']
    for pname in params_list:
        key = f'{arm}_{pname}'
        if key not in results:
            continue
        bt = results[key]
        sub = [results.get(f'{arm}_{p}') for p in params_list if f'{arm}_{p}' in results]
        pos_segs = 0
        seg_total = 0
        for sname, _, _ in SEGS:
            rr = [x for x in rows if x['arm'] == arm and x['form'] == pname + '@' + sname]
            if rr and not np.isnan(rr[0]['cagr']):
                seg_total += 1
                s0 = pd.Timestamp(max(pd.Timestamp([s for n, s, _ in SEGS if n == sname][0]), pd.Timestamp(ARMS[arm][1])))
                s1 = pd.Timestamp([e for n, _, e in SEGS if n == sname][0])
                bb = bench(ARMS[arm][0], s0, s1)
                if bb is not None and rr[0]['cagr'] - bb['cagr'] > 0:
                    pos_segs += 1
        # 复核修正：DSR 改对「策略 − 基准」日超额（原实现对策略自身收益，检验不了是否胜基准）
        ex_r = (bt['r'] - b['r'].reindex(bt['r'].index).fillna(0.0)).dropna()
        d, sr0 = dsr(ex_r, sr_trials_ex.get(arm, sr_trials), n_trials)
        ex = bt['cagr'] - b['cagr']
        p1 = ex >= 0.01
        p2 = d >= 0.95
        p3 = (bt['cagr'] > p95) if arm == 'main' else None
        p4 = pos_segs >= 2
        p5 = bt['mdd'] >= b['mdd'] - 0.05
        verdict[key] = dict(excess=ex, dsr=d, p95=p95 if arm == 'main' else None,
                            seg_pos=f'{pos_segs}/{seg_total}', p1=p1, p2=p2, p3=p3, p4=p4, p5=p5,
                            passed=bool(p1 and p2 and p5 and p4 and (p3 if p3 is not None else True)))

df = pd.DataFrame(rows)
df.to_csv(OUT / 'metrics.csv', index=False, encoding='utf-8-sig')
with open(OUT / 'verdict.json', 'w', encoding='utf-8') as f:
    json.dump({'p95_random': p95, 'verdict': verdict}, f, ensure_ascii=False, indent=2, default=float)
print('p95_random_annual', round(p95, 4))
for k, v in verdict.items():
    print(k, {kk: (round(vv, 4) if isinstance(vv, float) else vv) for kk, vv in v.items()})
