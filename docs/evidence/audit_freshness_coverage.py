import os, glob, json, bisect
from datetime import date
from pathlib import Path
import polars as pl

from src.data.dataset_contracts import CONTRACTS, STEP_DATASETS, LAG_TIERS

R = Path('data/local_store')
OUT = Path('work/数据时效与日更覆盖核查_2026-11-29_明细')
OUT.mkdir(parents=True, exist_ok=True)
TODAY = date(2026, 11, 29)

cal = pl.read_parquet(R / 'meta/trading_calendar/official_future.parquet')
latest = cal.filter(pl.col('trade_date') <= TODAY)['trade_date'].max()
idx = pl.read_parquet(R / 'quotes/index/sh/000001.SH.parquet').sort('date')
tdays = idx['date'].to_list()
latest_idx = tdays[-1]
print('LATEST_CAL', latest, 'LATEST_INDEX_BAR', latest_idx, 'CAL_MATCH', latest == latest_idx)
print('LAG_TIERS', LAG_TIERS)

step_map = {}
for step, keys in STEP_DATASETS.items():
    for k in keys:
        step_map.setdefault(k, []).append(step)

rows = []
for c in CONTRACTS:
    paths = sorted(glob.glob(str(R / c.pattern), recursive=True))
    n_files = len(paths)
    n_rows = 0
    maxd = None
    err = ''
    if paths:
        try:
            lf = pl.scan_parquet(paths)
            res = lf.select([
                pl.len().alias('n'),
                pl.col(c.date_column).max().alias('mx'),
            ]).collect()
            n_rows, maxd = int(res['n'][0]), res['mx'][0]
        except Exception as exc:  # noqa: BLE001 - 一次性取证脚本
            err = str(exc)[:120]
            try:
                mx = []
                for p in paths:
                    d = pl.read_parquet(p, columns=[c.date_column])
                    mx.append(d[c.date_column].max())
                    n_rows += d.height
                maxd = max(x for x in mx if x is not None)
            except Exception as exc2:  # noqa: BLE001 - 一次性取证脚本
                err = (err + ' | ' + str(exc2))[:160]
    if isinstance(maxd, str):
        maxd = date.fromisoformat(maxd[:10])
    lag = None
    if maxd is not None and latest_idx is not None:
        lag = len(tdays) - bisect.bisect_right(tdays, maxd)
    rows.append({
        'key': c.key,
        'label': c.label,
        'category': c.category,
        'pattern': c.pattern,
        'partition': c.partition,
        'files': n_files,
        'rows': n_rows,
        'max_date': str(maxd) if maxd else '',
        'trading_lag': lag if lag is not None else '',
        'steps': ','.join(step_map.get(c.key, [])),
        'max_lag_days': c.max_lag_days,
        'err': err,
    })

df = pl.DataFrame(rows).sort(['trading_lag', 'key'], descending=[True, False], nulls_last=True)
df.write_csv(OUT / 'contracts_末日与滞后.csv')
print('TABLES', df.height, 'MISSING_PATTERN', df.filter(pl.col('files') == 0).height)
print('--- lag>0 ---')
for r in df.filter(pl.col('trading_lag') > 0).rows(named=True):
    print(f"{r['key']:32s} lag={r['trading_lag']:>4} max={r['max_date']} steps={r['steps'] or '-'}")
print('--- lag<=0 with no step ---')
for r in df.filter((pl.col('trading_lag') <= 0) & (pl.col('steps') == '')).rows(named=True):
    print(f"{r['key']:32s} max={r['max_date']} label={r['label']}")
print('--- no step (all) ---', df.filter(pl.col('steps') == '').height)
for r in df.filter(pl.col('steps') == '').rows(named=True):
    print(f"{r['key']:32s} max={r['max_date']} lag={r['trading_lag']} label={r['label']}")
