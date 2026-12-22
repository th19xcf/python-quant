#!/usr/bin/env python3
"""只读探源：财务三表 ann_date 缺陷 + 逐年逐表覆盖率。不写 data/。"""
from __future__ import annotations

import json
from pathlib import Path

import polars as pl

ROOT = Path(r'e:\code\python\quant')
FIN = ROOT / 'data' / 'local_store' / 'meta' / 'financials'
OUT = ROOT / 'work'
TABLES = {'income': 'income.parquet', 'balance': 'balance.parquet', 'cashflow': 'cashflow.parquet'}
CORE = {'income': 'revenue', 'balance': 'total_assets', 'cashflow': 'net_cash_flow'}

basic = pl.read_parquet(ROOT / 'data' / 'local_store' / 'meta' / 'stock_basic.parquet').select(
    'ts_code', 'list_date', 'delist_date'
)

# ---------- 1. ann_date 缺陷 ----------
ann_rows = []
frames = {}
for name, fn in TABLES.items():
    df = pl.read_parquet(FIN / fn).select('ts_code', 'end_date', 'ann_date', 'ann_date_source', CORE[name])
    frames[name] = df
    d = df.with_columns(pl.col('end_date').dt.year().alias('year')).with_columns(
        (pl.col('ann_date') - pl.col('end_date')).dt.total_days().alias('lag'),
    )
    g = d.group_by('year').agg(
        pl.len().alias('rows'),
        pl.col('ts_code').n_unique().alias('symbols'),
        pl.col('ann_date').is_null().sum().alias('null_ann'),
        (pl.col('lag') <= 0).sum().alias('ann_le_end'),
        (pl.col('lag') < 0).sum().alias('ann_lt_end'),
        pl.col('lag').median().alias('lag_p50'),
        pl.col('lag').quantile(0.95).alias('lag_p95'),
        (pl.col('lag') > 300).sum().alias('lag_gt300'),
        pl.col(CORE[name]).is_null().sum().alias(f'{CORE[name]}_null'),
    )
    for r in g.iter_rows(named=True):
        ann_rows.append({'table': name, **r})
    src = df.with_columns(pl.col('end_date').dt.year().alias('year')).group_by(['year', 'ann_date_source']).agg(
        pl.len().alias('n')
    )
    for r in src.iter_rows(named=True):
        ann_rows.append({'table': name, 'year': r['year'], 'source_split': f"{r['ann_date_source']}={r['n']}"})

pl.DataFrame(ann_rows).sort(['table', 'year']).write_csv(OUT / '财务口径探源_2026-12-16_ann_date.csv')

# 三表同键 ann_date 全等率（pre/post 2010）
join = (
    frames['income'].select('ts_code', 'end_date', 'ann_date')
    .rename({'ann_date': 'a_i'})
    .join(frames['balance'].select('ts_code', 'end_date', 'ann_date').rename({'ann_date': 'a_b'}),
          on=['ts_code', 'end_date'], how='inner')
    .join(frames['cashflow'].select('ts_code', 'end_date', 'ann_date').rename({'ann_date': 'a_c'}),
          on=['ts_code', 'end_date'], how='inner')
)
eq = join.with_columns(
    ((pl.col('a_i') == pl.col('a_b')) & (pl.col('a_b') == pl.col('a_c'))).alias('eq3'),
    (pl.col('end_date') < pl.date(2010, 1, 1)).alias('pre2010'),
).group_by('pre2010').agg(pl.len().alias('n'), pl.col('eq3').sum().alias('n_eq'))

# ---------- 2. 覆盖率矩阵 ----------
periods = set()
for df in frames.values():
    periods |= set(df['end_date'].unique().to_list())
periods = sorted(p for p in periods if p is not None)

cov = []
for p in periods:
    active = basic.filter(
        (pl.col('list_date') <= p) & (pl.col('delist_date').is_null() | (pl.col('delist_date') >= p))
    ).height
    row = {'year': p.year, 'period': str(p), 'active_symbols': active}
    for name, df in frames.items():
        sub = df.filter(pl.col('end_date') == p)
        row[f'{name}_rows'] = sub.height
        row[f'{name}_symbols'] = sub['ts_code'].n_unique()
        row[f'{name}_core_null'] = int(sub[CORE[name]].is_null().sum())
    cov.append(row)
covdf = pl.DataFrame(cov).sort('period')
covdf.write_csv(OUT / '财务口径探源_2026-12-16_报告期覆盖.csv')

# 年汇总
yr = covdf.group_by('year').agg(
    pl.col('active_symbols').sum().alias('expected_4q'),
    pl.len().alias('periods_with_data'),
    *[pl.col(f'{n}_rows').sum().alias(f'{n}_rows') for n in TABLES],
)
yr = yr.with_columns(*[
    (pl.col(f'{n}_rows') / pl.col('expected_4q') * 100).round(1).alias(f'{n}_cov_pct') for n in TABLES
]).sort('year')
yr.write_csv(OUT / '财务口径探源_2026-12-16_缺口矩阵.csv')

summary = {
    'cross_table_eq': [
        {'pre2010': r['pre2010'], 'pairs': r['n'], 'eq3': r['n_eq'], 'rate': round(r['n_eq'] / r['n'] * 100, 2)}
        for r in eq.iter_rows(named=True)
    ],
    'pre2010_null_ann': {n: int(df.filter(pl.col('end_date') < pl.date(2010, 1, 1))['ann_date'].is_null().sum())
                          for n, df in frames.items()},
    'cov_2010_2015': [
        {r['name']: r['value'] for r in yr.filter(pl.col('year').is_in([2010, 2015, 2026])).unpivot(
            on=[f'{n}_cov_pct' for n in TABLES], index=['year'], variable_name='name', value_name='value'
        ).iter_rows(named=True)}
    ],
    'year_rows': yr.select('year', 'expected_4q', 'periods_with_data', 'income_rows', 'balance_rows', 'cashflow_rows',
                           'income_cov_pct', 'balance_cov_pct', 'cashflow_cov_pct').tail(20).to_dicts(),
}
print(json.dumps(summary, ensure_ascii=False, default=str)[:4000])
