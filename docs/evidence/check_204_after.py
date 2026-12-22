"""重建后复核：204 行消除/残留 + 新生越界（相对旧 204 集合）。只读。"""
import json
from pathlib import Path

import polars as pl

root = Path('data/local_store')
comp = pl.read_csv('docs/evidence/st_pending_20261130/limit_204_composition.csv')
comp = comp.with_columns(pl.col('trade_date').str.to_date())
old = {(str(r['trade_date']), r['ts_code']) for r in comp.iter_rows(named=True)}

months = sorted({d.strftime('%Y%m') for d in comp['trade_date'].to_list()})
lims = []
for m in months:
    p = root / 'meta/limit/daily' / f'limit_daily_{m}.parquet'
    if p.exists():
        lims.append(pl.read_parquet(p, columns=[
            'trade_date', 'ts_code', 'limit_pct', 'limit_up_price',
            'limit_down_price', 'suspended', 'limit_basis']))
lim = pl.concat(lims)
q = pl.scan_parquet(str(root / 'quotes/stock/**/*.parquet'),
                    extra_columns='ignore').select(
    'date', 'ts_code', 'close').collect()

comp2 = comp.join(lim, on=['trade_date', 'ts_code'], how='left').join(
    q, left_on=['trade_date', 'ts_code'], right_on=['date', 'ts_code'],
    how='left')
usable = comp2.filter(
    pl.col('limit_pct').is_not_null()
    & (pl.col('suspended') != True)  # noqa: E712
    & pl.col('limit_up_price').is_not_null()
    & (pl.col('close') > 0))
bad = usable.filter(
    (pl.col('close') > pl.col('limit_up_price') + 0.005)
    | (pl.col('close') < pl.col('limit_down_price') - 0.005))
print('204 行仍越界:', bad.height, ' / 消除:', comp2.height - bad.height)
print(bad.group_by('category').len().sort('len', descending=True))
bad.write_csv('work/limit_204_residual_after.csv')

# 全量新 A5 扫描（同 l0-health 口径），用于新生越界比对
rows = []
for path in sorted((root / 'meta/limit/daily').glob('limit_daily_[0-9]*.parquet')):
    part = pl.read_parquet(path, columns=[
        'trade_date', 'ts_code', 'limit_pct', 'limit_up_price',
        'limit_down_price', 'suspended'])
    j = part.join(q, left_on=['trade_date', 'ts_code'],
                  right_on=['date', 'ts_code'], how='inner')
    u = j.filter(pl.col('limit_pct').is_not_null()
                 & (pl.col('suspended') != True)  # noqa: E712
                 & pl.col('limit_up_price').is_not_null()
                 & (pl.col('close') > 0))
    b = u.filter((pl.col('close') > pl.col('limit_up_price') + 0.005)
                 | (pl.col('close') < pl.col('limit_down_price') - 0.005))
    if b.height:
        rows.append(b.select(['trade_date', 'ts_code']))
new = pl.concat(rows) if rows else pl.DataFrame(
    schema={'trade_date': pl.Date, 'ts_code': pl.Utf8})
new_set = {(str(r['trade_date']), r['ts_code']) for r in new.iter_rows(named=True)}
print('全量新 A5 越界:', len(new_set))
print('新生越界（不在旧 204 内）:', len(new_set - old))
print('旧 204 仍未消:', len(new_set & old))
json.dump({'a5_new': len(new_set), 'residual_204': bad.height,
           'new_born': len(new_set - old),
           'old_still': len(new_set & old)},
          open('work/limit_check_after.json', 'w', encoding='utf-8'),
          ensure_ascii=False, indent=2)
