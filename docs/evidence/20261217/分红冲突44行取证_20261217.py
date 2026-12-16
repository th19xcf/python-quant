# ruff: noqa: T201
"""只读取证：主仓 stock_dividend 成品 vs 备份仓分片在 cash_div 上的 44 行版本冲突。

口径与 `docs/evidence/20261217/分红分片回迁_2026-12-17.md` 一致：分片
`(symbol, ex_date, round(cash_div,4))` 三元组在主仓同精度三元组集合中不存在的行。
只读成品与分片，不写 data/local_store；只落 `docs/evidence/20261217/分红金额冲突44行.csv`。

用法::

    .venv\\Scripts\\python.exe docs/evidence/20261217/分红冲突44行取证_20261217.py
"""
from __future__ import annotations

import glob
from pathlib import Path

import polars as pl

ROOT = Path(r'E:\code\python\quant')
MAIN = ROOT / 'data/local_store/factors/stock_dividend.parquet'
SHARD = Path(r'G:\git\python-quant/backups/critical_assets/data/local_store'
             r'/factors/rebuild/stock_dividend_parts')
OUT = ROOT / 'docs/evidence/20261217/分红金额冲突44行.csv'
MAIN_COLS = ['symbol', 'ex_date', 'cash_div', 'share_div', 'name', 'ts_code',
             'report_period', 'report_date', 'plan_notice_date', 'notice_date',
             'progress', 'source', 'total_div', 'total_div_est_all', 'est_total_share',
             'total_div_est_float', 'est_float_share', 'total_div_est_rec_all',
             'est_rec_total_share', 'cash_div_fix', 'cash_div_diluted']


def load_shards() -> pl.DataFrame:
    frames = []
    for p in sorted(SHARD.glob('*.parquet')):
        p = str(p)
        frames.append(pl.read_parquet(p).select(
            'symbol', 'name', 'ex_date', 'cash_div', 'share_div', 'total_div',
            'total_shares', 'source', 'report_period', 'report_date',
            'plan_notice_date', 'notice_date', 'progress',
        ).with_columns(pl.lit(Path(p).name).alias('shard_file')))
    for p in sorted((SHARD / 'cninfo').glob('*.parquet')):
        p = str(p)
        d = pl.read_parquet(p)
        frames.append(d.select('ex_date', 'cash_div', 'share_div', 'notice_date')
                      .with_columns(
                          pl.lit(Path(p).stem).alias('symbol'),
                          pl.lit(None, dtype=pl.String).alias('name'),
                          pl.lit(None, dtype=pl.Float64).alias('total_div'),
                          pl.lit(None, dtype=pl.Float64).alias('total_shares'),
                          pl.lit('cninfo').alias('source'),
                          pl.lit(None, dtype=pl.Date).alias('report_period'),
                          pl.lit(None, dtype=pl.String).alias('report_date'),
                          pl.lit(None, dtype=pl.Date).alias('plan_notice_date'),
                          pl.lit(None, dtype=pl.String).alias('progress'),
                          pl.lit('cninfo/' + Path(p).name).alias('shard_file')))
    return pl.concat(frames, how='diagonal_relaxed')


def classify(r: dict, main_vals: list[float], shard_multi: list[float]) -> tuple[str, str]:
    """返回 (证据档, 归因)。"""
    mc, sc = r['m_cash'], r['cash_div']
    tier = ('主仓公告回填(URL)' if (r['m_source'] or '').startswith('cash=交易所公告')
            else '主仓审计修正(无URL)' if (r['m_source'] or '').startswith('audit_fix')
            else f"主仓旧源({r['m_source']})")
    # 1) 分片同键拆成多笔、合计等于成品
    if len(shard_multi) > 1 and mc and abs(sum(shard_multi) - mc) < 1e-4:
        return tier, f'两边口径不同(分片同键{len(shard_multi)}笔,合计等于成品)'
    # 2) 每10股 vs 每股
    if mc and sc:
        rt = sc / mc
        if abs(rt - 10) < 0.02 or abs(rt - 0.1) < 0.002:
            return tier, '两边口径不同(每10股vs每股)'
    # 3) 主仓公告回填
    if tier.startswith('主仓公告'):
        return tier, '成品正确(交易所公告回填标记)'
    # 4) 内部总额倒算
    imps = [v for v in (r['m_imp_all'], r['m_imp_float'], r['m_imp_rec']) if v]
    if imps:
        imp = sum(imps) / len(imps)
        tol = max(0.01, abs(imp) * 0.02)
        if abs(imp - mc) <= tol and abs(imp - sc) > tol:
            return tier, '成品正确(主仓总额倒算一致)'
        if abs(imp - sc) <= tol and abs(imp - mc) > tol:
            return tier, '分片正确(主仓总额倒算一致)'
    if tier.startswith('主仓审计'):
        return tier, '待复核(审计修正值与分片不一致,无公告URL)'
    return tier, '无法判定'


def main() -> None:
    m = pl.read_parquet(MAIN).select(MAIN_COLS)
    s = load_shards()

    m4 = m.drop_nulls('ex_date').with_columns(
        pl.col('cash_div').round(4).alias('c4')).select(['symbol', 'ex_date', 'c4']).unique()
    s4 = s.drop_nulls('ex_date').with_columns(
        pl.col('cash_div').round(4).alias('c4')).drop_nulls('cash_div')
    diff = s4.join(m4, on=['symbol', 'ex_date', 'c4'], how='anti')
    conf = diff.unique(subset=['symbol', 'ex_date', 'c4'], keep='first', maintain_order=True)

    print({'shard_rows': s.height, 'shard_triples_4dp': s4.select(
        ['symbol', 'ex_date', 'c4']).unique().height, 'conflict_rows_4dp': conf.height,
        'conflict_keys': conf.select(['symbol', 'ex_date']).unique().height,
        'conflict_symbols': conf['symbol'].n_unique()})

    rows = []
    for r in conf.iter_rows(named=True):
        key = (r['symbol'], r['ex_date'])
        cand = m.filter((pl.col('symbol') == key[0]) & (pl.col('ex_date') == key[1]))
        if cand.height == 0:
            continue
        cand = cand.with_columns((pl.col('cash_div') - r['cash_div']).abs().alias('_a')).sort('_a')
        best = cand.row(0, named=True)
        main_vals = sorted({round(v, 8) for v in cand['cash_div'].to_list() if v is not None})
        shard_multi = sorted({round(v, 8) for v in s.filter(
            (pl.col('symbol') == key[0]) & (pl.col('ex_date') == key[1]))['cash_div'].to_list()
            if v is not None})
        imp_all = (best['total_div_est_all'] / best['est_total_share']
                   if best['total_div_est_all'] and best['est_total_share'] else None)
        imp_float = (best['total_div_est_float'] / best['est_float_share']
                     if best['total_div_est_float'] and best['est_float_share'] else None)
        imp_rec = (best['total_div_est_rec_all'] / best['est_rec_total_share']
                   if best['total_div_est_rec_all'] and best['est_rec_total_share'] else None)
        rec = {
            'symbol': r['symbol'], 'ts_code': best['ts_code'],
            'name': best['name'] or r['name'],
            'ex_date': str(r['ex_date']),
            'cash_div_main': best['cash_div'], 'cash_div_shard': r['cash_div'],
            'diff_main_minus_shard': round((best['cash_div'] or 0) - r['cash_div'], 8),
            'ratio_shard_over_main': (round(r['cash_div'] / best['cash_div'], 6)
                                      if best['cash_div'] else None),
            'share_div_main': best['share_div'], 'share_div_shard': r['share_div'],
            'main_source': best['source'], 'main_report_period': str(best['report_period'] or ''),
            'main_report_date': best['report_date'],
            'main_plan_notice': str(best['plan_notice_date'] or ''),
            'main_notice_date': str(best['notice_date'] or ''), 'main_progress': best['progress'],
            'main_cash_values_same_key': ','.join(str(v) for v in main_vals),
            'shard_source': r['source'], 'shard_file': r['shard_file'],
            'shard_report_period': str(r['report_period'] or ''),
            'shard_report_date': r['report_date'],
            'shard_plan_notice': str(r['plan_notice_date'] or ''),
            'shard_notice_date': str(r['notice_date'] or ''), 'shard_progress': r['progress'],
            'shard_cash_values_same_key': ','.join(str(v) for v in shard_multi),
            'shard_total_div': r['total_div'], 'shard_total_shares': r['total_shares'],
            'main_total_div': best['total_div'],
            'main_total_div_est_all': best['total_div_est_all'],
            'main_est_total_share': best['est_total_share'],
            'main_implied_all': round(imp_all, 6) if imp_all else None,
            'main_implied_float': round(imp_float, 6) if imp_float else None,
            'main_implied_rec': round(imp_rec, 6) if imp_rec else None,
            'main_cash_div_fix': best['cash_div_fix'],
            'main_cash_div_diluted': best['cash_div_diluted'],
            'm_cash': best['cash_div'], 'm_source': best['source'],
            'm_imp_all': imp_all, 'm_imp_float': imp_float, 'm_imp_rec': imp_rec,
        }
        rec['evidence_tier'], rec['verdict'] = classify(rec, main_vals, shard_multi)
        rows.append({k: v for k, v in rec.items() if not k.startswith('m_')})

    out = pl.DataFrame(rows).sort(['symbol', 'ex_date'])
    OUT.write_csv(out)
    print(f'written={OUT} rows={out.height}')
    print(out.group_by('verdict').len().sort('len', descending=True).write_csv())
    print(out.group_by('evidence_tier').len().sort('len', descending=True).write_csv())
    print(out.select(['symbol', 'name', 'ex_date', 'cash_div_main', 'cash_div_shard',
                      'diff_main_minus_shard', 'main_implied_all', 'main_source',
                      'evidence_tier', 'verdict']).write_csv())


if __name__ == '__main__':
    main()
