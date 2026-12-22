# ruff: noqa: T201
"""备份仓 stock_dividend 分片缺失键回迁主仓成品（2026-12-17）。

依据 `docs/evidence/20261216/备份仓独有分片删除记录.md`：54 个分片（含 cninfo/ 8 件）
相对主仓成品有缺失键，本脚本把这些缺失键并进主仓成品，只追加不修改不删行。

用法::

    .venv\\Scripts\\python.exe docs/evidence/20261217/分红分片回迁复核_20261217.py
    .venv\\Scripts\\python.exe docs/evidence/20261217/分红分片回迁复核_20261217.py --apply \\
        --allow-standalone --standalone-reason "备份仓分红分片缺失键回迁"
"""
from __future__ import annotations

import json
import shutil
import sys
from datetime import date
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.data.dataset_contracts import register_dataset, write_dataset  # noqa: E402
from src.utils.hashing import sha256_file  # noqa: E402

MAIN = ROOT / 'data/local_store/factors/stock_dividend.parquet'
BACKUP_DIR = ROOT / 'data/local_store/factors/_backup'
BACKUP = BACKUP_DIR / 'stock_dividend_20261217_pre_shard_backfill.parquet'
SHARD = Path(r'G:\git\python-quant/backups/critical_assets/data/local_store'
             r'/factors/rebuild/stock_dividend_parts')
REL = 'backups/critical_assets/data/local_store/factors/rebuild/stock_dividend_parts'
DATE_MIN, DATE_MAX = date(1990, 1, 1), date(2026, 12, 31)
KEY = ['symbol', 'ex_date', 'cash_div_k']
PK = ['ts_code', 'ex_date', 'dividend_year', 'report_date', 'source']
APPLY = '--apply' in sys.argv


def _k(df: pl.DataFrame) -> set:
    return set(df.with_columns(pl.col('cash_div').round(6).alias('cash_div_k'))
               .select(KEY).iter_rows())


def _scale_ratio(shard: pl.DataFrame, main: pl.DataFrame, col: str) -> dict:
    """重叠 (symbol, ex_date) 上判定量纲：1x / 1e4 命中计数。"""
    if col not in shard.columns:
        return {'overlap': 0, 'x1': 0, 'x1e4': 0, 'both_null': 0}
    j = shard.select(['symbol', 'ex_date', col]).join(
        main.select(['symbol', 'ex_date', pl.col(col).alias(col + '_m')]),
        on=['symbol', 'ex_date'], how='inner')
    both = j.filter(pl.col(col).is_not_null() & pl.col(col + '_m').is_not_null())
    return {'overlap': j.height, 'x1': int((both[col] - both[col + '_m']).abs().le(1e-9).sum()),
            'x1e4': int((both[col] * 1e4 - both[col + '_m']).abs().le(1e-6).sum()),
            'both_null': int(j.filter(pl.col(col).is_null() & pl.col(col + '_m').is_null()).height)}


def main() -> dict:
    main_df = pl.read_parquet(MAIN)
    schema = main_df.schema
    sym_files = sorted(SHARD.glob('*.parquet'))
    cn_files = sorted(SHARD.glob('cninfo/*.parquet'))
    sym_shards = [{'path': p, 'df': pl.read_parquet(p)} for p in sym_files]
    cn_shards = [{'path': p, 'symbol': p.stem, 'df': pl.read_parquet(p)} for p in cn_files]
    stat: dict = {
        'main_rows': main_df.height,
        'shard_symbol_files': len(sym_shards), 'shard_cninfo_files': len(cn_shards),
        'shard_symbol_rows': sum(s['df'].height for s in sym_shards),
        'shard_cninfo_rows': sum(s['df'].height for s in cn_shards),
        'schema_outliers': [str(s['path']) for s in sym_shards + cn_shards
                            if len(s['df'].columns) not in (5, 19)],
        'main_total_div_notnull': main_df['total_div'].null_count(),
    }

    # --- 量纲判定：逐分片 -------------------------------------------------
    per_file = []
    for s in sym_shards:
        rc = _scale_ratio(s['df'], main_df, 'cash_div')
        rt = _scale_ratio(s['df'], main_df, 'total_div')
        sc = 1e4 if (rc['x1e4'] > rc['x1']) else 1.0
        per_file.append({'file': s['path'].name, 'cash': rc, 'total': rt, 'cash_scale': sc})
        s['cash_scale'] = sc
    for s in cn_shards:
        d = s['df'].with_columns(pl.lit(s['symbol']).alias('symbol'))
        rc = _scale_ratio(d, main_df, 'cash_div')
        sc = 1e4 if (rc['x1e4'] > rc['x1']) else 1.0
        per_file.append({'file': 'cninfo/' + s['path'].name, 'cash': rc, 'cash_scale': sc})
        s['cash_scale'] = sc
    stat['cash_scale_1e4_files'] = [f['file'] for f in per_file if f['cash_scale'] == 1e4]
    stat['cash_overlap0_files'] = [f['file'] for f in per_file if f['cash']['overlap'] == 0]
    stat['cash_overlap_no_value'] = [
        f['file'] for f in per_file
        if f['cash']['overlap'] and f['cash']['x1'] + f['cash']['x1e4'] == 0]
    stat['total_div_scaled_any'] = any(
        f.get('total', {}).get('x1e4', 0) > f.get('total', {}).get('x1', 0) for f in per_file)

    # --- 组装候选行 -------------------------------------------------------
    frames = []
    for s in sym_shards:
        frames.append(s['df'].with_columns(
            (pl.col('cash_div') * s['cash_scale']).alias('cash_div'),
            pl.lit(f"{REL}/{s['path'].name}").alias('source'),
            pl.col('report_date').alias('report_period'),
            pl.col('plan_notice_date').alias('rd_src'), pl.lit(True).alias('_sym_shard'),
        ))
    for s in cn_shards:
        frames.append(s['df'].with_columns(
            (pl.col('cash_div') * s['cash_scale']).alias('cash_div'),
            pl.lit(s['symbol']).alias('symbol'),
            pl.lit(f"{REL}/cninfo/{s['path'].name}").alias('source'),
            pl.col('notice_date').alias('rd_src'), pl.lit(False).alias('_sym_shard'),
            pl.lit(None, dtype=pl.String).alias('dividend_year'),
            pl.lit(None, dtype=pl.String).alias('name'),
            pl.lit(None, dtype=pl.String).alias('ts_code'),
            pl.lit(None, dtype=pl.Date).alias('report_date_d'),
            pl.lit(None, dtype=pl.Float64).alias('total_div'),
            pl.lit(None, dtype=pl.Float64).alias('rights_issue_price'),
            pl.lit(None, dtype=pl.Float64).alias('rights_issue_ratio'),
            pl.lit(None, dtype=pl.String).alias('progress'),
            pl.lit(None, dtype=pl.Float64).alias('total_shares'),
            pl.lit(None, dtype=pl.Date).alias('record_date'),
        ))
    cand = pl.concat(frames, how='diagonal_relaxed')
    cand = cand.with_columns(pl.col('report_period').cast(pl.String)
                             .str.to_date(strict=False).alias('report_period'))

    # report_date（主仓字符串日期）映射：分片 plan_notice_date（cninfo 用 notice_date）
    for tag, sub in (('symbol', cand.filter(pl.col('_sym_shard'))),
                     ('cninfo', cand.filter(pl.col('_sym_shard').not_()))):
        j = sub.filter(pl.col('ex_date').is_not_null() & pl.col('rd_src').is_not_null()).join(
            main_df.select(['symbol', 'ex_date', pl.col('report_date').alias('rd_m')]),
            on=['symbol', 'ex_date'], how='inner')
        hit = j.filter(pl.col('rd_src').dt.strftime('%Y-%m-%d') == pl.col('rd_m')).height
        stat[f'report_date_map_{tag}'] = {'overlap': j.height, 'hit': hit,
                                          'ratio': round(hit / j.height, 4) if j.height else None}
    use_rd = {tag: bool(stat[f'report_date_map_{tag}']['ratio']
                        and stat[f'report_date_map_{tag}']['ratio'] >= 0.9)
              for tag in ('symbol', 'cninfo')}
    stat['report_date_use'] = use_rd
    jp = cand.join(main_df.select(['symbol', 'ex_date', pl.col('report_period').alias('rp_m')]),
                   on=['symbol', 'ex_date'], how='inner').filter(pl.col('report_period').is_not_null())
    stat['report_period_check'] = {'overlap': jp.height,
                                   'hit': jp.filter(pl.col('report_period') == pl.col('rp_m')).height}

    # --- 缺失键 -----------------------------------------------------------
    mk = _k(main_df)
    cand = cand.with_columns(pl.col('cash_div').round(6).alias('cash_div_k'))
    stat['cand_rows'] = cand.height
    stat['cand_ex_date_null'] = cand['ex_date'].null_count()
    valid = cand.filter(pl.col('ex_date').is_not_null()
                        & (pl.col('ex_date') >= pl.lit(DATE_MIN))
                        & (pl.col('ex_date') <= pl.lit(DATE_MAX)))
    stat['cand_ex_date_out_of_range'] = cand.height - stat['cand_ex_date_null'] - valid.height
    miss = valid.filter(pl.struct(KEY).map_elements(
        lambda s: (s['symbol'], s['ex_date'], s['cash_div_k']) not in mk,
        return_dtype=pl.Boolean).alias('_miss'))
    stat['missing_rows_raw'] = miss.height
    dup_keys = miss.height - miss.select(KEY).unique().height
    stat['missing_key_dup_rows'] = dup_keys
    miss = miss.unique(subset=KEY, keep='first', maintain_order=True)
    stat['missing_rows'] = miss.height
    stat['missing_key_unique'] = miss.height == miss.select(KEY).unique().height
    stat['missing_symbols'] = miss['symbol'].n_unique()
    stat['missing_by_group'] = {
        'symbol_shard': miss.filter(pl.col('_sym_shard')).height,
        'cninfo': miss.filter(pl.col('_sym_shard').not_()).height}

    # --- 字段对齐 ---------------------------------------------------------
    smap = (main_df.drop_nulls('ts_code').group_by('symbol')
            .agg(pl.col('ts_code').first().alias('ts_code_m'),
                 pl.col('name').first().alias('name_m'),
                 pl.col('dividend_year').drop_nulls().max().alias('dividend_year_m')))
    new = miss.join(smap, on='symbol', how='left')
    new = new.with_columns(
        pl.coalesce([pl.col('ts_code'), pl.col('ts_code_m')]).alias('ts_code'),
        pl.coalesce([pl.col('name'), pl.col('name_m')]).alias('name'),
        pl.coalesce([pl.col('dividend_year'), pl.col('dividend_year_m')]).alias('dividend_year'))
    stat['ts_code_unmatched'] = new['ts_code'].null_count()
    stat['dividend_year_null'] = new['dividend_year'].null_count()
    rd = pl.when(pl.col('_sym_shard') & use_rd['symbol']).then(
        pl.col('rd_src').dt.strftime('%Y-%m-%d')).otherwise(
        pl.when(pl.col('_sym_shard').not_() & use_rd['cninfo']).then(
            pl.col('rd_src').dt.strftime('%Y-%m-%d')).otherwise(None))
    new = new.with_columns(rd.alias('report_date'))
    stat['report_date_filled'] = new['report_date'].is_not_null().sum()
    for c in schema:
        if c not in new.columns:
            new = new.with_columns(pl.lit(None, dtype=schema[c]).alias(c))
    new = new.select([pl.col(c).cast(schema[c]) for c in schema])
    merged = pl.concat([main_df, new], how='vertical_relaxed')
    stat['merged_rows'] = merged.height
    stat['existing_rows_unchanged'] = bool(merged.head(main_df.height).equals(main_df))
    mk2 = _k(merged)
    stat['key_after_extra'] = len(mk2 - mk)
    stat['key_after_missing'] = len(mk - mk2)
    stat['key_after_extra_eq_new'] = stat['key_after_extra'] == new.height
    stat['pk_dup_before'] = main_df.height - main_df.select(PK).unique().height
    stat['pk_dup_after'] = merged.height - merged.select(PK).unique().height
    sample = new.sort(['ts_code', 'ex_date']).head(20).select(
        ['ts_code', 'symbol', 'ex_date', 'cash_div', 'share_div', 'dividend_year',
         'report_period', 'report_date', 'progress'])

    ok = (stat['merged_rows'] == main_df.height + new.height
          and stat['existing_rows_unchanged'] and stat['key_after_missing'] == 0
          and stat['key_after_extra_eq_new'] and stat['ts_code_unmatched'] == 0
          and stat['cand_ex_date_out_of_range'] == 0 and stat['missing_key_unique']
          and not stat['schema_outliers'])
    print(json.dumps(stat, ensure_ascii=False, indent=1, default=str))
    print('SAMPLE:')
    print(sample.write_csv())
    print('PRECHECK_OK=' + str(ok))
    if not ok or not APPLY:
        print('DRY_RUN: 未写盘' if ok else 'PRECHECK_FAILED')
        return stat

    # --- 1) 整表备份 -----------------------------------------------------
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    shutil.copy2(MAIN, BACKUP)
    stat['backup_path'] = str(BACKUP)
    stat['backup_sha256'] = sha256_file(BACKUP)
    stat['backup_rows'] = pl.read_parquet(BACKUP).height
    stat['pre_sha256'] = sha256_file(MAIN)
    print(f"BACKUP rows={stat['backup_rows']} sha256={stat['backup_sha256']}")

    # --- 2) 受控落盘；任一失败整体回滚 -----------------------------------
    try:
        reg = write_dataset('stock_dividend', merged,
                            writer='oneshot:分红分片回迁_20261217')
        stat['write'] = {k: reg.get(k) for k in ('rows', 'bytes', 'sha256',
                                                 'manifest_patched', 'write_mode')}
    except Exception as exc:  # noqa: BLE001
        shutil.copy2(BACKUP, MAIN)
        register_dataset('stock_dividend', writer='oneshot:分红分片回迁_20261217:rollback',
                         write_mode='rollback', evidence='disk_scan')
        print(f'WRITE_FAILED={exc}; rolled back')
        raise
    back = pl.read_parquet(MAIN)
    stat['readback_rows'] = back.height
    stat['readback_sha256'] = sha256_file(MAIN)
    stat['manifest_matches'] = stat['write']['sha256'] == stat['readback_sha256']
    print(f"WROTE rows={back.height} sha256={stat['readback_sha256']} "
          f"manifest_ok={stat['manifest_matches']}")
    (ROOT / 'work/分红分片回迁_20261217.json').write_text(
        json.dumps(stat, ensure_ascii=False, indent=1, default=str), encoding='utf-8')
    return stat


if __name__ == '__main__':
    main()
