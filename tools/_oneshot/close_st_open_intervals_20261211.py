#!/usr/bin/env python3
"""TD-A-05 一次性收口：按交易所退市公告闭合 4 只 ST 开区间。

输入证据（含来源 URL、抓取时间、原始字段）::

    docs/evidence/external_evidence_20261211/st_open_closures_20261211.csv

口径：ST 状态持续到退市，``close_date = delist_date + 1``（区间终点 =
delist_date）；同时把 ``reviewed_coverage.coverage_end`` 收到 delist_date。
只改这 4 只，不删任何既有裁定行。

用法::

    python tools/_oneshot/close_st_open_intervals_20261211.py --dry-run
    python tools/_oneshot/close_st_open_intervals_20261211.py --apply
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

STORE = ROOT / 'data' / 'local_store'
ST = STORE / 'meta' / 'st'
RAW = ST / 'raw'
CLOSURE = RAW / 'closure_evidence.parquet'
COVERAGE = RAW / 'reviewed_coverage.parquet'
EVIDENCE_CSV = (ROOT / 'docs' / 'evidence' / 'external_evidence_20261211'
                / 'st_open_closures_20261211.csv')
CLOSURE_SCHEMA = {'ts_code': pl.Utf8, 'close_date': pl.Date, 'evidence': pl.Utf8}


def load_closures() -> pl.DataFrame:
    df = pl.read_csv(EVIDENCE_CSV)
    return df.select([
        pl.col('ts_code'),
        pl.col('close_date').str.to_date('%Y-%m-%d'),
        pl.col('delist_date').str.to_date('%Y-%m-%d'),
        pl.col('evidence'),
        pl.col('source_url'),
        pl.col('fetched_at'),
    ])


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args()
    if not (args.apply or args.dry_run):
        parser.error('二选一：--dry-run 或 --apply')

    closures = load_closures()
    iv = pl.read_parquet(ST / 'st_intervals.parquet')
    opens = iv.filter(pl.col('is_open_ended')).select(['ts_code', 'flag', 'start_date'])
    for row in closures.iter_rows(named=True):
        hit = opens.filter(pl.col('ts_code') == row['ts_code'])
        if hit.height != 1:
            raise RuntimeError(f"开区间核对失败 {row['ts_code']}: {hit.to_dicts()}")
        if row['close_date'] <= row['delist_date']:
            raise RuntimeError(f"close_date 必须晚于 delist_date: {row}")
    print('closures', closures.height,
          'codes', closures['ts_code'].to_list(),
          'open_before', opens.height)
    if args.dry_run:
        print('dry-run: 未写盘、未重建')
        return 0

    old = (pl.read_parquet(CLOSURE) if CLOSURE.exists()
           else pl.DataFrame(schema=CLOSURE_SCHEMA))
    new_rows = [{'ts_code': r['ts_code'], 'close_date': r['close_date'],
                 'evidence': (f"外部取证 {r['fetched_at']}：{r['evidence']}；"
                              f"来源 {r['source_url']}")}
                for r in closures.iter_rows(named=True)]
    merged = pl.concat([
        old.filter(~pl.col('ts_code').is_in(closures['ts_code'].to_list())),
        pl.DataFrame(new_rows, schema=CLOSURE_SCHEMA),
    ]).unique(subset=['ts_code'], keep='last').sort('ts_code')
    merged.write_parquet(CLOSURE)
    print('closure_evidence rows', old.height, '->', merged.height)

    cov = pl.read_parquet(COVERAGE)
    ends = {r['ts_code']: r['delist_date'] for r in closures.iter_rows(named=True)}
    notes = {r['ts_code']: (f"2026-12-11 外部取证闭合覆盖终点={r['delist_date']}："
                            f"{r['evidence']}")
             for r in closures.iter_rows(named=True)}
    patch = pl.DataFrame({'ts_code': list(ends), '_end': list(ends.values()),
                          '_note': list(notes.values())},
                         schema={'ts_code': pl.Utf8, '_end': pl.Date,
                                 '_note': pl.Utf8})
    cov = cov.join(patch, on='ts_code', how='left')
    cov = cov.with_columns([
        pl.when(pl.col('_end').is_not_null()).then(pl.col('_end'))
        .otherwise(pl.col('coverage_end')).alias('coverage_end'),
        pl.when(pl.col('_note').is_not_null())
        .then(pl.concat_str([pl.col('verification_note').fill_null(''),
                             pl.lit('；'), pl.col('_note')]))
        .otherwise(pl.col('verification_note')).alias('verification_note'),
    ]).drop(['_end', '_note'])
    cov.write_parquet(COVERAGE)
    print('reviewed_coverage updated',
          cov.filter(pl.col('ts_code').is_in(closures['ts_code'].to_list()))
          .select(['ts_code', 'coverage_end']).to_dicts())

    from src.data.st_history import build_store  # noqa: PLC0415
    result = build_store(STORE)
    after = pl.read_parquet(ST / 'st_intervals.parquet')
    open_after = after.filter(pl.col('is_open_ended'))
    print('rebuild', {k: result.get(k) for k in
                      ('interval_rows', 'coverage_rows') if k in result})
    print('open_after', open_after.height,
          'targets_still_open',
          open_after.filter(pl.col('ts_code').is_in(closures['ts_code'].to_list())).height)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
