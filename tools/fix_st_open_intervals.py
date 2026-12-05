#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/repair_quote_anomalies.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""用 tushare 名称变更区间表闭合 ST 开区间（只修有证据的，其余登记待证）。

输入（固定证据）
----------------
``meta/st/raw/tushare_namechange_intervals.parquet`` 是名称变更区间汇总，
不是权威表，但可用作「该段确实结束」的证据。

规则
----
1. 对 ``st_intervals`` 中 ``end_date`` 为空的行，若同一标的的原始区间表有
   起点相差不超过 5 天、且带非空 ``end_date`` 的首段，则把它作为摘帽证据：
   写入 ``raw/closure_evidence.parquet``（close_date = 该段 end + 1 天）；
2. 原始区间表里同一标的后续的 ST 段（如 600086 的 2020-06-24..2021-01-20）
   写入 ``raw/reviewed_conflicts.parquet``，由 build 的覆盖层并入；
3. 没有上述证据的开区间不改，登记到 ``meta/st/open_intervals_pending.csv``；
4. 最后调用 ``src.data.st_history.build_store``（唯一写入口）重建区间表。

用法::

    python tools/fix_st_open_intervals.py --dry-run
    python tools/fix_st_open_intervals.py --apply
"""
from __future__ import annotations

import argparse
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl

from src.data.interval_semantics import open_end_expr

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

STORE = ROOT / 'data' / 'local_store'
ST = STORE / 'meta' / 'st'
RAW = ST / 'raw'
PENDING = ST / 'open_intervals_pending.csv'

REVIEWED_SCHEMA = {
    'ts_code': pl.Utf8, 'start_date': pl.Date, 'end_date': pl.Date,
    'flag': pl.Utf8, 'source': pl.Utf8, 'precision': pl.Utf8,
    'fetched_at': pl.Datetime('us'), 'evidence': pl.Utf8,
    'raw_fetched_at': pl.Datetime('us'), 'adjudication': pl.Utf8,
}
CLOSURE_SCHEMA = {'ts_code': pl.Utf8, 'close_date': pl.Date, 'evidence': pl.Utf8}
ADJ = 'fix_st_open_intervals_20261130'


def _flag(st_type: str) -> str:
    return '*st' if '*ST' in (st_type or '') else 'st'


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--allow-standalone', action='store_true')
    parser.add_argument('--standalone-reason', default='')
    args = parser.parse_args()
    if not args.apply and not args.dry_run:
        args.dry_run = True

    intervals = pl.read_parquet(ST / 'st_intervals.parquet')
    raw = pl.read_parquet(RAW / 'tushare_namechange_intervals.parquet')
    raw_by_code = {key[0]: rows.sort('start_date') for key, rows
                   in raw.partition_by('ts_code', as_dict=True).items()}
    open_rows = intervals.filter(open_end_expr('end_date'))

    closures: list[dict] = []
    added: list[dict] = []
    pending: list[dict] = []
    now = datetime.now()
    for row in open_rows.iter_rows(named=True):
        code, start = row['ts_code'], row['start_date']
        cand = raw_by_code.get(code)
        if cand is None or cand.is_empty():
            pending.append({'ts_code': code, 'start_date': start.isoformat(),
                            'reason': 'no_raw_interval'})
            continue
        first = cand.row(0, named=True)
        if (first['end_date'] is None
                or abs((first['start_date'] - start).days) > 5
                or first['end_date'] < start):
            pending.append({'ts_code': code, 'start_date': start.isoformat(),
                            'reason': 'raw_interval_not_matching_or_open'})
            continue
        closures.append({
            'ts_code': code,
            'close_date': first['end_date'] + timedelta(days=1),
            'evidence': f"tushare_namechange:{first['st_type']} "
                        f"{first['start_date']}..{first['end_date']}",
        })
        for extra in cand.iter_rows(named=True):
            if extra['start_date'] <= first['start_date']:
                continue
            if extra['end_date'] is None:
                continue
            added.append({
                'ts_code': code, 'start_date': extra['start_date'],
                'end_date': extra['end_date'], 'flag': _flag(extra['st_type']),
                'source': 'tushare_namechange', 'precision': 'announcement',
                'fetched_at': now,
                'evidence': f"tushare_namechange:{extra['st_type']}",
                'raw_fetched_at': None, 'adjudication': ADJ,
            })

    print(f'open={open_rows.height} closable={len(closures)} '
          f'extra_intervals={len(added)} pending={len(pending)}')
    # 第二遍：tushare 未覆盖/起点不匹配的，用行情名称变更历史闭合。
    nh = pl.read_parquet(STORE / 'meta' / 'name_history.parquet',
                         columns=['ts_code', 'name', 'start_date', 'end_date'])
    nh = nh.filter(pl.col('start_date').is_not_null())
    nh_by: dict[str, list[dict]] = {}
    for row in nh.iter_rows(named=True):
        nh_by.setdefault(row['ts_code'], []).append(row)
    for rows in nh_by.values():
        rows.sort(key=lambda r: r['start_date'])

    def is_st(name: str | None) -> bool:
        text = str(name or '').upper()
        body = text[1:] if text.startswith('G') else text
        return 'ST' in body or body.startswith('PT') or text.startswith('*')

    still: list[dict] = []
    name_closed = 0
    for item in pending:
        code, start = item['ts_code'], date.fromisoformat(item['start_date'])
        rows = nh_by.get(code, [])
        seg = [r for r in rows if r['start_date'] <= start
               and (r['end_date'] is None or start <= r['end_date'])]
        later = [r for r in rows if r['start_date'] > start and not is_st(r['name'])]
        if seg and is_st(seg[0]['name']) and later:
            closures.append({
                'ts_code': code, 'close_date': later[0]['start_date'],
                'evidence': f"name_history:{seg[0]['name']} -> {later[0]['name']} "
                            f"@{later[0]['start_date']}",
            })
            name_closed += 1
        else:
            still.append(item)
    pending = still
    print(f'name_history 闭合 {name_closed}，剩余待证 {len(pending)}')
    for row in closures[:5]:
        print('  close', row['ts_code'], row['close_date'])
    print('  600086:',
          [r for r in closures if r['ts_code'] == '600086.SH'],
          [r for r in added if r['ts_code'] == '600086.SH'])
    pending_frame = pl.DataFrame(pending)
    if args.dry_run:
        print('dry-run: 未写盘、未重建')
        return 0

    old_cl = (pl.read_parquet(RAW / 'closure_evidence.parquet')
              if (RAW / 'closure_evidence.parquet').exists()
              else pl.DataFrame(schema=CLOSURE_SCHEMA))
    codes = {row['ts_code'] for row in closures}
    merged_cl = pl.concat([
        old_cl.filter(~pl.col('ts_code').is_in(codes)),
        pl.DataFrame(closures, schema=CLOSURE_SCHEMA),
    ]).unique(subset=['ts_code'], keep='last').sort('ts_code')
    merged_cl.write_parquet(RAW / 'closure_evidence.parquet')

    old_rv = pl.read_parquet(RAW / 'reviewed_conflicts.parquet')
    merged_rv = pl.concat([
        old_rv,
        pl.DataFrame(added, schema=REVIEWED_SCHEMA),
    ]).unique(subset=['ts_code', 'start_date', 'end_date', 'flag', 'source'],
              keep='last').sort(['ts_code', 'start_date'])
    merged_rv.write_parquet(RAW / 'reviewed_conflicts.parquet')
    pending_frame.write_csv(PENDING)

    from src.data.st_history import build_store  # noqa: PLC0415
    result = build_store(STORE)
    print('rebuild:', result)
    print('pending ->', PENDING)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
