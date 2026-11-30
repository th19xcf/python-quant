#!/usr/bin/env python3
"""核对 ST 开区间：按退市/名称变更证据闭合，余下证据不足的登记 uncertain。

判定口径（每条都要落到可复核证据）
------------------------------------
* 已退市且末代简称仍为 ST/*ST：ST 状态持续到退市，区间闭合到
  ``stock_basic.delist_date``（close_date = delist_date + 1）；
* 已退市且简称已改为「退市XX」等非 ST：闭合到该简称生效日前一天
  （close_date = 非 ST 简称 start_date）；
* 仍在市且当前简称/最新快照仍为 ST：保留开区间（确实仍未摘帽）；
* 仍在市但已有非 ST 简称接续：闭合到该简称生效日前一天；
* 无 stock_basic、无简称史、无行情可核：保留开区间并写
  ``reason=uncertain_no_evidence``，不猜测、不默认按 5%。

用法::

    python tools/_oneshot/close_st_open_intervals_20261130.py --dry-run
    python tools/_oneshot/close_st_open_intervals_20261130.py --apply
"""
from __future__ import annotations

import argparse
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

STORE = ROOT / 'data' / 'local_store'
ST = STORE / 'meta' / 'st'
RAW = ST / 'raw'
PENDING = ST / 'open_intervals_pending.csv'
CLOSURE = RAW / 'closure_evidence.parquet'
CLOSURE_SCHEMA = {'ts_code': pl.Utf8, 'close_date': pl.Date, 'evidence': pl.Utf8}
ADJ = 'close_st_open_intervals_20261130'


def is_st_name(name: str | None) -> bool:
    text = str(name or '').upper().replace(' ', '')
    if not text:
        return False
    body = text[1:] if text.startswith('G') else text
    return 'ST' in body or body.startswith('PT') or text.startswith('*')


def load_namechanges() -> dict[str, list[dict]]:
    nc = pl.read_parquet(RAW / 'namechange_tushare_20261121.parquet')
    nc = nc.with_columns(
        pl.col('start_date').str.to_date('%Y%m%d'),
        pl.when(pl.col('end_date').is_null()).then(None)
        .otherwise(pl.col('end_date').str.to_date('%Y%m%d')).alias('end_date'))
    out: dict[str, list[dict]] = {}
    for row in nc.iter_rows(named=True):
        out.setdefault(row['ts_code'], []).append(row)
    for rows in out.values():
        rows.sort(key=lambda r: r['start_date'])
    return out


def latest_snapshot() -> dict[str, dict]:
    path = STORE / 'meta' / 'st_status' / 'st_status_history.parquet'
    if not path.exists():
        return {}
    sh = pl.read_parquet(path)
    latest = sh['as_of'].max()
    return {r['code']: r for r in sh.filter(pl.col('as_of') == latest).iter_rows(named=True)}


def classify() -> tuple[list[dict], list[dict], list[dict]]:
    iv = pl.read_parquet(ST / 'st_intervals.parquet')
    opens = iv.filter(pl.col('is_open_ended')).sort(['ts_code', 'start_date'])
    basic = {r['ts_code']: r for r in pl.read_parquet(
        STORE / 'meta' / 'stock_basic.parquet',
        columns=['ts_code', 'name', 'status', 'delist_date']).iter_rows(named=True)}
    names = load_namechanges()
    snaps = latest_snapshot()

    closures: list[dict] = []
    keep: list[dict] = []
    uncertain: list[dict] = []
    for row in opens.iter_rows(named=True):
        code, start = row['ts_code'], row['start_date']
        base = basic.get(code)
        snap = snaps.get(code)
        segs = names.get(code, [])
        later = [s for s in segs if s['start_date'] > start]
        first_nonst = next((s for s in later if not is_st_name(s['name'])), None)
        basic_name = (base or {}).get('name')
        latest_seg = segs[-1] if segs else None
        current_st = (is_st_name(basic_name)
                      or (snap is not None and snap.get('status') == 'st')
                      or (latest_seg is not None and is_st_name(latest_seg['name'])))
        status = (base or {}).get('status')
        delist = (base or {}).get('delist_date')

        if status == 'D' and delist is not None:
            if first_nonst is not None and first_nonst['start_date'] <= delist:
                closures.append({
                    'ts_code': code, 'close_date': first_nonst['start_date'],
                    'evidence': f"namechange:{first_nonst['name']}"
                                f"@{first_nonst['start_date']}; delist={delist}",
                    'cls': 'delist_name_change'})
            elif current_st:
                closures.append({
                    'ts_code': code,
                    'close_date': delist + timedelta(days=1),
                    'evidence': f"stock_basic:delist={delist}; "
                                f"name_at_delist={basic_name or (latest_seg or {}).get('name')}",
                    'cls': 'delist_still_st'})
            else:
                uncertain.append({'ts_code': code, 'start_date': start,
                                  'reason': 'delisted_no_name_evidence'})
        elif status == 'L':
            if current_st:
                keep.append({'ts_code': code, 'start_date': start,
                             'reason': 'current_st_confirmed',
                             'name': basic_name,
                             'snapshot': snap.get('status') if snap else None})
            elif first_nonst is not None:
                closures.append({
                    'ts_code': code, 'close_date': first_nonst['start_date'],
                    'evidence': f"namechange:{first_nonst['name']}"
                                f"@{first_nonst['start_date']}",
                    'cls': 'name_change'})
            else:
                uncertain.append({'ts_code': code, 'start_date': start,
                                  'reason': 'listed_no_name_evidence'})
        else:
            uncertain.append({'ts_code': code, 'start_date': start,
                              'reason': 'no_stock_basic_evidence'})
    return closures, keep, uncertain


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--evidence-only', action='store_true',
                        help='只写 closure_evidence / pending，不重建区间表')
    parser.add_argument('--allow-standalone', action='store_true')
    parser.add_argument('--standalone-reason', default='')
    args = parser.parse_args()
    if not args.apply:
        args.dry_run = True

    closures, keep, uncertain = classify()
    print(f'open={len(closures) + len(keep) + len(uncertain)} '
          f'close={len(closures)} keep={len(keep)} uncertain={len(uncertain)}')
    for cls, count in pl.DataFrame(closures).group_by('cls').len().iter_rows() if closures else []:
        print('  close', cls, count)
    if uncertain:
        print('  uncertain:', [(u['ts_code'], u['reason']) for u in uncertain])
    if args.dry_run:
        pl.DataFrame(closures).write_csv(ROOT / 'work' / 'st_verify_20261130' /
                                         'closure_candidates.csv')
        print('dry-run: 未写盘、未重建')
        return 0

    old = (pl.read_parquet(CLOSURE) if CLOSURE.exists()
           else pl.DataFrame(schema=CLOSURE_SCHEMA))
    new_rows = [{k: c[k] for k in CLOSURE_SCHEMA} for c in closures]
    merged = pl.concat([
        old.filter(~pl.col('ts_code').is_in([c['ts_code'] for c in closures])),
        pl.DataFrame(new_rows, schema=CLOSURE_SCHEMA),
    ]).unique(subset=['ts_code'], keep='last').sort('ts_code')
    merged.write_parquet(CLOSURE)

    pl.DataFrame(uncertain).write_csv(PENDING)
    print('closure_evidence rows', merged.height, '->', CLOSURE)
    if args.evidence_only:
        print('evidence-only: 未重建区间表')
        return 0

    from src.data.st_history import build_store  # noqa: PLC0415
    result = build_store(STORE)
    after = pl.read_parquet(ST / 'st_intervals.parquet')
    open_after = after.filter(pl.col('is_open_ended'))
    print('rebuild:', {k: result.get(k) for k in
                       ('interval_rows', 'coverage_rows') if k in result})
    print('open after', open_after.height, 'uncertain registry', len(uncertain))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
