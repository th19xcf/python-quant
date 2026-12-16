"""把 5 行「已登记除权、当日封涨停」的 limit_daily.can_buy 置 False（staging→校验→原子替换）。

依据 docs/涨跌停股改复牌放行规则核查_2026-12-06.md 第五节；只动 can_buy 5 格。
用法：
    python docs/evidence/fix_release_error_5_20261206.py            # 只写 staging 并校验
    python docs/evidence/fix_release_error_5_20261206.py --apply --allow-standalone --standalone-reason "..."
"""
from __future__ import annotations

import hashlib
import json
import sys
from datetime import date
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.data.atomic_write import write_parquet_atomic, write_text_atomic  # noqa: E402
from src.data.dataset_contracts import write_dataset  # noqa: E402

STORE = ROOT / 'data' / 'local_store'
DAILY = STORE / 'meta' / 'limit' / 'daily'
STAGING = STORE / '_staging' / 'release_error_5_20261206'
TASK = 'release_error_5_20261206'

TARGETS = [
    (date(2019, 4, 10), '002099.SZ'),
    (date(2024, 5, 30), '002970.SZ'),
    (date(2024, 11, 28), '001228.SZ'),
    (date(2024, 11, 28), '300577.SZ'),
    (date(2026, 5, 20), '002407.SZ'),
]
MONTHS = ('201904', '202405', '202411', '202605')
PENDING = {(date(2010, 5, 7), '000776.SZ'), (date(2014, 9, 25), '000536.SZ')}


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b''):
            digest.update(chunk)
    return digest.hexdigest()


def _mask(frame: pl.DataFrame) -> pl.Expr:
    return pl.struct(['trade_date', 'ts_code']).is_in(
        [{'trade_date': d, 'ts_code': c} for d, c in TARGETS])


def _verify(cand: pl.DataFrame, orig: pl.DataFrame, name: str, expect: int) -> dict:
    mask = _mask(orig)
    matched = orig.filter(mask)
    assert matched.height == expect, f'{name} 命中 {matched.height} != {expect}'
    assert set(matched['limit_basis'].to_list()) == {'g_share_unresolved'}
    before_true = int(matched['can_buy'].sum())
    assert before_true in (0, expect), f'{name} 改动前 can_buy 状态异常'
    changed = cand.filter(mask & (cand['can_buy'] != orig['can_buy']))
    assert changed.height == (0 if before_true == 0 else expect), f'{name} 变更数不符'
    assert cand.height == orig.height, f'{name} 行数变化'
    assert cand.schema == orig.schema, f'{name} schema 变化'
    assert cand.drop('can_buy').equals(orig.drop('can_buy')), f'{name} 非 can_buy 列变化'
    null_before = {c: orig[c].null_count() for c in orig.columns}
    null_after = {c: cand[c].null_count() for c in cand.columns}
    assert null_before == null_after, f'{name} 空值数变化'
    assert cand.select(['trade_date', 'ts_code']).is_duplicated().sum() == 0, f'{name} 键重复'
    return {'file': name, 'rows': cand.height, 'changed': changed.height}


def _patch_manifests() -> int:
    """把 4 个分区的 rows/bytes/sha256 回写两处 manifest（builder 与契约 manifest）。"""
    patched = 0
    for rel in ('meta/limit/daily/manifest.json', 'meta/limit/manifest.json'):
        path = STORE / rel
        payload = json.loads(path.read_text(encoding='utf-8'))
        for item in payload.get('files') or []:
            name = str(item.get('path') or '').split('/')[-1]
            if name not in {f'limit_daily_{m}.parquet' for m in MONTHS}:
                continue
            disk = DAILY / name
            item['rows'] = pq.ParquetFile(disk).metadata.num_rows
            item['bytes'] = disk.stat().st_size
            item['sha256'] = _sha256(disk)
            patched += 1
        payload['generated_at'] = date.today().isoformat()
        write_text_atomic(
            json.dumps(payload, ensure_ascii=False, indent=2), path)
    return patched


def _manifest_check() -> dict:
    checks = {}
    daily_manifest = json.loads((DAILY / 'manifest.json').read_text(encoding='utf-8'))
    parent_manifest = json.loads((STORE / 'meta' / 'limit' / 'manifest.json').read_text(encoding='utf-8'))
    for name in (f'limit_daily_{m}.parquet' for m in MONTHS):
        disk = DAILY / name
        for label, entries in (('daily', daily_manifest['files']),
                               ('parent', parent_manifest['files'])):
            hit = [e for e in entries if str(e.get('path', '')).endswith(name)]
            assert len(hit) == 1, f'{label} manifest 缺 {name}'
            row = hit[0]
            assert int(row['rows']) == pq.ParquetFile(disk).metadata.num_rows, \
                f'{label} {name} rows 不一致'
            assert int(row['bytes']) == disk.stat().st_size, f'{label} {name} bytes 不一致'
            assert str(row['sha256']) == _sha256(disk), f'{label} {name} sha256 不一致'
        checks[name] = 'ok'
    disk_names = {p.name for p in DAILY.glob('limit_daily_[0-9]*.parquet')}
    disk_rows = {p.name: pq.ParquetFile(p).metadata.num_rows for p in DAILY.glob('limit_daily_[0-9]*.parquet')}
    total = sum(disk_rows.values())
    parent_total = sum(int(e['rows']) for e in parent_manifest['files'])
    assert parent_total == total, f'builder manifest 总行 {parent_total} != 磁盘 {total}'
    daily_names = {str(e['path']).split('/')[-1] for e in daily_manifest['files']}
    missing = sorted(disk_names - daily_names)
    daily_total = sum(int(e['rows']) for e in daily_manifest['files'])
    assert daily_total + sum(disk_rows[n] for n in missing) == total, '契约 manifest 行数对不上'
    return {'files_ok': len(checks), 'total_rows': total,
            'contract_manifest_missing': missing}


def main(argv: list[str]) -> int:
    apply = '--apply' in argv
    STAGING.mkdir(parents=True, exist_ok=True)
    results, staged = [], {}
    for month in MONTHS:
        name = f'limit_daily_{month}.parquet'
        orig = pl.read_parquet(DAILY / name)
        expect = sum(1 for d, _ in TARGETS if d.strftime('%Y%m') == month)
        mask = _mask(orig)
        cand = orig.with_columns(
            pl.when(mask).then(pl.lit(False)).otherwise(pl.col('can_buy')).alias('can_buy'))
        results.append(_verify(cand, orig, name, expect))
        write_parquet_atomic(cand, STAGING / name)
        staged[name] = cand
    if apply:
        for name, cand in staged.items():
            if not any(r['file'] == name and r['changed'] for r in results):
                continue
            write_dataset('limit_daily', cand, rel_path=f'meta/limit/daily/{name}',
                          root=STORE, writer='src/data/limit_board.py')
        _patch_manifests()
    manifest = _manifest_check() if apply else {'files_ok': 0, 'total_rows': None}
    # 全局复核：5 行禁买、2 行依据不足保持原值（其所在月份不在改动集合内）
    full = pl.concat([pl.read_parquet(DAILY / f'limit_daily_{m}.parquet') for m in MONTHS])
    changed = full.filter(_mask(full))
    pending = pl.concat([
        pl.read_parquet(DAILY / f'limit_daily_{m}.parquet') for m in ('201005', '201409')])
    pending = pending.filter(pl.struct(['trade_date', 'ts_code']).is_in(
        [{'trade_date': d, 'ts_code': c} for d, c in PENDING]))
    assert pending.height == 2 and pending['can_buy'].all() and pending['can_sell'].all(), \
        '依据不足 2 行被误改'
    summary = {
        'task': TASK,
        'apply': apply,
        'per_file': results,
        'changed_rows': changed.select(
            ['trade_date', 'ts_code', 'limit_basis', 'can_buy', 'can_sell']).to_dicts(),
        'pending_rows': pending.select(
            ['trade_date', 'ts_code', 'limit_basis', 'can_buy', 'can_sell']).to_dicts(),
        'manifest': manifest,
    }
    (ROOT / 'work' / f'{TASK}_summary.json').write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
    print(json.dumps({
        'apply': apply,
        'changed': sum(r['changed'] for r in results),
        'files': len(results),
        'changed_rows_false': int((~changed['can_buy']).sum()),
        'pending_unchanged': int(pending['can_buy'].sum() + pending['can_sell'].sum()),
        'manifest_files_ok': manifest['files_ok'],
        'total_rows': manifest['total_rows'],
    }, ensure_ascii=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1:]))
