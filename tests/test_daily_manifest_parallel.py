"""日更 manifest 侧车回写 / 逐件对账的并行化回归测试。

覆盖：
1. ``_refresh`` 串行与并行写出的 manifest 逐字节一致、回写计数一致；
2. ``_verify`` 串行与并行报告完全一致（含失败清单）；
3. 并行下单件失败不被吞掉（失败的件仍逐件报出）；
4. 对账摘要字段完整且真的落盘，并且并行度确实来自配置；
5. 并行度默认值 / 环境变量覆盖 / 下限行为。
"""

import json
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from tools import daily_update as du


def _build_store(root: Path) -> dict[str, int]:
    """造一个含个股、基金 sidecar 与 meta 目录级 manifest 的最小 store。"""
    sh = root / 'quotes' / 'stock' / 'sh'
    sh.mkdir(parents=True)
    for code in ('600000.SH', '600001.SH', '600002.SH'):
        frame = pl.DataFrame({'date': [date(2026, 12, 4)], 'ts_code': [code],
                              'close': [10.0]})
        frame.write_parquet(sh / f'{code}.parquet')
        (sh / f'{code}.manifest.json').write_text(json.dumps({
            'path': f'quotes/stock/sh/{code}.parquet', 'ts_code': code,
            'rows': 0, 'bytes': 0, 'sha256': 'stale'}), encoding='utf-8')
    fund = root / 'quotes' / 'fund' / 'sh'
    fund.mkdir(parents=True)
    pl.DataFrame({'date': [date(2026, 12, 4)], 'ts_code': ['510300.SH'],
                  'close': [4.0]}).write_parquet(fund / '510300.SH.parquet')
    (fund / '510300.SH.manifest.json').write_text(json.dumps({
        'path': 'quotes/fund/sh/510300.SH.parquet', 'rows': 0,
        'bytes': 0, 'sha256': 'stale'}), encoding='utf-8')
    events = root / 'meta' / 'events'
    events.mkdir(parents=True)
    pl.DataFrame({'event_date': [date(2026, 12, 4)], 'ts_code': ['600000.SH']}
                 ).write_parquet(events / 'events.parquet')
    (events / 'manifest.json').write_text(json.dumps({
        'files': {'events.parquet': {'rows': 0, 'bytes': 0, 'sha256': 'stale'}}}
    ), encoding='utf-8')
    return {
        'quotes/stock/sh/600000.SH.parquet': 1,
        'quotes/stock/sh/600001.SH.parquet': 1,
        'quotes/stock/sh/600002.SH.parquet': 1,
        'quotes/fund/sh/510300.SH.parquet': 1,
        'meta/events/events.parquet': 1,
    }


def _manifest_bytes(root: Path) -> dict[str, bytes]:
    return {path.relative_to(root).as_posix(): path.read_bytes()
            for path in sorted(root.rglob('*.manifest.json'))}


def test_refresh_parallel_matches_serial(tmp_path):
    serial = tmp_path / 'serial'
    parallel = tmp_path / 'parallel'
    changed_s = _build_store(serial)
    changed_p = _build_store(parallel)
    facts_s = du._changed_data_facts(serial, changed_s)
    facts_p = du._changed_data_facts(parallel, changed_p)

    n_serial = du._refresh(serial, changed_s, None, facts_s, workers=1)
    n_parallel = du._refresh(parallel, changed_p, None, facts_p, workers=8)

    assert n_serial == n_parallel == 5
    assert _manifest_bytes(serial) == _manifest_bytes(parallel)


def test_verify_parallel_matches_serial(tmp_path):
    root = tmp_path / 'store'
    changed = _build_store(root)
    facts = du._changed_data_facts(root, changed)
    du._refresh(root, changed, None, facts, workers=1)

    serial = du._verify(root, changed, set(changed), {}, {}, None, facts, workers=1)
    parallel = du._verify(root, changed, set(changed), {}, {}, None, facts, workers=8)

    assert serial == parallel
    assert serial['problems'] == []


def test_verify_parallel_does_not_swallow_single_failure(tmp_path):
    root = tmp_path / 'store'
    changed = _build_store(root)
    facts = du._changed_data_facts(root, changed)
    du._refresh(root, changed, None, facts, workers=1)
    # 只把 600001 的登记行数改错，其余正确
    side = root / 'quotes' / 'stock' / 'sh' / '600001.SH.manifest.json'
    payload = json.loads(side.read_text(encoding='utf-8'))
    payload['rows'] = 999
    side.write_text(json.dumps(payload), encoding='utf-8')

    report = du._verify(root, changed, set(changed), {}, {}, None, facts, workers=8)

    assert report['failed'] == 1
    assert any(item.startswith('quotes/stock/sh/600001.SH.parquet:rows')
               for item in report['mismatches'])


def test_step_manifest_writes_summary_and_uses_workers(tmp_path, monkeypatch):
    from tools import daily_update as mod

    root = tmp_path / 'store'
    _build_store(root)
    monkeypatch.setattr(mod, '_sync_disk_scan_ledger', lambda r: 'stub')
    monkeypatch.setattr(mod, 'MANIFEST_FACTS_CACHE', tmp_path / 'facts.json')
    summary_dir = tmp_path / 'work_logs'
    monkeypatch.setattr(mod, 'MANIFEST_SUMMARY_DIR', summary_dir)
    monkeypatch.setattr(mod, 'manifest_parallel_workers', lambda: 4)
    all_files = set(mod._walk(root, 0.0))

    plan = mod._Plan(
        root=root, config=None, store=None, factor_store=None,
        data_types=['stock'], codes=None, latest=date(2026, 12, 4),
        coverage={}, gaps=[], skipped=[], inputs={},
        expected=set(all_files), plan_quote=set(),
        range_label='', marker_ts=0.0)
    args = type('Args', (), {'manifest_full_hash': False,
                            'max_gap_days': mod.DEFAULT_MAX_GAP_DAYS})()

    ok, detail = mod._step_manifest(plan, args, {})

    summary_path = summary_dir / 'manifest_reconcile_summary_20261204.json'
    assert ok is True, detail
    assert summary_path.is_file()
    summary = json.loads(summary_path.read_text(encoding='utf-8'))
    assert set(summary) >= {
        'date', 'workers', 'changed_files', 'data_files', 'refresh', 'verify',
        'rows', 'gap', 'timings_s', 'cache', 'ok'}
    assert summary['workers'] == 4
    assert summary['changed_files'] == len(all_files)
    assert summary['verify']['checked'] > 0
    assert summary['verify']['failed'] == 0
    assert summary['ok'] is True
    assert set(summary['timings_s']) >= {
        'ledger_sync', 'walk', 'facts_hash', 'refresh', 'verify', 'total'}
    assert set(summary['cache']) >= {'path', 'hits', 'misses', 'recomputed'}


def test_manifest_parallel_workers_env(monkeypatch):
    from src.utils.env_settings import manifest_parallel_workers

    monkeypatch.delenv('QUANT_MANIFEST_PARALLEL_WORKERS', raising=False)
    assert manifest_parallel_workers() == 8

    monkeypatch.setenv('QUANT_MANIFEST_PARALLEL_WORKERS', '3')
    assert manifest_parallel_workers() == 3

    monkeypatch.setenv('QUANT_MANIFEST_PARALLEL_WORKERS', '0')
    assert manifest_parallel_workers() == 1
