#!/usr/bin/env python3

"""复权因子依赖指纹：记录与「需重跑」识别。"""
from __future__ import annotations

import inspect
import json
from datetime import date
from pathlib import Path

import polars as pl

from src.data.adj_factor_dependency import adj_factor_fingerprint, stale_products


def _write_factor(root: Path) -> str:
    path = root / 'factors' / 'stock_adj_factor.parquet'
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({'ts_code': ['000001.SZ'], 'trade_date': [date(2026, 12, 1)],
                  'hfq_factor': [1.0], 'qfq_factor': [1.0]}).write_parquet(path)
    return aj_factor_hash(root)


def aj_factor_hash(root: Path) -> str:
    return adj_factor_fingerprint(root)['sha256']


def test_fingerprint_missing_returns_empty(tmp_path: Path) -> None:
    assert adj_factor_fingerprint(tmp_path) == {}


def test_stale_products_flags_mismatch(tmp_path: Path) -> None:
    good = _write_factor(tmp_path)
    breadth = tmp_path / 'meta' / 'breadth'
    breadth.mkdir(parents=True)
    (breadth / 'coverage.json').write_text(
        json.dumps({'version': 'breadth_v1',
                    'source_adj_factor': {'sha256': 'deadbeef' * 8}}), encoding='utf-8')
    (breadth / 'manifest.json').write_text(
        json.dumps({'source_dependencies': {'stock_adj_factor': {'sha256': good}}}),
        encoding='utf-8')
    issues = {item['product']: item['state'] for item in stale_products(tmp_path)}
    assert issues == {'breadth_daily': 'stale'}
    assert good != 'deadbeef' * 8


def test_stale_products_empty_when_match(tmp_path: Path) -> None:
    good = _write_factor(tmp_path)
    breadth = tmp_path / 'meta' / 'breadth'
    breadth.mkdir(parents=True)
    (breadth / 'coverage.json').write_text(
        json.dumps({'source_adj_factor': {'sha256': good}}), encoding='utf-8')
    (breadth / 'manifest.json').write_text(
        json.dumps({'source_dependencies': {'stock_adj_factor': {'sha256': good}}}),
        encoding='utf-8')
    assert stale_products(tmp_path) == []


def test_unrecorded_when_metadata_has_no_fingerprint(tmp_path: Path) -> None:
    _write_factor(tmp_path)
    breadth = tmp_path / 'meta' / 'breadth'
    breadth.mkdir(parents=True)
    (breadth / 'coverage.json').write_text(json.dumps({'version': 'breadth_v1'}),
                                          encoding='utf-8')
    issues = {item['product']: item['state'] for item in stale_products(tmp_path)}
    assert issues == {'breadth_daily': 'unrecorded'}


def test_breadth_snapshot_records_fingerprint(tmp_path: Path) -> None:
    from src.data.services import breadth_service as bs

    good = _write_factor(tmp_path)
    (tmp_path / 'meta' / 'breadth').mkdir(parents=True)
    frame = pl.DataFrame(schema=bs._SNAPSHOT_SCHEMA)
    bs._SNAPSHOT_CACHE.clear()
    bs._write_snapshot(tmp_path, frame)
    coverage = json.loads(bs.coverage_path(tmp_path).read_text(encoding='utf-8'))
    assert coverage['source_adj_factor']['sha256'] == good
    bs._SNAPSHOT_CACHE.clear()


def test_health_check_calls_adj_dependency() -> None:
    import tools.dataset_health_check as health

    assert '_print_adj_dependency' in inspect.getsource(health.main)
    assert hasattr(health, '_print_adj_dependency')
