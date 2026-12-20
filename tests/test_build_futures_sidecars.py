"""build_futures_continuous 落盘时同步写 G-106 分片侧车（幂等、实测值）。"""
from __future__ import annotations

import hashlib
import json

import polars as pl

from tools import build_futures_continuous as bfc


def _make_staging(tmp_path):
    staging = tmp_path / '_staging' / 'multi_asset_tier2_20261110'
    daily_dir = staging / 'daily' / 'cffex'
    daily_dir.mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['T2709.CFX'],
        'fut_code': ['T'],
        'exchange': ['CFFEX'],
        'name': ['T2709'],
        'multiplier': ['10000'],
        'list_date': ['20261214'],
        'delist_date': ['20270910'],
        'last_ddate': ['20261218'],
    }).write_csv(staging / 'contracts_cffex.csv')
    pl.DataFrame({
        'ts_code': ['T2709.CFX', 'T2709.CFX'],
        'trade_date': ['20261214', '20261215'],
        'pre_close': [100.0, 100.5],
        'pre_settle': [100.0, 100.5],
        'open': [100.0, 100.5],
        'high': [100.2, 100.8],
        'low': [99.9, 100.4],
        'close': [100.5, 100.9],
        'settle': [100.5, 100.9],
        'change1': [0.5, 0.4],
        'change2': [0.5, 0.4],
        'vol': [10.0, 11.0],
        'amount': [1000.0, 1100.0],
        'oi': [500.0, 520.0],
        'oi_chg': [5.0, 20.0],
    }).write_parquet(daily_dir / 'T2709.CFX.parquet')
    return staging


def _patch(monkeypatch, staging, store):
    monkeypatch.setattr(bfc, 'ROOT', staging.parent.parent)
    monkeypatch.setattr(bfc, 'STAGING', staging)
    monkeypatch.setattr(bfc, 'DAILY', staging / 'daily')
    monkeypatch.setattr(bfc, 'STORE', store)
    monkeypatch.setattr(bfc, 'OUT_DIR', store / 'meta' / 'multi_asset')
    monkeypatch.setattr(bfc, 'QUOTES_DIR', store / 'quotes' / 'futures')


def test_sidecar_written_on_first_landing(tmp_path, monkeypatch):
    staging = _make_staging(tmp_path)
    store = tmp_path / 'data' / 'local_store'
    _patch(monkeypatch, staging, store)
    assert bfc.main(['--apply']) == 0

    parquet = store / 'quotes' / 'futures' / 'cffex' / 'T2709.CFX.parquet'
    sidecar = store / 'quotes' / 'futures' / 'cffex' / 'T2709.CFX.manifest.json'
    assert sidecar.is_file()
    payload = json.loads(sidecar.read_text(encoding='utf-8'))
    assert payload['path'] == 'quotes/futures/cffex/T2709.CFX.parquet'
    assert payload['ts_code'] == 'T2709.CFX'
    assert payload['rows'] == 2
    assert payload['bytes'] == parquet.stat().st_size
    assert payload['sha256'] == hashlib.sha256(parquet.read_bytes()).hexdigest()
    assert payload['columns'] == list(pl.read_parquet_schema(parquet).keys())
    assert payload['stats'] == {'rows': 2, 'start': '2026-12-14', 'end': '2026-12-15'}
    assert payload['generated_at']
    # 侧车必须晚于数据文件写入（atomic_write 的侧车 sha 复用判据）
    assert sidecar.stat().st_mtime_ns > parquet.stat().st_mtime_ns


def test_rebuild_is_idempotent_and_refreshes_stale_sidecar(tmp_path, monkeypatch):
    staging = _make_staging(tmp_path)
    store = tmp_path / 'data' / 'local_store'
    _patch(monkeypatch, staging, store)
    assert bfc.main(['--apply']) == 0

    sidecar = store / 'quotes' / 'futures' / 'cffex' / 'T2709.CFX.manifest.json'
    first = sidecar.read_text(encoding='utf-8')
    assert bfc.main(['--apply']) == 0
    assert sidecar.read_text(encoding='utf-8') == first

    stale = json.loads(first)
    stale['bytes'] = 1
    sidecar.write_text(json.dumps(stale, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    assert bfc.main(['--apply']) == 0
    refreshed = json.loads(sidecar.read_text(encoding='utf-8'))
    assert refreshed['bytes'] == (store / 'quotes' / 'futures' / 'cffex'
                                  / 'T2709.CFX.parquet').stat().st_size
    assert refreshed['sha256'] == stale['sha256']
