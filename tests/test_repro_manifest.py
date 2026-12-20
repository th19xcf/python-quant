"""复现指纹与 manifest（缺口 #20）的单元回归。

覆盖四件必须成立的事：
1. 同一输入的规范化 SHA256 重复两次一致，且不受时间戳 / 路径字段影响；
2. 改动一笔成交价必变；
3. manifest 含 spec / 数据 / 代码 / 参数 / 环境五段，可回读；
4. 产物指纹或 spec 哈希不一致时 ``--verify-manifest`` 以退出码 7 失败。

测试用替身 runner（不读行情），只验证指纹、比对与 CLI 分支本身。
"""
from __future__ import annotations

import json
from datetime import date, timedelta

import pytest

from src.backtest.repro import fingerprint, spec_io
from src.backtest.runner import spec as spec_mod
from src.backtest.runner.errors import SpecError
from tools.repro import repro_manifest

PERIOD = {'warmup_start': '2014-01-01', 'start': '2015-01-01', 'end': '2015-12-31'}


def make_spec(**overrides):
    raw = {
        'spec_version': 'backtest_spec/v1',
        'name': 'pytest_repro',
        'description': '复现指纹用例',
        'period': dict(PERIOD),
        'universe': {'mode': 'explicit', 'codes': ['600000.SH']},
        'factor': None,
        'exclusions': [],
        'rebalance': {'frequency': 'monthly'},
        'portfolio': {'initial_capital': 1_000_000, 'pooled_cash': True},
        'cost': {'slippage_bps': 5, 'stamp_tax_basis': 'historical'},
    }
    raw.update(overrides)
    return spec_mod.validate_spec(raw)


def fake_result(spec, *, trade_price: float = 10.0, annual: float = 0.12):
    period = spec['_resolved']['period']
    start = date.fromisoformat(period['start'])
    days = [(start + timedelta(days=i)).isoformat() for i in range(5)]
    nav = [[day, round(1_000_000 * (1 + 0.0001 * i), 2)] for i, day in enumerate(days)]
    trades = [
        {'date': days[1], 'signal': 'buy', 'price': trade_price, 'shares': 100,
         'cost': 5.0, 'ts_code': '600000.SH', 'created_at': '2026-12-20T00:00:00'},
        {'date': days[3], 'signal': 'sell', 'price': 10.5, 'shares': 100,
         'cost': 5.25, 'ts_code': '600000.SH'},
    ]
    metrics = {'annual': annual, 'max_drawdown': -0.08, 'final_equity': 1_010_000.0,
               'trades': len(trades), 'turnover_two_way': 0.5, 'cost_bps': 8.0}
    return {'metrics': metrics, 'nav': nav, 'trades': trades, 'timing': {},
            'skipped': {}, 'contract_violations': [], 'position_snapshots': []}


def test_digest_is_stable_and_ignores_timestamp_and_path():
    spec = make_spec()
    first = fingerprint.artifact_digests(fake_result(spec))
    second = fingerprint.artifact_digests(fake_result(spec))
    assert first == second
    # 时间戳 / 路径类字段参与也不改变哈希（键名命中排除词）
    noisy = fake_result(spec)
    noisy['trades'][0]['created_at'] = '2030-01-01T00:00:00'
    noisy['trades'][0]['run_dir'] = 'some/other/path'
    noisy['nav'] = list(noisy['nav'])
    noisy['metrics']['timestamp'] = '2030-01-01'
    assert fingerprint.artifact_digests(noisy)['trades'] == first['trades']
    assert fingerprint.artifact_digests(noisy)['metrics'] == first['metrics']


def test_one_trade_price_change_changes_hash():
    spec = make_spec()
    base = fingerprint.artifact_digests(fake_result(spec))
    changed = fingerprint.artifact_digests(fake_result(spec, trade_price=10.01))
    assert changed['trades']['sha256'] != base['trades']['sha256']
    assert changed['combined']['sha256'] != base['combined']['sha256']
    # 净值与指标未变，仍应逐字节一致
    assert changed['equity'] == base['equity']
    assert changed['metrics'] == base['metrics']


def test_manifest_carries_required_sections():
    spec = make_spec()
    spec_bytes = spec_mod.dump_spec(spec)
    manifest = fingerprint.build_manifest(
        spec, fake_result(spec), spec_bytes=spec_bytes,
        repro={'code_head': {'full': 'f' * 40, 'short': 'fffffff'},
               'data_version': {'parquet_sha256': 'd' * 64}, 'script': {'path': 'x'}},
        data_basis={'status': 'ok', 'version': 'v1'}, run_id='run_x')
    assert manifest['schema'] == fingerprint.MANIFEST_SCHEMA
    for key in ('spec', 'data', 'code', 'params', 'env', 'artifacts'):
        assert key in manifest
    assert manifest['spec']['sha256'] == fingerprint.sha256_bytes(spec_bytes)
    assert manifest['spec']['content']['name'] == 'pytest_repro'
    assert manifest['code']['head'] == 'f' * 40
    assert manifest['params']['period']['start'] == '2015-01-01'
    assert manifest['env']['python']
    for name in fingerprint.ARTIFACT_NAMES:
        assert manifest['artifacts'][name]['rows'] >= 1


def test_verify_manifest_reports_mismatched_artifact():
    spec = make_spec()
    manifest = fingerprint.build_manifest(spec, fake_result(spec))
    report = fingerprint.verify_manifest(manifest, fake_result(spec))
    assert report['ok']
    bad = fingerprint.verify_manifest(manifest, fake_result(spec, trade_price=11.0))
    assert not bad['ok']
    assert bad['problems'][0]['field'] == 'artifacts.trades.sha256'
    assert bad['problems'][0]['reason'] == '产物指纹不一致'


def test_verify_manifest_reports_spec_hash_mismatch():
    spec = make_spec()
    spec_bytes = spec_mod.dump_spec(spec)
    manifest = fingerprint.build_manifest(spec, fake_result(spec),
                                          spec_bytes=spec_bytes)
    other = spec_mod.dump_spec(make_spec(description='换了描述'))
    report = fingerprint.verify_manifest(manifest, fake_result(spec),
                                         spec_bytes=other)
    assert not report['ok']
    assert [p['field'] for p in report['problems']] == ['spec.sha256']


def test_manifest_roundtrip_and_cli_verify_exit_codes(tmp_path):
    spec = make_spec()
    spec_path = tmp_path / 'spec.json'
    spec_path.write_bytes(spec_mod.dump_spec(spec))
    manifest = fingerprint.build_manifest(spec, fake_result(spec))
    manifest_path = fingerprint.write_manifest(
        tmp_path / 'run.manifest.json', manifest)

    loaded = fingerprint.load_manifest(manifest_path)
    assert loaded['artifacts'] == manifest['artifacts']

    same = repro_manifest.main(
        ['--verify-manifest', str(manifest_path)],
        runner=lambda item: fake_result(item))
    assert same == 0

    changed = repro_manifest.main(
        ['--verify-manifest', str(manifest_path)],
        runner=lambda item: fake_result(item, trade_price=12.0))
    assert changed == 7


def test_load_manifest_rejects_wrong_schema(tmp_path):
    path = tmp_path / 'bad.json'
    path.write_text(json.dumps({'schema': 'other/v1'}), encoding='utf-8')
    with pytest.raises(ValueError, match='schema'):
        fingerprint.load_manifest(path)


def test_spec_io_requires_a_source():
    with pytest.raises(SpecError):
        spec_io.load_spec_input(None, None)
