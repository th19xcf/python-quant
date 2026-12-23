"""回测 run 可复现契约：`run_manifest.json` 生成与校验工具的三类判定。

覆盖：① 清单登记 spec 哈希与各产物哈希；② 同一 spec 连跑两次 `spec_sha256` 一致；
③ 校验工具对完整 / 缺失 / 多出 / 哈希不符 / 历史缺件的退出码与计数。
"""
from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / 'tools') not in sys.path:
    sys.path.insert(0, str(ROOT / 'tools'))

import backtest_manifest_check as check  # noqa: E402

from src.backtest.runner import records  # noqa: E402

SPEC = json.dumps({'name': 'demo',
                   'period': {'start': '2020-01-01', 'end': '2020-12-31'}},
                  ensure_ascii=False, indent=2) + '\n'


def _repro(spec_text: str) -> dict:
    return {
        'code_head': {'short': 'abc1234', 'full': 'abc1234' + '0' * 33},
        'spec_sha256': hashlib.sha256(spec_text.encode('utf-8')).hexdigest(),
        'recipe_sha256': None,
        'runner_sources': {'dir': 'src/backtest/runner', 'files': 3, 'sha256': 'f' * 64},
        'data_version': {
            'dataset': 'daily_index',
            'parquet': 'data/local_store/meta/daily_index.parquet',
            'parquet_sha256': 'a' * 64,
            'manifest': 'data/local_store/meta/daily_index.manifest.json',
            'manifest_sha256': 'b' * 64,
        },
    }


def _make_run(root: Path, spec_text: str = SPEC) -> Path:
    run_dir = root / '20261223-090000_demo_abc1234'
    run_dir.mkdir(parents=True)
    (run_dir / 'spec.json').write_text(spec_text, encoding='utf-8', newline='\n')
    (run_dir / 'metrics.json').write_text('{"schema": "backtest_run/v1"}\n',
                                          encoding='utf-8', newline='\n')
    (run_dir / 'daily_nav.csv').write_text('date,equity\n2020-01-02,1000.00\n',
                                           encoding='utf-8', newline='\n')
    payload = {
        'run_id': run_dir.name,
        'name': 'demo',
        'created_at': '2026-12-23T09:00:00',
        'period': {'start': '2020-01-01', 'end': '2020-12-31'},
        'cost': {'stamp_tax_basis': 'fixed_0.1%'},
        'portfolio': {}, 'rebalance': {}, 'universe': {}, 'factor': {},
        'exclusions': {},
        'execution_assumptions': {'cash_annual_rate': {'value': 0.0}},
    }
    records.write_run_manifest(run_dir, payload, _repro(spec_text))
    return run_dir


def test_manifest_records_spec_and_file_hashes(tmp_path):
    run_dir = _make_run(tmp_path)
    doc = json.loads((run_dir / 'run_manifest.json').read_text(encoding='utf-8'))
    assert doc['schema'] == records.RUN_MANIFEST_SCHEMA
    assert doc['spec_sha256'] == hashlib.sha256(SPEC.encode('utf-8')).hexdigest()
    files = {entry['name']: entry for entry in doc['files']}
    assert set(files) == {'spec.json', 'metrics.json', 'daily_nav.csv'}
    for name, entry in files.items():
        data = (run_dir / name).read_bytes()
        assert entry['sha256'] == hashlib.sha256(data).hexdigest()
        assert entry['bytes'] == len(data)
    assert doc['engine']['runner_sources']['sha256'] == 'f' * 64
    assert {ref['path'] for ref in doc['data']} >= {
        'data/local_store/meta/daily_index.manifest.json'}


def test_spec_sha256_stable_across_two_runs(tmp_path):
    first = _make_run(tmp_path / 'a')
    second = _make_run(tmp_path / 'b')
    sha = [json.loads((path / 'run_manifest.json').read_text(encoding='utf-8'))['spec_sha256']
           for path in (first, second)]
    assert sha[0] == sha[1] == hashlib.sha256(SPEC.encode('utf-8')).hexdigest()


def test_check_passes_on_consistent_run(tmp_path):
    run_dir = _make_run(tmp_path)
    result = check.check_run(run_dir)
    assert result['status'] == 'ok'
    assert not (result['extra'] or result['missing'] or result['mismatch'])
    assert check.main([str(run_dir)]) == 0


def test_check_flags_missing_extra_and_mismatch(tmp_path, capsys):
    run_dir = _make_run(tmp_path)
    (run_dir / 'daily_nav.csv').unlink()
    (run_dir / 'notes.txt').write_text('x', encoding='utf-8')
    (run_dir / 'metrics.json').write_text('{"tampered": 1}\n', encoding='utf-8')
    output = capsys.readouterr()
    assert check.main([str(run_dir)]) == 1
    out = capsys.readouterr().out + output.out
    assert 'daily_nav.csv' in out and 'notes.txt' in out and 'metrics.json' in out
    result = check.check_run(run_dir)
    assert result['missing'] == ['daily_nav.csv']
    assert result['extra'] == ['notes.txt']
    assert result['mismatch'] == ['metrics.json']


def test_check_flags_tampered_spec(tmp_path):
    run_dir = _make_run(tmp_path)
    tampered = SPEC.replace('2020-12-31', '2021-12-31')
    (run_dir / 'spec.json').write_text(tampered, encoding='utf-8', newline='\n')
    assert check.main([str(run_dir)]) == 1
    assert check.check_run(run_dir)['mismatch'] == ['spec.json']


def test_check_counts_historical_runs_without_manifest(tmp_path, capsys):
    old = tmp_path / '20250101-090000_old_1234567'
    old.mkdir()
    (old / 'metrics.json').write_text('{}\n', encoding='utf-8')
    capsys.readouterr()
    assert check.main([str(tmp_path)]) == 0
    out = capsys.readouterr().out
    assert '历史缺件 1' in out
    assert not (old / 'run_manifest.json').exists()
