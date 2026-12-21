"""回测随机种子入口（缺口清单纯代码项）的离线回归。

覆盖四件必须成立的事：

1. ``spec.random.seed`` 可选解析，写入公开 spec（因而进入规范化哈希）与
   ``_resolved``；非法取值显式报错，旧 ``random_seed`` 保持惰性元数据；
2. 未传种子时规范字节与改动前 golden 完全一致，且不触碰任何全局随机源；
3. 同一 seed 两次运行（经统一 CLI 入口）的 trades / equity / metrics 哈希一致；
4. seed 与实际生效值写入 run 记录（spec 快照、spec_sha256、metrics.json）。

测试用替身 pipeline / 可复现采集，不读行情。
"""
from __future__ import annotations

import hashlib
import json
import random
from datetime import date, timedelta

import numpy as np
import pytest

from src.backtest.repro import fingerprint
from src.backtest.runner import spec as spec_mod
from tools import run_backtest_spec as rbs

#: 改动前（无 random.seed 入口）同一 spec 的规范化 SHA256，冻结为默认路径 golden。
GOLDEN_SPEC_SHA256 = '6f5811b364fdef46bdddea698c888f23b96fe6b1eb5dff1e2834d4f3197a32b2'

PERIOD = {'warmup_start': '2014-01-01', 'start': '2015-01-01', 'end': '2015-12-31'}


def _base_raw(**overrides):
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
    return raw


def _validated(**overrides):
    return spec_mod.validate_spec(_base_raw(**overrides))


def _digest(payload):
    return hashlib.sha256(spec_mod.dump_spec(payload)).hexdigest()


def _np_state_equal(left, right):
    return (left[0] == right[0] and np.array_equal(left[1], right[1])
            and left[2:] == right[2:])


def test_default_spec_bytes_match_pre_change_golden():
    """不传种子：公开 spec 不新增键，规范化哈希与改动前 golden 逐字一致。"""
    spec = _validated()
    assert 'random' not in spec
    assert _digest(spec) == GOLDEN_SPEC_SHA256


def test_random_seed_parses_into_public_and_resolved():
    spec = _validated(random={'seed': 20261220})
    assert spec['random'] == {'seed': 20261220}
    assert spec['_resolved']['random']['requested'] == 20261220
    assert spec['_resolved']['random']['effective'] == 20261220
    assert spec['_resolved']['random']['source'] == 'spec'
    assert b'"random"' in spec_mod.dump_spec(spec)
    assert _digest(spec) != GOLDEN_SPEC_SHA256


def test_legacy_random_seed_stays_inert_metadata():
    """旧 random_seed 只记录不消费，避免既有规格因本改动产生行为漂移。"""
    spec = _validated(random_seed=99)
    assert spec['random_seed'] == 99
    assert spec['_resolved']['random_seed'] == 99
    assert spec['_resolved']['random']['effective'] is None
    assert spec['_resolved']['random']['source'] == 'default'


@pytest.mark.parametrize('bad', [
    {'seed': True},
    {'seed': '42'},
    {'seed': 1.5},
    {'unknown': 1},
    7,
])
def test_random_block_rejects_invalid_values(bad):
    from src.backtest.runner.errors import SpecError

    with pytest.raises(SpecError):
        _validated(random=bad)


def test_apply_seed_writes_cli_value_and_keeps_requested():
    spec = spec_mod.apply_seed(_validated(random={'seed': 1}), 7)
    block = spec['_resolved']['random']
    assert block['requested'] == 1
    assert block['effective'] == 7
    assert block['source'] == 'cli'
    assert spec['random'] == {'seed': 7}
    assert spec_mod.apply_seed(spec, None) is spec


def test_seed_none_is_noop_for_global_sources():
    py_state = random.getstate()
    np_state = np.random.get_state()
    assert spec_mod.seed_everything(None) is None
    assert random.getstate() == py_state
    assert _np_state_equal(np.random.get_state(), np_state)


def test_seed_everything_is_reproducible():
    first = spec_mod.seed_everything(20261220)
    first_draw = (random.random(), float(np.random.random()))  # noqa: S311
    second = spec_mod.seed_everything(20261220)
    second_draw = (random.random(), float(np.random.random()))  # noqa: S311

    assert first == second
    assert first_draw == second_draw
    assert first['python_random'] == 20261220


def _rng_result(spec):
    """替身回测：数值取自被注入的随机源，便于验证同种子逐位一致。"""
    start = date.fromisoformat(spec['_resolved']['period']['start'])
    days = [(start + timedelta(days=i)).isoformat() for i in range(5)]
    price = 10.0 + random.random()  # noqa: S311
    annual = 0.05 + 0.01 * float(np.random.random())
    nav = [[day, round(1_000_000 * (1 + annual / 250) ** i, 2)]
           for i, day in enumerate(days)]
    trades = [{'date': days[1], 'signal': 'buy', 'price': price, 'shares': 100,
               'cost': 5.0, 'ts_code': '600000.SH'}]
    metrics = {'annual': annual, 'max_drawdown': -0.08,
               'final_equity': nav[-1][1], 'trades': 1,
               'turnover_two_way': 0.5, 'cost_bps': 8.0, 'rebalances': 1}
    return {'metrics': metrics, 'nav': nav, 'trades': trades, 'timing': {},
            'skipped': {}, 'contract_violations': [], 'position_snapshots': [],
            'industry_mapping': None,
            'extensions': spec['_resolved']['extensions']}


def _stub_repro(spec_bytes, *_args, **_kwargs):
    return {
        'code_head': {'short': 'abcdef0', 'full': 'abcdef0123456789'},
        'script': {'path': 'tools/run_backtest_spec.py', 'sha256': '1' * 64},
        'runner_sources': {'dir': 'src/backtest/runner', 'files': 1,
                           'sha256': '2' * 64},
        'spec_sha256': hashlib.sha256(spec_bytes).hexdigest(),
        'recipe_sha256': None,
        'data_version': {'parquet_sha256': '4' * 64},
    }


def _stub_basis():
    return {'status': 'recorded', 'version': 'v-test', 'digest': 'd' * 8,
            'data_as_of': '2026-12-19', 'source': 'data/local_store/meta'}


def _install_stubs(monkeypatch, results):
    monkeypatch.setattr(rbs.records, 'collect_repro', _stub_repro)
    monkeypatch.setattr(rbs.records, 'store_data_basis', _stub_basis)

    def fake_execute(spec, reporter=None):
        result = _rng_result(spec)
        results.append(result)
        return result

    monkeypatch.setattr(rbs.pipeline, 'execute', fake_execute)


def _write_spec(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(_base_raw(), ensure_ascii=False, indent=2),
                    encoding='utf-8')
    return path


def _invoke(tmp_path, monkeypatch, results, *extra):
    spec_path = _write_spec(tmp_path / 'spec.json')
    runs_dir = tmp_path / 'runs'
    argv = ['--spec', str(spec_path), '--apply', '--no-progress',
            '--runs-dir', str(runs_dir), *extra]
    code = rbs.main(argv)
    assert code == 0
    run_dir = next(p for p in runs_dir.iterdir() if p.is_dir())
    return run_dir


def _read_json(path):
    return json.loads(path.read_text(encoding='utf-8'))


def test_same_seed_two_runs_have_identical_artifact_hashes(tmp_path, monkeypatch):
    first_results = []
    _install_stubs(monkeypatch, first_results)
    _invoke(tmp_path / 'a', monkeypatch, first_results, '--seed', '20261220')

    second_results = []
    monkeypatch.undo()
    _install_stubs(monkeypatch, second_results)
    _invoke(tmp_path / 'b', monkeypatch, second_results, '--seed', '20261220')

    first = fingerprint.artifact_digests(first_results[0])
    second = fingerprint.artifact_digests(second_results[0])
    assert first == second
    assert first['combined']['sha256'] == second['combined']['sha256']


def test_different_seed_changes_artifact_hashes(tmp_path, monkeypatch):
    first_results = []
    _install_stubs(monkeypatch, first_results)
    _invoke(tmp_path / 'a', monkeypatch, first_results, '--seed', '1')

    second_results = []
    monkeypatch.undo()
    _install_stubs(monkeypatch, second_results)
    _invoke(tmp_path / 'b', monkeypatch, second_results, '--seed', '2')

    first = fingerprint.artifact_digests(first_results[0])
    second = fingerprint.artifact_digests(second_results[0])
    assert first['combined']['sha256'] != second['combined']['sha256']


def test_cli_seed_is_in_spec_snapshot_and_run_record(tmp_path, monkeypatch):
    results = []
    _install_stubs(monkeypatch, results)
    run_dir = _invoke(tmp_path, monkeypatch, results, '--seed', '123')

    snapshot = _read_json(run_dir / 'spec.json')
    assert snapshot['random'] == {'seed': 123}
    payload = _read_json(run_dir / 'metrics.json')
    record = payload['random']
    assert record['effective_seed'] == 123
    assert record['source'] == 'cli'
    assert record['seeded'] is True
    assert record['applied']['python_random'] == 123
    assert payload['repro']['spec_sha256'] != GOLDEN_SPEC_SHA256


def test_cli_without_seed_keeps_golden_hash_and_records_unseeded(tmp_path, monkeypatch):
    results = []
    _install_stubs(monkeypatch, results)
    run_dir = _invoke(tmp_path, monkeypatch, results)

    snapshot = _read_json(run_dir / 'spec.json')
    assert 'random' not in snapshot
    payload = _read_json(run_dir / 'metrics.json')
    record = payload['random']
    assert record['effective_seed'] is None
    assert record['seeded'] is False
    assert record['source'] == 'default'
    assert payload['repro']['spec_sha256'] == GOLDEN_SPEC_SHA256
