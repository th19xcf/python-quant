"""回测信任基准（缺口 #23）：真实数据端到端基线的离线回归。

覆盖四件必须成立的事：

1. 固定 spec 校验通过且口径写死（区间 / 股票池 / 成本不可被命令行覆盖）；
2. 缺本地列存时只报 ``requires_data`` 与下一步，退出码 3，不落任何文件、不产出数值；
3. ``--apply`` 经统一 runner 落运行记录 + manifest（逐产物 rows/bytes/sha256）+ 中文摘要；
4. ``--verify`` 复跑同一输入一致返回 0，产物变化返回 1。

测试用替身 runner 与替身可复现采集（不读行情），只验证入口接线与落盘契约。
"""
from __future__ import annotations

import json
from datetime import date, timedelta

import pytest

from tools import backtest_trust_benchmark as btb

SPEC_KEYS = ('spec_version', 'period', 'universe', 'factor', 'exclusions',
             'rebalance', 'portfolio', 'cost')


def _fake_result(spec, *, trade_price: float = 10.0):
    period = spec['_resolved']['period']
    start = date.fromisoformat(period['start'])
    days = [(start + timedelta(days=i)).isoformat() for i in range(5)]
    nav = [[day, round(1_000_000 * (1 + 0.0001 * i), 2)]
           for i, day in enumerate(days)]
    trades = [
        {'date': days[1], 'signal': 'buy', 'price': trade_price, 'shares': 100,
         'cost': 5.0, 'ts_code': '600000.SH'},
        {'date': days[3], 'signal': 'sell', 'price': 10.5, 'shares': 100,
         'cost': 5.25, 'ts_code': '600000.SH'},
    ]
    metrics = {'annual': 0.12, 'max_drawdown': -0.08, 'final_equity': 1_010_000.0,
               'trades': len(trades), 'turnover_two_way': 0.5, 'cost_bps': 8.0}
    return {'metrics': metrics, 'nav': nav, 'trades': trades, 'timing': {},
            'skipped': {}, 'contract_violations': [], 'position_snapshots': [],
            'industry_mapping': None, 'extensions': spec['_resolved']['extensions']}


def _stub_repro(*_args, **_kwargs):
    return {
        'code_head': {'short': 'abcdef0', 'full': 'abcdef0123456789'},
        'script': {'path': 'tools/backtest_trust_benchmark.py', 'sha256': '1' * 64},
        'runner_sources': {'dir': 'src/backtest/runner', 'files': 1,
                           'sha256': '2' * 64},
        'spec_sha256': '3' * 64,
        'recipe_sha256': None,
        'data_version': {'parquet_sha256': '4' * 64},
    }


def _stub_basis():
    return {'status': 'recorded', 'version': 'v-test', 'digest': 'd' * 8,
            'data_as_of': '2026-12-19', 'source': 'data/local_store/meta'}


def _make_data_present(monkeypatch, *, trade_price: float = 10.0):
    monkeypatch.setattr(btb.compute, 'local_stock_codes',
                        lambda: list(btb.UNIVERSE_CODES))
    monkeypatch.setattr(btb.records, 'collect_repro', _stub_repro)
    monkeypatch.setattr(btb.records, 'store_data_basis', _stub_basis)
    monkeypatch.setattr(
        btb.pipeline, 'execute',
        lambda spec, reporter=None: _fake_result(spec, trade_price=trade_price))


def test_fixed_spec_is_valid_and_written_down():
    """固定 spec 校验通过；口径常量写死，重复构造的规范化字节完全一致。"""
    from src.backtest.runner import spec as spec_mod

    spec = btb.build_spec()
    assert spec['name'] == 'trust_baseline'
    assert set(SPEC_KEYS) <= set(spec)
    resolved = spec['_resolved']
    assert resolved['universe']['mode'] == 'explicit'
    assert resolved['universe']['codes'] == sorted(btb.UNIVERSE_CODES)
    assert resolved['period'] == btb.PERIOD
    assert resolved['cost']['stamp_tax_basis'] == 'historical'
    assert resolved['extensions']['weighting']['effective'] == 'equal'
    first = spec_mod.dump_spec(spec)
    second = spec_mod.dump_spec(btb.build_spec())
    assert first == second


def test_requires_data_without_local_store(tmp_path, monkeypatch, capsys):
    """缺本地列存：退出码 3、只报缺口与下一步，不写文件、不出数值。"""
    monkeypatch.setattr(btb.compute, 'local_stock_codes', lambda: [])
    runs_dir = tmp_path / 'runs'
    code = btb.main(['--apply', '--no-progress', '--runs-dir', str(runs_dir)])

    assert code == 3
    out = capsys.readouterr().out
    payload = json.loads(out)
    assert payload['status'] == 'requires_data'
    assert payload['missing_codes'] == sorted(btb.UNIVERSE_CODES)
    assert payload['next_steps']
    assert 'annual' not in payload
    assert not runs_dir.exists()


def test_dry_run_reports_plan_without_writing(tmp_path, monkeypatch, capsys):
    """默认 dry-run：给固定 spec 摘要与目标目录，不跑回测、不落盘。"""
    _make_data_present(monkeypatch)
    runs_dir = tmp_path / 'runs'
    code = btb.main(['--runs-dir', str(runs_dir)])

    assert code == 0
    payload = json.loads(capsys.readouterr().out.split('\ndry-run')[0])
    assert payload['mode'] == 'dry-run'
    assert payload['spec_sha256']
    assert payload['universe']['codes'] == sorted(btb.UNIVERSE_CODES)
    assert not runs_dir.exists()


def test_apply_writes_manifest_summary_and_index(tmp_path, monkeypatch, capsys):
    """--apply：运行记录 + manifest（rows/bytes/sha256）+ 中文摘要 + 索引。"""
    _make_data_present(monkeypatch)
    runs_dir = tmp_path / 'runs'
    code = btb.main(['--apply', '--no-progress', '--runs-dir', str(runs_dir)])

    assert code == 0
    summary_stdout = capsys.readouterr().out
    run_dirs = [p for p in runs_dir.iterdir() if p.is_dir()]
    assert len(run_dirs) == 1
    run_dir = run_dirs[0]
    for name in ('spec.json', 'metrics.json', 'daily_nav.csv', 'manifest.json',
                 'summary.md'):
        assert (run_dir / name).is_file(), f'run 目录缺 {name}'

    manifest = json.loads((run_dir / 'manifest.json').read_text(encoding='utf-8'))
    assert manifest['schema'] == 'backtest_manifest/v1'
    assert manifest['run_id'] == run_dir.name
    assert manifest['code']['short'] == 'abcdef0'
    assert manifest['data']['basis']['version'] == 'v-test'
    assert manifest['spec']['sha256']
    assert manifest['params']['universe']['codes'] == sorted(btb.UNIVERSE_CODES)
    for name in ('trades', 'equity', 'metrics'):
        artifact = manifest['artifacts'][name]
        assert set(artifact) >= {'rows', 'bytes', 'sha256'}
        assert len(artifact['sha256']) == 64
    combined = manifest['artifacts']['combined']
    assert set(combined) >= {'rows', 'sha256'}

    summary = (run_dir / 'summary.md').read_text(encoding='utf-8')
    assert '回测信任基准（真实数据端到端基线）' in summary
    assert 'rows=' in summary
    assert manifest['spec']['sha256'] in summary
    assert '回测信任基准' in summary_stdout

    index = json.loads((runs_dir / 'index.json').read_text(encoding='utf-8'))
    assert index['runs'][0]['run_id'] == run_dir.name


def test_verify_matches_then_reports_drift(tmp_path, monkeypatch, capsys):
    """--verify：同输入一致返回 0；成交价变化即指纹差异、返回 1。"""
    _make_data_present(monkeypatch)
    runs_dir = tmp_path / 'runs'
    assert btb.main(['--apply', '--no-progress',
                     '--runs-dir', str(runs_dir)]) == 0
    capsys.readouterr()
    run_dir = next(p for p in runs_dir.iterdir() if p.is_dir())
    manifest_path = run_dir / 'manifest.json'

    assert btb.main(['--verify', str(manifest_path), '--runs-dir',
                     str(runs_dir)]) == 0
    first = capsys.readouterr().out.split('\n复跑')[0]
    assert json.loads(first)['status'] == 'ok'

    monkeypatch.setattr(
        btb.pipeline, 'execute',
        lambda spec, reporter=None: _fake_result(spec, trade_price=11.0))
    code = btb.main(['--verify', str(manifest_path), '--runs-dir', str(runs_dir)])
    assert code == 1
    payload = json.loads(capsys.readouterr().out.split('\n复跑')[0])
    assert payload['status'] == 'diff'
    assert payload['problems']


def test_verify_rejects_bad_manifest(tmp_path, monkeypatch):
    """manifest 缺失或 schema 不对：提示错误、退出码 2，不跑回测。"""
    _make_data_present(monkeypatch)
    bad = tmp_path / 'manifest.json'
    bad.write_text(json.dumps({'schema': 'other/v1'}), encoding='utf-8')
    assert btb.main(['--verify', str(bad)]) == 2


def test_entrypoint_is_official_and_not_legacy():
    """入口已解冻：注册表在正式入口、legacy 无残留、mypy 在检、脚本头无 [LEGACY]。"""
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    registry = json.loads(
        (root / 'config/tools_entrypoints.json').read_text(encoding='utf-8'))
    official = {e['path'] for e in registry['official_entrypoints']}
    legacy = {p for g in registry['legacy_groups'] for p in g['scripts']}
    target = 'tools/backtest_trust_benchmark.py'
    assert target in official
    assert target not in legacy
    text = (root / target).read_text(encoding='utf-8')
    assert '[LEGACY]' not in text[:1200]


@pytest.mark.parametrize('flag', ['--apply'])
def test_apply_and_verify_are_mutually_exclusive(flag, tmp_path):
    """--apply 与 --verify 互斥，避免复跑顺手落新 run。"""
    code = btb.main([flag, '--verify', str(tmp_path / 'm.json')])
    assert code == 2
