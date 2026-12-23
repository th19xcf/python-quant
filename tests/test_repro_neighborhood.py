"""bootstrap 置信区间与参数邻域的单元回归（回测缺口清单纯代码项）。

全部离线：bootstrap 用已知分布的合成收益验证区间覆盖与两种口径差异；
邻域复用既有 spec 校验 + 替身 runner，不读行情。
"""
from __future__ import annotations

import csv
import json
import math

import numpy as np
import pytest

from src.backtest.reporting.metrics import resolve_periods_per_year
from src.backtest.repro import exits, spec_io
from src.backtest.repro import neighborhood as hood
from src.backtest.runner import extensions
from src.backtest.runner import spec as spec_mod
from src.backtest.runner.errors import SpecError
from tools.repro import neighborhood as cli

PERIOD = {'warmup_start': '2014-01-01', 'start': '2015-01-01', 'end': '2015-12-31'}
FACTOR = {'name': 'vol', 'params': {'window': 60},
          'quantile': {'buckets': 10, 'direction': 'asc',
                       'action': 'hold_bucket', 'bucket': 1}}


def make_spec(**overrides):
    raw = {
        'spec_version': 'backtest_spec/v1',
        'name': 'pytest_neighborhood',
        'description': '邻域用例',
        'period': dict(PERIOD),
        'universe': {'mode': 'explicit', 'codes': ['600000.SH']},
        'factor': None,
        'exclusions': [],
        'rebalance': {'frequency': 'monthly'},
        'portfolio': {'initial_capital': 1_000_000, 'pooled_cash': True},
        'cost': {'slippage_bps': 15, 'stamp_tax_basis': 'historical'},
    }
    raw.update(overrides)
    return spec_mod.validate_spec(raw)


def fake_runner(spec):
    """替身：滑点越高年化越低，300 个净值点（299 个收益）。"""
    slippage = float(spec['cost']['slippage_bps'])
    daily = 0.0008 - slippage * 1e-5
    equity = 1_000_000.0
    nav = []
    for index in range(300):
        nav.append([f'2020-01-{index:03d}', equity])
        equity *= 1.0 + daily
    return {'metrics': {'trades': 12}, 'nav': nav}


def normal_returns(n=1500, mean=0.0005, sd=0.01, seed=11):
    rng = np.random.default_rng(seed)
    return rng.normal(mean, sd, n)


def test_daily_factor_matches_reporting():
    _name, factor = resolve_periods_per_year('daily')
    assert float(factor) == hood.PERIODS_PER_YEAR


def test_bootstrap_ci_covers_known_distribution():
    mean, sd, n = 0.0005, 0.01, 1500
    report = hood.bootstrap_report(normal_returns(n, mean, sd),
                                   n_boot=1000, seed=20261220, block_length=20)
    assert report['status'] == 'ok'
    assert report['observations'] == n
    theory = {
        'annual': (1.0 + mean) ** 252 - 1.0,
        'sharpe': mean / sd * math.sqrt(252.0),
        'win_rate': 0.5 * (1.0 + math.erf(mean / (sd * math.sqrt(2.0)))),
    }
    for method in ('iid', 'block'):
        section = report[method]
        assert section['status'] == 'ok'
        for key, expected in theory.items():
            interval = section['ci'][key]
            assert interval is not None
            assert interval['low'] <= expected <= interval['high'], (method, key)
            assert interval['low'] <= section['point'][key] <= interval['high']
        annual = section['ci']['annual']
        assert annual['high'] - annual['low'] < 0.4
        drawdown = section['ci']['max_drawdown']
        assert 0.0 <= drawdown['low'] <= drawdown['high'] <= 1.0


def test_block_wider_than_iid_on_autocorrelated_series():
    rng = np.random.default_rng(5)
    n, phi = 900, 0.6
    noise = rng.normal(0.0, 0.01, n)
    returns = np.empty(n)
    returns[0] = noise[0]
    for index in range(1, n):
        returns[index] = phi * returns[index - 1] + noise[index]
    returns += 0.0004
    report = hood.bootstrap_report(returns, n_boot=500, seed=7, block_length=25)
    iid, block = report['iid'], report['block']
    assert iid['point'] == block['point']
    iid_width = iid['ci']['annual']['high'] - iid['ci']['annual']['low']
    block_width = block['ci']['annual']['high'] - block['ci']['annual']['low']
    assert block_width > iid_width * 1.1
    assert iid['ci']['annual'] != block['ci']['annual']


def test_same_seed_reproducible():
    returns = normal_returns(600, seed=3)
    first = hood.bootstrap_report(returns, n_boot=200, seed=42)
    second = hood.bootstrap_report(returns, n_boot=200, seed=42)
    other = hood.bootstrap_report(returns, n_boot=200, seed=43)
    assert first['iid']['ci'] == second['iid']['ci']
    assert first['block']['ci'] == second['block']['ci']
    assert first['iid']['point'] == second['iid']['point']
    assert other['iid']['ci'] != first['iid']['ci']


def test_batched_indices_match_sequential_draws_bitwise():
    """批量索引矩阵与逐次一维抽取同种子逐位等价；两种口径区间逐位一致。"""
    values = normal_returns(400, seed=13)
    n = int(values.size)
    batch_rng = np.random.default_rng(99)
    sequential_rng = np.random.default_rng(99)
    batch = hood._resample_indices(batch_rng, n, 1, 200)
    manual = np.stack([
        sequential_rng.integers(0, n, size=n, dtype=np.int64)
        for _ in range(200)])
    assert np.array_equal(batch, manual)

    for method in ('iid', 'block'):
        expected = _sequential_bootstrap(
            values, method, n_boot=200, seed=99, block_length=12)
        report = hood.bootstrap_ci(values, method=method, n_boot=200, seed=99,
                                   block_length=12)
        for key in hood.METRIC_KEYS:
            for field in ('low', 'high', 'mean', 'median'):
                assert abs(expected[key][field] - report['ci'][key][field]) < 1e-15


def _sequential_bootstrap(values, method, *, n_boot, seed, block_length,
                          level=0.95):
    """改动前口径复刻：逐次一维抽取 + ``np.asarray(list(...))`` 往返。"""
    rng = np.random.default_rng(seed)
    block = block_length if method == 'block' else 1
    n = int(values.size)
    samples = {key: [] for key in hood.METRIC_KEYS}
    for _ in range(n_boot):
        if method == 'iid':
            index = rng.integers(0, n, size=n, dtype=np.int64)
        else:
            n_blocks = math.ceil(n / block)
            starts = rng.integers(0, n - block + 1, size=n_blocks, dtype=np.int64)
            offsets = np.arange(block, dtype=np.int64)
            index = (starts[:, None] + offsets[None, :]).ravel()[:n]
        stats = hood.summarize_returns(
            np.asarray(list(values[index]), dtype=np.float64))
        for key in hood.METRIC_KEYS:
            value = stats.get(key)
            if value is not None:
                samples[key].append(float(value))
    return {key: hood._interval(samples[key], level) for key in hood.METRIC_KEYS}


def test_requires_data_and_degenerate_status():
    thin = hood.bootstrap_report([0.001] * 10, n_boot=100, min_obs=30)
    assert thin['status'] == 'requires_data'
    assert '样本量' in thin['reason']
    assert thin['iid']['ci']['annual'] is None
    assert hood.bootstrap_report([], n_boot=10)['status'] == 'requires_data'

    flat = hood.bootstrap_report([0.001] * 200, n_boot=100, seed=1)
    assert flat['status'] == 'degenerate'
    assert flat['iid']['point']['sharpe'] is None
    assert 'zero_variance' in flat['warnings']
    assert flat['iid']['ci']['annual'] is not None


def test_bootstrap_argument_validation():
    returns = normal_returns(200, seed=9)
    with pytest.raises(ValueError, match='method'):
        hood.bootstrap_ci(returns, method='jackknife')
    with pytest.raises(ValueError, match='block_length'):
        hood.bootstrap_ci(returns, method='block', block_length=0)
    with pytest.raises(ValueError, match='level'):
        hood.bootstrap_ci(returns, level=1.5)
    with pytest.raises(ValueError, match='大于 -1'):
        hood.bootstrap_ci([-1.2, 0.01] * 20)


def test_load_run_returns_and_series(tmp_path):
    run_dir = tmp_path / 'run'
    run_dir.mkdir()
    with (run_dir / 'daily_nav.csv').open('w', encoding='utf-8', newline='') as handle:
        writer = csv.writer(handle)
        writer.writerow(['date', 'equity'])
        for index in range(50):
            writer.writerow([f'2020-02-{index:02d}', 1000.0 + index])
    loaded = hood.load_run_returns(run_dir)
    assert loaded['status'] == 'ok'
    assert len(loaded['returns']) == 49

    missing = hood.load_run_returns(tmp_path / 'absent')
    assert missing['status'] == 'requires_data'
    assert 'daily_nav.csv' in missing['reason']

    series = tmp_path / 'ret.csv'
    series.write_text('ret\n0.01\n-0.02\n0.03\n', encoding='utf-8')
    loaded_series = hood.load_returns_file(series)
    assert loaded_series['status'] == 'ok'
    assert loaded_series['returns'] == pytest.approx([0.01, -0.02, 0.03])


def test_neighbor_points_count_and_offsets():
    points = hood.build_neighbor_points(
        make_spec(), {'cost.slippage_bps': 5}, steps=2)
    assert len(points) == 5
    assert [point['offset'] for point in points] == [0, -2, -1, 1, 2]
    assert points[0]['is_base'] is True
    assert points[0]['params'] == {}
    assert points[1]['params'] == {'cost.slippage_bps': 5}


def test_neighborhood_metrics_and_deltas():
    payload = hood.run_neighborhood(
        make_spec(), {'cost.slippage_bps': 5}, steps=1, runner=fake_runner)
    assert payload['status'] == 'ok'
    assert payload['summary']['total'] == 3
    assert payload['summary']['ok'] == 3
    base = payload['points'][0]
    assert base['delta_annual'] == 0.0
    higher = [point for point in payload['points']
              if point['params'].get('cost.slippage_bps') == 20][0]
    lower = [point for point in payload['points']
             if point['params'].get('cost.slippage_bps') == 10][0]
    assert higher['delta_annual'] < 0 < lower['delta_annual']
    assert higher['delta_annual'] == pytest.approx(
        higher['annual'] - base['annual'])
    assert all(point['observations'] == 299 for point in payload['points'])


def test_neighborhood_marks_not_executed_points():
    spec = make_spec(factor=dict(FACTOR))
    payload = hood.run_neighborhood(
        spec, {'factor.quantile.buckets': 10}, steps=2, runner=fake_runner)
    statuses = {point['params'].get('factor.quantile.buckets'): point['status']
                for point in payload['points']}
    assert statuses == {None: 'ok', -10: 'not_executed', 0: 'not_executed',
                        20: 'ok', 30: 'not_executed'}
    assert payload['summary']['not_executed'] == 3
    assert payload['summary']['ok'] == 2
    bad = [point for point in payload['points']
           if point['status'] == 'not_executed']
    assert all('buckets' in point['reason'] for point in bad)
    assert payload['status'] == 'partial'


def test_assert_executable_rejection_marks_not_executed(monkeypatch):
    def reject(_ext):
        raise SpecError('以下扩展能力尚未实现（not_executed）')

    monkeypatch.setattr(extensions, 'assert_executable', reject)
    payload = hood.run_neighborhood(
        make_spec(), {'cost.slippage_bps': 5}, runner=fake_runner)
    assert [point['status'] for point in payload['points']] == \
        ['not_executed'] * 3
    assert all('not_executed' in point['reason'] for point in payload['points'])
    assert payload['summary']['ok'] == 0
    assert payload['status'] == 'all_failed'


def test_neighborhood_out_of_bounds_kept():
    payload = hood.run_neighborhood(
        make_spec(), {'cost.slippage_bps': 5},
        bounds={'cost.slippage_bps': (0, 18)}, runner=fake_runner)
    beyond = [point for point in payload['points']
              if point['params'].get('cost.slippage_bps') == 20]
    assert len(beyond) == 1
    assert beyond[0]['status'] == 'out_of_bounds'
    assert '超出允许区间' in beyond[0]['reason']
    assert payload['summary']['out_of_bounds'] == 1
    assert payload['summary']['ok'] == 2


def test_write_neighbor_csv(tmp_path):
    payload = hood.run_neighborhood(
        make_spec(), {'cost.slippage_bps': 5}, runner=fake_runner)
    target = hood.write_neighbor_csv(tmp_path / 'out' / 'neighborhood.csv',
                                     payload['points'])
    rows = list(csv.DictReader(target.open(encoding='utf-8')))
    assert len(rows) == 3
    assert rows[0]['delta_annual'] == '0.0'


def test_cli_bootstrap_and_params(tmp_path, capsys):
    run_dir = tmp_path / 'run'
    run_dir.mkdir()
    with (run_dir / 'daily_nav.csv').open('w', encoding='utf-8', newline='') as handle:
        writer = csv.writer(handle)
        writer.writerow(['date', 'equity'])
        for index in range(80):
            writer.writerow([f'2020-03-{index:02d}', 1000.0 + index])
    assert cli.main(['bootstrap', '--run-dir', str(run_dir), '--n-boot', '50',
                     '--json']) == exits.EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert payload['observations'] == 79

    spec_path = tmp_path / 'spec.json'
    spec_path.write_bytes(spec_mod.dump_spec(make_spec()))
    assert cli.main(['params', '--spec', str(spec_path),
                     '--neighbor', 'cost.slippage_bps=5']) == exits.EXIT_OK
    dry = json.loads(capsys.readouterr().out)
    assert dry['mode'] == 'dry-run' and dry['count'] == 3

    assert cli.main(['params', '--spec', str(spec_path),
                     '--neighbor', 'cost.slippage_bps=5', '--apply', '--json'],
                    runner=fake_runner) == exits.EXIT_OK
    applied = json.loads(capsys.readouterr().out)
    assert applied['summary']['ok'] == 3

    assert cli.main(['bootstrap', '--run-dir', str(tmp_path / 'absent')]) \
        == exits.EXIT_NEEDS_DATA
    assert cli.main(['params', '--spec', str(spec_path),
                     '--neighbor', 'cost.slippage_bps']) == exits.EXIT_USAGE


def test_spec_io_roundtrip_used_by_cli(tmp_path):
    """CLI 装载走 spec_io：dump 后的规范字节可直接回读。"""
    path = tmp_path / 'spec.json'
    path.write_bytes(spec_mod.dump_spec(make_spec()))
    parsed, spec_bytes, recipe_bytes, source = spec_io.load_spec_input(None, path)
    assert parsed['name'] == 'pytest_neighborhood'
    assert spec_bytes == spec_mod.dump_spec(parsed)
    assert recipe_bytes is None and source == path


# ---------------------------------------------------------------------------
# run 记录种子 → bootstrap 的消费点（同种子逐位一致、CLI 覆盖、缺记录退回常量）
# ---------------------------------------------------------------------------

def _write_run(run_dir, seed=None, points=80):
    """造一个最小 run 目录：daily_nav.csv +（可选）metrics.json 的 random 记录。"""
    run_dir.mkdir(parents=True, exist_ok=True)
    with (run_dir / 'daily_nav.csv').open('w', encoding='utf-8', newline='') as handle:
        writer = csv.writer(handle)
        writer.writerow(['date', 'equity'])
        equity = 1000.0
        for index in range(points):
            writer.writerow([f'2020-04-{index:02d}', round(equity, 6)])
            equity *= 1.0 + (0.001 if index % 3 else -0.0007)
    if seed is not None:
        (run_dir / 'metrics.json').write_text(
            json.dumps({'random': {'effective_seed': seed}}), encoding='utf-8')
    return run_dir


def test_load_run_seed_reads_recorded_effective_seed(tmp_path):
    run_dir = _write_run(tmp_path / 'ok', seed=123)
    assert hood.load_run_seed(run_dir) == 123

    no_metrics = _write_run(tmp_path / 'none')
    assert hood.load_run_seed(no_metrics) is None

    bad_seed = _write_run(tmp_path / 'bad', seed='123')
    assert hood.load_run_seed(bad_seed) is None

    empty_block = _write_run(tmp_path / 'empty')
    (empty_block / 'metrics.json').write_text('{}', encoding='utf-8')
    assert hood.load_run_seed(empty_block) is None
    assert hood.load_run_seed(tmp_path / 'absent') is None


def test_bootstrap_cli_consumes_run_seed_and_is_reproducible(tmp_path, capsys):
    """同一种子（取自 run 记录）两次调用逐位一致；换种子结果不同。"""
    first = _write_run(tmp_path / 'a', seed=20261220)
    same = _write_run(tmp_path / 'b', seed=20261220)
    other = _write_run(tmp_path / 'c', seed=7)
    argv = ['bootstrap', '--n-boot', '200', '--json']

    assert cli.main([*argv, '--run-dir', str(first)]) == exits.EXIT_OK
    payload_a = json.loads(capsys.readouterr().out)
    assert cli.main([*argv, '--run-dir', str(same)]) == exits.EXIT_OK
    payload_b = json.loads(capsys.readouterr().out)
    assert cli.main([*argv, '--run-dir', str(other)]) == exits.EXIT_OK
    payload_c = json.loads(capsys.readouterr().out)

    assert payload_a['seed'] == 20261220
    assert payload_a['seed_source'] == 'run_record'
    assert payload_a['iid']['ci'] == payload_b['iid']['ci']
    assert payload_a['block']['ci'] == payload_b['block']['ci']
    assert payload_a['iid']['ci'] != payload_c['iid']['ci']
    assert payload_c['seed'] == 7 and payload_c['seed_source'] == 'run_record'


def test_bootstrap_cli_seed_priority_and_default(tmp_path, capsys):
    run_dir = _write_run(tmp_path / 'run', seed=99)
    assert cli.main(['bootstrap', '--run-dir', str(run_dir), '--n-boot', '50',
                     '--seed', '5', '--json']) == exits.EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert payload['seed'] == 5 and payload['seed_source'] == 'cli'

    no_record = _write_run(tmp_path / 'no_record')
    assert cli.main(['bootstrap', '--run-dir', str(no_record), '--n-boot', '50',
                     '--json']) == exits.EXIT_OK
    fallback = json.loads(capsys.readouterr().out)
    assert fallback['seed'] == hood.DEFAULT_SEED
    assert fallback['seed_source'] == 'default'
