"""walk-forward、并行一致性与参数网格（缺口 #17 / #21 / #25）的单元回归。

全部用替身 runner（不读行情），验证的是窗口切分、汇总口径、失败隔离、
逐值比对与退出码，不验证引擎撮合本身。
"""
from __future__ import annotations

from datetime import date, timedelta

import pytest

from src.backtest.repro import execution, exits, windows
from src.backtest.repro import grid as grid_mod
from src.backtest.runner import spec as spec_mod
from tools.repro import grid_scan, walk_forward

PERIOD = {'warmup_start': '2014-01-01', 'start': '2015-01-01', 'end': '2015-12-31'}


def make_spec(**overrides):
    raw = {
        'spec_version': 'backtest_spec/v1',
        'name': 'pytest_walk_forward',
        'description': '滚动窗口用例',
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


def fake_result(spec, *, annual: float | None = None):
    period = spec['_resolved']['period']
    start = date.fromisoformat(period['start'])
    end = date.fromisoformat(period['end'])
    span = max((end - start).days, 1)
    days = [(start + timedelta(days=i)).isoformat() for i in range(3)]
    nav = [[day, 1_000_000 + i] for i, day in enumerate(days)]
    trades = [{'date': days[0], 'signal': 'buy', 'price': 10.0,
               'shares': 100, 'cost': 5.0}]
    value = annual if annual is not None else round(span / 4000, 6)
    return {'metrics': {'annual': value, 'max_drawdown': -0.1,
                        'final_equity': 1_000_000.0, 'trades': 1,
                        'turnover_two_way': 0.4, 'cost_bps': 6.0},
            'nav': nav, 'trades': trades, 'timing': {}, 'skipped': {},
            'contract_violations': []}


def test_build_windows_rolls_and_truncates():
    plans = windows.build_windows('2015-01-01', '2015-12-31',
                                  train_days=100, test_days=60, step_days=60)
    assert len(plans) == 5
    first = plans[0]
    assert (first.train_start.isoformat(), first.train_end.isoformat()) == \
        ('2015-01-01', '2015-04-10')
    assert (first.test_start.isoformat(), first.test_end.isoformat()) == \
        ('2015-04-11', '2015-06-09')
    assert not first.truncated
    last = plans[-1]
    assert last.truncated and last.test_end.isoformat() == '2015-12-31'
    # 窗口严格滚动、互不重叠（step = test_days 时）
    for prev, nxt in zip(plans, plans[1:], strict=False):
        assert nxt.train_start > prev.train_start
        assert nxt.test_start == prev.test_end + timedelta(days=1)


def test_build_windows_rejects_short_tail_and_bad_params():
    plans = windows.build_windows('2015-01-01', '2015-12-31',
                                  train_days=100, test_days=60,
                                  min_test_days=40)
    # 尾窗截断后只剩 25 天 < 40，直接丢弃，不进入稳定性统计
    assert len(plans) == 4
    assert all(not plan.truncated for plan in plans)
    with pytest.raises(ValueError, match='train_days'):
        windows.build_windows('2015-01-01', '2015-12-31', train_days=0, test_days=10)
    with pytest.raises(ValueError, match='区间非法'):
        windows.build_windows('2016-01-01', '2015-12-31', train_days=10, test_days=10)


def test_window_spec_shifts_period_and_clamps_first_date():
    spec = make_spec(rebalance={'frequency': 'monthly', 'first_date': '2015-09-01'})
    shifted = windows.window_spec(spec, date(2015, 1, 1), date(2015, 2, 1))
    resolved = shifted['_resolved']
    assert resolved['period']['start'] == '2015-01-01'
    assert resolved['period']['end'] == '2015-02-01'
    # 原 first_date 早于窗口起点时不下调，晚于起点时保持原值
    assert resolved['rebalance']['first_date'] == '2015-09-01'
    later = windows.window_spec(spec, date(2015, 10, 1), date(2015, 11, 1))
    assert later['_resolved']['period']['warmup_start'] == '2014-01-01'


def test_run_walk_forward_summarizes_oos_stability():
    spec = make_spec()
    payload = windows.run_walk_forward(
        spec, train_days=100, test_days=60, workers=2,
        runner=lambda item: fake_result(item))
    assert payload['status'] == 'ok'
    assert len(payload['folds']) == 5
    assert payload['windows']['count'] == 5
    for fold in payload['folds']:
        assert fold['test']['status'] == 'ok'
        assert fold['params']['period']['start'] == fold['window']['test'][0]
    summary = payload['summary']['test']
    assert summary['folds'] == 5
    assert summary['annual']['n'] == 5
    assert 0.0 <= summary['annual']['win_rate'] <= 1.0
    assert summary['annual']['std'] >= 0.0
    assert payload['summary']['annual_degradation'] is not None


def test_run_walk_forward_isolates_fold_failure():
    spec = make_spec()

    def flaky(item):
        period = item['_resolved']['period']
        if period['start'] == '2015-10-08':
            raise RuntimeError('样本外数据缺失')
        return fake_result(item)

    payload = windows.run_walk_forward(spec, train_days=100, test_days=60,
                                       workers=1, runner=flaky)
    assert payload['status'] == 'partial'
    failed = [f for f in payload['folds'] if f['test']['status'] == 'failed']
    assert len(failed) == 1
    assert '样本外数据缺失' in failed[0]['test']['error']
    assert payload['summary']['test']['folds'] == 4


def test_run_walk_forward_without_windows_raises():
    spec = make_spec(period={'warmup_start': '2014-01-01',
                             'start': '2015-01-01', 'end': '2015-01-10'})
    with pytest.raises(ValueError, match='没有任何完整窗口'):
        windows.run_walk_forward(spec, train_days=400, test_days=60)


def test_check_consistency_passes_for_deterministic_runner():
    spec = make_spec()
    check = execution.check_consistency(
        [spec], workers=2, runner=lambda item: fake_result(item))
    assert check['ok'] and check['cases'] == 1 and check['first'] is None


def test_check_consistency_reports_first_difference_with_row():
    spec = make_spec()
    calls = {'count': 0}

    def drifting(item):
        calls['count'] += 1
        result = fake_result(item)
        if calls['count'] > 1:
            result['nav'][2][1] += 0.001
        return result

    check = execution.check_consistency([spec], workers=2, runner=drifting)
    assert not check['ok']
    first = check['first']
    assert first['field'] == 'nav[2][1]'
    assert first['index'] == 2
    assert first['reason'] == '取值不一致'


def test_check_consistency_requires_parallel_workers():
    with pytest.raises(ValueError, match='workers'):
        execution.check_consistency([make_spec()], workers=1)


def test_process_pool_path_isolates_failure_without_data():
    """默认执行器（进程池）真正落到子进程：该点在本地列存取数失败时只标记失败。

    失败前提不依赖「本机没有列存」（有完整数据的环境下会跑通），改用本地
    列存中不存在的代码，使失败在两种环境下都确定发生。
    """
    import pickle

    spec = make_spec(universe={'mode': 'explicit', 'codes': ['999999.SH']})
    assert pickle.dumps(spec)  # 进程池的唯一传输要求：spec 可 pickle
    outcomes = execution.run_specs([spec, spec], workers=2)
    assert [item.status for item in outcomes] == ['failed', 'failed']
    assert '列存' in (outcomes[0].error or '')


def test_compare_results_flags_missing_field():
    left = {'metrics': {'annual': 0.1}, 'nav': [[1, 2]]}
    right = {'metrics': {'annual': 0.1, 'trades': 3}, 'nav': [[1, 2]]}
    report = execution.compare_results(left, right)
    assert not report['ok']
    assert report['first']['field'] == 'metrics.trades'
    assert report['first']['reason'].startswith('字段缺失')


def test_parse_grid_and_expand_order():
    parsed = grid_mod.parse_grid(['cost.slippage_bps=5,10',
                                  'portfolio.pooled_cash=true,false'])
    assert parsed == {'cost.slippage_bps': [5, 10],
                      'portfolio.pooled_cash': [True, False]}
    points = grid_mod.expand_grid(parsed)
    assert len(points) == 4
    assert points[0] == {'cost.slippage_bps': 5, 'portfolio.pooled_cash': True}
    assert points[-1] == {'cost.slippage_bps': 10, 'portfolio.pooled_cash': False}


def test_parse_grid_rejects_bad_forms():
    with pytest.raises(ValueError, match='缺少 "="'):
        grid_mod.parse_grid(['cost.slippage_bps'])
    with pytest.raises(ValueError, match='参数名'):
        grid_mod.parse_grid(['=1,2'])
    with pytest.raises(ValueError, match='参数重复'):
        grid_mod.parse_grid(['a.b=1', 'a.b=2'])
    with pytest.raises(ValueError, match='没有取值'):
        grid_mod.parse_grid(['a.b=,'])
    with pytest.raises(ValueError, match='网格为空'):
        grid_mod.expand_grid({})


def test_apply_overrides_rejects_unknown_path():
    spec = make_spec()
    raw = {k: v for k, v in spec.items() if not k.startswith('_')}
    with pytest.raises(ValueError, match='参数路径不存在'):
        grid_mod.apply_overrides(raw, {'cost.no_such_field': 1})
    with pytest.raises(ValueError, match='参数路径不存在'):
        grid_mod.apply_overrides(raw, {'factor.quantile.buckets': 10})


def test_run_grid_isolates_failed_points():
    spec = make_spec()
    payload = grid_mod.run_grid(spec, {'portfolio.lot_size': [100, 0]},
                                workers=1, runner=lambda item: fake_result(item))
    assert payload['status'] == 'partial'
    assert payload['summary']['total'] == 2
    assert payload['summary']['ok'] == 1
    assert payload['summary']['failed'] == 1
    failed = [row for row in payload['points'] if row['status'] == 'failed'][0]
    assert 'lot_size' in failed['error']
    assert payload['summary']['best_by_annual']['point'] == 1


def test_run_grid_all_failed():
    spec = make_spec()
    payload = grid_mod.run_grid(spec, {'portfolio.lot_size': [0, -5]},
                                workers=1, runner=lambda item: fake_result(item))
    assert payload['status'] == 'all_failed'
    assert payload['summary']['ok'] == 0
    assert payload['summary']['best_by_annual'] is None


def test_grid_summary_csv_columns(tmp_path):
    spec = make_spec()
    payload = grid_mod.run_grid(spec, {'cost.slippage_bps': [5, 10]},
                                workers=1, runner=lambda item: fake_result(item))
    path = grid_mod.write_summary_csv(tmp_path / 'grid.csv', payload['points'],
                                      list(payload['grid']))
    header = path.read_text(encoding='utf-8').splitlines()[0]
    assert header.startswith('point,status,cost.slippage_bps,annual')
    assert len(path.read_text(encoding='utf-8').splitlines()) == 3


def _write_spec(tmp_path):
    path = tmp_path / 'spec.json'
    path.write_bytes(spec_mod.dump_spec(make_spec()))
    return path


def test_walk_forward_cli_dry_run_and_apply(tmp_path, capsys):
    spec_path = _write_spec(tmp_path)
    dry = walk_forward.main(['--spec', str(spec_path), '--train-days', '100',
                             '--test-days', '60'], runner=lambda item: fake_result(item))
    assert dry == exits.EXIT_OK
    assert 'dry-run' in capsys.readouterr().out

    applied = walk_forward.main(['--spec', str(spec_path), '--train-days', '100',
                                 '--test-days', '60', '--apply', '--json',
                                 '--workers', '2', '--check-serial'],
                                runner=lambda item: fake_result(item))
    assert applied == exits.EXIT_OK
    assert '"schema": "walk_forward/v1"' in capsys.readouterr().out

    human = walk_forward.main(['--spec', str(spec_path), '--train-days', '100',
                               '--test-days', '60', '--apply'],
                              runner=lambda item: fake_result(item))
    assert human == exits.EXIT_OK
    text = capsys.readouterr().out
    assert '样本外 annual' in text and '折 1' in text


def test_walk_forward_cli_usage_errors(tmp_path):
    spec_path = _write_spec(tmp_path)
    assert walk_forward.main(['--train-days', '100', '--test-days', '60']) == \
        exits.EXIT_USAGE
    assert walk_forward.main(['--spec', str(spec_path), '--train-days', '0',
                              '--test-days', '60']) == exits.EXIT_USAGE
    assert walk_forward.main(['--spec', str(spec_path), '--train-days', '400',
                              '--test-days', '60']) == exits.EXIT_USAGE


def test_grid_scan_cli_exit_codes(tmp_path, capsys):
    spec_path = _write_spec(tmp_path)
    dry = grid_scan.main(['--spec', str(spec_path),
                          '--grid', 'portfolio.lot_size=100,0'])
    assert dry == exits.EXIT_OK
    assert 'dry-run' in capsys.readouterr().out

    partial = grid_scan.main(['--spec', str(spec_path),
                              '--grid', 'portfolio.lot_size=100,0', '--apply'],
                             runner=lambda item: fake_result(item))
    assert partial == exits.EXIT_PARTIAL

    total = grid_scan.main(['--spec', str(spec_path),
                            '--grid', 'portfolio.lot_size=0,-5', '--apply'],
                           runner=lambda item: fake_result(item))
    assert total == exits.EXIT_ALL_FAILED

    ok = grid_scan.main(['--spec', str(spec_path),
                         '--grid', 'cost.slippage_bps=5,10', '--apply'],
                        runner=lambda item: fake_result(item))
    assert ok == exits.EXIT_OK
    capsys.readouterr()


def test_grid_scan_check_serial_exit_codes(tmp_path):
    spec_path = _write_spec(tmp_path)
    args = ['--spec', str(spec_path), '--grid', 'cost.slippage_bps=5,10',
            '--apply', '--workers', '2', '--check-serial']
    ok = grid_scan.main(args, runner=lambda item: fake_result(item))
    assert ok == exits.EXIT_OK

    calls = {'count': 0}

    def drifting(item):
        calls['count'] += 1
        return fake_result(item, annual=0.1 if calls['count'] <= 2 else 0.2)

    inconsistent = grid_scan.main(args, runner=drifting)
    assert inconsistent == exits.EXIT_INCONSISTENT


def test_grid_scan_check_serial_needs_workers(tmp_path):
    spec_path = _write_spec(tmp_path)
    code = grid_scan.main(['--spec', str(spec_path),
                           '--grid', 'cost.slippage_bps=5', '--apply',
                           '--check-serial'], runner=lambda item: fake_result(item))
    assert code == exits.EXIT_USAGE


def test_grid_scan_cli_rejects_bad_grid(tmp_path):
    spec_path = _write_spec(tmp_path)
    assert grid_scan.main(['--spec', str(spec_path), '--grid', 'bad-form']) == \
        exits.EXIT_USAGE
