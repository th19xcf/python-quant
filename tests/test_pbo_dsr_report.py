"""P1 #18：一次回测直出 PBO（CSCV）与 DSR 的回归用例（合成数据，不依赖真实列存）。"""

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.backtest.reporting import (
    build_performance_report,
    load_returns_matrix,
    render_markdown,
)
from src.backtest.reporting.robustness import (
    cscv_pbo_dsr,
    matrix_from_equity_map,
    monthly_returns_from_equity,
)
from tools import performance_report as cli


def _equity(returns, start='2020-01-31'):
    index = pd.date_range(start, periods=len(returns), freq='ME')
    nav = 100.0 * np.cumprod(1.0 + np.asarray(returns, dtype=float))
    return pd.Series(nav, index=index)


def _overfit_frame(months=32, trials=8):
    """明显过拟合：每条试验只在各自独占的 2 个月有一次性正向冲击，其余月份为负。"""
    data = np.full((months, trials), -0.003)
    for k in range(trials):
        data[4 * k:4 * k + 2, k] = 0.03
    index = [f'2020-{i + 1:02d}' for i in range(months)]
    return pd.DataFrame(data, index=index,
                        columns=[f'trial_{k + 1}' for k in range(trials)])


def _robust_frame(months=48, trials=6):
    """稳健：第 1 条试验每月都有稳定优势，其余为零均值周期扰动。"""
    idx = np.arange(months)
    data = np.zeros((months, trials))
    data[:, 0] = 0.008 + 0.004 * np.sin(idx / 3.0)
    for k in range(1, trials):
        data[:, k] = 0.006 * np.sin(idx / (k + 2.0) + k)
    index = [f'20{19 + i // 12:02d}-{i % 12 + 1:02d}' for i in range(months)]
    return pd.DataFrame(data, index=index,
                        columns=[f'trial_{k + 1}' for k in range(trials)])


def _report(returns, **kwargs):
    return build_performance_report(_equity(returns), crosscheck=False, **kwargs)


def test_overfit_matrix_gets_high_pbo_and_low_dsr():
    block = cscv_pbo_dsr(_overfit_frame())
    assert block['status'] == 'executed'
    assert block['n_candidates'] == 8
    assert block['n_blocks'] == 16
    assert block['pbo'] == pytest.approx(1.0)
    assert block['pbo'] > 0.8
    assert block['dsr_state'] == 'executed'
    assert block['dsr'] < 0.3


def test_robust_matrix_gets_low_pbo_and_high_dsr():
    block = cscv_pbo_dsr(_robust_frame())
    assert block['status'] == 'executed'
    assert block['pbo'] == pytest.approx(0.0)
    assert block['pbo'] < 0.35
    assert block['selected_trial'] == 'trial_1'
    assert block['dsr'] > 0.95


def test_missing_matrix_marks_not_executed_and_names_both_inputs():
    report = _report([0.01, 0.02, 0.03] * 4)

    pbo = report.metrics['pbo']
    assert pbo['status'] == 'not_executed'
    assert pbo['pbo'] is None and pbo['dsr'] is None
    assert '--pbo-matrix' in pbo['reason']
    assert 'l6_robustness' in pbo['generate_command']
    assert 'not_executed' in render_markdown(report)


def test_short_matrix_marks_not_executed_with_reason():
    frame = _overfit_frame(months=6, trials=3)
    block = cscv_pbo_dsr(frame)
    assert block['status'] == 'not_executed'
    assert block['pbo'] is None
    assert '期数' in block['reason']

    report = _report([0.01, 0.02, 0.03] * 4, pbo_matrix=frame,
                     pbo_matrix_source='synthetic.csv')
    assert report.metrics['pbo']['status'] == 'not_executed'
    assert '期数' in report.metrics['pbo']['reason']


def test_single_trial_needs_explicit_n_trials_for_dsr():
    frame = _robust_frame().iloc[:, [0]]
    block = cscv_pbo_dsr(frame)
    assert block['pbo'] is None and block['pbo_state'] == 'insufficient'
    assert block['dsr'] is None and block['dsr_state'] == 'insufficient'
    assert '--pbo-n-trials' in block['reason']

    block = cscv_pbo_dsr(frame, n_trials=5)
    assert block['n_trials'] == 5
    assert block['dsr_state'] == 'executed'
    assert block['dsr'] > 0.95


def test_monthly_returns_and_equity_map_alignment():
    rets = [0.01, 0.02, -0.01, 0.03]
    series = _equity(rets)
    monthly = monthly_returns_from_equity(series)
    assert len(monthly) == len(rets) - 1
    assert monthly.iloc[0] == pytest.approx(rets[1], rel=0, abs=1e-12)

    frame = matrix_from_equity_map({'a': series, 'b': series * 1.1})
    assert list(frame.columns) == ['a', 'b']
    assert len(frame) == len(rets) - 1


def test_load_returns_matrix_reads_wide_long_and_grid_scan(tmp_path: Path):
    wide = _robust_frame(months=12, trials=3)
    wide_path = tmp_path / 'matrix.csv'
    wide.reset_index(names='period').to_csv(wide_path, index=False)
    loaded = load_returns_matrix(wide_path)
    assert loaded.format == 'csv_wide'
    assert loaded.n_candidates == 3 and loaded.n_periods == 12

    long_rows = [{'period': idx, 'trial': col, 'return': value}
                 for idx, row in wide.iterrows() for col, value in row.items()]
    long_path = tmp_path / 'matrix_long.csv'
    pd.DataFrame(long_rows).to_csv(long_path, index=False)
    long_loaded = load_returns_matrix(long_path)
    assert long_loaded.format == 'csv_long'
    assert long_loaded.frame.shape == (12, 3)
    assert np.allclose(long_loaded.frame.to_numpy(), wide.to_numpy())

    points = []
    for k in range(3):
        equity = _equity(_robust_frame(months=24, trials=6).iloc[:, k].to_numpy())
        points.append({'point': k + 1, 'status': 'ok',
                       'nav': [[d.strftime('%Y-%m-%d'), float(v)]
                               for d, v in equity.items()]})
    grid_path = tmp_path / 'grid.json'
    grid_path.write_text(json.dumps({'schema': 'backtest_grid/v1',
                                     'points': points}), encoding='utf-8')
    grid_loaded = load_returns_matrix(grid_path)
    assert grid_loaded.format == 'grid_scan_points'
    assert list(grid_loaded.frame.columns) == ['point_1', 'point_2', 'point_3']
    assert grid_loaded.n_periods == 23


def _grid_spec():
    from src.backtest.runner import spec as spec_mod

    return spec_mod.validate_spec({
        'spec_version': 'backtest_spec/v1',
        'name': 'pytest_pbo_grid',
        'description': 'PBO 收益矩阵直出',
        'period': {'warmup_start': '2014-01-01', 'start': '2015-01-01',
                   'end': '2015-12-31'},
        'universe': {'mode': 'explicit', 'codes': ['600000.SH']},
        'factor': None,
        'exclusions': [],
        'rebalance': {'frequency': 'monthly'},
        'portfolio': {'initial_capital': 1_000_000, 'pooled_cash': True},
        'cost': {'slippage_bps': 5, 'stamp_tax_basis': 'historical'},
    })


def test_grid_scan_with_nav_feeds_pbo_matrix(tmp_path: Path):
    from src.backtest.repro import grid as grid_mod

    idx = pd.date_range('2020-01-31', periods=12, freq='ME')

    def runner(spec):
        slope = float((spec.get('_resolved') or {}).get('cost', {})
                      .get('slippage_bps', 5)) / 1000.0
        nav = 100.0 * np.cumprod(np.full(len(idx), slope))
        return {'metrics': {'annual': 0.1}, 'trades': [], 'nav':
                [[d.strftime('%Y-%m-%d'), float(v)]
                 for d, v in zip(idx, nav, strict=True)]}

    payload = grid_mod.run_grid(_grid_spec(), {'cost.slippage_bps': [5, 10]},
                                workers=1, runner=runner, include_nav=True)
    assert all('nav' in row for row in payload['points'])
    path = tmp_path / 'grid.json'
    path.write_text(json.dumps(payload), encoding='utf-8')

    loaded = load_returns_matrix(path)
    assert loaded.format == 'grid_scan_points'
    assert list(loaded.frame.columns) == ['point_1', 'point_2']
    assert loaded.n_periods == 11


def test_cli_writes_pbo_and_dsr_into_reports(tmp_path: Path):
    result_path = tmp_path / 'run.json'
    result_path.write_text(json.dumps({
        'equity_curve': [[d.strftime('%Y-%m-%d'), float(v)]
                         for d, v in _equity([0.01, 0.02] * 20).items()],
    }), encoding='utf-8')
    matrix = _robust_frame(months=48, trials=6)
    matrix_path = tmp_path / 'matrix.csv'
    matrix.reset_index(names='period').to_csv(matrix_path, index=False)

    code = cli.main(['--result', str(result_path), '--pbo-matrix', str(matrix_path),
                     '--plotly', 'cdn'])

    assert code == 0
    markdown = (tmp_path / 'run_performance.md').read_text(encoding='utf-8')
    page = (tmp_path / 'run_performance.html').read_text(encoding='utf-8')
    for token in ('| PBO |', '| DSR（选中试验） |', str(matrix_path)):
        assert token in markdown
    assert 'DSR（选中试验）' in page
