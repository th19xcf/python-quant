#!/usr/bin/env python3

"""网格热图与成交质量看板单测：矩阵形状/取值、缺格标记、成交率与滑点、
分桶边界、缺列提示。全部离线，不读 ``data/``、不跑回测。
"""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pandas as pd
import pytest

from src.backtest.reporting import execution_quality as eq
from src.backtest.reporting import grid_heatmap as gh
from src.backtest.repro import exits
from src.backtest.repro import grid as grid_mod
from tools import performance_report as perf_cli
from tools.repro import grid_scan as grid_cli


def _payload() -> dict:
    """2×2 网格：一个点失败、一个组合缺格。"""
    return {
        'grid': {'cost.slippage_bps': [5, 10],
                 'factor.quantile.buckets': [5, 10]},
        'name': 'demo',
        'points': [
            {'point': 1, 'cost.slippage_bps': 5,
             'factor.quantile.buckets': 5, 'status': 'ok',
             'annual': 0.11, 'max_drawdown': 0.2, 'sharpe': 1.1},
            {'point': 2, 'cost.slippage_bps': 5,
             'factor.quantile.buckets': 10, 'status': 'ok',
             'annual': 0.09, 'max_drawdown': 0.25, 'sharpe': 0.8},
            {'point': 3, 'cost.slippage_bps': 10,
             'factor.quantile.buckets': 5, 'status': 'failed',
             'annual': None, 'max_drawdown': None, 'sharpe': None,
             'error': 'SpecError: bad'},
        ],
    }


# ---------------------------------------------------------------- 网格热图


def test_heatmap_matrix_shape_and_values():
    scan = gh.scan_from_payload(_payload(), source='demo.json')
    heat = gh.build_heatmap(scan, row_key='cost.slippage_bps',
                            col_key='factor.quantile.buckets', metric='annual')
    assert heat.rows == [5, 10]
    assert heat.cols == [5, 10]
    assert len(heat.values) == 2 and all(len(row) == 2 for row in heat.values)
    assert heat.values[0] == [0.11, 0.09]
    # 失败点与缺失组合都留空，不补 0
    assert heat.values[1] == [None, None]
    assert heat.status == gh.STATUS_OK
    assert heat.metric_source == gh.SOURCE_PROVIDED
    assert heat.point_count == 3 and heat.ok_points == 2


def test_heatmap_missing_cells_are_classified():
    scan = gh.scan_from_payload(_payload())
    heat = gh.build_heatmap(scan, row_key='cost.slippage_bps',
                            col_key='factor.quantile.buckets', metric='annual')
    reasons = {(item['row'], item['col']): item['reason'] for item in heat.missing}
    assert reasons[(10, 5)] == gh.POINT_FAILED
    assert reasons[(10, 10)] == gh.MISSING_POINT
    assert gh.missing_summary(heat) == {gh.POINT_FAILED: 1, gh.MISSING_POINT: 1}


def test_heatmap_metric_unavailable_marks_requires_data(tmp_path: Path):
    """CSV 汇总没有 sharpe 列：整张图标 requires_data，不伪造数值。"""
    csv_path = tmp_path / 'grid.csv'
    scan = gh.scan_from_payload(_payload())
    grid_mod.write_summary_csv(csv_path, scan.points, scan.param_keys)
    loaded = gh.scan_from_csv(csv_path)
    heat = gh.build_heatmap(loaded, row_key='cost.slippage_bps',
                            col_key='factor.quantile.buckets', metric='sharpe')
    assert heat.metric_source == gh.SOURCE_UNAVAILABLE
    assert heat.status == gh.STATUS_REQUIRES_DATA
    assert all(value is None for row in heat.values for value in row)
    reasons = [item['reason'] for item in heat.missing]
    assert reasons.count(gh.METRIC_UNAVAILABLE) == 2
    assert gh.POINT_FAILED in reasons and gh.MISSING_POINT in reasons


def test_heatmap_sharpe_derived_from_nav():
    """带 nav 的 JSON 点按净值现算 Sharpe，并标 derived_from_nav。"""
    index = pd.bdate_range('2024-01-02', periods=60)
    nav = [[day.strftime('%Y-%m-%d'), 1_000_000.0 * (1.0 + 0.001) ** i]
           for i, day in enumerate(index)]
    payload = {'grid': {'k': [1], 'j': [1]}, 'points': [
        {'point': 1, 'k': 1, 'j': 1, 'status': 'ok', 'nav': nav}]}
    scan = gh.scan_from_payload(payload)
    assert scan.derived_sharpe == 1
    assert scan.points[0]['sharpe'] > 0
    heat = gh.build_heatmap(scan, row_key='k', col_key='j', metric='sharpe')
    assert heat.metric_source == gh.SOURCE_DERIVED
    assert heat.status == gh.STATUS_OK
    assert heat.values[0][0] == pytest.approx(scan.points[0]['sharpe'])


def test_matrix_csv_roundtrip(tmp_path: Path):
    scan = gh.scan_from_payload(_payload())
    heat = gh.build_heatmap(scan, row_key='cost.slippage_bps',
                            col_key='factor.quantile.buckets', metric='annual')
    out = gh.write_matrix_csv(tmp_path / 'matrix.csv', heat)
    frame = pd.read_csv(out)
    assert list(frame.columns) == ['cost.slippage_bps\\factor.quantile.buckets',
                                   '5', '10']
    assert frame.iloc[0, 1] == pytest.approx(0.11)
    assert pd.isna(frame.iloc[1, 1]) and pd.isna(frame.iloc[1, 2])


def test_text_heatmap_marks_empty_cells():
    scan = gh.scan_from_payload(_payload())
    heat = gh.build_heatmap(scan, row_key='cost.slippage_bps',
                            col_key='factor.quantile.buckets', metric='annual')
    text = gh.render_text_heatmap(heat)
    assert '--' in text
    assert '缺格 2 个' in text
    html = gh.render_heatmap_html(heat, plotly_mode='cdn')
    assert html is None or 'plotly' in html.lower()


def test_heatmap_rejects_unknown_param_and_metric():
    scan = gh.scan_from_payload(_payload())
    with pytest.raises(ValueError, match='不在本次网格'):
        gh.build_heatmap(scan, row_key='nope', col_key='cost.slippage_bps')
    with pytest.raises(ValueError, match='不受支持'):
        gh.build_heatmap(scan, row_key='cost.slippage_bps',
                         col_key='factor.quantile.buckets', metric='sharpe_ratio')
    with pytest.raises(ValueError, match='不能相同'):
        gh.build_heatmap(scan, row_key='cost.slippage_bps',
                         col_key='cost.slippage_bps')


def test_grid_scan_cli_heatmap_from_csv(tmp_path: Path):
    csv_path = tmp_path / 'grid.csv'
    scan = gh.scan_from_payload(_payload())
    grid_mod.write_summary_csv(csv_path, scan.points, scan.param_keys)
    matrix = tmp_path / 'matrix.csv'
    md_path = tmp_path / 'heat.md'
    code = grid_cli.main([
        '--heatmap-from', str(csv_path),
        '--heatmap-row', 'cost.slippage_bps',
        '--heatmap-col', 'factor.quantile.buckets',
        '--heatmap-csv', str(matrix),
        '--heatmap-md', str(md_path)])
    assert code == exits.EXIT_OK
    assert matrix.is_file() and md_path.is_file()
    assert 'cost.slippage_bps' in matrix.read_text(encoding='utf-8')
    assert '参数网格热图' in md_path.read_text(encoding='utf-8')


def test_grid_scan_cli_heatmap_requires_row_and_col(tmp_path: Path):
    csv_path = tmp_path / 'grid.csv'
    scan = gh.scan_from_payload(_payload())
    grid_mod.write_summary_csv(csv_path, scan.points, scan.param_keys)
    code = grid_cli.main(['--heatmap-from', str(csv_path),
                          '--heatmap-row', 'cost.slippage_bps'])
    assert code == exits.EXIT_USAGE


def test_grid_scan_cli_heatmap_json_payload(tmp_path: Path):
    csv_path = tmp_path / 'grid.csv'
    scan = gh.scan_from_payload(_payload())
    grid_mod.write_summary_csv(csv_path, scan.points, scan.param_keys)
    code = grid_cli.main(['--heatmap-from', str(csv_path),
                          '--heatmap-row', 'cost.slippage_bps',
                          '--heatmap-col', 'factor.quantile.buckets',
                          '--json'])
    assert code == exits.EXIT_OK


# ------------------------------------------------------------ 成交质量看板


def _trades_frame(**overrides) -> pd.DataFrame:
    rows = [
        {'date': '2026-01-05', 'stock_code': '600000', 'signal': 'buy',
         'price': 10.1, 'requested_shares': 1000, 'filled_shares': 1000,
         'adv': 2e8, 'arrival_price': 10.0, 'vwap': 10.05,
         'market_cap': 3e10},
        {'date': '2026-01-06', 'stock_code': '600001', 'signal': 'sell',
         'price': 9.8, 'requested_shares': 1000, 'filled_shares': 400,
         'adv': 6e7, 'arrival_price': 10.0, 'vwap': 10.0,
         'market_cap': 1e10},
        {'date': '2026-01-07', 'stock_code': '600002', 'signal': 'buy',
         'price': 20.0, 'requested_shares': 500, 'filled_shares': 0,
         'adv': 1.5e9, 'arrival_price': 20.0, 'vwap': 20.0,
         'market_cap': 2e11},
    ]
    frame = pd.DataFrame(rows)
    # 绩效报告的 trades 归一化要求 shares 列（成交股数），与 filled_shares 同值
    frame['shares'] = frame['filled_shares']
    for key, value in overrides.items():
        frame[key] = value
    return frame


def test_fill_rate_and_status_counts():
    board = eq.build_execution_quality(_trades_frame())
    fill = board['summary']['fill']
    assert board['status'] == eq.STATUS_OK
    assert board['missing'] == []
    assert fill['fill_rate'] == pytest.approx(1400 / 2500)
    assert (fill['filled_count'], fill['partial_count'],
            fill['unfilled_count']) == (1, 1, 1)
    assert fill['requested_shares'] == pytest.approx(2500.0)


def test_fill_status_column_overrides_derivation():
    frame = _trades_frame(fill_status=['filled', 'blocked', 'expired'])
    board = eq.build_execution_quality(frame)
    assert board['summary']['fill']['unfilled_count'] == 2
    assert board['summary']['fill']['filled_count'] == 1


def test_slippage_two_benchmarks_with_side_sign():
    board = eq.build_execution_quality(_trades_frame())
    rows = {row['stock_code']: row for row in board['rows']}
    # 买入：成交价高于到达价 = 不利（正 bp）
    assert rows['600000']['slippage_bps_arrival'] == pytest.approx(100.0)
    assert rows['600000']['slippage_bps_vwap'] == pytest.approx(
        (10.1 - 10.05) / 10.05 * 1e4)
    # 卖出：成交价低于到达价 = 不利（正 bp）
    assert rows['600001']['slippage_bps_arrival'] == pytest.approx(200.0)
    # 未成交行没有成交滑点，不填 0
    assert rows['600002']['slippage_bps_arrival'] is None
    assert rows['600002']['slippage_bps_vwap'] is None
    assert board['summary']['slippage_arrival']['count'] == 2


def test_participation_rate_and_adv_buckets():
    board = eq.build_execution_quality(_trades_frame())
    rows = {row['stock_code']: row for row in board['rows']}
    assert rows['600000']['participation_rate'] == pytest.approx(
        10.1 * 1000 / 2e8)
    buckets = {item['bucket']: item for item in board['buckets']['adv']}
    assert buckets['[2亿, 10亿)']['count'] == 1
    assert buckets['[5000万, 2亿)']['count'] == 1
    assert buckets['[10亿, —)']['count'] == 1


def test_bucket_boundaries_are_left_closed_right_open():
    edges = (5e7, 2e8, 1e9)
    assert eq.bucket_index(4.99e7, edges) == 0
    assert eq.bucket_index(5e7, edges) == 1
    assert eq.bucket_index(2e8, edges) == 2
    assert eq.bucket_index(1e9, edges) == 3
    assert eq.bucket_index(None, edges) is None
    assert eq.bucket_index(float('nan'), edges) is None
    assert eq.bucket_label(0, edges) == '[—, 5000万)'
    assert eq.bucket_label(3, edges) == '[10亿, —)'
    assert eq.bucket_label(None, edges) == 'unknown'
    frame = pd.DataFrame([{'signal': 'buy', 'price': 1.0,
                           'requested_shares': 2, 'filled_shares': 2,
                           'adv': 2e8, 'market_cap': 5e9}])
    board = eq.build_execution_quality(frame)
    assert board['rows'][0]['adv_bucket'] == '[2亿, 10亿)'
    assert board['rows'][0]['cap_bucket'] == '[50亿, 200亿)'


def test_missing_columns_mark_requires_data_without_fake_values():
    frame = pd.DataFrame([{'date': '2026-01-05', 'signal': 'buy',
                           'price': 10.0, 'shares': 100}])
    board = eq.build_execution_quality(frame)
    assert board['status'] == eq.STATUS_REQUIRES_DATA
    assert 'requested_shares' in board['missing']
    assert 'adv' in board['missing']
    assert 'arrival_price' in board['missing']
    assert 'vwap' in board['missing']
    assert 'market_cap' in board['missing']
    fill = board['summary']['fill']
    assert fill['fill_rate'] is None
    assert fill['requested_shares'] is None
    assert fill['status'] == eq.STATUS_OK  # 成交量列在，可判全部成交
    assert board['summary']['participation']['status'] == eq.STATUS_REQUIRES_DATA
    assert board['summary']['participation']['median'] is None
    assert 'adv' in board['summary']['participation']['reason']
    assert board['buckets']['adv'] == [] and board['buckets']['market_cap'] == []
    assert any('ADV' in note for note in board['notes'])


def test_empty_trades_returns_empty_status():
    board = eq.build_execution_quality(pd.DataFrame())
    assert board['status'] == eq.STATUS_EMPTY
    assert board['trade_count'] == 0


def test_detail_csv_and_markdown_outputs(tmp_path: Path):
    board = eq.build_execution_quality(_trades_frame())
    csv_path = eq.write_execution_detail_csv(tmp_path / 'detail.csv', board)
    with csv_path.open(encoding='utf-8', newline='') as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == 3
    assert list(rows[0]) == list(eq.DETAIL_COLUMNS)
    assert rows[2]['slippage_bps_vwap'] == ''
    text = eq.render_execution_quality_markdown(board)
    assert '成交率' in text and '56.00%' in text
    assert 'ADV 分桶' in text and '市值分桶' in text

    empty = eq.build_execution_quality(
        pd.DataFrame([{'signal': 'buy', 'price': 10.0, 'shares': 100}]))
    empty_text = eq.render_execution_quality_markdown(empty)
    assert 'requires_data' in empty_text


def test_performance_report_cli_writes_exec_quality(tmp_path: Path):
    trades = _trades_frame()
    trades_path = tmp_path / 'trades.csv'
    trades.to_csv(trades_path, index=False)
    nav = pd.DataFrame({
        'date': pd.bdate_range('2026-01-05', periods=5).strftime('%Y-%m-%d'),
        'equity': [1e6, 1.01e6, 1.02e6, 1.005e6, 1.03e6]})
    equity_path = tmp_path / 'nav.csv'
    nav.to_csv(equity_path, index=False)
    md_path = tmp_path / 'quality.md'
    csv_path = tmp_path / 'quality.csv'
    code = perf_cli.main([
        '--equity', str(equity_path), '--trades', str(trades_path),
        '--out-html', str(tmp_path / 'perf.html'),
        '--out-md', str(tmp_path / 'perf.md'),
        '--exec-quality-md', str(md_path),
        '--exec-quality-csv', str(csv_path)])
    assert code in (perf_cli.EXIT_OK, perf_cli.EXIT_REQUIRES_DATA)
    assert md_path.is_file() and csv_path.is_file()
    assert '成交质量看板' in md_path.read_text(encoding='utf-8')


def test_performance_report_cli_exec_quality_requires_trades(tmp_path: Path):
    nav = pd.DataFrame({'date': ['2026-01-05', '2026-01-06'],
                        'equity': [1e6, 1.01e6]})
    equity_path = tmp_path / 'nav.csv'
    nav.to_csv(equity_path, index=False)
    code = perf_cli.main(['--equity', str(equity_path),
                          '--out-html', str(tmp_path / 'perf.html'),
                          '--out-md', str(tmp_path / 'perf.md'),
                          '--exec-quality-md', str(tmp_path / 'q.md')])
    assert code == perf_cli.EXIT_INPUT_ERROR


def test_performance_report_cli_exec_quality_json_missing_columns(tmp_path: Path):
    """--result 内 trades 缺 ADV/到达价：md 里必须是 requires_data 而非 0。"""
    result = {
        'equity_curve': [{'date': '2026-01-05', 'equity': 1e6},
                         {'date': '2026-01-06', 'equity': 1.01e6}],
        'trades': [{'date': '2026-01-05', 'signal': 'buy', 'price': 10.0,
                    'shares': 100}],
    }
    path = tmp_path / 'run.json'
    path.write_text(json.dumps(result), encoding='utf-8')
    md_path = tmp_path / 'q.md'
    code = perf_cli.main(['--result', str(path),
                          '--out-html', str(tmp_path / 'perf.html'),
                          '--out-md', str(tmp_path / 'perf.md'),
                          '--exec-quality-md', str(md_path)])
    assert code in (perf_cli.EXIT_OK, perf_cli.EXIT_REQUIRES_DATA)
    text = md_path.read_text(encoding='utf-8')
    assert 'requires_data' in text
    assert 'adv' in text
