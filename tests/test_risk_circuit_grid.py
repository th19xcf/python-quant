"""熔断阈值敏感性网格：格子定义、引擎装配口径与结果汇总的纯计算单测。

不对真实数据跑回测（6 次全样本属研究试验，入口在
``work/risk_circuit_grid/run_grid.py``）；这里只钉住「网格怎么取、参数有没有
真进引擎、汇总口径对不对」，防止证据脚本本身算错。
"""
from __future__ import annotations

import pytest

from src.risk.rules import (
    DEFAULT_RISK_LIMITS,
    MaxDrawdownCircuit,
    MaxPositionWeight,
    MinCashReserve,
    NoSuspendedTrade,
    RiskEngine,
)
from tools.risk_circuit_grid import (
    GRID_DRAWDOWN_LIMITS,
    GRID_WINDOWS,
    TABLE_COLUMNS,
    build_circuit_engine,
    grid_cells,
    render_markdown,
    rule_parameters,
    summarize_cell,
)


def test_grid_cells_cover_three_limits_by_two_windows():
    cells = grid_cells()
    assert len(cells) == 6
    assert {(c['limit'], c['window']) for c in cells} == {
        (limit, window)
        for limit in GRID_DRAWDOWN_LIMITS for window in GRID_WINDOWS}
    # 标签唯一且含档位与窗口，便于在表里直接定位
    assert len({c['label'] for c in cells}) == 6
    assert {c['label'] for c in cells} == {
        'dd10_w252', 'dd10_w504', 'dd15_w252', 'dd15_w504',
        'dd20_w252', 'dd20_w504'}
    assert [c['limit'] for c in grid_cells()] == sorted(c['limit'] for c in grid_cells())


def test_engine_assembles_same_rules_as_ab_group_b():
    engine = build_circuit_engine(0.10, 504)
    assert [type(r) for r in engine.rules] == [
        NoSuspendedTrade, MaxPositionWeight, MaxDrawdownCircuit, MinCashReserve]
    assert [r.name for r in engine.rules] == [
        'no_suspended_trade', 'max_position_weight', 'max_drawdown_circuit',
        'min_cash_reserve']


def test_engine_params_are_the_grid_cell_not_defaults():
    for cell in grid_cells():
        params = rule_parameters(build_circuit_engine(cell['limit'], cell['window']))
        assert params == {'limit': cell['limit'], 'window': cell['window']}


def test_building_grid_engine_does_not_mutate_default_limits():
    before = dict(DEFAULT_RISK_LIMITS)
    build_circuit_engine(0.20, 504)
    assert dict(DEFAULT_RISK_LIMITS) == before


def test_rule_parameters_raises_when_circuit_missing():
    with pytest.raises(RuntimeError, match='max_drawdown_circuit'):
        rule_parameters(RiskEngine([NoSuspendedTrade()]))


def _cells_row(limit=0.15, window=252):
    cell = {'label': f'dd{round(limit * 100):02d}_w{window}',
            'limit': limit, 'window': window}
    metrics = {'annual': 0.09315, 'max_drawdown': -0.553704,
               'max_dd_date': '2018-10-18'}
    sharpe = {'sharpe': 0.5384116008883018, 'ann_vol': 0.2150218929927985}
    return cell, metrics, sharpe


def test_summarize_cell_reports_four_required_metrics():
    cell, metrics, sharpe = _cells_row()
    row = summarize_cell(cell, metrics, sharpe, rejected=106644, filled=488475)
    assert row['label'] == 'dd15_w252'
    assert row['drawdown_limit'] == 0.15 and row['window'] == 252
    assert row['annual'] == metrics['annual']
    assert row['max_drawdown'] == metrics['max_drawdown']
    assert row['sharpe'] == round(sharpe['sharpe'], 6)
    assert row['ann_vol'] == round(sharpe['ann_vol'], 6)
    # 被拦比例分母 = 被拦 + 成交（与对照报告 17.92% 同口径）
    assert row['rejected_share'] == 106644 / (106644 + 488475)
    assert 0.1791 < row['rejected_share'] < 0.1793


def test_summarize_cell_zero_candidates_does_not_divide_by_zero():
    cell, metrics, sharpe = _cells_row(0.10, 504)
    row = summarize_cell(cell, metrics, sharpe, rejected=0, filled=0)
    assert row['rejected_share'] == 0.0
    assert row['rejected_orders'] == 0 and row['filled_orders'] == 0


def test_render_markdown_has_one_row_per_cell_and_required_columns():
    cell, metrics, sharpe = _cells_row()
    rows = [summarize_cell(cell, metrics, sharpe, 10, 90),
            summarize_cell(dict(cell, label='dd20_w504', limit=0.20, window=504),
                           metrics, sharpe, 0, 90)]
    text = render_markdown(rows)
    lines = text.splitlines()
    assert len(lines) == 2 + len(rows)
    header = lines[0]
    for column in ('年化收益', '最大回撤', 'Sharpe', '被拦下单比例'):
        assert column in header
        assert column in TABLE_COLUMNS
    assert 'dd15_w252' in lines[2] and 'dd20_w504' in lines[3]
    assert '10.00%' in lines[2]
    assert 'dd15_w252' in lines[2] and '90' in lines[2]
