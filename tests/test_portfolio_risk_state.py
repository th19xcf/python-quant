"""组合仓位与风控：档位映射、波动率缩放、回撤制动与约束校验的最小用例。"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from src.quant.analysis.portfolio_risk_state import (
    DRAWDOWN_WINDOW,
    DRAWDOWN_ZERO,
    MAX_INDUSTRY_WEIGHT,
    MAX_NAME_WEIGHT,
    MAX_ONE_WAY_TURNOVER,
    baseline_tier,
    check_constraints,
    drawdown_factor,
    drawdown_from_peak,
    evaluate_portfolio_risk,
    evaluate_position,
    realized_volatility,
    vol_scale,
)
from src.risk import DEFAULT_RISK_LIMITS

DOC_PATH = (Path(__file__).resolve().parents[1] / 'docs'
            / '组合仓位风控与归因方法_2026-11-16.md')


def test_tier_mapping_thresholds():
    assert baseline_tier(0.55)[0] == 1.00
    assert baseline_tier(0.20)[0] == 0.60
    assert baseline_tier(0.00)[0] == 0.30
    assert baseline_tier(-0.20) == (0.00, '偏空（≤−0.15）')


def test_vol_scale_never_leverages():
    assert vol_scale(0.30) == pytest.approx(0.5)
    assert vol_scale(0.10) == 1.0
    assert vol_scale(None) == 1.0


def test_drawdown_factor_is_continuous():
    assert drawdown_factor(-0.05) == 1.0
    assert drawdown_factor(-0.125) == pytest.approx(0.5)
    assert drawdown_factor(-0.16) == 0.0
    assert drawdown_factor(None) == 1.0


def test_position_chain_multiplies_three_steps():
    decision = evaluate_position(0.50, '强多', 0.30, -0.12)
    assert decision.tier_position == 1.00
    assert decision.vol_scale == pytest.approx(0.5)
    assert decision.position_after_vol == pytest.approx(0.5)
    assert decision.drawdown_factor == pytest.approx(0.6)
    assert decision.target_position == pytest.approx(0.3)
    assert len(decision.steps) == 3


def test_realized_volatility_and_drawdown_on_synthetic_series():
    closes = [100.0 * (1.001 ** index) for index in range(30)]
    assert realized_volatility(closes) == pytest.approx(0.0, abs=1e-9)
    falling = [100.0 + index for index in range(20)] + [110.0, 99.0]
    assert drawdown_from_peak(falling, window=2) == pytest.approx(99.0 / 110.0 - 1)
    assert realized_volatility([100.0]) is None


def test_constraints_flag_name_and_turnover_violations():
    report = check_constraints(
        {'600000.SH': 0.12, '000001.SZ': 0.05},
        {'600000.SH': '银行', '000001.SZ': '银行'},
        0.30,
        asof='2026-11-13',
    )
    assert report.generated
    by_name = {item.name: item for item in report.items}
    assert by_name['单标的权重'].passed is False
    assert by_name['单行业权重'].actual == pytest.approx(0.17)
    assert by_name['单行业权重'].limit == MAX_INDUSTRY_WEIGHT
    assert by_name['单标的权重'].limit == MAX_NAME_WEIGHT
    assert by_name['单边换手'].passed is False


def test_limits_and_window_sourced_from_risk_engine():
    """阈值/窗口同源：看板读数与回测闸门取自同一份 DEFAULT_RISK_LIMITS。"""
    assert MAX_NAME_WEIGHT == DEFAULT_RISK_LIMITS['max_position_weight'] == 0.10
    assert DRAWDOWN_ZERO == -DEFAULT_RISK_LIMITS['max_drawdown'] == -0.15
    assert DRAWDOWN_WINDOW == int(DEFAULT_RISK_LIMITS['drawdown_window']) == 252


def test_drawdown_sign_and_window_match_risk_engine():
    """同一曲线、同一窗口：看板与回测回撤同号（负值）且数值一致。"""
    from src.risk import Portfolio

    closes = [100.0] * 10 + [90.0]
    portfolio = Portfolio(
        equity_curve=[{'date': f'd{index:03d}', 'equity': value}
                      for index, value in enumerate(closes)])
    bar = portfolio.current_drawdown(DRAWDOWN_WINDOW)
    assert bar == pytest.approx(drawdown_from_peak(closes, DRAWDOWN_WINDOW))
    assert bar == pytest.approx(-0.10)


def test_missing_holdings_is_reported_not_estimated():
    report = check_constraints(None, None, None, source='reports/target_holdings/（未生成）')
    assert not report.generated
    assert report.items == ()
    assert '未找到目标持仓文件' in report.notes[0]


def test_state_requires_no_holdings_to_still_render():
    closes = [100.0 * (1.0005 ** index) for index in range(300)]
    state = evaluate_portfolio_risk(0.10, '中性', closes, notes=('测试',))
    assert 0.0 <= state.decision.target_position <= 1.0
    assert state.budget.realized_vol is not None
    assert not state.constraints.generated
    assert state.notes == ('测试',)


def test_missing_inputs_are_not_evaluable_not_passed():
    """缺行业归属 / 缺换手台账：记 not_evaluable 且 passed=False，不得判通过。"""
    report = check_constraints({'600000.SH': 0.05}, None, None, asof='2026-11-13')
    by_name = {item.name: item for item in report.items}
    for name in ('单行业权重', '单边换手'):
        item = by_name[name]
        assert item.evaluable is False
        assert item.status == 'not_evaluable'
        assert item.passed is False
        assert item.actual is None
        assert '不判通过' in item.detail
    assert by_name['单标的权重'].status == 'pass'
    assert any('not_evaluable' in note for note in report.notes)


def test_partial_industry_coverage_needs_upper_bound_within_limit():
    """行业归属只覆盖一部分：未归类并入最高行业的上界不越限才判通过。"""
    safe = {item.name: item for item in check_constraints(
        {'600000.SH': 0.10, '000001.SZ': 0.02}, {'600000.SH': '银行'}, 0.05).items}
    assert safe['单行业权重'].status == 'pass'  # 0.10 + 0.02 <= 25%
    assert '未归类 2.00%' in safe['单行业权重'].detail

    risky = {item.name: item for item in check_constraints(
        {'600000.SH': 0.10, '000001.SZ': 0.20}, {'600000.SH': '银行'}, 0.05).items}
    assert risky['单行业权重'].status == 'not_evaluable'
    assert risky['单行业权重'].passed is False


def test_doc_threshold_table_matches_code():
    """口径文档「约束校验」表的阈值必须与代码常量一致（防 8%/10% 分叉复发）。"""
    text = DOC_PATH.read_text(encoding='utf-8')

    def limit_of(name: str) -> float:
        matched = re.search(rf'\| {name} \| ([0-9.]+)% \|', text)
        assert matched is not None, f'口径文档缺「{name}」上限行'
        return float(matched.group(1)) / 100

    assert limit_of('单标的权重') == pytest.approx(MAX_NAME_WEIGHT)
    assert limit_of('单行业权重') == pytest.approx(MAX_INDUSTRY_WEIGHT)
    assert limit_of('单边换手') == pytest.approx(MAX_ONE_WAY_TURNOVER)
    assert MAX_NAME_WEIGHT == DEFAULT_RISK_LIMITS['max_position_weight']


def test_headless_page_renders_not_evaluated(qapp):
    from src.ui.portfolio_risk import PortfolioRiskPage

    closes = [100.0 * (1.0005 ** index) for index in range(300)]
    state = evaluate_portfolio_risk(
        0.10, '中性', closes,
        weights={'600000.SH': 0.05},
        industry_of=None,
        one_way_turnover=None,
        holdings_asof='2026-11-13',
        holdings_source='reports/target_holdings/目标持仓_2026-11-13.csv',
    )
    page = PortfolioRiskPage()
    try:
        page.render_state(state)
        table = page.constraint_table
        verdicts: dict[str, str] = {}
        for row in range(table.rowCount()):
            cells = [table.item(row, column) for column in range(table.columnCount())]
            name = next(cell.text() for cell in cells if cell is not None
                        and cell.text() in ('单行业权重', '单标的权重', '单边换手'))
            verdict = next(cell.text() for cell in cells
                           if cell is not None and '｜' in cell.text())
            verdicts[name] = verdict.split('｜')[0]
        assert verdicts['单行业权重'] == '未校验'
        assert verdicts['单边换手'] == '未校验'
        assert verdicts['单标的权重'] == '通过'
    finally:
        page.deleteLater()


def test_headless_page_renders_tables(qapp):
    from src.ui.portfolio_risk import PortfolioRiskPage

    closes = [100.0 * (1.0005 ** index) for index in range(300)]
    state = evaluate_portfolio_risk(
        0.10, '中性', closes,
        weights={'600000.SH': 0.10, '000001.SZ': 0.05},
        industry_of={'600000.SH': '银行', '000001.SZ': '银行'},
        one_way_turnover=0.30,
        holdings_asof='2026-11-13',
        holdings_source='reports/target_holdings/目标持仓_2026-11-13.csv',
    )
    page = PortfolioRiskPage()
    try:
        page.render_state(state)
        assert page.steps_table.rowCount() == 3
        # 3 个数据列 + 最左侧统一的「序号」列（_finalize_table 收尾时插入）
        assert page.steps_table.columnCount() == 4
        assert page.steps_table.showGrid()
        assert page.budget_table.rowCount() == 4
        assert page.budget_table.showGrid()
        assert page.constraint_table.rowCount() == 3
        assert page.constraint_table.showGrid()
        assert '建议仓位' in page.position_label.text()
        assert '计算完成' in page.status_label.text()
    finally:
        page.deleteLater()
