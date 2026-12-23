"""L3 overlay 形态（ts_etf_overlay_multiplier）判据侧用例。

覆盖：手算可复现（误差 <1e-12）、T+1 开盘生效、满仓基准收益、五档映射、
输入校验点名字段，以及既有形态与预注册登记零差异。
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path

import pytest

from tools import l3_contract as contract
from tools import l3_lineage_check as lineage
from tools import l3_overlay as overlay

ROOT = Path(__file__).resolve().parents[1]
PREREG = (ROOT / 'docs' / 'evidence' / '3897cc57ac8f_2026-12-23'
          / 'preregistration.json')

TS_LONG_FLAT_FIXED = {
    'benchmark_code': 'cash_0',
    'benchmark_return_type': 'zero',
    'benchmark_weighting': 'none',
    'benchmark_rebalance': 'none',
    'benchmark_dividend': 'none',
}


def _days(count: int) -> list[date]:
    start = date(2020, 1, 2)
    return [start + timedelta(days=index) for index in range(count)]


def test_overlay_curve_hand_calculated():
    """手算：r=[0,1%,2%,-1%,0.5%]，m=[1,0.5,0,0.25,1]，初始乘子 1。"""
    days = _days(5)
    returns = [0.0, 0.01, 0.02, -0.01, 0.005]
    multipliers = [1.0, 0.5, 0.0, 0.25, 1.0]
    curve = overlay.overlay_curve(
        days, returns, multipliers, initial_multiplier=1.0)
    rows = curve['rows']
    assert curve['line'] == 'ts_etf_overlay_multiplier'
    assert [row['exec_multiplier'] for row in rows] == [1.0, 1.0, 0.5, 0.0, 0.25]
    assert [row['turnover'] for row in rows] == pytest.approx(
        [0.0, 0.0, 0.5, 0.5, 0.25], abs=1e-12)
    assert [row['net_return'] for row in rows] == pytest.approx(
        [0.0, 0.01, 0.0095875, -0.0004125, 0.00104375], abs=1e-12)
    assert rows[2]['equity'] == pytest.approx(1.019683375, abs=1e-12)
    expected_end = (1.0 + 0.0) * 1.01 * (1.0 + 0.0095875) * (1.0 - 0.0004125) \
        * (1.0 + 0.00104375)
    assert rows[-1]['equity'] == pytest.approx(expected_end, abs=1e-12)
    assert curve['totals']['cost_sum'] == pytest.approx(
        2 * 0.0004125 + 0.00020625, abs=1e-18)
    assert curve['totals']['rebalance_days'] == 3


def test_run_b_constant_multiplier_equals_benchmark():
    days = _days(5)
    returns = [0.001, -0.002, 0.003, 0.0004, -0.0011]
    curve = overlay.overlay_curve(
        days, returns, [1.0] * 5, initial_multiplier=1.0)
    assert [row['net_return'] for row in curve['rows']] == pytest.approx(
        returns, abs=1e-15)
    assert curve['totals']['cost_sum'] == 0.0
    assert curve['totals']['rebalance_days'] == 0


def test_multiplier_takes_effect_next_day():
    days = _days(5)
    returns = [0.0, 0.01, 0.02, 0.03, 0.04]
    curve = overlay.overlay_curve(
        days, returns, [1.0, 1.0, 0.0, 0.0, 0.0], initial_multiplier=1.0)
    rows = curve['rows']
    assert rows[2]['net_return'] == pytest.approx(returns[2], abs=1e-15)
    assert rows[3]['net_return'] == pytest.approx(
        -1.0 * 16.5 / 2.0 / 10_000.0, abs=1e-15)
    assert rows[3]['exec_multiplier'] == 0.0


def test_benchmark_full_hold_returns():
    days = _days(4)
    out = overlay.benchmark_full_hold_returns(
        days, [100.0, 110.0, 99.0, 108.9])
    assert out['dates'] == days[1:]
    assert out['anchor_date'] == days[0]
    assert out['anchor_price'] == 100.0
    assert out['returns'] == pytest.approx([0.1, -0.1, 0.1], abs=1e-12)
    run_b = overlay.overlay_curve(
        out['dates'], out['returns'], [1.0] * 3, initial_multiplier=1.0)
    assert run_b['rows'][-1]['equity'] == pytest.approx(1.089, abs=1e-12)


def test_multipliers_from_levels():
    days = _days(5)
    assert overlay.multipliers_from_levels(days, [0, 1, 2, 3, 4]) == [
        0.0, 0.25, 0.5, 0.75, 1.0]
    with pytest.raises(overlay.OverlayError, match='levels\\['):
        overlay.multipliers_from_levels(days, [0, 1, 2, 3, 5])
    with pytest.raises(overlay.OverlayError, match='levels\\['):
        overlay.multipliers_from_levels(days, [0, 1, 2, 3, 1.0])
    with pytest.raises(overlay.OverlayError, match='不齐'):
        overlay.multipliers_from_levels(days, [0, 1, 2])


def test_validation_names_fields():
    days = _days(4)
    returns = [0.01, 0.0, -0.01, 0.02]
    multipliers = [1.0, 0.5, 0.0, 0.25]
    with pytest.raises(overlay.OverlayError, match='benchmark_returns'):
        overlay.overlay_curve(days, returns[:3], multipliers)
    with pytest.raises(overlay.OverlayError, match='multipliers'):
        overlay.overlay_curve(days, returns, multipliers[:3])
    with pytest.raises(overlay.OverlayError,
                       match=r'benchmark_returns\[2020-01-03\]'):
        overlay.overlay_curve(days, [0.01, float('nan'), -0.01, 0.02],
                             multipliers)
    with pytest.raises(overlay.OverlayError,
                       match=r'multipliers\[2020-01-03\]'):
        overlay.overlay_curve(days, returns, [1.0, 0.3, 0.0, 0.25])
    with pytest.raises(overlay.OverlayError, match='越界'):
        overlay.overlay_curve(days, returns, [1.0, 1.5, 0.0, 0.25])
    with pytest.raises(overlay.OverlayError, match='标的缺数据'):
        overlay.benchmark_full_hold_returns(days, [100.0, None, 101.0, 102.0])
    with pytest.raises(overlay.OverlayError, match='dates'):
        overlay.overlay_curve([days[0], days[0], days[1], days[2]],
                              returns, multipliers)


def test_existing_forms_unchanged():
    assert contract.BENCHMARK_FIXED['ts_long_flat'] == TS_LONG_FLAT_FIXED
    assert contract.BENCHMARK_FIXED['cs_top_decile_long'] == {
        'benchmark_code': 'equal_weight_all_market',
        'benchmark_return_type': 'total_return',
        'benchmark_weighting': 'equal_weight',
        'benchmark_dividend': 'reinvest_on_ex_date',
    }
    assert contract.BENCHMARK_FIXED['ts_etf_overlay_multiplier']['benchmark_weighting'] \
        == 'full_hold'


def test_form_definition_matches_preregistration():
    spec = json.loads(PREREG.read_text(encoding='utf-8'))['spec']
    form = overlay.form_definition()
    assert form['nominal_portfolio'] == spec['nominal_portfolio']
    assert form['benchmark_definition'] == spec['benchmark_definition']


def test_lineage_accepts_overlay_nominal():
    good = {
        'name': 'ts_etf_overlay_multiplier',
        'etf_code': '510300.SH',
        'etf_round_trip_bp': 16.5,
        'multiplier': 'level_position(level)',
        'cash_residual': True,
    }
    assert lineage._validate_nominal(good) == []
    missing_cash = dict(good)
    missing_cash.pop('cash_residual')
    assert any('cash_residual' in item
               for item in lineage._validate_nominal(missing_cash))
