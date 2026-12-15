"""L5 执行阶梯口径与衰减分解的回归用例（施工图 P0）。"""

import pytest

from tools.execution_ladder import (
    RUNGS,
    blocked_order_ratio,
    build_ladder_config,
    decompose_ladder,
    ladder_execution_config,
    selfcheck,
    summarize_checks,
    verify_acceptance,
)

_COST = {'commission_rate': 0.0003, 'min_commission': 5.0,
         'slippage_bps': 16.5, 'impact_coef': 0.5,
         'stamp_tax_basis': 'historical'}


def _spec():
    return {'cost': _COST, '_resolved': {'cost': _COST}}


def test_selfcheck_all_pass():
    rows = selfcheck()
    cases = {r['case'] for r in rows}
    assert {'五档齐全', 'R0 零成本', 'R1→R2 仅时点变化、成本配置不变',
            'R2→R3 仅新增滑点与约束', 'R3→R4 仅新增冲击'} <= cases
    assert all(r['pass'] for r in rows), rows


def test_ladder_cost_is_monotone_and_r1_r2_identical():
    ladder = build_ladder_config(_spec())
    assert set(ladder) == set(RUNGS)
    # §9.4②: R1→R2 成本配置必须一致（只有时点变）
    assert ladder['R1']['cost'] == ladder['R2']['cost']
    assert ladder['R1']['execution']['timing'] == 'close'
    assert ladder['R2']['execution']['timing'] == 't1_open'
    # 滑点只在 R3 起、冲击只在 R4
    assert ladder['R2']['cost']['slippage_bps'] == 0.0
    assert ladder['R3']['cost']['slippage_bps'] == 16.5
    assert ladder['R3']['cost']['impact_coef'] == 0.0
    assert ladder['R4']['cost']['impact_coef'] == 0.5


def test_invalid_rung_rejected():
    from tools.execution_ladder import ladder_cost_overrides

    with pytest.raises(ValueError):
        ladder_cost_overrides('R5')
    with pytest.raises(ValueError):
        ladder_execution_config('R-1')


def test_decompose_ladder_flags_unexplained_gap():
    metrics = {
        'R0': {'annual': 0.10, 'cost_bps': 0.0},
        'R1': {'annual': 0.095, 'cost_bps': 5.0},
        'R2': {'annual': 0.093, 'cost_bps': 5.0},
        'R3': {'annual': 0.085, 'cost_bps': 12.0},
        'R4': {'annual': 0.075, 'cost_bps': 20.0},
    }
    dec = decompose_ladder(metrics)
    assert len(dec['rows']) == 4
    assert dec['max_unexplained_pp'] >= 0
    assert isinstance(dec['pass'], bool)

    # 注入一个巨大未解释跳变，必须判负
    bad = dict(metrics)
    bad['R4'] = {'annual': -0.50, 'cost_bps': 20.0}
    assert decompose_ladder(bad)['pass'] is False


def test_verify_acceptance_six_checks():
    metrics = {
        'R0': {'annual': 0.10, 'cost_bps': 0.0},
        'R1': {'annual': 0.095, 'cost_bps': 5.0},
        'R2': {'annual': 0.093, 'cost_bps': 5.0},
        'R3': {'annual': 0.085, 'cost_bps': 12.0},
        'R4': {'annual': 0.075, 'cost_bps': 20.0,
               'blocked_order_ratio': 0.01, 'cost_share_of_gross': 0.20},
    }
    rows = verify_acceptance(metrics)
    assert len(rows) == 6
    assert rows[0]['pass'] is True   # 衰减 25% ≤70%
    assert rows[1]['pass'] is True   # 失败率 1% <5%
    assert rows[3]['pass'] is False  # 20bp 与 16.5bp 差 3.5bp > 3bp 容差


def test_p0_three_objects_defined_with_notes():
    """P0 动作要求先 etf_base、再 dividend、最后合并组合；三者都须有口径说明。"""
    from tools import execution_ladder as el

    assert set(el.OBJECTS) == {'etf_base', 'dividend', 'combined'}
    assert el.OBJECTS['etf_base'] == el.ETF_BASE
    assert el.OBJECTS['dividend'] == ('510880.SH',)
    assert el.OBJECTS['combined'] == el.ETF_BASE + ('510880.SH',)
    assert set(el.OBJECT_NOTES) == set(el.OBJECTS)
    assert '淘汰' in el.OBJECT_NOTES['dividend']
    assert '不作策略结论' in el.OBJECT_NOTES['combined']


def test_verify_acceptance_compares_r3_round_trip_not_r4():
    """往返成本判据取 R3 单边 cost_bps×2，R4 冲击不参与该口径。"""
    metrics = {
        'R0': {'annual': 0.10, 'cost_bps': 0.0},
        'R1': {'annual': 0.099, 'cost_bps': 2.0},
        'R2': {'annual': 0.098, 'cost_bps': 2.0},
        'R3': {'annual': 0.095, 'cost_bps': 8.25},
        'R4': {'annual': 0.085, 'cost_bps': 40.0,
               'blocked_order_ratio': 0.01, 'impact_share_of_gross': 0.20},
    }
    rows = verify_acceptance(metrics)
    cost = next(r for r in rows if 'R3（实盘口径）' in r['case'])
    assert cost['got'] == 16.5
    assert cost['pass'] is True


def test_blocked_order_ratio_counts_blocked_in_denominator():
    """失败率分母 = 成交单 + 被阻塞单；旧口径 blocked/trades 会低估。"""
    assert blocked_order_ratio(9, 1) == 0.1
    assert blocked_order_ratio(9, 1) != round(1 / 9, 6)
    assert blocked_order_ratio(1, 1) == 0.5
    assert blocked_order_ratio(0, 0) == 0.0


def test_summarize_checks_does_not_treat_none_as_pass():
    """pass=None 是未评估，不得计入 all_pass（修复前 `is not False` 会放行）。"""
    pending = [{'case': '五项已评估', 'pass': True},
               {'case': '哈希一致性', 'pass': None}]
    summary = summarize_checks(pending)
    assert summary['all_pass'] is False
    assert summary['unverified'] == ['哈希一致性']
    assert summarize_checks([{'case': '全通过', 'pass': True}])['all_pass'] is True
    assert summarize_checks([{'case': '有失败', 'pass': False},
                             {'case': '已通过', 'pass': True}])['all_pass'] is False
