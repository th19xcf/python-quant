"""L5 执行器真实跑通回归用例（施工图 P0 补跑）。

覆盖：真实 ETF 数据接引擎跑五档、六项验收、ladder.csv 同 spec 两次哈希一致、
容量曲线随资金规模单调、R3 成本口径对齐实盘 16.5bp。
"""
from __future__ import annotations

import csv
import hashlib
from pathlib import Path

import pytest

from tools import execution_ladder as el


@pytest.fixture(scope='module')
def ladder_payload():
    return el.run_ladder(period={'start': '2023-01-03', 'end': '2024-12-31',
                                 'warmup_start': '2022-06-01'})


def test_run_ladder_produces_five_real_rungs(ladder_payload):
    m = ladder_payload['metrics']
    assert set(m) == set(el.RUNGS)
    for rung in el.RUNGS:
        assert m[rung]['annual'] is not None
        assert m[rung]['trades'] > 0, f'{rung} 无成交'
        assert m[rung]['max_drawdown'] <= 0
        # path_sizes 必须是「每次调仓的成分数」，不是「每个标的的信号数」
        assert m[rung]['rebalances'] == ladder_payload['meta'][rung]['rebalance_days']
        assert m[rung]['members_median'] == len(el.ETF_BASE)
    # 成本单调：R0 零 → R1 费率 → R3 滑点 → R4 冲击
    assert m['R0']['cost_bps'] == 0.0
    assert m['R1']['cost_bps'] > 0
    assert m['R3']['cost_bps'] > m['R1']['cost_bps']
    assert m['R4']['cost_bps'] >= m['R3']['cost_bps']


def test_six_acceptance_checks(ladder_payload):
    checks = el.verify_acceptance(ladder_payload['metrics'])
    decided = [c for c in checks if c['pass'] is not None]
    assert len(decided) == 5
    assert all(c['pass'] for c in decided), checks
    # 未解释差用真实换手解释，不应超 2pp
    dec = el.decompose_ladder(ladder_payload['metrics'])
    assert dec['max_unexplained_pp'] < 2.0


def test_r3_round_trip_cost_matches_live_budget(ladder_payload):
    checks = el.verify_acceptance(ladder_payload['metrics'])
    cost = next(c for c in checks if 'R3（实盘口径）' in c['case'])
    assert cost['pass'], cost
    assert abs(cost['got'] - 16.5) <= 3.0


def test_ladder_csv_hash_reproducible(tmp_path: Path):
    p1, p2 = tmp_path / 'a.csv', tmp_path / 'b.csv'
    payload = el.run_ladder(period={'start': '2023-01-03', 'end': '2024-12-31',
                                    'warmup_start': '2022-06-01'})
    el.write_ladder_csv(payload, p1)
    el.write_ladder_csv(payload, p2)
    def digest(path: Path) -> str:
        return hashlib.sha256(path.read_bytes()).hexdigest()

    assert digest(p1) == digest(p2)


def test_capacity_curve_monotonic():
    cap = el.run_capacity(capitals=(1e6, 1e8, 5e8),
                          period={'start': '2023-01-03', 'end': '2024-12-31',
                                  'warmup_start': '2022-06-01'})
    shares = [r['cost_share_of_gross'] for r in cap['rows']]
    assert shares[0] <= shares[1] <= shares[2], shares
    assert cap['rows'][0]['cost_bps'] <= cap['rows'][-1]['cost_bps']


def test_base_cost_uses_unified_16_5bp_split():
    """BASE_COST 必须来自统一来源：佣金 2.5bp + 滑点 5.75bp，往返 16.5bp。"""
    round_trip = (el.BASE_COST['commission_rate'] * 1e4
                  + el.BASE_COST['slippage_bps']) * 2
    assert round_trip == pytest.approx(16.5)
    assert el.BASE_COST['commission_rate'] == pytest.approx(0.00025)
    assert el.BASE_COST['slippage_bps'] == pytest.approx(5.75)


def test_real_cost_for_zero_and_ladder_impact():
    r0 = el.real_cost_for('R0')
    assert r0['commission_rate'] == 0.0
    assert r0['slippage_bps'] == 0.0
    assert r0['impact_coef'] == 0.0
    assert '_ladder_impact' not in r0
    r3 = el.real_cost_for('R3')
    assert r3['slippage_bps'] > 0 and r3['impact_coef'] == 0


def test_dividend_object_runs_five_rungs():
    """P0 动作第二对象：dividend sleeve 单标的也能真实跑出五档。"""
    payload = el.run_ladder(
        codes=el.OBJECTS['dividend'],
        period={'start': '2023-01-03', 'end': '2023-12-29',
                'warmup_start': '2022-06-01'})
    assert payload['codes'] == ['510880.SH']
    assert set(payload['metrics']) == set(el.RUNGS)
    for rung in el.RUNGS:
        assert payload['metrics'][rung]['trades'] > 0
