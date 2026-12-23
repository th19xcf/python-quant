"""组合优化接线：目标权重经 ``optimizers.project_weights`` 做带约束求解。

判据（对应口径）：开关关闭逐位等于旧「事后削顶」路径；打开后单票上限与行业
上限同时生效（缺标签归 unmapped 单列一桶）；行业标签缺失即抛 ``SpecError``；
上限不可行时填到上限、剩余留现金且 ``relaxed`` 恒 False。
"""
from __future__ import annotations

from datetime import date

import pytest

from src.backtest.runner import constraints, pipeline, portfolio
from src.backtest.runner.errors import SpecError
from src.backtest.runner.spec import validate_spec
from src.portfolio.optimizers import summarize_solver_states

DAY = date(2020, 2, 28)


def _spec(**over):
    raw = {
        'spec_version': 'backtest_spec/v1',
        'name': 'optimizer_probe',
        'period': {'warmup_start': '2020-01-01', 'start': '2020-02-01',
                   'end': '2020-03-31'},
        'universe': {'mode': 'explicit', 'codes': ['000001.SZ', '000002.SZ']},
        'factor': None,
        'rebalance': {'frequency': 'monthly', 'first_date': '2020-02-01'},
        'portfolio': {'initial_capital': 1000000},
        'cost': {'slippage_bps': 10, 'stamp_tax_basis': 'historical'},
    }
    raw.update(over)
    return validate_spec(raw)


class _Lookup:
    """行业标签查表桩：``at(day, codes)`` 与 ``IndustryPitLookup`` 同形。"""

    def __init__(self, mapping: dict[str, str]):
        self.mapping = mapping

    def at(self, day: date, codes) -> dict[str, str]:
        return {code: self.mapping[code] for code in codes
                if code in self.mapping}


def _run(spec, weights, lookup, solver_records=None):
    weights_by_day = {DAY: dict(weights)}
    got, reports, _cap_days = pipeline._apply_constraints(
        weights_by_day, spec, None, None, lookup, None, None, solver_records)
    return got[DAY], reports.get(DAY, {})


def test_optimizer_off_matches_legacy_cap_path():
    """开关未打开：逐位等于旧「单票削顶 → 行业削顶」路径。"""
    weights = {code: 0.2 for code in ('A', 'B', 'C', 'D', 'E')}
    lookup = _Lookup({'A': 'bank', 'B': 'bank', 'C': 'tech',
                      'D': 'tech', 'E': 'tech'})
    spec = _spec(constraints={'max_industry_weight': 0.3})
    got, report = _run(spec, weights, lookup)
    legacy, _binding, _cash = portfolio.apply_position_cap(weights, None)
    legacy, legacy_report = constraints.apply_industry_cap(
        legacy, lookup.at(DAY, list(legacy)), 0.3)
    assert got == legacy
    assert report['max_industry_weight']['relaxed'] is False
    assert 'optimizer' not in str(report)


def test_optimizer_on_enforces_single_and_industry_caps():
    """打开：单票 10%（沿用 position_limit）与行业 30% 同时生效。"""
    weights = {code: 1.0 / 6 for code in 'ABCDEF'}
    lookup = _Lookup({'A': 'bank', 'B': 'bank', 'C': 'bank',
                      'D': 'tech', 'E': 'tech', 'F': 'tech'})
    spec = _spec(constraints={'max_industry_weight': 0.3, 'optimizer': True})
    records: list[dict] = []
    got, report = _run(spec, weights, lookup, records)
    assert max(got.values()) <= 0.1 + 1e-12
    buckets: dict[str, float] = {}
    for code, weight in got.items():
        buckets[lookup.mapping[code]] = buckets.get(lookup.mapping[code], 0.0) + weight
    assert max(buckets.values()) <= 0.3 + 1e-12
    assert sum(got.values()) < 1.0 - 1e-9
    assert report['max_industry_weight']['relaxed'] is False
    assert report['max_industry_weight']['cash'] > 0
    assert records and records[0]['path'] == 'optimizer'
    assert records[0]['solver'] == 'water_filling'
    assert summarize_solver_states(records)['solves'] == 1
    assert summarize_solver_states(records)['blocked'] == 0


def test_optimizer_requires_industry_labels():
    """行业标签缺失：显式抛 SpecError，不空转、不静默跳过行业约束。"""
    spec = _spec(constraints={'max_industry_weight': 0.3, 'optimizer': True})
    conf = spec['_resolved']['extensions']['constraints']['requested']
    with pytest.raises(SpecError, match='行业标签'):
        pipeline._constraint_inputs(conf, None, {DAY: {'A': 0.5}})


def test_optimizer_requires_industry_cap():
    """打开优化器却未给行业上限：抛 SpecError，不静默跳过。"""
    spec = _spec(constraints={'optimizer': True})
    conf = spec['_resolved']['extensions']['constraints']['requested']
    with pytest.raises(SpecError, match='max_industry_weight'):
        pipeline._constraint_inputs(conf, _Lookup({'A': 'bank'}), {DAY: {'A': 1.0}})


def test_optimizer_infeasible_caps_keep_cash_not_relaxed():
    """上限不可行：water-filling 填到上限、剩余留现金，relaxed 恒 False。"""
    weights = {'A': 0.25, 'B': 0.25, 'C': 0.25, 'D': 0.25}
    lookup = _Lookup({'A': 'bank', 'B': 'bank', 'C': 'tech', 'D': 'tech'})
    spec = _spec(constraints={'max_industry_weight': 0.3, 'optimizer': True},
                 weighting={'method': 'inverse_vol', 'max_weight': 1.0,
                            'vol_window': 20})
    got, report = _run(spec, weights, lookup)
    item = report['max_industry_weight']
    assert abs(sum(got.values()) - 0.6) <= 1e-9
    assert abs(item['cash'] - 0.4) <= 1e-9
    assert item['relaxed'] is False and item['status'] == 'applied'
    assert set(item['capped_buckets']) == {'bank', 'tech'}
    # 桶内 water-filling：两只同权各 0.15
    assert abs(got['A'] - 0.15) <= 1e-9 and abs(got['C'] - 0.15) <= 1e-9


def test_optimizer_unmapped_bucket_capped_separately():
    """缺标签标的归 unmapped 单列一桶，与其它行业同受上限约束。"""
    weights = {'A': 0.3, 'B': 0.3, 'C': 0.2, 'D': 0.2}
    lookup = _Lookup({'A': 'bank'})  # B/C/D 无标签 → unmapped
    spec = _spec(constraints={'max_industry_weight': 0.3, 'optimizer': True},
                 weighting={'method': 'inverse_vol', 'max_weight': 1.0,
                            'vol_window': 20})
    got, report = _run(spec, weights, lookup)
    unmapped = sum(weight for code, weight in got.items() if code != 'A')
    assert unmapped <= 0.3 + 1e-12
    assert got['A'] <= 0.3 + 1e-12
    assert report['max_industry_weight']['cash'] > 0
