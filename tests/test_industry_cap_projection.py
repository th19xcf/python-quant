"""行业上限（``constraints.max_industry_weight``）落到权重层的投影用例。

覆盖三件事：上限生效后的组内软阈值（water-filling）、上限不可行时保留现金并
告警、缺行业标签的 ``unmapped`` 单列一桶。
"""
from __future__ import annotations

import pytest

from src.backtest.runner import constraints, extensions


def test_industry_cap_binds_with_soft_threshold():
    weights = {'a1': 0.30, 'a2': 0.20, 'a3': 0.10, 'b1': 0.20, 'c1': 0.20}
    labels = {'a1': 'A', 'a2': 'A', 'a3': 'A', 'b1': 'B', 'c1': 'C'}
    out, report = constraints.apply_industry_cap(weights, labels, 0.30)
    assert report['status'] == 'applied'
    assert report['capped_buckets'] == ['A']
    assert sum(out.get(c, 0.0) for c in ('a1', 'a2', 'a3')) == pytest.approx(
        0.30, abs=1e-12)
    assert out['b1'] == pytest.approx(0.20) and out['c1'] == pytest.approx(0.20)
    # L2 投影 = 组内同额软阈值：权重原样整体下移，最小的 a3 被削到 0。
    assert out['a1'] - out['a2'] == pytest.approx(0.10, abs=1e-9)
    assert out.get('a3', 0.0) == pytest.approx(0.0, abs=1e-12)
    assert report['max_industry_actual'] <= 0.30 + 1e-12
    # 只减仓不再分配到其它行业：总权重 0.70，现金 0.30 并告警（不放宽上限）。
    assert sum(out.values()) == pytest.approx(0.70)
    assert report['cash'] == pytest.approx(0.30)
    assert report['relaxed'] is False
    assert '未放宽' in report['note']


def test_industry_cap_not_binding_keeps_weights():
    weights = {'a1': 0.25, 'b1': 0.25, 'c1': 0.25, 'd1': 0.25}
    labels = {'a1': 'A', 'b1': 'B', 'c1': 'C', 'd1': 'D'}
    out, report = constraints.apply_industry_cap(weights, labels, 0.30)
    assert out == weights
    assert report['status'] == 'not_binding'
    assert report['deviation_l1'] == 0.0
    assert report['cash'] == 0.0 and report['note'] == ''


def test_unmapped_bucket_is_separate_and_capped():
    weights = {'a1': 0.40, 'a2': 0.20, 'u1': 0.20, 'u2': 0.20}
    labels = {'a1': 'A', 'a2': 'A'}  # u1/u2 无行业标签 → unmapped 桶
    out, report = constraints.apply_industry_cap(weights, labels, 0.30)
    assert report['capped_buckets'] == ['A', 'unmapped']
    assert sum(out.get(c, 0.0) for c in ('a1', 'a2')) == pytest.approx(0.30, abs=1e-12)
    assert sum(out.get(c, 0.0) for c in ('u1', 'u2')) == pytest.approx(0.30, abs=1e-12)
    assert report['unmapped_weight'] == pytest.approx(0.30)
    assert report['cash'] == pytest.approx(0.40)


def test_infeasible_keeps_cash_and_warns():
    weights = {'a1': 0.50, 'b1': 0.50}
    labels = {'a1': 'A', 'b1': 'B'}  # 2 个行业 × 30% 上限 < 100%
    out, report = constraints.apply_industry_cap(weights, labels, 0.30)
    assert sum(out.values()) == pytest.approx(0.60)
    assert report['cash'] == pytest.approx(0.40)
    assert report['status'] == 'applied'
    assert report['relaxed'] is False
    assert 'water-filling' in report['note']


def test_spec_resolves_max_industry_weight():
    assert extensions.resolve_constraints({})['max_industry_weight'] is None
    conf = extensions.resolve_constraints({'max_industry_weight': 0.30})
    assert conf['max_industry_weight'] == pytest.approx(0.30)
    resolved = extensions.resolve(None, 'monthly', {'max_industry_weight': 0.30})
    assert 'max_industry_weight=0.3' in resolved['constraints']['enabled']
    with pytest.raises(extensions.SpecError):
        extensions.resolve_constraints({'max_industry_weight': 1.5})
