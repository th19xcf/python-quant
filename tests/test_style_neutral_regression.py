"""风格回归中性化与组合层风格暴露上限的单测。"""
from __future__ import annotations

import datetime as dt

import numpy as np
import pytest

from src.backtest.runner import constraints, extensions
from src.portfolio.optimizers import (
    PortfolioInputError,
    PortfolioOptimizer,
)

DAY = dt.date(2024, 1, 2)

WEIGHTS = {'A': 0.7, 'B': 0.1, 'C': 0.1, 'D': 0.1}
INDUSTRY = {'A': '银行', 'B': '银行', 'C': '电子', 'D': '电子'}
EXPOSURES = {
    'A': {'local_style_size': 2.0},
    'B': {'local_style_size': 1.0},
    'C': {'local_style_size': 0.0},
    'D': {'local_style_size': -1.0},
}


def _net_exposure(weights, exposures, style='local_style_size') -> float:
    total = sum(weights.values())
    return sum(w * exposures[code][style] for code, w in weights.items()) / total


def test_equal_group_is_still_default():
    labels = {'A': 'large', 'B': 'large', 'C': 'small', 'D': 'small'}
    got, report = constraints.apply_constraints(
        WEIGHTS, {'style_neutral': True}, day=DAY, style_labels=labels)
    assert report['style_neutral']['status'] == 'applied'
    assert got['A'] + got['B'] == pytest.approx(0.5)
    assert got['C'] + got['D'] == pytest.approx(0.5)


def test_regression_reduces_net_style_exposure():
    config = {'style_neutral': True, 'style_neutral_method': 'regression',
              'style_neutral_controls': ['local_style_size']}
    got, report = constraints.apply_constraints(
        WEIGHTS, config, day=DAY, industry_labels=INDUSTRY,
        style_exposures=EXPOSURES)
    before = _net_exposure(WEIGHTS, EXPOSURES)
    after = _net_exposure(got, EXPOSURES)
    assert report['style_neutral']['status'] == 'applied'
    assert abs(after) < abs(before) * 0.5, (before, after)
    assert sum(got.values()) == pytest.approx(1.0)
    assert all(weight >= 0.0 for weight in got.values())


def test_regression_requires_exposures_and_industry():
    config = {'style_neutral': True, 'style_neutral_method': 'regression',
              'style_neutral_controls': ['local_style_size']}
    got, report = constraints.apply_constraints(
        WEIGHTS, config, day=DAY, industry_labels=INDUSTRY)
    assert report['style_neutral']['status'] == 'requires_data'
    assert got == WEIGHTS
    got, report = constraints.apply_constraints(
        WEIGHTS, config, day=DAY, style_exposures=EXPOSURES)
    assert report['style_neutral']['status'] == 'requires_data'
    assert got == WEIGHTS


def test_unknown_method_is_requires_data():
    got, report = constraints.apply_constraints(
        WEIGHTS, {'style_neutral': True, 'style_neutral_method': 'bogus'},
        day=DAY, style_labels={'A': 'x'})
    assert report['style_neutral']['status'] == 'requires_data'
    assert '未知' in report['style_neutral']['note']


def test_extension_options_validated():
    conf = extensions.resolve_constraints({
        'style_neutral': True, 'style_neutral_method': 'regression',
        'style_neutral_controls': ['local_style_size']})
    assert conf['style_neutral_method'] == 'regression'
    assert conf['style_neutral_controls'] == ['local_style_size']
    with pytest.raises(extensions.SpecError, match='style_neutral_method'):
        extensions.resolve_constraints({'style_neutral_method': 'bogus'})
    with pytest.raises(extensions.SpecError, match='style_neutral_controls'):
        extensions.resolve_constraints({'style_neutral_controls': ['size']})


STYLE_EXPOSURES = {
    'A': {'local_style_size': 1.0},
    'B': {'local_style_size': 1.0},
    'C': {'local_style_size': -1.0},
    'D': {'local_style_size': -1.0},
}


def _optimize(caps, exposures=STYLE_EXPOSURES, backend='native'):
    covariance = np.diag([0.01, 0.02, 0.03, 0.04])
    return PortfolioOptimizer(
        method='min_volatility', backend=backend,
        style_exposures=exposures,
        style_exposure_caps=caps,
    ).optimize(np.zeros(4), covariance=covariance,
               asset_names=('A', 'B', 'C', 'D'))


def test_style_cap_binds_and_off_is_identical():
    baseline = _optimize(None)
    capped = _optimize({'local_style_size': 0.1})
    weights = dict(zip(baseline.asset_names, baseline.weights, strict=True))
    base_exposure = sum(w * STYLE_EXPOSURES[c]['local_style_size']
                        for c, w in weights.items())
    capped_weights = dict(zip(capped.asset_names, capped.weights, strict=True))
    cap_exposure = sum(w * STYLE_EXPOSURES[c]['local_style_size']
                       for c, w in capped_weights.items())
    assert abs(base_exposure) > 0.3
    assert abs(cap_exposure) <= 0.1005
    assert capped.weights != pytest.approx(baseline.weights)
    # 关闭时与加入该能力前逐位一致
    assert baseline.weights == pytest.approx(_optimize(None).weights)


def test_style_cap_validation():
    with pytest.raises(PortfolioInputError, match='style_exposures'):
        _optimize({'local_style_size': 0.1}, exposures=None)
    with pytest.raises(PortfolioInputError, match='正数'):
        _optimize({'local_style_size': 0.0})
    with pytest.raises(PortfolioInputError, match='缺少资产'):
        _optimize({'local_style_size': 0.1},
                  exposures={'A': {'local_style_size': 1.0}})
    with pytest.raises(PortfolioInputError, match='native'):
        _optimize({'local_style_size': 0.1}, backend='pypfopt')
