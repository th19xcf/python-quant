"""runner 高级权重（2026-12-21）：``erc`` 与 ``mean_variance``（最小方差）。

全部为可手算断言：两资产 ERC 恒等于逆波动率、单位协方差下最小方差等于等权、
权重和为 1 且非负、窗口不足/样本秩亏不静默退化为等权、同输入逐值确定；
外加规格解析口径（默认 ``sample``、非法键报错、既有方法参数键集合不变）。
"""
from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import pytest

from src.backtest.runner import extensions, pipeline, portfolio
from src.backtest.runner.errors import SpecError
from src.backtest.runner.spec import validate_spec

DAY = date(2020, 2, 28)


def _raw(**over: object) -> dict:
    raw = {
        'spec_version': 'backtest_spec/v1',
        'name': 'weighting_advanced',
        'period': {'warmup_start': '2020-01-01', 'start': '2020-02-01',
                   'end': '2020-03-31'},
        'universe': {'mode': 'explicit', 'codes': ['000001.SZ', '000002.SZ']},
        'factor': None,
        'rebalance': {'frequency': 'monthly', 'first_date': '2020-02-01'},
        'portfolio': {'initial_capital': 1000000},
        'cost': {'slippage_bps': 10, 'stamp_tax_basis': 'historical'},
    }
    raw.update(over)
    return raw


def _returns_map(series: dict[str, list[float]]) -> dict[str, dict[date, float]]:
    return {code: {DAY - timedelta(days=len(values) - 1 - i): float(value)
                   for i, value in enumerate(values)}
            for code, values in series.items()}


def _two_asset_returns() -> dict[str, dict[date, float]]:
    """B 近似 2×A 且不同比例（相关系数≈1 但不满秩），两资产 ERC 仍应等于逆波动率。"""
    a = [0.010, -0.008, 0.012, -0.006, 0.004, -0.011, 0.007, -0.003,
         0.009, -0.005, 0.006, -0.010, 0.011, -0.002, 0.005, -0.007]
    b = [2.0 * value for value in a]
    b[3] += 0.002
    b[8] -= 0.001
    return _returns_map({'A': a, 'B': b})


def _orthogonal_returns(scale: float = 0.005) -> dict[str, dict[date, float]]:
    """四列零均值且互相正交（Hadamard 行重复两遍）→ 样本协方差 = c·I。"""
    rows = np.array([[1.0, 1.0, 1.0, 1.0], [1.0, -1.0, 1.0, -1.0],
                     [1.0, 1.0, -1.0, -1.0], [1.0, -1.0, -1.0, 1.0]])
    matrix = np.vstack([rows, rows]) * scale
    matrix[:, 0] = np.array([1.0] * 4 + [-1.0] * 4) * scale
    return _returns_map({f'S{i}': [float(v) for v in matrix[:, i]] for i in range(4)})


# ---------------------------------------------------------------------------
# 数值性质：ERC / 最小方差
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('estimator', portfolio.COV_ESTIMATORS)
def test_two_asset_erc_equals_inverse_vol(estimator: str) -> None:
    returns = _two_asset_returns()
    weights, usable, reason = portfolio.erc_weights(returns, ['A', 'B'], DAY, 16,
                                                    estimator)
    assert reason == '' and sorted(usable) == ['A', 'B']
    # 两资产 ERC 恒等于逆波动率：波动率取同一协方差估计器的对角（口径自洽）。
    codes = ['A', 'B']
    matrix = np.array([[returns[code][d] for code in codes]
                       for d in sorted(returns['A'])])
    cov = portfolio.covariance_estimate(matrix, estimator)
    vols = {code: float(np.sqrt(cov[i, i])) for i, code in enumerate(codes)}
    expected = portfolio.inverse_vol_weights(vols)
    assert abs(weights['A'] - expected['A']) < 1e-8
    assert abs(weights['B'] - expected['B']) < 1e-8
    assert abs(sum(weights.values()) - 1.0) < 1e-12
    if estimator == 'sample':
        # 样本口径下与「1/样本标准差（ddof=1）」逐值一致
        raw_vols = {code: float(np.std([returns[code][d] for d in sorted(returns[code])],
                                       ddof=1)) for code in codes}
        raw = portfolio.inverse_vol_weights(raw_vols)
        assert abs(weights['A'] - raw['A']) < 1e-8


@pytest.mark.parametrize('estimator', portfolio.COV_ESTIMATORS)
def test_unit_covariance_min_variance_equals_equal(estimator: str) -> None:
    returns = _orthogonal_returns()
    codes = sorted(returns)
    cov = portfolio.covariance_estimate(
        np.array([[returns[code][d] for code in codes]
                  for d in sorted(returns[codes[0]])]), estimator)
    # 前置：构造出的协方差确实是对角同值（单位协方差的比例形式）
    assert np.allclose(cov, np.eye(len(codes)) * cov[0, 0], atol=1e-18)
    weights, usable, reason = portfolio.mean_variance_weights(
        returns, codes, DAY, 8, estimator)
    assert reason == '' and usable == codes
    for code in codes:
        assert abs(weights[code] - 0.25) < 1e-9
    assert abs(sum(weights.values()) - 1.0) < 1e-12


@pytest.mark.parametrize('method', ['erc', 'mean_variance'])
@pytest.mark.parametrize('estimator', portfolio.COV_ESTIMATORS)
def test_weights_long_only_and_sum_to_one(method: str, estimator: str) -> None:
    returns = _two_asset_returns() | _returns_map({'C': [
        0.004, -0.02, 0.015, -0.01, 0.02, -0.005, 0.006, -0.012,
        0.018, -0.004, 0.007, -0.016, 0.013, -0.009, 0.011, -0.014]})
    solver = (portfolio.erc_weights if method == 'erc'
              else portfolio.mean_variance_weights)
    weights, _usable, reason = solver(returns, ['A', 'B', 'C'], DAY, 16, estimator)
    assert reason == ''
    assert len(weights) == 3
    assert abs(sum(weights.values()) - 1.0) < 1e-12
    # 仅多头：最小方差允许角点解（0 权重），但不得为负
    assert min(weights.values()) >= 0.0


@pytest.mark.parametrize('method', ['erc', 'mean_variance'])
def test_same_input_is_deterministic(method: str) -> None:
    returns = _two_asset_returns()
    solver = (portfolio.erc_weights if method == 'erc'
              else portfolio.mean_variance_weights)
    first = solver(returns, ['A', 'B'], DAY, 16, 'ledoit_wolf')
    second = solver(returns, ['A', 'B'], DAY, 16, 'ledoit_wolf')
    assert first == second


# ---------------------------------------------------------------------------
# 数据不足与样本退化：明确报错，不静默退化为等权
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('method', ['erc', 'mean_variance'])
def test_insufficient_history_returns_reason_not_equal(method: str) -> None:
    returns = _returns_map({'A': [0.01, -0.01, 0.02], 'B': [0.02, -0.02, 0.01]})
    solver = (portfolio.erc_weights if method == 'erc'
              else portfolio.mean_variance_weights)
    weights, _usable, reason = solver(returns, ['A', 'B'], DAY, 60)
    assert weights == {} and reason == 'insufficient_history'


def test_rank_deficient_sample_reported_and_shrinkage_recovers() -> None:
    rng = np.random.default_rng(20261221)
    matrix = rng.normal(0.0, 0.01, size=(5, 8))
    series = {f'T{i}': [float(v) for v in matrix[:, i]] for i in range(8)}
    returns = _returns_map(series)
    codes = sorted(series)
    _weights, _usable, reason = portfolio.erc_weights(returns, codes, DAY, 5, 'sample')
    assert reason == 'degenerate_sample:rank_deficient'
    weights, _usable, reason = portfolio.erc_weights(returns, codes, DAY, 5,
                                                     'ledoit_wolf')
    assert reason == ''
    assert abs(sum(weights.values()) - 1.0) < 1e-12


def test_zero_variance_column_is_degenerate() -> None:
    returns = _returns_map({'A': [0.01, -0.01] * 8, 'B': [0.0] * 16})
    _weights, _usable, reason = portfolio.mean_variance_weights(
        returns, ['A', 'B'], DAY, 16, 'sample')
    assert reason == 'degenerate_sample:zero_variance'


def test_pipeline_raises_instead_of_fallback_on_short_window() -> None:
    spec = validate_spec(_raw(weighting={'method': 'erc', 'vol_window': 60}))
    returns = _returns_map({'000001.SZ': [0.01, -0.01, 0.005],
                            '000002.SZ': [0.02, -0.02, 0.004]})
    with pytest.raises(SpecError, match='erc.*无法求解'):
        pipeline._weight_maps({}, spec, {DAY: ['000001.SZ', '000002.SZ']}, returns)


@pytest.mark.parametrize('method', ['erc', 'mean_variance'])
def test_pipeline_weight_maps_wires_spec_to_solver(method: str) -> None:
    """接线：spec 的 method / vol_window / cov_estimator 真正传到求解器。"""
    spec = validate_spec(_raw(weighting={'method': method, 'vol_window': 8,
                                         'cov_estimator': 'ledoit_wolf'}))
    returns = _returns_map({'000001.SZ': [0.01, -0.008, 0.012, -0.006, 0.004,
                                          -0.011, 0.007, -0.003, 0.009, -0.005],
                            '000002.SZ': [0.02, -0.016, 0.024, -0.012, 0.008,
                                          -0.022, 0.014, -0.006, 0.018, -0.010]})
    maps, fallback = pipeline._weight_maps(
        {}, spec, {DAY: ['000001.SZ', '000002.SZ']}, returns)
    assert fallback == 0 and set(maps) == {DAY}
    weights = maps[DAY]
    assert abs(sum(weights.values()) - 1.0) < 1e-12
    assert min(weights.values()) >= 0.0
    report = pipeline._weights_report(method, spec, maps, fallback, 0, {})
    assert report['method'] == method and report['fallback_days'] == 0
    assert report['cov_estimator'] == 'ledoit_wolf'


# ---------------------------------------------------------------------------
# Ledoit-Wolf 收缩：非对角被压向 0，对角保持正
# ---------------------------------------------------------------------------

def test_ledoit_wolf_shrinks_off_diagonal() -> None:
    matrix = np.array([[0.01, 0.009], [-0.012, -0.011], [0.008, 0.0075],
                       [-0.006, -0.0055], [0.011, 0.0105], [-0.009, -0.0085]])
    sample = portfolio.covariance_estimate(matrix, 'sample')
    shrunk = portfolio.covariance_estimate(matrix, 'ledoit_wolf')
    assert abs(shrunk[0, 1]) < abs(sample[0, 1])
    assert shrunk[0, 0] > 0 and shrunk[1, 1] > 0
    # 同一矩阵两次估计逐值相同（解析解，无随机性）
    assert np.array_equal(shrunk, portfolio.covariance_estimate(matrix, 'ledoit_wolf'))


# ---------------------------------------------------------------------------
# 规格解析：新增键值、缺省参数、既有方法不变
# ---------------------------------------------------------------------------

def test_erc_spec_records_covariance_estimator_default() -> None:
    spec = validate_spec(_raw(weighting='erc'))
    info = spec['_resolved']['extensions']['weighting']
    assert spec['weighting'] == 'erc'
    assert info['status'] == 'executed'
    assert info['parameters'] == {'max_weight': None, 'vol_window': 60,
                                  'cov_estimator': 'sample'}
    assert spec['_resolved']['extensions']['not_executed'] == []
    extensions.assert_executable(spec['_resolved']['extensions'])


def test_mean_variance_records_min_variance_objective() -> None:
    spec = validate_spec(_raw(weighting={'method': 'mean_variance',
                                         'vol_window': 30,
                                         'cov_estimator': 'ledoit_wolf'}))
    info = spec['_resolved']['extensions']['weighting']
    assert spec['weighting'] == {'method': 'mean_variance', 'max_weight': None,
                                 'vol_window': 30, 'cov_estimator': 'ledoit_wolf'}
    assert info['parameters']['cov_estimator'] == 'ledoit_wolf'
    assert info['objective'] == 'min_variance'
    assert '无预期收益输入' in info['note']
    report = pipeline._weights_report(
        'mean_variance', spec, {DAY: {'A': 0.6, 'B': 0.4}}, 0, 0, {})
    assert report['cov_estimator'] == 'ledoit_wolf'
    assert report['objective'] == 'min_variance'


@pytest.mark.parametrize('conf', [
    {'method': 'erc', 'cov_estimator': 'shrunk'},
    {'method': 'erc', 'cov_estimator': None},
    {'method': 'equal', 'cov_estimator': 'ledoit_wolf'},
    {'method': 'inverse_vol', 'cov_estimator': 'sample'},
])
def test_invalid_cov_estimator_rejected(conf: dict) -> None:
    with pytest.raises(SpecError, match='cov_estimator'):
        validate_spec(_raw(weighting=conf))


def test_existing_weighting_parameters_unchanged() -> None:
    spec = validate_spec(_raw(weighting={'method': 'inverse_vol',
                                         'max_weight': 0.1, 'vol_window': 20}))
    assert spec['weighting'] == {'method': 'inverse_vol', 'max_weight': 0.1,
                                 'vol_window': 20}
    info = spec['_resolved']['extensions']['weighting']
    assert info['parameters'] == {'max_weight': 0.1, 'vol_window': 20}
    assert 'objective' not in info


def test_erc_accepts_position_cap() -> None:
    spec = validate_spec(_raw(weighting={'method': 'erc', 'max_weight': 0.4}))
    assert spec['_resolved']['extensions']['weighting']['parameters'] == {
        'max_weight': 0.4, 'vol_window': 60, 'cov_estimator': 'sample'}
