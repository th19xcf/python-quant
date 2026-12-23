#!/usr/bin/env python3
"""组合优化模块单元测试：全部使用合成数据，不读 ``data/local_store``。"""

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

import numpy as np
import pytest
from scipy.optimize import minimize

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.portfolio import (  # noqa: E402
    BackendUnavailableError,
    PortfolioInputError,
    PortfolioOptimizer,
    RequiresDataError,
    estimate_covariance,
    ledoit_wolf_covariance,
    ledoit_wolf_shrinkage,
    optimize_portfolio,
    sample_covariance,
)
from src.portfolio.adapters import pypfopt_available, riskfolio_available  # noqa: E402


@pytest.fixture
def synthetic_inputs() -> tuple[np.ndarray, np.ndarray]:
    """四资产合成预期收益与协方差（年化）。"""
    expected = np.array([0.12, 0.10, 0.08, 0.06])
    vols = np.array([0.20, 0.18, 0.15, 0.12])
    correlation = np.array([
        [1.00, 0.30, 0.20, 0.10],
        [0.30, 1.00, 0.25, 0.15],
        [0.20, 0.25, 1.00, 0.20],
        [0.10, 0.15, 0.20, 1.00],
    ])
    covariance = np.outer(vols, vols) * correlation
    return expected, covariance


def test_max_sharpe_respects_bounds_and_cap(
    synthetic_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    expected, covariance = synthetic_inputs
    result = optimize_portfolio(
        expected, covariance, method='max_sharpe', max_weight=0.4)

    assert result.weights.shape == (4,)
    assert np.isclose(result.weights.sum(), 1.0, atol=1e-7)
    assert float(result.weights.min()) >= -1e-9
    assert float(result.weights.max()) <= 0.4 + 1e-7
    assert result.volatility > 0.0
    assert np.isclose(
        result.sharpe, result.expected_return / result.volatility, atol=1e-12)
    assert result.diagnostics['solver_success'] is True
    assert result.diagnostics['max_weight'] <= 0.4 + 1e-7


def test_min_volatility_beats_equal_weight(
    synthetic_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    expected, covariance = synthetic_inputs
    result = optimize_portfolio(expected, covariance, method='min_volatility')
    equal = np.full(4, 0.25)
    equal_volatility = float(np.sqrt(equal @ covariance @ equal))

    assert np.isclose(result.weights.sum(), 1.0, atol=1e-7)
    assert result.volatility <= equal_volatility + 1e-8


def test_risk_parity_equalizes_risk_contributions() -> None:
    vols = np.array([0.10, 0.20, 0.30])
    covariance = np.diag(vols ** 2)
    expected = np.array([0.10, 0.10, 0.10])

    result = optimize_portfolio(expected, covariance, method='risk_parity')
    expected_weights = (1.0 / vols) / np.sum(1.0 / vols)

    assert np.allclose(result.weights, expected_weights, atol=2e-3)
    assert np.allclose(result.risk_contributions, 1.0 / 3.0, atol=2e-3)


def test_industry_caps_are_enforced() -> None:
    expected = np.array([0.12, 0.11, 0.10, 0.09])
    covariance = np.diag([0.09, 0.08, 0.02, 0.01])
    names = ('A', 'B', 'C', 'D')
    industry_map = {'A': 'tech', 'B': 'tech', 'C': 'bank', 'D': 'bank'}

    result = optimize_portfolio(
        expected,
        covariance,
        method='min_volatility',
        asset_names=names,
        industry_map=industry_map,
        industry_caps={'tech': 0.30, 'bank': 0.70},
    )

    tech_weight = float(result.weights[0] + result.weights[1])
    assert tech_weight <= 0.30 + 1e-6
    assert np.isclose(result.weights.sum(), 1.0, atol=1e-7)
    assert result.diagnostics['industry_weights']['tech'] <= 0.30 + 1e-6


def test_infeasible_industry_caps_raise() -> None:
    expected = np.array([0.10, 0.10, 0.10])
    covariance = np.diag([0.04, 0.03, 0.02])
    names = ('A', 'B', 'C')

    with pytest.raises(PortfolioInputError):
        optimize_portfolio(
            expected,
            covariance,
            asset_names=names,
            industry_map={'A': 'tech', 'B': 'bank', 'C': 'bank'},
            industry_caps={'tech': 0.10, 'bank': 0.20},
        )


def test_empty_or_missing_inputs_require_data() -> None:
    with pytest.raises(RequiresDataError) as empty_expected:
        optimize_portfolio(np.array([]), None)
    assert empty_expected.value.code == 'requires_data'

    with pytest.raises(RequiresDataError):
        optimize_portfolio(np.array([0.10, 0.20]), None)

    with pytest.raises(RequiresDataError):
        sample_covariance(np.empty((0, 3)))

    with pytest.raises(RequiresDataError):
        sample_covariance(np.array([[0.01, 0.02]]))


def test_singular_covariance_is_handled() -> None:
    covariance = np.ones((3, 3))
    expected = np.array([0.10, 0.20, 0.05])

    min_vol = optimize_portfolio(
        expected, covariance, method='min_volatility', max_weight=0.6)
    assert np.isclose(min_vol.weights.sum(), 1.0, atol=1e-7)
    assert float(min_vol.weights.max()) <= 0.6 + 1e-7
    assert np.isfinite(min_vol.volatility)
    assert min_vol.volatility > 0.0

    risk_parity = optimize_portfolio(expected, covariance, method='risk_parity')
    assert np.allclose(risk_parity.weights, 1.0 / 3.0, atol=2e-3)

    max_sharpe = optimize_portfolio(
        expected, covariance, method='max_sharpe', max_weight=0.6)
    assert np.isclose(max_sharpe.weights.sum(), 1.0, atol=1e-7)
    assert float(max_sharpe.weights.max()) <= 0.6 + 1e-7


def _central_difference(
    function, weights: np.ndarray, step: float = 1e-6,
) -> np.ndarray:
    """中心差分近似梯度，用于校验解析 jac。"""
    gradient = np.zeros_like(weights)
    for index in range(weights.size):
        plus = weights.copy()
        minus = weights.copy()
        plus[index] += step
        minus[index] -= step
        gradient[index] = (function(plus) - function(minus)) / (2.0 * step)
    return gradient


@pytest.mark.parametrize('method', ['max_sharpe', 'min_volatility', 'risk_parity'])
def test_analytic_gradient_matches_finite_difference(method: str) -> None:
    rng = np.random.default_rng(3)
    n_assets = 6
    factor = rng.normal(size=(n_assets, n_assets))
    covariance = factor @ factor.T / n_assets + np.eye(n_assets) * 0.01
    expected = rng.uniform(0.02, 0.20, n_assets)
    weights = rng.uniform(0.05, 0.30, n_assets)
    weights /= weights.sum()

    optimizer = PortfolioOptimizer(method=method, risk_free_rate=0.02)
    objective = optimizer._objective(expected, covariance)
    gradient = optimizer._gradient(expected, covariance)

    numeric = _central_difference(objective, weights)
    assert np.allclose(gradient(weights), numeric, atol=1e-6)


@pytest.mark.parametrize('method', ['max_sharpe', 'min_volatility', 'risk_parity'])
def test_analytic_gradient_weights_match_finite_diff(method: str) -> None:
    rng = np.random.default_rng(17)
    n_assets = 8
    factor = rng.normal(size=(n_assets, n_assets))
    covariance = factor @ factor.T / n_assets + np.eye(n_assets) * 0.02
    expected = rng.uniform(0.03, 0.18, n_assets)

    analytic = optimize_portfolio(
        expected, covariance, method=method, analytic_gradient=True)
    numeric = optimize_portfolio(
        expected, covariance, method=method, analytic_gradient=False)

    assert np.max(np.abs(analytic.weights - numeric.weights)) <= 1e-6


def test_default_gradient_path_is_finite_diff() -> None:
    assert PortfolioOptimizer().analytic_gradient is False

    expected = np.array([0.10, 0.20])
    covariance = np.diag([0.04, 0.09])
    default = optimize_portfolio(expected, covariance, method='min_volatility')
    explicit = optimize_portfolio(
        expected, covariance, method='min_volatility', analytic_gradient=False)
    assert np.array_equal(default.weights, explicit.weights)


def test_ledoit_wolf_shrinks_off_diagonal() -> None:
    rng = np.random.default_rng(7)
    returns = rng.normal(0.0, 0.01, size=(80, 4))
    sample = sample_covariance(returns, annualize=False)
    shrunk, intensity = ledoit_wolf_covariance(returns, annualize=False)

    assert 0.0 <= intensity <= 1.0
    assert np.allclose(shrunk, shrunk.T)
    assert float(np.linalg.eigvalsh(shrunk).min()) >= -1e-12
    off_diagonal = ~np.eye(4, dtype=bool)
    assert np.all(
        np.abs(shrunk[off_diagonal]) <= np.abs(sample[off_diagonal]) + 1e-15)

    estimate = estimate_covariance(returns, method='ledoit_wolf', annualize=False)
    assert estimate.method == 'ledoit_wolf'
    assert estimate.shrinkage == intensity
    assert estimate.covariance.shape == (4, 4)


def test_min_volatility_convex_branch_matches_multistart_reference() -> None:
    """凸分支恒定走解析梯度 + 单初值：目标值与多初值有限差分基线一致且迭代更少。"""
    rng = np.random.default_rng(23)
    n_assets = 8
    factor = rng.normal(size=(n_assets, n_assets))
    covariance = factor @ factor.T / n_assets + np.eye(n_assets) * 0.01
    expected = rng.uniform(0.02, 0.20, n_assets)
    lower, upper = 0.0, 0.5
    bounds = [(lower, upper)] * n_assets

    def objective(weights: np.ndarray) -> float:
        return float(weights @ covariance @ weights)

    constraints = [{'type': 'eq', 'fun': lambda w: float(np.sum(w)) - 1.0}]
    inverse_volatility = 1.0 / np.sqrt(np.diag(covariance))
    inverse_volatility = inverse_volatility / inverse_volatility.sum()
    starts = [
        np.clip(np.full(n_assets, 1.0 / n_assets), lower, upper),
        np.clip(inverse_volatility, lower, upper),
    ]
    reference = np.inf
    reference_iterations = 0
    for start in starts:
        outcome = minimize(objective, start, method='SLSQP', bounds=bounds,
                           constraints=constraints,
                           options={'maxiter': 500, 'ftol': 1e-12})
        reference_iterations += int(outcome.nit)
        reference = min(reference, float(outcome.fun))

    result = optimize_portfolio(expected, covariance, method='min_volatility',
                                weight_bounds=(lower, upper))
    diagnostics = result.diagnostics
    assert diagnostics['solver_starts'] == 1
    assert abs(diagnostics['objective'] - reference) < 1e-10
    assert diagnostics['solver_iterations'] < reference_iterations
    # 解析梯度下每轮迭代只评估一次目标；有限差分约 n+1 次，比值即判据。
    assert diagnostics['solver_evaluations'] <= 3 * diagnostics['solver_iterations']
    # 非凸分支不收缩：仍保留三初值。
    risk_parity = optimize_portfolio(expected, covariance, method='risk_parity')
    assert risk_parity.diagnostics['solver_starts'] == 3


def test_ledoit_wolf_beta_closed_form_matches_row_loop() -> None:
    """beta 闭式 Σ‖x‖⁴−T‖S‖² 与逐行外积循环逐值一致（差 < 1e-12）。"""
    rng = np.random.default_rng(29)
    returns = rng.normal(0.0004, 0.011, size=(90, 5))
    shrunk, intensity = ledoit_wolf_shrinkage(returns, annualize=False)

    data = np.asarray(returns, dtype=float)
    centered = data - data.mean(axis=0)
    n_observations, n_assets = centered.shape
    sample = centered.T @ centered / n_observations
    target = (float(np.trace(sample)) / n_assets) * np.eye(n_assets)
    delta = float(np.sum((sample - target) ** 2)) / n_assets
    beta = 0.0
    for row in centered:
        beta += float(np.sum((np.outer(row, row) - sample) ** 2))
    beta = beta / (n_observations * n_observations) / n_assets
    expected_intensity = float(np.clip(beta / delta, 0.0, 1.0))
    expected_covariance = (
        (1.0 - expected_intensity) * sample + expected_intensity * target)

    assert abs(intensity - expected_intensity) < 1e-12
    assert float(np.max(np.abs(shrunk - expected_covariance))) < 1e-12


def test_optimize_from_returns_matrix() -> None:
    rng = np.random.default_rng(11)
    returns = rng.normal(0.0005, 0.01, size=(60, 3))
    expected = np.full(3, 0.08)

    result = optimize_portfolio(
        expected, None, returns=returns, method='min_volatility',
        covariance_method='ledoit_wolf')
    assert result.diagnostics['covariance_source'] == 'estimated:ledoit_wolf'
    assert result.diagnostics['covariance_shrinkage'] is not None
    assert np.isclose(result.weights.sum(), 1.0, atol=1e-7)


def test_optional_backends_are_explicit(
    synthetic_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    expected, covariance = synthetic_inputs
    if pypfopt_available():
        pytest.skip('本环境已安装 PyPortfolioOpt')
    with pytest.raises(BackendUnavailableError) as excinfo:
        optimize_portfolio(expected, covariance, backend='pypfopt')
    assert excinfo.value.code == 'backend_unavailable'

    if riskfolio_available():
        pytest.skip('本环境已安装 Riskfolio-Lib')
    with pytest.raises(BackendUnavailableError):
        optimize_portfolio(expected, covariance, backend='riskfolio')


def test_result_as_dict_is_json_serializable(
    synthetic_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    expected, covariance = synthetic_inputs
    result = optimize_portfolio(expected, covariance, method='min_volatility')
    payload = json.loads(json.dumps(result.as_dict()))

    assert set(payload['weights']) == set(result.asset_names)
    assert np.isclose(sum(payload['weights'].values()), 1.0, atol=1e-7)
    assert payload['diagnostics']['method'] == 'min_volatility'


def _write_csv(path: Path, rows: Sequence[Sequence[object]]) -> None:
    lines = [','.join(str(cell) for cell in row) for row in rows]
    path.write_text('\n'.join(lines) + '\n', encoding='utf-8')


def test_cli_outputs_weights(tmp_path: Path) -> None:
    returns = np.array([
        [0.01, 0.02, 0.00],
        [0.02, 0.01, 0.01],
        [0.03, 0.02, 0.02],
        [0.01, 0.03, 0.01],
        [0.02, 0.01, 0.03],
    ])
    returns_path = tmp_path / 'returns.csv'
    _write_csv(
        returns_path,
        [['date', 'AAA', 'BBB', 'CCC']]
        + [[f'2026-01-{index + 1:02d}', *row.tolist()]
           for index, row in enumerate(returns)],
    )
    expected_path = tmp_path / 'expected.csv'
    _write_csv(expected_path, [['AAA', 0.12], ['BBB', 0.10], ['CCC', 0.08]])
    output = tmp_path / 'result.json'

    completed = subprocess.run(  # noqa: S603 —— 固定 argv，无 shell
        [
            sys.executable,
            str(ROOT / 'tools' / 'portfolio_optimize.py'),
            '--returns', str(returns_path),
            '--expected-returns', str(expected_path),
            '--method', 'min_volatility',
            '--output', str(output),
        ],
        capture_output=True,
        text=True,
        encoding='utf-8',
        check=False,
    )

    assert completed.returncode == 0, completed.stderr
    payload = json.loads(output.read_text(encoding='utf-8'))
    assert payload['status'] == 'ok'
    assert set(payload['weights']) == {'AAA', 'BBB', 'CCC'}
    assert np.isclose(sum(payload['weights'].values()), 1.0, atol=1e-7)


def test_cli_missing_input_reports_requires_data(tmp_path: Path) -> None:
    expected_path = tmp_path / 'expected.csv'
    _write_csv(expected_path, [['AAA', 0.12], ['BBB', 0.10]])
    completed = subprocess.run(  # noqa: S603 —— 固定 argv，无 shell
        [
            sys.executable,
            str(ROOT / 'tools' / 'portfolio_optimize.py'),
            '--expected-returns', str(expected_path),
        ],
        capture_output=True,
        text=True,
        encoding='utf-8',
        check=False,
    )
    assert completed.returncode == 2
    payload = json.loads(completed.stdout)
    assert payload['status'] == 'error'
    assert payload['code'] == 'requires_data'
