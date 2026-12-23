#!/usr/bin/env python3
"""组合优化收敛闸门测试：未收敛拦截、显式放行留证、收敛路径逐值不变。

全部使用合成数据（固定 seed），不读 ``data/local_store``。
"""

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.portfolio import (  # noqa: E402
    OptimizationFailedError,
    optimize_portfolio,
)
from tools.portfolio_optimize import (  # noqa: E402
    SOLVER_STATE_FIELDS,
    check_solver_state,
)

# 冻结的改动前权重（origin/main 2580241 实跑值），用于「收敛路径逐值不变」。
_FROZEN_N4_MAX_SHARPE_CAP = np.array([
    0.23701468589751232, 0.19295043958621688,
    0.23303403621775717, 0.3370008382985136])
_FROZEN_N3_RISK_PARITY = np.array([
    0.5454545454545455, 0.27272727272727276, 0.18181818181818185])
_FROZEN_N8_MAX_SHARPE = np.array([
    0.05587205971569143, 0.07951604241975772, 0.36716897533631165,
    4.463824469478749e-16, 0.0, 0.0, 0.46985557217639873, 0.02758735035184141])


def _synthetic_four() -> tuple[np.ndarray, np.ndarray]:
    expected = np.array([0.12, 0.10, 0.08, 0.06])
    vols = np.array([0.20, 0.18, 0.15, 0.12])
    correlation = np.array([
        [1.00, 0.30, 0.20, 0.10],
        [0.30, 1.00, 0.25, 0.15],
        [0.20, 0.25, 1.00, 0.20],
        [0.10, 0.15, 0.20, 1.00],
    ])
    return expected, np.outer(vols, vols) * correlation


def _factor_covariance(seed: int, n_assets: int) -> tuple[np.ndarray, np.ndarray]:
    """因子型协方差 + 正预期收益；max_sharpe 在此类输入上 SLSQP 返回 status=8。"""
    rng = np.random.default_rng(seed)
    factor = rng.normal(size=(n_assets, n_assets))
    covariance = factor @ factor.T / n_assets * 0.04 + np.eye(n_assets) * 0.0025
    expected = rng.uniform(0.02, 0.25, n_assets)
    return expected, covariance


@pytest.fixture(scope='module')
def nonconverged_inputs() -> tuple[np.ndarray, np.ndarray]:
    """n=60 / seed=42：3 个初值中 1 个收敛，2 个 ``status=8`` 但目标值低约 1.1e-10。

    这是「未收敛解目标值略低」的选解判别场景（本地实测，约 0.5 s）。
    """
    return _factor_covariance(42, 60)


@pytest.fixture(scope='module')
def all_nonconverged_inputs() -> tuple[np.ndarray, np.ndarray]:
    """n=45 / seed=4：3 个初值全部 ``success=False``（本地实测）。"""
    return _factor_covariance(4, 45)


def test_converged_start_wins_over_slightly_better_nonconverged(
    nonconverged_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    """要求收敛时只在收敛解里比目标值：目标值低 1e-10 的未收敛初值不得盖掉收敛解。"""
    expected, covariance = nonconverged_inputs
    result = optimize_portfolio(expected, covariance, method='max_sharpe')

    convergence = result.convergence
    assert convergence['starts'] == 3
    assert convergence['converged_starts'] == 1
    assert result.converged is True
    assert convergence['solver_success'] is True
    assert convergence['solver_status'] == 0
    assert convergence['nonconverged_allowed'] is False
    assert result.diagnostics['converged'] is True
    assert np.isclose(float(result.weights.sum()), 1.0, atol=1e-8)


def test_all_nonconverged_is_blocked_by_default_without_weights(
    all_nonconverged_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    expected, covariance = all_nonconverged_inputs
    with pytest.raises(OptimizationFailedError) as excinfo:
        optimize_portfolio(expected, covariance, method='max_sharpe')

    assert excinfo.value.code == 'not_converged'
    message = str(excinfo.value)
    assert 'success=False' in message
    assert 'nit=' in message and 'nfev=' in message
    assert '0/3 个初值收敛' in message
    assert '--allow-nonconverged' in message


def test_nonconverged_allowed_returns_weights_with_evidence(
    nonconverged_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    """显式放行时行为不变：仍按目标值取解（含未收敛解）并留证。"""
    expected, covariance = nonconverged_inputs
    result = optimize_portfolio(
        expected, covariance, method='max_sharpe', require_convergence=False)
    strict = optimize_portfolio(expected, covariance, method='max_sharpe')

    assert result.converged is False
    convergence = result.convergence
    assert convergence['converged'] is False
    assert convergence['solver_success'] is False
    assert convergence['solver_status'] == 8
    assert convergence['solver_message']
    assert convergence['iterations'] > 0
    assert convergence['evaluations'] > 0
    assert convergence['starts'] == 3
    assert convergence['converged_starts'] == 1
    assert convergence['nonconverged_allowed'] is True
    # 放行路径仍取目标值最优解：比收敛解的目标值更低（max_sharpe 目标值为 -Sharpe）。
    assert result.diagnostics['objective'] < strict.diagnostics['objective']

    assert result.diagnostics['converged'] is False
    assert result.diagnostics['nonconverged_allowed'] is True
    assert np.isclose(float(result.weights.sum()), 1.0, atol=1e-8)

    payload = json.loads(json.dumps(result.as_dict()))
    assert payload['converged'] is False
    assert payload['convergence']['solver_status'] == 8
    assert payload['convergence']['evaluations'] > 0


@pytest.mark.parametrize(
    ('method', 'kwargs', 'frozen'),
    [
        ('max_sharpe', {'max_weight': 0.4}, _FROZEN_N4_MAX_SHARPE_CAP),
        ('risk_parity', {}, _FROZEN_N3_RISK_PARITY),
    ],
)
def test_converged_path_weights_are_bit_identical(
    method: str, kwargs: dict[str, float], frozen: np.ndarray,
) -> None:
    """收敛情形逐值不变：默认路径与显式 require_convergence=True 完全一致。"""
    if method == 'risk_parity':
        expected = np.array([0.10, 0.10, 0.10])
        covariance = np.diag([0.01, 0.04, 0.09])
    else:
        expected, covariance = _synthetic_four()

    result = optimize_portfolio(expected, covariance, method=method, **kwargs)
    explicit = optimize_portfolio(
        expected, covariance, method=method, require_convergence=True, **kwargs)

    assert result.converged is True
    assert result.convergence['solver_success'] is True
    assert result.convergence['solver_status'] == 0
    assert result.convergence['evaluations'] > 0
    assert result.convergence['nonconverged_allowed'] is False
    np.testing.assert_array_equal(result.weights, explicit.weights)
    # 冻结值取自 origin/main 2580241 异机实跑，跨平台 SLSQP 末位有 ~1e-8 噪声
    # （本机 HEAD 4b2cf3e8 与冻结值最大差 2.5e-8），故对冻结值用绝对容差而非逐位相等。
    np.testing.assert_allclose(result.weights, frozen, rtol=0.0, atol=1e-7)


def test_converged_max_sharpe_unchanged() -> None:
    expected, covariance = _factor_covariance(17, 8)
    result = optimize_portfolio(expected, covariance, method='max_sharpe')

    assert result.converged is True
    # 同上：冻结值异机采集，容差 1e-7（本机实测最大差 2.5e-8）。
    np.testing.assert_allclose(result.weights, _FROZEN_N8_MAX_SHARPE, rtol=0.0, atol=1e-7)


def _write_csv(path: Path, rows: Sequence[Sequence[object]]) -> None:
    lines = [','.join(str(cell) for cell in row) for row in rows]
    path.write_text('\n'.join(lines) + '\n', encoding='utf-8')


def _write_inputs(
    tmp_path: Path, expected: np.ndarray, covariance: np.ndarray,
) -> tuple[Path, Path]:
    covariance_path = tmp_path / 'covariance.csv'
    _write_csv(covariance_path, covariance.tolist())
    expected_path = tmp_path / 'expected.csv'
    _write_csv(
        expected_path,
        [[f'asset_{index}', float(value)] for index, value in enumerate(expected)],
    )
    return covariance_path, expected_path


def _run_cli(*args: str, cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 —— 固定 argv，无 shell
        [sys.executable, str(ROOT / 'tools' / 'portfolio_optimize.py'), *args],
        capture_output=True,
        text=True,
        encoding='utf-8',
        check=False,
        cwd=cwd,
    )


def test_cli_blocks_nonconverged_with_exit_code_5(
    tmp_path: Path, all_nonconverged_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    expected, covariance = all_nonconverged_inputs
    covariance_path, expected_path = _write_inputs(tmp_path, expected, covariance)
    output = tmp_path / 'blocked.json'

    completed = _run_cli(
        '--covariance', str(covariance_path),
        '--expected-returns', str(expected_path),
        '--method', 'max_sharpe',
        '--output', str(output),
        cwd=tmp_path,
    )

    assert completed.returncode == 5, completed.stderr
    payload = json.loads(output.read_text(encoding='utf-8'))
    assert payload['status'] == 'error'
    assert payload['code'] == 'not_converged'
    assert payload['converged'] is False
    assert 'weights' not in payload


def test_cli_allow_nonconverged_leaves_evidence(
    tmp_path: Path, nonconverged_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    expected, covariance = nonconverged_inputs
    covariance_path, expected_path = _write_inputs(tmp_path, expected, covariance)
    output = tmp_path / 'allowed.json'

    completed = _run_cli(
        '--covariance', str(covariance_path),
        '--expected-returns', str(expected_path),
        '--method', 'max_sharpe',
        '--allow-nonconverged',
        '--output', str(output),
        cwd=tmp_path,
    )

    assert completed.returncode == 0, completed.stderr
    assert 'WARNING:' in completed.stdout
    assert 'not_converged' not in completed.stdout
    payload = json.loads(output.read_text(encoding='utf-8'))
    assert payload['status'] == 'ok'
    assert payload['converged'] is False
    assert payload['convergence']['nonconverged_allowed'] is True
    assert payload['convergence']['solver_status'] == 8
    assert payload['warnings'] and '--allow-nonconverged' in payload['warnings'][0]
    assert np.isclose(sum(payload['weights'].values()), 1.0, atol=1e-8)


def test_cli_allow_nonconverged_stdout_json_carries_evidence(
    tmp_path: Path, nonconverged_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    expected, covariance = nonconverged_inputs
    covariance_path, expected_path = _write_inputs(tmp_path, expected, covariance)

    completed = _run_cli(
        '--covariance', str(covariance_path),
        '--expected-returns', str(expected_path),
        '--method', 'max_sharpe',
        '--allow-nonconverged',
        cwd=tmp_path,
    )

    assert completed.returncode == 0, completed.stderr
    payload = json.loads(completed.stdout)
    assert payload['converged'] is False
    assert payload['convergence']['solver_status'] == 8
    assert payload['warnings']
    assert 'WARNING:' in completed.stderr


def test_cli_converged_path_reports_convergence_metadata(tmp_path: Path) -> None:
    expected, covariance = _synthetic_four()
    covariance_path, expected_path = _write_inputs(tmp_path, expected, covariance)
    output = tmp_path / 'converged.json'

    completed = _run_cli(
        '--covariance', str(covariance_path),
        '--expected-returns', str(expected_path),
        '--method', 'min_volatility',
        '--output', str(output),
        cwd=tmp_path,
    )

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == ''
    payload = json.loads(output.read_text(encoding='utf-8'))
    assert payload['status'] == 'ok'
    assert payload['converged'] is True
    assert payload['convergence']['solver_success'] is True
    assert payload['convergence']['nonconverged_allowed'] is False
    assert payload['convergence']['evaluations'] > 0
    assert 'warnings' not in payload


def test_cli_converged_writes_full_solver_state_and_sidecar(tmp_path: Path) -> None:
    """正常收敛：求解状态八个字段齐全，并随 --output 写同名 .solver.json 旁车。"""
    expected, covariance = _synthetic_four()
    covariance_path, expected_path = _write_inputs(tmp_path, expected, covariance)
    output = tmp_path / 'converged.json'

    completed = _run_cli(
        '--covariance', str(covariance_path),
        '--expected-returns', str(expected_path),
        '--method', 'min_volatility',
        '--output', str(output),
        cwd=tmp_path,
    )

    assert completed.returncode == 0, completed.stderr
    payload = json.loads(output.read_text(encoding='utf-8'))
    state = payload['solver_state']
    assert set(state) == set(SOLVER_STATE_FIELDS)
    assert state['solver'] == 'SLSQP'
    assert state['success'] is True
    assert state['status_code'] == 0
    assert state['nit'] >= 0
    assert state['message']
    assert state['objective'] is not None
    assert state['n_nonzero'] >= 1
    assert state['allow_nonconverged'] is False

    sidecar = output.with_name('converged.solver.json')
    assert sidecar.exists()
    block = json.loads(sidecar.read_text(encoding='utf-8'))
    assert block['converged'] is True
    assert block['solver_state'] == state


def test_solver_state_gate_rejects_missing_fields() -> None:
    """质量闸门：求解状态缺字段即判失败（optimization_failed，退出码 4 语义）。"""
    state = {
        'solver': 'SLSQP', 'success': True, 'status_code': 0, 'nit': 3,
        'message': 'ok', 'objective': 0.1, 'n_nonzero': 2,
        'allow_nonconverged': False,
    }
    incomplete = {key: value for key, value in state.items() if key != 'nit'}

    with pytest.raises(OptimizationFailedError) as excinfo:
        check_solver_state({'solver_state': incomplete})

    assert excinfo.value.code == 'optimization_failed'
    assert 'nit' in str(excinfo.value)

    with pytest.raises(OptimizationFailedError):
        check_solver_state({})


def test_solver_state_gate_rejects_nonconverged_without_allow() -> None:
    """质量闸门：success=False 且未显式放行即判失败，沿用退出码 5 语义。"""
    with pytest.raises(OptimizationFailedError) as excinfo:
        check_solver_state({'solver_state': {
            'solver': 'SLSQP', 'success': False, 'status_code': 8, 'nit': 12,
            'message': 'Iteration limit reached', 'objective': 0.1,
            'n_nonzero': 3, 'allow_nonconverged': False,
        }})

    assert excinfo.value.code == 'not_converged'
    assert '--allow-nonconverged' in str(excinfo.value)


def test_cli_nonconverged_allowed_writes_solver_state_with_flag(
    tmp_path: Path, nonconverged_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    """不收敛但显式放行：落盘仍带 success=False 与 allow_nonconverged=True。"""
    expected, covariance = nonconverged_inputs
    covariance_path, expected_path = _write_inputs(tmp_path, expected, covariance)
    output = tmp_path / 'allowed.json'

    completed = _run_cli(
        '--covariance', str(covariance_path),
        '--expected-returns', str(expected_path),
        '--method', 'max_sharpe',
        '--allow-nonconverged',
        '--output', str(output),
        cwd=tmp_path,
    )

    assert completed.returncode == 0, completed.stderr
    payload = json.loads(output.read_text(encoding='utf-8'))
    state = payload['solver_state']
    assert set(state) == set(SOLVER_STATE_FIELDS)
    assert state['success'] is False
    assert state['status_code'] == 8
    assert state['allow_nonconverged'] is True

    sidecar = output.with_name('allowed.solver.json')
    block = json.loads(sidecar.read_text(encoding='utf-8'))
    assert block['converged'] is False
    assert block['solver_state']['allow_nonconverged'] is True
