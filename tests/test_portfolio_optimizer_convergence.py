#!/usr/bin/env python3
"""组合优化收敛闸门测试：凸形式收敛、约束生效、未收敛拦截与显式放行留证。

全部使用合成数据（固定 seed），不读 ``data/local_store``。

2026-12-23 口径变更：``max_sharpe`` 改走齐次变换后的凸形式（``_solve_native``
的凸分支），单初值即收敛，不再自然出现 ``status=8``。未收敛闸门路径改用桩
``minimize`` 覆盖（闸门语义未变：默认抛 ``not_converged`` 且不给权重，
``require_convergence=False`` 才放行并留证）。``risk_parity`` 仍走 SLSQP、
逐值不变。
"""

from __future__ import annotations

import json
import sys
import types
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import src.portfolio.optimizers as optimizers_module  # noqa: E402
import tools.portfolio_optimize as portfolio_cli  # noqa: E402
from src.portfolio import (  # noqa: E402
    OptimizationFailedError,
    optimize_portfolio,
)
from src.portfolio.adapters import optimize_with_backend  # noqa: E402
from tools.portfolio_optimize import (  # noqa: E402
    SOLVER_STATE_FIELDS,
    check_solver_state,
)

# 冻结的改动前权重（origin/main 2580241 实跑值），用于「risk_parity 逐值不变」。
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
    """因子型协方差 + 正预期收益；改动前 max_sharpe 在此类输入上 SLSQP 返回 status=8。"""
    rng = np.random.default_rng(seed)
    factor = rng.normal(size=(n_assets, n_assets))
    covariance = factor @ factor.T / n_assets * 0.04 + np.eye(n_assets) * 0.0025
    expected = rng.uniform(0.02, 0.25, n_assets)
    return expected, covariance


@pytest.fixture(scope='module')
def convex_inputs() -> tuple[np.ndarray, np.ndarray]:
    """n=60 / seed=42：改动前 3 个初值中仅 1 个收敛（其余 status=8）。"""
    return _factor_covariance(42, 60)


@pytest.fixture(scope='module')
def all_nonconverged_inputs() -> tuple[np.ndarray, np.ndarray]:
    """n=45 / seed=4：改动前 3 个初值全部 ``success=False``。"""
    return _factor_covariance(4, 45)


def _fake_nonconverged_minimize() -> Any:
    """桩：模拟 SLSQP 返回 ``status=8``（凸形式下不再自然出现，用于覆盖闸门路径）。"""

    def fake(fun: Any, x0: Any, *_args: Any, **_kwargs: Any) -> Any:
        point = np.asarray(x0, dtype=float)
        return types.SimpleNamespace(
            x=point, fun=float(fun(point)), success=False, status=8,
            message='Positive directional derivative for linesearch',
            nit=12, nfev=25)

    return fake


def test_convex_max_sharpe_single_start_converges(
    convex_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    """凸形式：单初值即收敛，原非凸问题在同类输入上 3 初值仅 1 个收敛。"""
    expected, covariance = convex_inputs
    result = optimize_portfolio(expected, covariance, method='max_sharpe')

    convergence = result.convergence
    assert convergence['starts'] == 1
    assert convergence['converged_starts'] == 1
    assert result.converged is True
    assert convergence['solver_success'] is True
    assert convergence['solver_status'] == 0
    assert convergence['nonconverged_allowed'] is False
    assert np.isclose(float(result.weights.sum()), 1.0, atol=1e-8)
    # objective 仍回报原问题的负 Sharpe，不暴露与尺度耦合的变换目标 y'Σy。
    weights = result.weights
    manual = -(float(weights @ expected)) / float(
        np.sqrt(max(float(weights @ covariance @ weights), 1e-12)))
    assert abs(float(result.diagnostics['objective']) - manual) < 1e-9


def test_convex_max_sharpe_industry_caps_are_binding() -> None:
    """三个行业上限之和恰为 1：权重和也为 1，故三条行业上限必须同时被顶满。"""
    n_assets = 12
    expected, covariance = _factor_covariance(7, n_assets)
    names = [f'asset_{index}' for index in range(n_assets)]
    groups = ('A', 'B', 'C')
    industry_map = {name: groups[index // 4] for index, name in enumerate(names)}
    industry_caps = {'A': 0.30, 'B': 0.30, 'C': 0.40}

    result = optimize_portfolio(
        expected, covariance, method='max_sharpe', max_weight=0.20,
        industry_map=industry_map, industry_caps=industry_caps)

    weights = dict(zip(result.asset_names, result.weights, strict=True))
    for group in groups:
        total = sum(
            weight for name, weight in weights.items()
            if industry_map[name] == group)
        assert total == pytest.approx(industry_caps[group], abs=1e-6)
    assert max(weights.values()) <= 0.20 + 1e-6
    assert result.converged is True


def test_convex_max_sharpe_style_cap_is_effective_and_respected() -> None:
    """风格暴露上限必须真的约束解：收紧后暴露降到上限内且与宽松解不同。"""
    n_assets = 10
    names = tuple(f'asset_{index}' for index in range(n_assets))
    expected = np.linspace(0.05, 0.25, n_assets)
    vols = np.linspace(0.30, 0.15, n_assets)
    correlation = np.full((n_assets, n_assets), 0.2) + np.eye(n_assets) * 0.8
    covariance = np.outer(vols, vols) * correlation
    style = {
        name: {'size': (index - (n_assets - 1) / 2) / ((n_assets - 1) / 2)}
        for index, name in enumerate(names)}

    tight = optimize_portfolio(
        expected, covariance, method='max_sharpe', max_weight=0.25,
        style_exposures=style, style_exposure_caps={'size': 0.10})
    loose = optimize_portfolio(
        expected, covariance, method='max_sharpe', max_weight=0.25,
        style_exposures=style, style_exposure_caps={'size': 1.0})

    def exposure(result: Any) -> float:
        return float(sum(
            weight * style[name]['size']
            for weight, name in zip(result.weights, names, strict=True)))

    assert abs(exposure(tight)) <= 0.10 + 1e-6
    assert abs(exposure(loose)) > 0.10
    assert np.abs(tight.weights - loose.weights).sum() > 1e-6
    assert tight.converged is True and loose.converged is True


def test_riskfolio_adapter_passes_bounds_and_industry_caps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """适配层必须下发单票上下界与行业上限；漏传即约束静默失效。"""
    pd = pytest.importorskip('pandas')
    recorded: dict[str, Any] = {}

    class _FakePortfolio:
        def __init__(self, returns: Any = None) -> None:
            recorded['returns'] = returns

        def optimization(self, **_kwargs: Any) -> Any:
            recorded['lowerlng'] = float(self.lowerlng)
            recorded['upperlng'] = float(self.upperlng)
            recorded['ainequality'] = getattr(self, 'ainequality', None)
            names = list(self.mu.index)
            return pd.DataFrame(
                {'weights': np.full(len(names), 1.0 / len(names))}, index=names)

    module = types.ModuleType('riskfolio')
    module.Portfolio = _FakePortfolio
    monkeypatch.setitem(sys.modules, 'riskfolio', module)

    names = ('a', 'b', 'c', 'd')
    weights = optimize_with_backend(
        'riskfolio',
        np.array([0.12, 0.09, 0.10, 0.08]),
        np.diag([0.04, 0.02, 0.03, 0.01]),
        method='max_sharpe',
        lower=0.0,
        upper=0.4,
        industry=((np.array([0, 1]), 0.45),),
        risk_free_rate=0.0,
        returns=np.zeros((5, 4)),
        asset_names=names,
    )

    assert np.allclose(weights, 0.25)
    assert recorded['lowerlng'] == 0.0
    assert recorded['upperlng'] == 0.4
    matrix = recorded['ainequality']
    assert matrix is not None
    assert matrix.shape == (1, 4)
    assert list(matrix.iloc[0]) == [-1.0, -1.0, 0.0, 0.0]


def test_nonconverged_convex_solve_is_blocked_without_weights(
    monkeypatch: pytest.MonkeyPatch,
    all_nonconverged_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    """凸形式未收敛时仍按既有闸门抛 not_converged，且不返回权重。"""
    expected, covariance = all_nonconverged_inputs
    monkeypatch.setattr(
        optimizers_module, 'minimize', _fake_nonconverged_minimize())

    with pytest.raises(OptimizationFailedError) as excinfo:
        optimize_portfolio(expected, covariance, method='max_sharpe')

    assert excinfo.value.code == 'not_converged'
    message = str(excinfo.value)
    assert 'success=False' in message
    assert 'nit=' in message and 'nfev=' in message
    assert '0/1 个初值收敛' in message
    assert '--allow-nonconverged' in message


def test_nonconverged_allowed_returns_weights_with_evidence(
    monkeypatch: pytest.MonkeyPatch,
    all_nonconverged_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    """显式放行时行为不变：返回权重、converged=False 并留证。"""
    expected, covariance = all_nonconverged_inputs
    monkeypatch.setattr(
        optimizers_module, 'minimize', _fake_nonconverged_minimize())

    result = optimize_portfolio(
        expected, covariance, method='max_sharpe', require_convergence=False)

    assert result.converged is False
    convergence = result.convergence
    assert convergence['converged'] is False
    assert convergence['solver_success'] is False
    assert convergence['solver_status'] == 8
    assert convergence['solver_message']
    assert convergence['iterations'] == 12
    assert convergence['evaluations'] == 25
    assert convergence['starts'] == 1
    assert convergence['converged_starts'] == 0
    assert convergence['nonconverged_allowed'] is True

    assert result.diagnostics['converged'] is False
    assert result.diagnostics['nonconverged_allowed'] is True
    assert result.diagnostics['solver_name'] == 'SLSQP'
    assert result.diagnostics['objective'] is not None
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
def test_converged_path_weights_are_stable(
    method: str, kwargs: dict[str, float], frozen: np.ndarray,
) -> None:
    """收敛情形权重稳定：默认路径与显式 require_convergence=True 完全一致。

    凸形式口径变更后 max_sharpe 用 1e-4 绝对容差（实测与改动前 SLSQP 解 L1 差
    ≤2.7e-6）；``risk_parity`` 未改路径，仍按 1e-7 容差（跨机 SLSQP 末位噪声）。
    """
    if method == 'risk_parity':
        expected = np.array([0.10, 0.10, 0.10])
        covariance = np.diag([0.01, 0.04, 0.09])
        tolerance = 1e-7
    else:
        expected, covariance = _synthetic_four()
        tolerance = 1e-4

    result = optimize_portfolio(expected, covariance, method=method, **kwargs)
    explicit = optimize_portfolio(
        expected, covariance, method=method, require_convergence=True, **kwargs)

    assert result.converged is True
    assert result.convergence['solver_success'] is True
    assert result.convergence['solver_status'] == 0
    assert result.convergence['evaluations'] > 0
    assert result.convergence['nonconverged_allowed'] is False
    np.testing.assert_array_equal(result.weights, explicit.weights)
    np.testing.assert_allclose(result.weights, frozen, rtol=0.0, atol=tolerance)


def test_converged_max_sharpe_unchanged() -> None:
    expected, covariance = _factor_covariance(17, 8)
    result = optimize_portfolio(expected, covariance, method='max_sharpe')

    assert result.converged is True
    # 凸形式口径变更：与改动前冻结值差异容差 1e-4（实测 L1 ≤2.7e-6）。
    np.testing.assert_allclose(result.weights, _FROZEN_N8_MAX_SHARPE, rtol=0.0, atol=1e-4)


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


def _run_cli(*args: str, cwd: Path | None = None) -> int:
    """同进程跑 CLI（需 monkeypatch 求解器，故不能用子进程）。

    ``cwd`` 只为调用处可读性保留：输入输出都是绝对路径，不依赖工作目录。
    """
    del cwd
    return portfolio_cli.main(list(args))


def test_cli_blocks_nonconverged_with_exit_code_5(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    all_nonconverged_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    expected, covariance = all_nonconverged_inputs
    covariance_path, expected_path = _write_inputs(tmp_path, expected, covariance)
    output = tmp_path / 'blocked.json'
    monkeypatch.setattr(
        optimizers_module, 'minimize', _fake_nonconverged_minimize())

    code = _run_cli(
        '--covariance', str(covariance_path),
        '--expected-returns', str(expected_path),
        '--method', 'max_sharpe',
        '--output', str(output),
        cwd=tmp_path,
    )

    assert code == 5
    payload = json.loads(output.read_text(encoding='utf-8'))
    assert payload['status'] == 'error'
    assert payload['code'] == 'not_converged'
    assert payload['converged'] is False
    assert 'weights' not in payload


def test_cli_allow_nonconverged_leaves_evidence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    all_nonconverged_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    expected, covariance = all_nonconverged_inputs
    covariance_path, expected_path = _write_inputs(tmp_path, expected, covariance)
    output = tmp_path / 'allowed.json'
    monkeypatch.setattr(
        optimizers_module, 'minimize', _fake_nonconverged_minimize())

    code = _run_cli(
        '--covariance', str(covariance_path),
        '--expected-returns', str(expected_path),
        '--method', 'max_sharpe',
        '--allow-nonconverged',
        '--output', str(output),
        cwd=tmp_path,
    )

    assert code == 0
    assert 'WARNING:' in capsys.readouterr().err
    payload = json.loads(output.read_text(encoding='utf-8'))
    assert payload['status'] == 'ok'
    assert payload['converged'] is False
    assert payload['convergence']['nonconverged_allowed'] is True
    assert payload['convergence']['solver_status'] == 8
    assert payload['warnings'] and '--allow-nonconverged' in payload['warnings'][0]
    assert np.isclose(sum(payload['weights'].values()), 1.0, atol=1e-8)


def test_cli_allow_nonconverged_stdout_json_carries_evidence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    all_nonconverged_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    expected, covariance = all_nonconverged_inputs
    covariance_path, expected_path = _write_inputs(tmp_path, expected, covariance)
    monkeypatch.setattr(
        optimizers_module, 'minimize', _fake_nonconverged_minimize())

    code = _run_cli(
        '--covariance', str(covariance_path),
        '--expected-returns', str(expected_path),
        '--method', 'max_sharpe',
        '--allow-nonconverged',
        cwd=tmp_path,
    )

    assert code == 0
    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert payload['converged'] is False
    assert payload['convergence']['solver_status'] == 8
    assert payload['warnings']
    assert 'WARNING:' in captured.err


def test_cli_converged_path_reports_convergence_metadata(tmp_path: Path) -> None:
    expected, covariance = _synthetic_four()
    covariance_path, expected_path = _write_inputs(tmp_path, expected, covariance)
    output = tmp_path / 'converged.json'

    code = _run_cli(
        '--covariance', str(covariance_path),
        '--expected-returns', str(expected_path),
        '--method', 'min_volatility',
        '--output', str(output),
        cwd=tmp_path,
    )

    assert code == 0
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

    code = _run_cli(
        '--covariance', str(covariance_path),
        '--expected-returns', str(expected_path),
        '--method', 'max_sharpe',
        '--output', str(output),
        cwd=tmp_path,
    )

    assert code == 0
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
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    all_nonconverged_inputs: tuple[np.ndarray, np.ndarray],
) -> None:
    """不收敛但显式放行：落盘仍带 success=False 与 allow_nonconverged=True。"""
    expected, covariance = all_nonconverged_inputs
    covariance_path, expected_path = _write_inputs(tmp_path, expected, covariance)
    output = tmp_path / 'allowed.json'
    monkeypatch.setattr(
        optimizers_module, 'minimize', _fake_nonconverged_minimize())

    code = _run_cli(
        '--covariance', str(covariance_path),
        '--expected-returns', str(expected_path),
        '--method', 'max_sharpe',
        '--allow-nonconverged',
        '--output', str(output),
        cwd=tmp_path,
    )

    assert code == 0
    payload = json.loads(output.read_text(encoding='utf-8'))
    state = payload['solver_state']
    assert set(state) == set(SOLVER_STATE_FIELDS)
    assert state['success'] is False
    assert state['status_code'] == 8
    assert state['allow_nonconverged'] is True

    sidecar = output.with_name('allowed.solver.json')
    assert sidecar.exists()
    block = json.loads(sidecar.read_text(encoding='utf-8'))
    assert block['converged'] is False
    assert block['solver_state']['allow_nonconverged'] is True
