"""可选第三方组合优化后端的惰性适配。

默认路径只用 numpy / scipy；PyPortfolioOpt 与 Riskfolio-Lib 不写入依赖、
不在模块顶层导入。请求某后端但未安装时抛 ``backend_unavailable``，已安装
但未适配的方法抛 ``backend_method_unsupported``，绝不静默回退到原生实现
掩盖差异。
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import numpy as np

from src.portfolio.errors import (
    BackendUnavailableError,
    PortfolioInputError,
    RequiresDataError,
)


def pypfopt_available() -> bool:
    """PyPortfolioOpt 是否可导入（不安装、不影响默认路径）。"""
    try:
        import pypfopt  # noqa: F401
    except ImportError:
        return False
    return True


def riskfolio_available() -> bool:
    """Riskfolio-Lib 是否可导入（不安装、不影响默认路径）。"""
    try:
        import riskfolio  # noqa: F401
    except ImportError:
        return False
    return True


def optimize_with_backend(
    backend: str,
    expected_returns: np.ndarray,
    covariance: np.ndarray,
    *,
    method: str,
    lower: float,
    upper: float,
    industry: Sequence[tuple[np.ndarray, float]],
    risk_free_rate: float,
    returns: Any,
    asset_names: Sequence[str],
) -> np.ndarray:
    """按后端名分派，返回与 ``expected_returns`` 同序的权重。"""
    if backend == 'pypfopt':
        return _pypfopt_weights(
            expected_returns, covariance, method=method, lower=lower,
            upper=upper, industry=industry, risk_free_rate=risk_free_rate)
    if backend == 'riskfolio':
        return _riskfolio_weights(
            expected_returns, covariance, method=method, risk_free_rate=risk_free_rate,
            returns=returns, asset_names=asset_names)
    raise PortfolioInputError(f'未知后端：{backend!r}')


def _pypfopt_weights(
    expected_returns: np.ndarray,
    covariance: np.ndarray,
    *,
    method: str,
    lower: float,
    upper: float,
    industry: Sequence[tuple[np.ndarray, float]],
    risk_free_rate: float,
) -> np.ndarray:
    try:
        from pypfopt import EfficientFrontier
    except ImportError as exc:
        raise BackendUnavailableError(
            '未安装 PyPortfolioOpt，backend=pypfopt 不可用；请改用 backend=native') from exc
    if method == 'risk_parity':
        raise BackendUnavailableError(
            'PyPortfolioOpt 适配未覆盖风险平价；请改用 backend=native',
            code='backend_method_unsupported')
    frontier = EfficientFrontier(
        np.asarray(expected_returns, dtype=float),
        np.asarray(covariance, dtype=float),
        weight_bounds=(float(lower), float(upper)),
    )
    for indices, cap in industry:
        frontier.add_constraint(
            lambda w, idx=indices, limit=cap: float(np.sum(w[idx])) <= limit)
    if method == 'max_sharpe':
        frontier.max_sharpe(risk_free_rate=float(risk_free_rate))
    else:
        frontier.min_volatility()
    return np.asarray(frontier.weights, dtype=float)


def _riskfolio_weights(
    expected_returns: np.ndarray,
    covariance: np.ndarray,
    *,
    method: str,
    risk_free_rate: float,
    returns: Any,
    asset_names: Sequence[str],
) -> np.ndarray:
    try:
        import riskfolio as rp
    except ImportError as exc:
        raise BackendUnavailableError(
            '未安装 Riskfolio-Lib，backend=riskfolio 不可用；请改用 backend=native') from exc
    if method == 'risk_parity':
        raise BackendUnavailableError(
            'Riskfolio 适配未覆盖风险平价；请改用 backend=native',
            code='backend_method_unsupported')
    if returns is None:
        raise RequiresDataError(
            'riskfolio 后端需要收益矩阵以装配 Portfolio（requires_data）')
    import pandas as pd

    names = list(asset_names)
    frame = pd.DataFrame(np.asarray(returns, dtype=float), columns=names)
    portfolio = rp.Portfolio(returns=frame)
    portfolio.mu = pd.DataFrame(
        np.asarray(expected_returns, dtype=float).reshape(-1, 1), index=names)
    portfolio.cov = pd.DataFrame(
        np.asarray(covariance, dtype=float), index=names, columns=names)
    objective = 'Sharpe' if method == 'max_sharpe' else 'MinRisk'
    weights = portfolio.optimization(
        model='Classic', rm='MV', obj=objective,
        rf=float(risk_free_rate), l=0, hist=True)
    ordered = weights.loc[names]
    return np.asarray(ordered.iloc[:, 0], dtype=float)
