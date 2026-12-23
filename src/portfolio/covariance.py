"""协方差估计与数值稳定化：样本协方差、Ledoit-Wolf 收缩、特征值截断。

设计边界：

- 只做估计与矩阵校验，不读文件、不猜缺失值；含 NaN / inf 或样本不足时
  直接抛 ``requires_data`` / ``invalid_input``；
- Ledoit-Wolf 采用 2004 年单因子收缩形式（向 ``mu * I`` 收缩），收缩强度
  落在 ``[0, 1]`` 并随估计结果返回，便于诊断；
- 年化只做常数缩放（默认 252 个交易日），不改变相关性结构。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import numpy as np

from src.portfolio.errors import PortfolioInputError, RequiresDataError

TRADING_DAYS_PER_YEAR = 252
_COVARIANCE_METHODS = ('sample', 'ledoit_wolf')
_EPS = 1e-15


@dataclass(frozen=True)
class CovarianceEstimate:
    """协方差估计结果与诊断字段。"""

    covariance: np.ndarray
    method: str
    shrinkage: float | None
    n_observations: int
    n_assets: int
    annualized: bool


def symmetrize(matrix: Any) -> np.ndarray:
    """把方阵对称化，消除浮点误差带来的非对称。"""
    array = np.asarray(matrix, dtype=float)
    return (array + array.T) / 2.0


def validate_returns(returns: Any) -> np.ndarray:
    """校验收益矩阵为形如 ``(T, N)`` 的有限浮点数组。

    一维输入按单资产 ``(T, 1)`` 处理；空输入、行数不足或非有限值均报错，
    不做插值或填零。
    """
    try:
        data = np.asarray(returns, dtype=float)
    except (TypeError, ValueError) as exc:
        raise PortfolioInputError(f'收益矩阵无法转为浮点数组：{exc}') from exc
    if data.size == 0:
        raise RequiresDataError('收益矩阵为空，无法估计协方差（requires_data）')
    if data.ndim == 1:
        data = data.reshape(-1, 1)
    if data.ndim != 2:
        raise PortfolioInputError(f'收益矩阵须为二维 (T, N)，实际形状 {data.shape}')
    if data.shape[0] < 2:
        raise RequiresDataError(
            f'收益矩阵观测数不足：{data.shape[0]} 行，至少需要 2 行（requires_data）')
    if data.shape[1] < 1:
        raise RequiresDataError('收益矩阵没有资产列（requires_data）')
    if not np.all(np.isfinite(data)):
        raise PortfolioInputError('收益矩阵含 NaN / inf，无法估计协方差')
    return data


def validate_covariance(covariance: Any, n_assets: int | None = None) -> np.ndarray:
    """校验外部直接输入的协方差矩阵（方阵、有限、对称化）。"""
    try:
        matrix = np.asarray(covariance, dtype=float)
    except (TypeError, ValueError) as exc:
        raise PortfolioInputError(f'协方差矩阵无法转为浮点数组：{exc}') from exc
    if matrix.size == 0:
        raise RequiresDataError('协方差矩阵为空（requires_data）')
    if matrix.ndim != 2 or matrix.shape[0] != matrix.shape[1]:
        raise PortfolioInputError(f'协方差矩阵须为方阵，实际形状 {matrix.shape}')
    if n_assets is not None and matrix.shape[0] != n_assets:
        raise PortfolioInputError(
            f'协方差矩阵维度 {matrix.shape[0]} 与预期收益维度 {n_assets} 不一致')
    if not np.all(np.isfinite(matrix)):
        raise PortfolioInputError('协方差矩阵含 NaN / inf')
    return symmetrize(matrix)


def sample_covariance(
    returns: Any,
    *,
    annualize: bool = True,
    periods_per_year: int = TRADING_DAYS_PER_YEAR,
) -> np.ndarray:
    """样本协方差（``ddof=1``），可选择按周期年化。"""
    data = validate_returns(returns)
    _validate_periods(periods_per_year)
    covariance = np.atleast_2d(np.cov(data, rowvar=False, ddof=1))
    if annualize:
        covariance = covariance * float(periods_per_year)
    return symmetrize(covariance)


def ledoit_wolf_shrinkage(
    returns: Any,
    *,
    annualize: bool = True,
    periods_per_year: int = TRADING_DAYS_PER_YEAR,
) -> tuple[np.ndarray, float]:
    """Ledoit-Wolf 收缩协方差与收缩强度。

    返回 ``(covariance, shrinkage)``；``shrinkage=0`` 表示退化为样本协方差，
    ``1`` 表示完全收缩到 ``mu * I``。
    """
    data = validate_returns(returns)
    _validate_periods(periods_per_year)
    n_observations, n_assets = data.shape
    centered = data - data.mean(axis=0)
    sample = centered.T @ centered / n_observations
    mean_variance = float(np.trace(sample)) / n_assets
    target = mean_variance * np.eye(n_assets)
    delta = float(np.sum((sample - target) ** 2)) / n_assets
    if delta <= _EPS:
        shrinkage = 0.0
    else:
        # 闭式：Σ_t‖x_t x_t' − S‖²_F = Σ_t‖x_t‖⁴ − T‖S‖²_F，其中
        # Σ_t⟨x_t x_t', S⟩ = (1/T)‖Σ_t x_t x_t'‖²_F = T‖S‖²_F。
        # 与逐行外积循环数学等价，省掉 T 次 n×n 外积与差平方。
        row_norms = np.einsum('ij,ij->i', centered, centered)
        beta = float(np.sum(row_norms ** 2)
                     - n_observations * float(np.sum(sample ** 2)))
        beta = beta / (n_observations * n_observations) / n_assets
        shrinkage = float(np.clip(beta / delta, 0.0, 1.0))
    shrunk = (1.0 - shrinkage) * sample + shrinkage * target
    if annualize:
        shrunk = shrunk * float(periods_per_year)
    return symmetrize(shrunk), shrinkage


def ledoit_wolf_covariance(
    returns: Any,
    *,
    annualize: bool = True,
    periods_per_year: int = TRADING_DAYS_PER_YEAR,
) -> tuple[np.ndarray, float]:
    """``ledoit_wolf_shrinkage`` 的别名，强调返回的是协方差矩阵。"""
    return ledoit_wolf_shrinkage(
        returns, annualize=annualize, periods_per_year=periods_per_year)


def estimate_covariance(
    returns: Any,
    *,
    method: str = 'sample',
    annualize: bool = True,
    periods_per_year: int = TRADING_DAYS_PER_YEAR,
) -> CovarianceEstimate:
    """按 ``method`` 估计协方差，并返回收缩强度等诊断字段。"""
    data = validate_returns(returns)
    _validate_periods(periods_per_year)
    if method == 'sample':
        covariance = sample_covariance(
            data, annualize=annualize, periods_per_year=periods_per_year)
        shrinkage: float | None = None
    elif method == 'ledoit_wolf':
        covariance, shrinkage = ledoit_wolf_shrinkage(
            data, annualize=annualize, periods_per_year=periods_per_year)
    else:
        raise PortfolioInputError(
            f'未知协方差估计方法：{method!r}，可选 {", ".join(_COVARIANCE_METHODS)}')
    return CovarianceEstimate(
        covariance=covariance,
        method=method,
        shrinkage=shrinkage,
        n_observations=int(data.shape[0]),
        n_assets=int(data.shape[1]),
        annualized=bool(annualize),
    )


def stabilize_covariance(
    covariance: Any,
    *,
    floor_ratio: float = 1e-8,
) -> tuple[np.ndarray, bool]:
    """对称化并在出现负特征值时做特征值截断。

    返回 ``(matrix, regularized)``；仅当存在显著负特征值时才调整，并在
    诊断里标注 ``regularized=True``，避免把数值病态当成正常输入。
    """
    matrix = symmetrize(covariance)
    eigenvalues, eigenvectors = np.linalg.eigh(matrix)
    smallest = float(np.min(eigenvalues))
    if smallest >= 0.0:
        return matrix, False
    scale = max(float(np.max(np.abs(eigenvalues))), 1.0)
    floor = float(floor_ratio) * scale
    clipped = np.clip(eigenvalues, floor, None)
    stabilized = (eigenvectors * clipped) @ eigenvectors.T
    return symmetrize(stabilized), True


def condition_number(covariance: Any) -> float:
    """协方差条件数；半正定奇异矩阵返回 ``inf``。"""
    eigenvalues = np.linalg.eigvalsh(symmetrize(covariance))
    smallest = float(np.min(eigenvalues))
    largest = float(np.max(eigenvalues))
    if smallest <= 0.0:
        return float('inf')
    return largest / smallest


def _validate_periods(periods_per_year: int) -> None:
    if periods_per_year <= 0:
        raise PortfolioInputError(
            f'年化周期数必须为正整数，实际 {periods_per_year}')
