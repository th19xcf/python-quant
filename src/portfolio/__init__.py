"""组合优化工具（研究 / 组合构建，不接入主回测引擎）。

公开入口：

- :func:`optimize_portfolio` / :class:`PortfolioOptimizer`：最大 Sharpe、
  最小波动、风险平价，支持权重上下界、单票上限与可选行业上限；
- :func:`estimate_covariance` / :func:`sample_covariance` /
  :func:`ledoit_wolf_covariance`：协方差估计（含可选收缩）；
- :class:`RequiresDataError` 等异常：通过 ``code`` 区分缺数据与输入错误。

示例::

    from src.portfolio import optimize_portfolio

    result = optimize_portfolio(
        expected_returns, covariance, method='max_sharpe', max_weight=0.2)
    result.weights, result.volatility, result.diagnostics
"""

from src.portfolio.covariance import (
    TRADING_DAYS_PER_YEAR,
    CovarianceEstimate,
    condition_number,
    estimate_covariance,
    ledoit_wolf_covariance,
    ledoit_wolf_shrinkage,
    sample_covariance,
    stabilize_covariance,
    validate_covariance,
    validate_returns,
)
from src.portfolio.errors import (
    BackendUnavailableError,
    OptimizationFailedError,
    PortfolioError,
    PortfolioInputError,
    RequiresDataError,
)
from src.portfolio.optimizers import (
    BACKENDS,
    METHODS,
    OptimizationResult,
    PortfolioOptimizer,
    optimize_portfolio,
)

__all__ = [
    'BACKENDS',
    'METHODS',
    'TRADING_DAYS_PER_YEAR',
    'BackendUnavailableError',
    'CovarianceEstimate',
    'OptimizationFailedError',
    'OptimizationResult',
    'PortfolioError',
    'PortfolioInputError',
    'PortfolioOptimizer',
    'RequiresDataError',
    'condition_number',
    'estimate_covariance',
    'ledoit_wolf_covariance',
    'ledoit_wolf_shrinkage',
    'optimize_portfolio',
    'sample_covariance',
    'stabilize_covariance',
    'validate_covariance',
    'validate_returns',
]
