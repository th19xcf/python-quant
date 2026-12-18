"""组合优化模块的异常类型与稳定错误码。

工具层与调用方通过 ``code`` 判定失败原因，不依赖异常文案：

- ``requires_data``：缺少收益矩阵 / 协方差 / 预期收益，或样本数不足；
- ``invalid_input``：维度、数值、约束本身不合法；
- ``backend_unavailable``：请求的可选第三方后端未安装；
- ``backend_method_unsupported``：后端已安装但未适配该方法；
- ``optimization_failed``：数值求解未收敛或约束不可行。
"""

from __future__ import annotations


class PortfolioError(ValueError):
    """组合优化模块的基类异常。"""

    code = 'portfolio_error'

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message)
        if code is not None:
            self.code = code


class PortfolioInputError(PortfolioError):
    """输入维度、数值或约束不合法。"""

    code = 'invalid_input'


class RequiresDataError(PortfolioInputError):
    """缺少构建组合所需的数据，调用方应补齐输入而不是使用伪造值。"""

    code = 'requires_data'


class BackendUnavailableError(PortfolioError):
    """请求的可选第三方后端不可用。"""

    code = 'backend_unavailable'


class OptimizationFailedError(PortfolioError):
    """数值求解失败或约束不可行。"""

    code = 'optimization_failed'
