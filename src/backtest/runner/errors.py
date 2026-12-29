"""回测执行层的错误类型：规格错误一律显式抛出，不静默忽略。

``SpecError`` 的定义已下沉到共享层 ``src.utils.exceptions``，本模块只做重导出，
既有 ``from src.backtest.runner.errors import SpecError`` 写法与异常类身份不变。
"""

from src.utils.exceptions import SpecError

__all__ = ['SpecError']
