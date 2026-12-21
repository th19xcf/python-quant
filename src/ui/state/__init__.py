"""UI 跨页状态包：只导出纯 Python 状态对象，不在此引入 Qt。"""

from src.ui.state.app_state import (
    DEFAULT_BENCHMARK,
    EVENT_ALL,
    EVENT_BENCHMARK,
    EVENT_DATA_BASIS,
    EVENT_DRAFT,
    EVENT_STOCK,
    UNSET,
    AppState,
    DataBasis,
    StockRef,
    app_state,
)

__all__ = [
    'DEFAULT_BENCHMARK',
    'EVENT_ALL',
    'EVENT_BENCHMARK',
    'EVENT_DATA_BASIS',
    'EVENT_DRAFT',
    'EVENT_STOCK',
    'UNSET',
    'AppState',
    'DataBasis',
    'StockRef',
    'app_state',
]
