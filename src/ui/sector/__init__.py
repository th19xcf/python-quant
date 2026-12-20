"""行情页内部的行业 / 概念 / 地域三个板块页面。

页面类按需导入（PEP 562 模块 ``__getattr__``）：只读装配层
（``aggregate`` / ``assembly``）是纯 polars 代码，不应因为经过本包就拉起
Qt 依赖——无 Qt 运行库的离线环境仍可直接测聚合口径。
"""

from __future__ import annotations

from typing import Any

__all__ = [
    'TAB_LABELS',
    'ConceptSectorPage',
    'IndustrySectorPage',
    'MarketStackPage',
    'RegionSectorPage',
]

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    'TAB_LABELS': ('src.ui.sector.page', 'TAB_LABELS'),
    'ConceptSectorPage': ('src.ui.sector.concept_page', 'ConceptSectorPage'),
    'IndustrySectorPage': ('src.ui.sector.industry_page', 'IndustrySectorPage'),
    'MarketStackPage': ('src.ui.sector.page', 'MarketStackPage'),
    'RegionSectorPage': ('src.ui.sector.region_page', 'RegionSectorPage'),
}


def __getattr__(name: str) -> Any:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f'module {__name__!r} has no attribute {name!r}')
    import importlib

    module = importlib.import_module(target[0])
    value = getattr(module, target[1])
    globals()[name] = value
    return value
