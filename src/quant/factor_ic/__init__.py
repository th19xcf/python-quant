"""因子分层与 IC 链（``src.quant.factor_ic``）。

对外主入口 :func:`analyze_factor_ic`：宽表/长表因子 + 收益 → 逐日 IC/RankIC、
ICIR、分位分层组合与多空净值。缺数据抛 :class:`RequiresDataError`（CLI 退出码 3）。

本链非判决口径；判决口径见 ``src/alpha/evaluation/``，基准 8.4781%/195 期。
"""

from __future__ import annotations

from .ic import daily_ic, summarize_ic
from .layers import LayerPortfolios, build_layer_portfolios, summarize_layers
from .panels import (
    FACTOR_COL,
    RET_COL,
    RETURN_MODES,
    RequiresDataError,
    forward_return_wide,
    read_table,
    to_long_panel,
    to_wide_panel,
    wide_panel,
)
from .pipeline import (
    CALIBER_NOTE,
    FactorICConfig,
    FactorICResult,
    analyze_factor_ic,
)

__all__ = [
    'CALIBER_NOTE',
    'FACTOR_COL',
    'RETURN_MODES',
    'RET_COL',
    'FactorICConfig',
    'FactorICResult',
    'LayerPortfolios',
    'RequiresDataError',
    'analyze_factor_ic',
    'build_layer_portfolios',
    'daily_ic',
    'forward_return_wide',
    'read_table',
    'summarize_ic',
    'summarize_layers',
    'to_long_panel',
    'to_wide_panel',
    'wide_panel',
]
