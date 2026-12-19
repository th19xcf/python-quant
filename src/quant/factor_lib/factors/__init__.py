#!/usr/bin/env python3

"""因子实现模块集合 —— 导入即完成登记（含不可用因子的台账登记）。"""

from __future__ import annotations

from src.quant.factor_lib.factors import (
    alpha101,
    alpha158,
    famafrench,
    gtja191,
    technical,
)

# ``technical_v2`` 已于 2026-12-19 下线（7 条幽灵登记，无任何消费方；
# 与 ``technical`` 的 BOLL/ATR/MA_GAP/MACD/VOL 是同一指标的不同口径，
# 保留会进 ``evaluate_all()`` 重复计算）。模块文件留作口径对照，
# 但不再导入登记；口径来源见 docs/技术指标口径归一影响清单_2026-11-21.md。


def load_all() -> int:
    """导入全部因子实现并登记不可用因子，返回可计算因子数量。"""
    gtja191.register_unavailable()
    famafrench.register_unavailable()
    from src.quant.factor_lib.registry import computable_specs

    return len(computable_specs())


__all__ = [
    'alpha101',
    'alpha158',
    'famafrench',
    'gtja191',
    'load_all',
    'technical',
]
