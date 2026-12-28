#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 无稳定 CLI 契约（内部计算 / 研究模块），只读运行；不纳入 mypy 与冒烟门禁
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""L3 组合逐期收益的唯一实现（分母＝期初组合市值）。

口径（唯一，不再有第二套）::

    r_t = 期末组合市值_t / 期初组合市值_t − 1

- 组合市值 = 持仓按价格盯市 + 现金；期内买入持有、不中途调仓，权重随价格
  自然漂移（``drift_weights``）；
- 引擎路径的期初/期末市值一律取「当日开盘成交后权益」，成本已随成交扣减，
  不再二次扣减；按逐期序列复利回算的净值必须与引擎净值一致（``assert_nav_matches``）。

不变量（违反即抛 ``PortfolioReturnError``，禁止把越界收益摊成 0%）::

1. 单期收益 ≥ −100%（全损可以，跌破 −100% 说明分母口径错了）；
2. 权重逐项 ∈ [0,1]，Σw ≤ 1（现金权重 = 1 − Σw，显式给现金时 Σw = 1）；
3. 复利回算净值与引擎净值相对误差 < 1e-9。
"""

from __future__ import annotations

import math
from typing import Any, Iterable, Mapping

WEIGHT_SUM_TOL = 1e-9
RETURN_LOWER_BOUND = -1.0
NAV_MATCH_TOL = 1e-9


class PortfolioReturnError(ValueError):
    """组合收益口径被违反（越界收益、权重和错、回算净值对不上）。"""


def check_weights(
    weights: Mapping[str, float],
    *,
    require_full: bool = False,
    allow_leverage: bool = False,
    label: str = '',
) -> float:
    """校验权重并返回 Σw；现金权重由调用方以 1 − Σw 表示。"""
    total = 0.0
    for code, value in weights.items():
        number = float(value)
        if not math.isfinite(number):
            raise PortfolioReturnError(f'{label} {code}: 权重非有限值 {value!r}')
        if number < 0.0 and not allow_leverage:
            raise PortfolioReturnError(f'{label} {code}: 权重为负 {number!r}')
        total += number
    if allow_leverage:
        return total
    if total > 1.0 + WEIGHT_SUM_TOL:
        raise PortfolioReturnError(
            f'{label}: 权重和 {total!r} 超过 1（现金权重为负）')
    if require_full and abs(total - 1.0) > WEIGHT_SUM_TOL:
        raise PortfolioReturnError(
            f'{label}: 权重和 {total!r} 不等于 1（含现金权重）')
    return total


def period_return(
    begin_value: float, end_value: float, *, label: str = '',
) -> float:
    """单期收益 = 期末市值 ÷ 期初市值 − 1；越界直接抛错。"""
    begin = float(begin_value)
    end = float(end_value)
    if not math.isfinite(begin) or begin <= 0.0:
        raise PortfolioReturnError(f'{label}: 期初市值必须为正有限值，实际 {begin!r}')
    if not math.isfinite(end) or end < 0.0:
        raise PortfolioReturnError(f'{label}: 期末市值必须为非负有限值，实际 {end!r}')
    value = end / begin - 1.0
    if value < RETURN_LOWER_BOUND - WEIGHT_SUM_TOL:
        raise PortfolioReturnError(
            f'{label}: 单期收益 {value!r} 跌破 −100%，分母口径错误，禁止摊成 0%')
    return value


def period_gross_return(
    weights: Mapping[str, float],
    price_returns: Mapping[str, float],
    *,
    require_full: bool = False,
    allow_leverage: bool = False,
    label: str = '',
) -> float:
    """期内买入持有的毛收益 = Σ w·r（权重为期初权重，期内不调仓）。"""
    check_weights(weights, require_full=require_full,
                  allow_leverage=allow_leverage, label=label)
    total = 0.0
    for code, weight in weights.items():
        number = float(weight)
        if number == 0.0:
            continue
        ret = float(price_returns.get(code, 0.0))
        if not math.isfinite(ret):
            raise PortfolioReturnError(f'{label} {code}: 区间收益非有限值 {ret!r}')
        total += number * ret
    if total < RETURN_LOWER_BOUND - WEIGHT_SUM_TOL:
        raise PortfolioReturnError(
            f'{label}: 毛收益 {total!r} 跌破 −100%，价格或权重口径错误')
    return total


def drift_weights(
    weights: Mapping[str, float],
    price_returns: Mapping[str, float],
    *,
    require_full: bool = False,
    allow_leverage: bool = False,
    label: str = '',
) -> dict[str, float]:
    """期内权重随价格漂移：w_i(1+r_i) / (1+Σw·r)，舍去归零项。"""
    gross = period_gross_return(
        weights, price_returns, require_full=require_full,
        allow_leverage=allow_leverage, label=label)
    scale = 1.0 + gross
    out: dict[str, float] = {}
    for code, weight in weights.items():
        number = float(weight)
        if number <= 1e-12:
            continue
        out[code] = number * (1.0 + float(price_returns.get(code, 0.0))) / scale
    return out


def compound(returns: Iterable[float]) -> float:
    """Π(1+r)；单期越界即抛错，不做任何截断或兜底。"""
    product = 1.0
    for index, value in enumerate(returns):
        number = float(value)
        if not math.isfinite(number):
            raise PortfolioReturnError(f'第 {index} 期收益非有限值 {value!r}')
        if number < RETURN_LOWER_BOUND - WEIGHT_SUM_TOL:
            raise PortfolioReturnError(
                f'第 {index} 期收益 {number!r} 跌破 −100%，禁止复利')
        product *= 1.0 + number
    return product


def assert_nav_matches(
    returns: Iterable[float],
    engine_equity: float,
    begin_equity: float,
    *,
    tol: float = NAV_MATCH_TOL,
    label: str = '',
) -> float:
    """逐期序列复利回算净值 vs 引擎净值；相对误差超容差即抛错。"""
    begin = float(begin_equity)
    engine = float(engine_equity)
    if not math.isfinite(begin) or begin <= 0.0:
        raise PortfolioReturnError(f'{label}: 期初权益必须为正，实际 {begin!r}')
    if not math.isfinite(engine) or engine <= 0.0:
        raise PortfolioReturnError(f'{label}: 引擎净值必须为正，实际 {engine!r}')
    rebuilt = begin * compound(returns)
    diff = abs(rebuilt - engine)
    scale = max(abs(engine), abs(begin), 1.0)
    if diff > tol * scale:
        raise PortfolioReturnError(
            f'{label}: 逐期复利净值 {rebuilt!r} 与引擎净值 {engine!r} '
            f'相对误差 {diff / scale!r} 超过 {tol!r}；分母或成本归属口径不一致')
    return rebuilt


__all__ = [
    'NAV_MATCH_TOL',
    'PortfolioReturnError',
    'assert_nav_matches',
    'check_weights',
    'compound',
    'drift_weights',
    'period_gross_return',
    'period_return',
]
