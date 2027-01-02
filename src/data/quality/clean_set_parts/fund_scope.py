#!/usr/bin/env python3

"""基金分红 pending 开关范围（纯函数层）：取值校验与 ETF 名单降级。

从 ``src.data.quality.clean_set``（门面）拆出。名单的读取/缓存/远程刷新仍留在
门面，本模块只做与 IO 无关的取值归一与降级判定。
"""

from __future__ import annotations

from loguru import logger

#: 基金分红复权 pending 的开关范围：``none`` 保持现状（strict 剔除全部基金）；
#: ``etf`` 只放开 ``fund_basic.fund_type='ETF'`` 的基金；``all`` 放开全部基金。
#: 默认 ``etf``。``etf`` 的名单优先读本地缓存，缓存缺失或过期才连远程库刷新，
#: 刷新失败沿用旧缓存，两者都没有时降级为 ``none``（宁严不宽）。
FUND_DIVIDEND_PENDING_SCOPES: tuple[str, ...] = ('all', 'etf', 'none')
FUND_DIVIDEND_PENDING_SCOPE_ENV = 'QUANT_CLOSE_FUND_DIVIDEND_PENDING_SCOPE'
#: 旧的布尔开关环境变量，保留兼容：真值映射 all，假值映射 none。
FUND_DIVIDEND_PENDING_ENV = 'QUANT_CLOSE_FUND_DIVIDEND_PENDING'
_TRUTHY = frozenset({'1', 'true', 'yes', 'on'})


def _normalize_scope(value: str | None, *, strict: bool = True) -> str | None:
    """校验范围取值；``strict=False`` 用于环境变量，非法值告警后忽略。"""
    if value is None:
        return None
    text = str(value).strip().lower()
    if text in FUND_DIVIDEND_PENDING_SCOPES:
        return text
    if strict:
        raise ValueError(
            f'未知基金 pending 开关范围: {value!r}，'
            f'应为 {FUND_DIVIDEND_PENDING_SCOPES}')
    logger.warning(
        f'[clean_set] 忽略未知的 {FUND_DIVIDEND_PENDING_SCOPE_ENV} 取值: {value!r}')
    return None


def _apply_scope_with_etf_codes(
    scope: str, etf_codes: set[str] | None
) -> str:
    """``etf`` 范围缺少 ETF 名单时降级为 ``none``（宁严不宽）。"""
    if scope == 'etf' and not etf_codes:
        logger.warning('[clean_set] etf 范围缺少 fund_basic ETF 名单，降级为 none')
        return 'none'
    return scope
