#!/usr/bin/env python3

"""实盘建议层的可交易性过滤适配器（默认开启）。

只做两件事：把当日候选代码与成交额交给 :class:`src.risk.tradability.TradabilityFilter`，
并缓存同一交易日的重复调用。过滤口径、数据表与开关全部在核心模块，
本层不复制任何判定逻辑。

缓存键必须覆盖所有影响结果的数据：交易日、股票池、调用方传入的成交额/换手，
以及核心模块所读数据文件的版本签名。少任何一项都会让「键相同、数据不同」的
两次调用互相串结果（例如同日换了成交额，却命中上一批成交额算出的剔除名单）。
"""

from __future__ import annotations

from datetime import date
from typing import Any, Mapping

from src.advice.config import TradabilityFilterConfig
from src.risk.tradability import TradabilityFilter, TradabilityResult


def _scalar(value: float) -> float | str:
    """把单个数值规范成可哈希标量；NaN 不等于自身，记 ``'nan'`` 以免每次未命中。"""
    number = float(value)
    return number if number == number else 'nan'


def _value_key(universe: frozenset[str], values: Mapping[str, float] | None) -> tuple:
    """把按代码的映射压成缓存键片段，只保留参与判定的代码。"""
    if not values:
        return ()
    pairs = [(str(code), _scalar(value))
             for code, value in values.items()
             if code in universe and value is not None]
    return tuple(sorted(pairs))


class TradabilityLayer:
    def __init__(self, config: TradabilityFilterConfig, store_root: Any) -> None:
        self._filter = TradabilityFilter(config, store_root)
        self._cache: dict[tuple, TradabilityResult] = {}
        self._version: tuple = ()

    def status_for(self, day: date, codes: list[str],
                   amount: Mapping[str, float] | None = None,
                   turnover: Mapping[str, float] | None = None) -> TradabilityResult:
        universe = frozenset(str(code) for code in codes)
        version = self._filter.data_version(day) if self._filter.enabled else ()
        if version != self._version:
            # 底层表被替换：本层结果与核心模块已装载的表缓存一并作废
            self._filter.reset_data_cache()
            self._cache.clear()
            self._version = version
        key = (day, universe, _value_key(universe, amount),
               _value_key(universe, turnover))
        if key not in self._cache:
            self._cache[key] = self._filter.filter_day(
                day, universe, amount=amount, turnover=turnover)
        return self._cache[key]
