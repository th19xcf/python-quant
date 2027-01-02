#!/usr/bin/env python3

"""准入判定的纯函数层：代码类型、1993 前排除、CodeInfo、疑似 ST 开关。

从 ``src.data.quality.clean_set``（门面）拆出；``EligibilityEngine`` 仍留在门面
（它持有日期索引与缓存），本模块只放不依赖 IO 的数据容器与谓词。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import TYPE_CHECKING, Literal

import numpy as np

from src.utils.code_converter import is_fund_code, is_index_code

if TYPE_CHECKING:
    from src.data.quality.clean_set import EligibilityEngine

#: 三档视图：``full`` 只要求当日有行情；``standard`` 再剔结构性缺陷与 ST；
#: ``strict`` 再要求当日因子可用并剔除权事件存疑。值被 ``clean_set`` 门面再导出。
ViewTier = Literal['full', 'standard', 'strict']
VIEWS: tuple[ViewTier, ...] = ('full', 'standard', 'strict')
VS_FULL_VIEWS: tuple[ViewTier, ...] = ('standard', 'strict')
DATA_TYPES: tuple[str, ...] = ('stock', 'index', 'fund')

#: 1991-1992 年拆细/送转比例未能外部确认的代码：1993-01-01 之前不参与
#: standard/strict（full 视图仅做数据检查，不受影响）。
PRE_1993_BREAK_CODES: frozenset[str] = frozenset({
    '600601.SH', '600651.SH', '600653.SH', '600654.SH',
    '600605.SH', '600606.SH', '600609.SH', '600616.SH', '600621.SH',
})
PRE_1993_BREAK_CUTOFF = date(1993, 1, 1)
_PRE_1993_BREAK_ORD = PRE_1993_BREAK_CUTOFF.toordinal()


def _pre_1993_break(info: CodeInfo, o: int) -> bool:
    """该标的是否落在“1993 年前拆细比例未确认”的排除区间。"""
    return info.ts_code in PRE_1993_BREAK_CODES and o < _PRE_1993_BREAK_ORD


def _code_type(ts_code: str) -> str:
    """按代码段推断类型；仅用于台账里没有类型字段的补充清单。"""
    if is_index_code(ts_code):
        return 'index'
    if is_fund_code(ts_code):
        return 'fund'
    return 'stock'


@dataclass
class CodeInfo:
    ts_code: str
    data_type: str
    rows: int
    start: date | None
    end: date | None
    market: str = ''
    start_ord: int | None = None
    end_ord: int | None = None
    gaps: int = 0
    invalid_ohlc: int = 0
    null_close: int = 0
    neg_values: int = 0
    dup_dates: int = 0
    meta_bad: bool = False
    quote_dates: np.ndarray = field(default_factory=lambda: np.array([], dtype=np.int64))
    factor_dates: np.ndarray = field(default_factory=lambda: np.array([], dtype=np.int64))
    factor_rows: int = 0
    factor_start: date | None = None
    factor_end: date | None = None
    factor_bad: int = 0
    factor_ratio_dev: float = 0.0
    structural: list[str] = field(default_factory=list)
    strict_static: list[str] = field(default_factory=list)
    stale_start: int | None = None
    factor_tail_start: int | None = None
    rights_start: int | None = None
    mismatch_start: int | None = None
    st_intervals: list[tuple[int, int]] = field(default_factory=list)
    st_coverage: tuple[int, int] | None = None
    suspected_st: bool = False
    date_excl_standard: set[int] = field(default_factory=set)
    date_excl_strict: set[int] = field(default_factory=set)
    date_suspended: set[int] = field(default_factory=set)


def include_suspected_check(engine: EligibilityEngine, info: CodeInfo) -> bool:
    return bool(engine.include_suspected_st and info.ts_code in engine.suspected_st)
