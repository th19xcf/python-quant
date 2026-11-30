#!/usr/bin/env python3

"""区间表「未结束」语义：显式布尔标记 + 结束日哨兵。

历史做法用 ``end_date = NULL`` 表示「仍未结束」，与「结束日未知/缺失」无法
区分，下游任何 ``is_null()`` 判断都可能把「仍存续」误读成「已结束」。现在
区间类表统一：

- 显式布尔列 ``is_open_ended``（表已有等价列时复用，如
  ``membership_intervals.out_date_known`` 的取反）；
- 未结束行的结束日写哨兵 :data:`OPEN_END_SENTINEL`（``9999-12-31``），
  且只允许白名单 :data:`OPEN_END_SENTINEL_WHITELIST` 内的值；
- 结束日不得为 NULL（写入契约与 L0 A9 均按 error 处理）。

读取方判断「某日仍在区间内」应使用 :func:`open_end_expr`：结束日为空或为
哨兵都视为未结束，避免 NULL→哨兵 转换后把开放区间误判为已结束。
"""

from __future__ import annotations

from datetime import date
from typing import Final

import polars as pl

#: 未结束区间的结束日哨兵值
OPEN_END_SENTINEL: Final[date] = date(9999, 12, 31)
#: 哨兵值白名单；出现白名单外的「未来日」按违规处理
OPEN_END_SENTINEL_WHITELIST: Final[frozenset[date]] = frozenset({OPEN_END_SENTINEL})
#: 默认显式标记列名
DEFAULT_OPEN_FLAG: Final[str] = 'is_open_ended'


def is_open_end_value(value: object) -> bool:
    """结束日取值是否表示「未结束」（NULL 或白名单哨兵）。"""
    return value is None or value in OPEN_END_SENTINEL_WHITELIST


def open_end_expr(end_col: str = 'end_date') -> pl.Expr:
    """Polars 表达式：``True`` 表示该行结束日未结束（NULL 或白名单哨兵）。"""
    return (pl.col(end_col).is_null()
            | pl.col(end_col).is_in(sorted(OPEN_END_SENTINEL_WHITELIST)))


def finalize_open_ends(
    frame: pl.DataFrame,
    end_col: str = 'end_date',
    flag_col: str | None = DEFAULT_OPEN_FLAG,
    *,
    open_mask: pl.Expr | None = None,
) -> pl.DataFrame:
    """把未结束行的 NULL 结束日替换成哨兵，并补齐显式布尔标记。

    ``open_mask`` 缺省为 ``end_col is null``；已有等价标记列的表（如
    ``out_date_known``）显式传入取反后的表达式，``flag_col`` 传 ``None``
    表示不新增重复列。未被 ``open_mask`` 命中的结束日保持原值。
    """
    mask = open_mask if open_mask is not None else pl.col(end_col).is_null()
    out = frame
    if flag_col is not None:
        out = out.with_columns(mask.alias(flag_col))
    return out.with_columns(
        pl.when(mask)
        .then(pl.lit(OPEN_END_SENTINEL, dtype=pl.Date))
        .otherwise(pl.col(end_col))
        .alias(end_col)
    )
