#!/usr/bin/env python3

"""``clean_set`` 语义的日期归一化（纯函数）。

从 ``src.data.quality.clean_set``（门面）拆出的实现，**刻意**与
``src.utils.dates.as_date`` 不同：整数按 ``date.fromordinal`` 解释，
不接受 ``YYYY/MM/DD``。门面保留同名 ``_as_date`` 薄壳转发到本函数，
以保证 ``tests/test_date_contract.py`` 锁定的 19 份 ``_as_date``
文件集合与数量不变。
"""

from __future__ import annotations

import contextlib
from datetime import date, datetime
from typing import Any


def as_date_ordinal(value: Any) -> date:
    """把 str/date/datetime/ordinal 统一成 ``date``。"""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        return date.fromordinal(value)
    text = str(value).strip()
    for fmt in ('%Y-%m-%d', '%Y%m%d'):
        with contextlib.suppress(ValueError):
            return datetime.strptime(text[:10] if '-' in text else text, fmt).date()
    raise ValueError(f'无法解析日期: {value!r}')
