"""板块成分长表统一 schema（新浪 / 东财 / 通达信三路共用）。

三路数据源产出的成分表必须同列同型，差异只允许体现在取值上：

- ``sector_type``：``concept`` / ``region`` / ``style`` / ``index`` / ``unknown``；
- ``sector_id``：``<sector_type>:<sector_name>``，与 ``tools/fetch_sector_members.py``
  和 ``src/data/sources/tdx_blocks.py`` 的既有口径一致；
- ``market``：交易所后缀（``SH`` / ``SZ`` / ``BJ``），由 ``ts_code`` 后缀推导；
- ``raw_type`` / ``block_file``：仅通达信本地板块文件有分类码与来源文件名，
  其余两路写空（``None``），列本身仍然存在，保证三路可直接纵向拼接；
- ``in_date`` / ``out_date`` / ``snapshot_date``：单时点快照口径，源端无历史。
"""

from __future__ import annotations

from typing import Any

import polars as pl

#: 统一输出列（顺序即落盘列序）
SECTOR_MEMBER_COLUMNS: tuple[str, ...] = (
    'sector_type', 'sector_id', 'sector_name', 'ts_code', 'market',
    'raw_type', 'block_file', 'in_date', 'out_date', 'snapshot_date', 'source',
)

#: 统一输出 schema（三路共用，不得按源增减列）
SECTOR_MEMBER_SCHEMA: dict[str, Any] = {
    'sector_type': pl.String,
    'sector_id': pl.String,
    'sector_name': pl.String,
    'ts_code': pl.String,
    'market': pl.String,
    'raw_type': pl.Int32,
    'block_file': pl.String,
    'in_date': pl.Date,
    'out_date': pl.Date,
    'snapshot_date': pl.Date,
    'source': pl.String,
}

#: 成分行主键（板块身份 + 成分代码）
SECTOR_KEYS: tuple[str, str] = ('sector_id', 'ts_code')


def sector_id(sector_type: str, sector_name: str) -> str:
    """板块身份键：``<sector_type>:<sector_name>``。"""
    return f'{sector_type}:{sector_name}'


def market_of(ts_code: str | None) -> str | None:
    """由 ``ts_code`` 后缀取交易所标记；无后缀返回 ``None``（不猜）。"""
    if not ts_code or '.' not in ts_code:
        return None
    suffix = ts_code.rsplit('.', 1)[-1].upper()
    return suffix or None
