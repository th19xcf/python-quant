"""SW2021 行业 PIT 维表接入：为因子面板补 ``ind_code`` 列。

数据源唯一：``data/local_store/meta/industry_pit/industry_pit_sw.parquet``
（申万 SW2021 区间表，口径 ``in_date ≤ t ≤ out_date``，``out_date`` 为空视为
仍在该区间内）。与 ``tools/l3_ep_panel.py`` 的行业中性同口径：按区间 as-of 取
``industry_l1``；行业缺失的行记空，不插值、不用 0 顶替，也不回退到全市场去均值。
"""

from __future__ import annotations

from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[3]
PIT_RELATIVE = (Path('data') / 'local_store' / 'meta' / 'industry_pit'
                / 'industry_pit_sw.parquet')
INDUSTRY_COLUMN = 'ind_code'
SOURCE_COLUMN = 'industry_l1'


class IndustryTableError(ValueError):
    """行业 PIT 维表缺失或缺列，无法按冻结口径做行业中性。"""


def load_industry_pit(path: str | Path | None = None) -> pl.DataFrame:
    """读取 SW2021 行业 PIT 区间表并按 ``(ts_code, in_date)`` 升序。"""
    target = Path(path) if path is not None else ROOT / PIT_RELATIVE
    if not target.exists():
        raise IndustryTableError(f'行业 PIT 表不存在：{target}')
    frame = pl.read_parquet(
        target, columns=['ts_code', 'in_date', 'out_date', SOURCE_COLUMN])
    return frame.with_columns(
        pl.col('in_date').cast(pl.Date), pl.col('out_date').cast(pl.Date),
    ).sort(['ts_code', 'in_date'])


def attach_industry(panel: pl.DataFrame, industry: pl.DataFrame | None = None, *,
                    column: str = INDUSTRY_COLUMN) -> pl.DataFrame:
    """按区间把 ``industry_l1`` 落成 ``ind_code``，行序与行数保持不变。"""
    if not isinstance(panel, pl.DataFrame) or panel.height == 0:
        raise IndustryTableError('panel 必须是非空 polars.DataFrame')
    missing = {'ts_code', 'date'} - set(panel.columns)
    if missing:
        raise IndustryTableError(f'panel 缺列：{sorted(missing)}')
    table = load_industry_pit() if industry is None else industry
    base = panel.drop(column) if column in panel.columns else panel
    base = (base.with_columns(pl.col('date').cast(pl.Date))
            .with_row_index('_industry_row')
            .sort(['ts_code', 'date']))
    merged = base.join_asof(
        table.select(['ts_code', 'in_date', 'out_date', SOURCE_COLUMN]),
        left_on='date', right_on='in_date', by='ts_code', strategy='backward',
    )
    valid = pl.col('out_date').is_null() | (pl.col('out_date') >= pl.col('date'))
    merged = merged.with_columns(
        pl.when(valid).then(pl.col(SOURCE_COLUMN)).otherwise(None).alias(column)
    ).drop(['in_date', 'out_date', SOURCE_COLUMN])
    return merged.sort('_industry_row').drop('_industry_row')


__all__ = [
    'INDUSTRY_COLUMN',
    'IndustryTableError',
    'PIT_RELATIVE',
    'SOURCE_COLUMN',
    'attach_industry',
    'load_industry_pit',
]
