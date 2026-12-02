"""2015–2017 估值空段补丁读取与合并（``bp`` / ``dp`` → ``pb`` / ``dv_ratio``）。

``valuation_daily.parquet`` 的 ``pb`` 与 ``dv_ratio`` 在 2015-01-05 ~ 2017-12-29
整段为空（1,948,774 行，100%），这是源端写入策略造成的缺口，不是「没有数据」。
补丁 ``valuation_pre2018_patch.parquet`` 用 ``total_equity / total_mv`` 与分红
PIT 回算给出同段同键的 ``bp`` / ``dp``（``bp`` 缺失 6.3%，其余有值）。

本模块只读补丁、不动主表：消费侧按「主表为空才用补丁」合并，2018-01-01 起
主表有值、补丁无对应行，因此该日之后逐值不变。补丁缺失或整段拿不到值时，
调用方会记录明确告警，不得把空值当 0，也不得在 groupby 中静默丢掉。
"""
from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Iterable, Sequence

import polars as pl
from loguru import logger

from src.data.financials.store import financials_dir

#: 补丁只覆盖这段之前；此日及以后一律以主表为准（保证逐值不变）
PATCH_END = date(2017, 12, 31)
#: 空段起点（实测首日），用于日志与断言，不参与过滤
EMPTY_SEGMENT = (date(2015, 1, 5), date(2017, 12, 29))
#: 补丁对外统一列（bp 为补丁原列，pb / dv_ratio 为折算结果）
PATCH_SCHEMA = {
    'ts_code': pl.Utf8,
    'trade_date': pl.Date,
    'pb': pl.Float64,
    'dv_ratio': pl.Float64,
    'bp': pl.Float64,
}


def patch_path(store_root: Path | str | None = None) -> Path:
    """补丁文件路径（``<store_root>/meta/financials/valuation_pre2018_patch.parquet``）。"""
    return financials_dir(store_root) / 'valuation_pre2018_patch.parquet'


def load_pre2018_patch(store_root=None, *, start: date | None = None,
                       end: date | None = None) -> pl.DataFrame:
    """读取 2018 年前的 ``bp`` / ``dp`` 补丁，折算成 ``pb`` / ``dv_ratio`` / ``bp``。

    Args:
        store_root: 本地列存根目录，``None`` 表示按配置解析。
        start / end: 需要的日期区间；``end`` 会被截到 :data:`PATCH_END`。
    Returns:
        列 ``ts_code / trade_date / pb / dv_ratio / bp``；补丁不存在或为空时返回
        同 schema 空帧（调用方据此跳过回退并打告警，不静默补 0）。
    """
    path = patch_path(store_root)
    if not path.exists():
        logger.warning('2018 年前估值补丁不存在：{}；2015–2017 的 pb/dv_ratio 保持为空', path)
        return pl.DataFrame(schema=PATCH_SCHEMA)

    hi = PATCH_END if end is None else min(end, PATCH_END)
    lo = start if start is not None else date(2000, 1, 1)
    frame = (
        pl.scan_parquet(path)
        .select('ts_code', 'trade_date',
                pl.col('bp').cast(pl.Float64),
                pl.col('dp').cast(pl.Float64))
        .filter(pl.col('trade_date') >= lo, pl.col('trade_date') <= hi)
        .collect()
    )
    if frame.is_empty():
        return pl.DataFrame(schema=PATCH_SCHEMA)
    return frame.with_columns(
        pl.when(pl.col('bp') > 0).then(1.0 / pl.col('bp')).otherwise(None).alias('pb'),
        pl.col('dp').cast(pl.Float64).alias('dv_ratio'),
    ).select(list(PATCH_SCHEMA))


def merge_patch(frame: pl.DataFrame, patch: pl.DataFrame,
                columns: Sequence[str] = ('pb', 'dv_ratio'),
                date_col: str = 'trade_date') -> pl.DataFrame:
    """把补丁并入估值帧：**只填空值**，主表已有值一律不覆盖。

    Args:
        frame: 主表帧（至少含 ``ts_code`` 与 ``date_col``）。
        patch: :func:`load_pre2018_patch` 的返回（键为 ``trade_date``）。
        columns: 需要回退的列，按列名与补丁同名列对齐。
        date_col: ``frame`` 的日期列名。
    Returns:
        回填后的新帧；补丁为空时原样返回。
    """
    if frame.is_empty() or patch.is_empty():
        return frame
    names = [c for c in columns if c in patch.columns and c in frame.columns]
    if not names:
        return frame
    before = {c: int(frame[c].is_null().sum()) for c in names}
    right = patch.select(['ts_code', 'trade_date', *names]).rename(
        {'trade_date': date_col, **{c: f'__{c}' for c in names}})
    out = frame.join(right, on=['ts_code', date_col], how='left')
    out = out.with_columns([
        pl.when(pl.col(c).is_null()).then(pl.col(f'__{c}')).otherwise(pl.col(c)).alias(c)
        for c in names
    ]).drop([f'__{c}' for c in names])
    after = {c: int(out[c].is_null().sum()) for c in names}
    filled = {c: before[c] - after[c] for c in names}
    logger.info('2018 年前估值补丁回填：{}；仍为空 {}', filled, after)
    return out


def coverage_gap(frame: pl.DataFrame, columns: Iterable[str] = ('pb', 'dv_ratio'),
                 date_col: str = 'trade_date') -> dict[str, int]:
    """统计 2015–2017 空段内仍为空的个数，供调用方决定「标注不可用」还是报错。"""
    lo, hi = EMPTY_SEGMENT
    seg = frame.filter((pl.col(date_col) >= lo) & (pl.col(date_col) <= hi))
    return {c: int(seg[c].is_null().sum()) for c in columns if c in seg.columns}
