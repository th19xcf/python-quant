#!/usr/bin/env python3
# [LEGACY] P2-1 登记：内部因子面板模块，无命令行入口，不单独对外提供入口。
"""L3 EP（盈利收益率）面板桥接：财务 PIT 面板 → 冻结 ``frames`` 注入。

职责边界：

- 只做「收入表 TTM（``ann_date`` PIT）→ 估值总市值（精确交易日）→ 注入
  frames」这一层，不取行情（S2 负责）、不切窗口（S3）、不撮合（S4）、
  不统计（S5）、不判决（S6/S7/S8）。
- 口径唯一来源 ``docs/L3单信号检验契约_盈利收益率EP_2026-12-12.md`` 第三节，
  与 ``tools/l3_contract.py`` 的 ``formula_digest``（``divide(ttm_cumulative(x1),x2)``）
  一一对应：

  * 分子 ``parent_net_profit``：``meta/financials/income.parquet`` 的归母净利润
    （年初至今累计）。同一 ``(ts_code,end_date)`` 取 ``ann_date`` 最大的一版；
    非年报期 ``TTM = 本期累计 + 上年年报 − 上年同期累计``，年报期取本期值；
    上年年报或上年同期累计缺失、或其公告日晚于本期公告日时记空，不顶替。
  * 分母 ``total_mv``：``valuation_daily.total_mv``（单位元），按
    ``trade_date = t`` 精确取值；停牌或无当日记录不向前填充。
  * ``ep = parent_net_profit__ttm / total_mv``；``total_mv <= 0`` 或为空记空，
    亏损公司保留负值，不截断。

可见性口径：对信号日 t 只允许使用 ``ann_date <= t`` 的记录（``join_asof``
向后），不使用未来公告；``ann_date`` 滞后（真实披露时刻不可还原）由契约
第三节第 3 条按 ``pit_lag_unknown=true`` 在 evidence 保留，本模块不补充。

显式失败（``EpPanelError``）：income 缺必需列、行情缺 ``date`` 列、字段类型
无法转为日期。不得静默补空或用近似因子顶替。
"""

from __future__ import annotations

import functools
from pathlib import Path
from typing import Any, Mapping

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_STORE_ROOT = ROOT / 'data' / 'local_store'

INCOME_FIELD = 'parent_net_profit'
TTM_FIELD = 'parent_net_profit__ttm'
MV_FIELD = 'total_mv'
EP_FIELD = 'ep'
INCOME_COLUMNS = ('ts_code', 'end_date', 'ann_date', INCOME_FIELD)
VALUATION_COLUMNS = ('ts_code', 'trade_date', MV_FIELD)


class EpPanelError(ValueError):
    """EP 面板输入非法或无法按冻结口径构造。"""


def _paths(store_root: Any = None) -> Path:
    return Path(store_root) if store_root is not None else DEFAULT_STORE_ROOT


def _as_date(frame: pl.DataFrame, column: str) -> pl.Expr:
    dtype = frame.schema[column]
    if dtype == pl.Utf8:
        return pl.col(column).str.slice(0, 10).str.to_date('%Y-%m-%d')
    if isinstance(dtype, pl.Datetime):
        return pl.col(column).dt.date()
    if dtype == pl.Date:
        return pl.col(column)
    raise EpPanelError(f'{column}: 无法转为日期，实际类型 {dtype}')


def _require_columns(frame: pl.DataFrame, columns: tuple[str, ...],
                     where: str) -> None:
    if not isinstance(frame, pl.DataFrame):
        raise EpPanelError(f'{where} 必须是 polars.DataFrame')
    missing = [name for name in columns if name not in frame.columns]
    if missing:
        raise EpPanelError(f'{where} 缺列：{missing}')


@functools.lru_cache(maxsize=2)
def _load_income_cached(store_root: str) -> pl.DataFrame:
    from src.data.financials.store import read_table, table_path

    frame = read_table('income', store_root, columns=list(INCOME_COLUMNS))
    if frame.height == 0:
        raise EpPanelError(f'{table_path("income", store_root)}: income 表为空')
    return frame


def load_income(store_root: Any = None) -> pl.DataFrame:
    """读取收入表并保留 ``(ts_code, end_date, ann_date, parent_net_profit)``。"""
    return _load_income_cached(str(_paths(store_root)))


@functools.lru_cache(maxsize=2)
def _load_valuation_cached(store_root: str) -> pl.DataFrame:
    from src.data.financials.store import read_table, table_path

    frame = read_table('valuation', store_root, columns=list(VALUATION_COLUMNS))
    if frame.height == 0:
        raise EpPanelError(
            f'{table_path("valuation", store_root)}: valuation_daily 表为空')
    return frame


def load_valuation(store_root: Any = None) -> pl.DataFrame:
    """读取日估值总市值 ``(ts_code, trade_date, total_mv)``。"""
    return _load_valuation_cached(str(_paths(store_root)))


def _dedupe_period(frame: pl.DataFrame) -> pl.DataFrame:
    """同一 ``(ts_code, end_date)`` 只留 ``ann_date`` 最新一版（重述以最新为准）。"""
    return (
        frame.filter(pl.col('ann_date').is_not_null())
        .sort(['ts_code', 'end_date', 'ann_date'])
        .group_by(['ts_code', 'end_date'], maintain_order=True)
        .agg([pl.col('ann_date').last(), pl.col(INCOME_FIELD).last()])
    )


def ttm_view(income: pl.DataFrame) -> pl.DataFrame:
    """把年初至今累计的归母净利润转成带 PIT 公告日的 TTM 报告级视图。

    Returns:
        ``ts_code, ann_date, end_date, parent_net_profit, parent_net_profit__ttm``，
        一行一个「公告日」，同公告日多期时保留 ``end_date`` 最新的一期。
    """
    _require_columns(income, INCOME_COLUMNS, 'income')
    frame = income.with_columns([
        _as_date(income, 'end_date'), _as_date(income, 'ann_date')
    ])
    current = _dedupe_period(frame)
    if current.height == 0:
        raise EpPanelError('income 表没有可用公告日记录')

    prev_q = current.select([
        'ts_code',
        pl.col('end_date').alias('_prev_end'),
        pl.col('ann_date').alias('_prev_ann'),
        pl.col(INCOME_FIELD).alias('_prev_q'),
    ])
    merged = current.with_columns(
        pl.col('end_date').dt.offset_by('-1y').alias('_prev_end')
    ).join(prev_q, on=['ts_code', '_prev_end'], how='left')

    annual = (
        current.filter(pl.col('end_date').dt.month() == 12)
        .select(['ts_code', pl.col('end_date').alias('_annual_end'),
                 pl.col('ann_date').alias('_annual_ann'),
                 pl.col(INCOME_FIELD).alias('_annual')])
        .with_columns((pl.col('_annual_end').dt.year() + 1).alias('_fy'))
        .select(['ts_code', '_fy', '_annual_ann', '_annual'])
    )
    merged = merged.with_columns(pl.col('end_date').dt.year().alias('_fy')) \
        .join(annual, on=['ts_code', '_fy'], how='left')

    usable = ((pl.col('_prev_ann') <= pl.col('ann_date'))
              & (pl.col('_annual_ann') <= pl.col('ann_date')))
    ttm = (
        pl.when(pl.col('end_date').dt.month() == 12)
        .then(pl.col(INCOME_FIELD))
        .otherwise(pl.when(usable)
                   .then(pl.col(INCOME_FIELD) + pl.col('_annual')
                         - pl.col('_prev_q'))
                   .otherwise(None))
        .alias(TTM_FIELD)
    )
    view = merged.with_columns(ttm).select([
        'ts_code', 'ann_date', 'end_date', INCOME_FIELD, TTM_FIELD])
    # 同一 ann_date 有多期公告（年报与一季报同日披露）时保留最新报告期
    view = (
        view.sort(['ts_code', 'ann_date', 'end_date'])
        .group_by(['ts_code', 'ann_date'], maintain_order=True)
        .agg([pl.col('end_date').last(), pl.col(INCOME_FIELD).last(),
              pl.col(TTM_FIELD).last()])
        .sort(['ts_code', 'ann_date'])
    )
    return view


def _grouped(frame: pl.DataFrame | None, key: str) -> dict[str, pl.DataFrame]:
    if frame is None or frame.height == 0:
        return {}
    return {item[0]: value
            for item, value in frame.partition_by(key, as_dict=True).items()}


def attach_inputs(frames: Mapping[str, Any],
                  *, income_view: pl.DataFrame | None = None,
                  valuation: pl.DataFrame | None = None,
                  store_root: Any = None,
                  start: str | None = None,
                  codes: Any = None,
                  ) -> dict[str, pl.DataFrame]:
    """按 PIT 口径把 ``parent_net_profit`` / TTM / ``total_mv`` 注入逐票行情。

    ``frames`` 是 S2 冻结前的逐票 OHLCV；本函数只加列、不改行、不删行。
    完全无财务/估值记录的标的保持原行情并整列置空，由冻结侧按
    ``allow_null_fields`` 如实登记，不做补值或剔除。
    """
    if not isinstance(frames, Mapping):
        raise EpPanelError('frames 必须是 {ts_code: DataFrame} 映射')
    view = ttm_view(load_income(store_root)) if income_view is None else income_view
    _require_columns(view, ('ts_code', 'ann_date', INCOME_FIELD, TTM_FIELD),
                     'income_view')
    val = load_valuation(store_root) if valuation is None else valuation
    _require_columns(val, VALUATION_COLUMNS, 'valuation')
    val = val.with_columns(_as_date(val, 'trade_date').alias('trade_date'))
    if start:
        start_date = pl.lit(start).str.to_date('%Y-%m-%d')
        val = val.filter(pl.col('trade_date') >= start_date)
    if codes:
        val = val.filter(pl.col('ts_code').is_in(list(codes)))
    by_code = _grouped(view, 'ts_code')
    val_by_code = _grouped(val, 'ts_code')

    out: dict[str, pl.DataFrame] = {}
    for code, frame in frames.items():
        if not isinstance(frame, pl.DataFrame) or frame.height == 0:
            out[code] = frame
            continue
        if 'date' not in frame.columns:
            raise EpPanelError(f'{code}: 行情缺 date 列')
        drop = [name for name in (INCOME_FIELD, TTM_FIELD, MV_FIELD, EP_FIELD)
                if name in frame.columns]
        base = frame.drop(drop) if drop else frame
        base = base.with_columns(_as_date(base, 'date').alias('date'))
        base = base.sort('date').with_row_index('_l3_row')
        part = by_code.get(code)
        if part is None or part.height == 0:
            merged = base.with_columns([
                pl.lit(None, dtype=pl.Float64).alias(INCOME_FIELD),
                pl.lit(None, dtype=pl.Float64).alias(TTM_FIELD)])
        else:
            merged = base.join_asof(
                part.select(['ann_date', INCOME_FIELD, TTM_FIELD]),
                left_on='date', right_on='ann_date', strategy='backward')
        val_part = val_by_code.get(code)
        if val_part is None or val_part.height == 0:
            merged = merged.with_columns(
                pl.lit(None, dtype=pl.Float64).alias(MV_FIELD))
        else:
            merged = merged.join(
                val_part.select([pl.col('trade_date'), MV_FIELD]),
                left_on='date', right_on='trade_date', how='left')
        out[code] = merged.drop('_l3_row')
    return out


def add_ep(frame: pl.DataFrame, code: str = '?') -> pl.DataFrame:
    """按冻结公式追加 ``ep = TTM / total_mv``；市值非正或 TTM 缺失记空。"""
    if not isinstance(frame, pl.DataFrame) or frame.height == 0:
        raise EpPanelError(f'{code}: 行情必须是非空 DataFrame')
    missing = [name for name in ('date', MV_FIELD) if name not in frame.columns]
    if missing:
        raise EpPanelError(f'{code}: 行情缺 ep 输入列 {missing}')
    ttm = (pl.col(TTM_FIELD) if TTM_FIELD in frame.columns
           else pl.lit(None, dtype=pl.Float64))
    factor = (
        pl.when((pl.col(MV_FIELD) > 0) & ttm.is_not_null())
        .then(ttm / pl.col(MV_FIELD))
        .otherwise(None)
        .alias(EP_FIELD)
    )
    return frame.with_columns(factor)


def attach_ep(frames: Mapping[str, Any]) -> dict[str, pl.DataFrame]:
    """对已注入 TTM 与总市值的逐票行情批量追加 ``ep``。"""
    if not isinstance(frames, Mapping):
        raise EpPanelError('frames 必须是 {ts_code: DataFrame} 映射')
    return {code: add_ep(frame, code) for code, frame in frames.items()}


__all__ = [
    'EP_FIELD',
    'INCOME_FIELD',
    'MV_FIELD',
    'TTM_FIELD',
    'EpPanelError',
    'add_ep',
    'attach_ep',
    'attach_inputs',
    'load_income',
    'load_valuation',
    'ttm_view',
]
