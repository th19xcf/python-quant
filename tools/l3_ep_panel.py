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

中性化版 ``ep_neutral``（``docs/L3预注册_EP中性化_2026-12-15.md``）：在 ``ep``
之上按交易日截面做「行业哑变量 + ``log(total_mv)``」OLS 取残差，口径唯一来源
``config/l3_formula_registry.json`` 的 ``neutralize(divide(ttm_cumulative(x2),x3),by=[x1,log(x3)])``。
行业取 ``meta/industry_pit/industry_pit_sw.parquet`` 的 ``industry_l1``，按
``in_date``/``out_date`` 区间 as-of 取值；``ep`` 主口径（``neutralize=none``）
一行不动，两条线各自 ``spec_hash`` 与 ``root_lineage_id``。
"""

from __future__ import annotations

import functools
from pathlib import Path
from typing import Any, Mapping

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_STORE_ROOT = ROOT / 'data' / 'local_store'

INCOME_FIELD = 'parent_net_profit'
TTM_FIELD = 'parent_net_profit__ttm'
MV_FIELD = 'total_mv'
EP_FIELD = 'ep'
INCOME_COLUMNS = ('ts_code', 'end_date', 'ann_date', INCOME_FIELD)
VALUATION_COLUMNS = ('ts_code', 'trade_date', MV_FIELD)

#: 中性化版专用字段与行业区间表（``industry_pit_sw``）。
INDUSTRY_FIELD = 'industry'
EP_NEUTRAL_FIELD = 'ep_neutral'
LOG_MV_FIELD = 'log_mv'
INDUSTRY_COLUMNS = ('ts_code', INDUSTRY_FIELD, 'in_date', 'out_date')
#: 截面有效股票数下限，与 EP 契约第四节「<100 该日不生成信号」同口径。
MIN_CROSS_SECTION = 100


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


@functools.lru_cache(maxsize=2)
def _load_industry_cached(store_root: str) -> pl.DataFrame:
    # 走 data 层取数入口（tests/test_l3_frozen_sample.py 禁止 L3 工具直读 parquet）
    from src.data.local_store.reference_tables import (
        industry_pit_sw_path,
        read_industry_pit_sw,
    )

    path = industry_pit_sw_path(store_root)
    frame = read_industry_pit_sw(
        store_root, columns=['ts_code', 'industry_l1', 'in_date', 'out_date'])
    if frame is None:
        raise EpPanelError(f'{path}: 行业 PIT 区间表缺失')
    if frame.height == 0:
        raise EpPanelError(f'{path}: 行业 PIT 区间表为空')
    frame = frame.with_columns([
        _as_date(frame, 'in_date'), _as_date(frame, 'out_date'),
        pl.col('industry_l1').cast(pl.Utf8).alias(INDUSTRY_FIELD),
    ])
    return frame.select(list(INDUSTRY_COLUMNS))


def load_industry(store_root: Any = None) -> pl.DataFrame:
    """读取申万行业 PIT 区间表 ``(ts_code, industry, in_date, out_date)``。"""
    return _load_industry_cached(str(_paths(store_root)))


def _industry_table(industry: Any) -> pl.DataFrame:
    if industry is None:
        return load_industry()
    if not isinstance(industry, pl.DataFrame):
        raise EpPanelError('industry 必须是 polars.DataFrame')
    missing = [name for name in INDUSTRY_COLUMNS if name not in industry.columns]
    if missing:
        raise EpPanelError(f'industry 缺列：{missing}')
    frame = industry
    for column in ('in_date', 'out_date'):
        if frame.schema[column] != pl.Date:
            frame = frame.with_columns(_as_date(frame, column))
    return frame.with_columns(
        pl.col(INDUSTRY_FIELD).cast(pl.Utf8)).select(list(INDUSTRY_COLUMNS))


def _industry_asof(industry: Any) -> pl.DataFrame:
    return _industry_table(industry).sort(['ts_code', 'in_date'])


def _design_residual(ep: np.ndarray, log_mv: np.ndarray,
                     industry: list[str]) -> np.ndarray:
    """截面 OLS：``ep ~ 1 + log_mv + 行业哑变量``，返回残差。"""
    levels = sorted(set(industry))
    columns = [np.ones(ep.size), log_mv]
    codes = np.asarray(industry)
    for level in levels[1:]:
        columns.append((codes == level).astype(float))
    design = np.column_stack(columns)
    beta, *_ = np.linalg.lstsq(design, ep, rcond=None)
    return ep - design @ beta


def _neutralize_values(merged: pl.DataFrame,
                       min_cross_section: int) -> pl.Series:
    values = np.full(merged.height, np.nan, dtype=float)
    valid = merged.with_row_index('_i').filter(
        pl.col(EP_FIELD).is_not_null()
        & pl.col(LOG_MV_FIELD).is_not_null()
        & pl.col(INDUSTRY_FIELD).is_not_null())
    for part in valid.partition_by('date', as_dict=True).values():
        if part.height < min_cross_section:
            continue
        rows = part['_i'].to_numpy()
        ep = part[EP_FIELD].to_numpy().astype(float)
        log_mv = part[LOG_MV_FIELD].to_numpy().astype(float)
        finite = np.isfinite(ep) & np.isfinite(log_mv)
        if finite.sum() < min_cross_section:
            continue
        residual = _design_residual(
            ep[finite], log_mv[finite],
            part[INDUSTRY_FIELD].to_numpy()[finite].tolist())
        values[rows[finite]] = residual
    return pl.Series(EP_NEUTRAL_FIELD, values, dtype=pl.Float64).fill_nan(None)


def neutralize_ep(frames: Mapping[str, Any], *, industry: Any = None,
                  min_cross_section: int = MIN_CROSS_SECTION,
                  ) -> dict[str, pl.DataFrame]:
    """按交易日截面把 ``ep`` 做「行业 + 市值」中性化，追加 ``ep_neutral``。

    ``frames`` 须已含 ``ep``（``attach_ep`` 之后）。口径：

    * 行业取 ``industry_l1`` 的 PIT 区间（``in_date <= t <= out_date``）；
    * 市值取 ``log(total_mv)``，``total_mv <= 0`` 记空；
    * 每个交易日独立做 ``ep ~ 1 + log(total_mv) + 行业哑变量`` 的 OLS，取残差；
    * 当日有效股票数 < ``min_cross_section`` 或行业缺失的行记空，不补值、不降级；
    * 只加一列、不改行、不动 ``ep`` 与其它列。
    """
    if not isinstance(frames, Mapping):
        raise EpPanelError('frames 必须是 {ts_code: DataFrame} 映射')
    if not isinstance(min_cross_section, int) or min_cross_section < 2:
        raise EpPanelError('min_cross_section 必须是 >=2 的整数')
    out: dict[str, pl.DataFrame] = dict(frames)
    stacked: list[pl.DataFrame] = []
    for code, frame in frames.items():
        if not isinstance(frame, pl.DataFrame) or frame.height == 0:
            continue
        missing = [name for name in ('date', EP_FIELD, MV_FIELD)
                   if name not in frame.columns]
        if missing:
            raise EpPanelError(f'{code}: 中性化输入缺列 {missing}（须先 attach_ep）')
        stacked.append(frame.select([
            pl.lit(code).alias('ts_code'), pl.col('date'), pl.col(EP_FIELD),
            pl.col(MV_FIELD)]).with_row_index('_row'))
    if not stacked:
        return out
    merged = pl.concat(stacked).sort(['ts_code', 'date'])
    merged = merged.join_asof(
        _industry_asof(industry), left_on='date', right_on='in_date',
        by='ts_code', strategy='backward', check_sortedness=False)
    merged = merged.with_columns([
        pl.when(pl.col('out_date') >= pl.col('date'))
        .then(pl.col(INDUSTRY_FIELD)).otherwise(None).alias(INDUSTRY_FIELD),
        pl.when(pl.col(MV_FIELD) > 0).then(pl.col(MV_FIELD).log())
        .otherwise(None).alias(LOG_MV_FIELD),
    ])
    merged = merged.with_columns(_neutralize_values(merged, min_cross_section))
    for code, frame in frames.items():
        if not isinstance(frame, pl.DataFrame) or frame.height == 0:
            continue
        part = merged.filter(pl.col('ts_code') == code).sort('_row')
        if part.height != frame.height:
            raise EpPanelError(
                f'{code}: 中性化行数 {part.height} 与原行情 {frame.height} 不一致')
        out[code] = frame.with_columns(
            part[EP_NEUTRAL_FIELD].alias(EP_NEUTRAL_FIELD))
    return out


def attach_industry(frames: Mapping[str, Any], *,
                    industry: Any = None) -> dict[str, pl.DataFrame]:
    """按 PIT 区间把 ``industry`` 列注入逐票行情（只加列、不改行）。

    ep_neutral 的 ``input_fields`` 含 ``industry``，P1 冻结样本需先见到该列；
    取值与 ``neutralize_ep`` 完全同口径：``in_date <= t <= out_date`` 区间
    as-of，区间外记空，不插值、不顶替。
    """
    if not isinstance(frames, Mapping):
        raise EpPanelError('frames 必须是 {ts_code: DataFrame} 映射')
    table = _industry_asof(industry)
    out: dict[str, pl.DataFrame] = {}
    for code, frame in frames.items():
        if not isinstance(frame, pl.DataFrame) or frame.height == 0:
            out[code] = frame
            continue
        if 'date' not in frame.columns:
            raise EpPanelError(f'{code}: 行情缺 date 列')
        base = frame.drop(INDUSTRY_FIELD) if INDUSTRY_FIELD in frame.columns else frame
        base = base.with_columns(_as_date(base, 'date').alias('date'))
        base = base.with_row_index('_ord').with_columns(
            pl.lit(code).alias('ts_code'))
        joined = base.join_asof(
            table, left_on='date', right_on='in_date', by='ts_code',
            strategy='backward', check_sortedness=False)
        joined = joined.with_columns(
            pl.when(pl.col('out_date') >= pl.col('date'))
            .then(pl.col(INDUSTRY_FIELD))
            .otherwise(None).alias(INDUSTRY_FIELD))
        out[code] = joined.sort('_ord').drop(
            ['_ord', 'ts_code', 'in_date', 'out_date'])
    return out


__all__ = [
    'EP_FIELD',
    'EP_NEUTRAL_FIELD',
    'INCOME_FIELD',
    'INDUSTRY_COLUMNS',
    'INDUSTRY_FIELD',
    'LOG_MV_FIELD',
    'MIN_CROSS_SECTION',
    'MV_FIELD',
    'TTM_FIELD',
    'EpPanelError',
    'add_ep',
    'attach_ep',
    'attach_industry',
    'attach_inputs',
    'load_income',
    'load_industry',
    'load_valuation',
    'neutralize_ep',
    'ttm_view',
]
