#!/usr/bin/env python3
# [LEGACY] P2-1 登记：内部因子面板模块，无命令行入口，不单独对外提供入口。
"""L3 ``v_ivol_60``（CAPM 残差波动，低波/彩票族）面板桥接：市场收益 → 因子列。

职责边界：

- 只做「市场收益注入 → 60 日滚动 beta 残差 → 60 日残差标准差」这一层，不取
  个股行情（S2 负责）、不切窗口（S3）、不撮合（S4）、不统计（S5）、不判决。
- 公式身份唯一来源 ``config/l3_formula_registry.json``：
  ``rolling_std(subtract(returns(x1),multiply(beta(x1,x2,window=60,min_periods=40),x2)),window=60,min_periods=40)``，
  ``x1=close``、``x2=mkt_ret``（按 ``input_fields`` 字典序），与
  ``docs/L3预注册_v_ivol_60_2026-12-15.md`` 第三节一一对应。
- 实现与既有研究候选 ``src/alpha/factors/research_candidates.py`` 的
  ``v_ivol_60`` 逐值同口径（60 日窗口、``min_samples=40``、``var_m<=0`` 时
  ``beta=0``），本模块只做 L3 面板接线，不另立算法。

显式失败（``IvolPanelError``）：行情缺 ``date``/``close`` 列、日期未升序、
市场收益表缺列。窗口不足即置空，不补值、不用近似因子顶替。
"""

from __future__ import annotations

import functools
from pathlib import Path
from typing import Any, Mapping

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_STORE_ROOT = ROOT / 'data' / 'local_store'
MARKET_CODE = '000001.SH'
MARKET_COLUMNS = ('date', 'close', 'pre_close')
MARKET_RETURN_FIELD = 'mkt_ret'
FACTOR_FIELD = 'v_ivol_60'
WINDOW = 60
MIN_SAMPLES = 40
RETURN_FIELD = '_l3_ret'
BETA_FIELD = '_l3_beta60'
RESID_FIELD = '_l3_resid60'


class IvolPanelError(ValueError):
    """``v_ivol_60`` 面板输入非法或无法按冻结公式构造。"""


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
    raise IvolPanelError(f'{column}: 无法转为日期，实际类型 {dtype}')


@functools.lru_cache(maxsize=2)
def _load_market_cached(store_root: str) -> pl.DataFrame:
    # 走 data 层取数入口（tests/test_l3_frozen_sample.py 禁止 L3 工具直读 parquet）
    from src.data.local_store.reference_tables import index_daily_path, read_index_daily

    path = index_daily_path(MARKET_CODE, store_root)
    frame = read_index_daily(MARKET_CODE, store_root,
                             columns=list(MARKET_COLUMNS))
    if frame is None:
        raise IvolPanelError(f'{path}: 上证指数日线缺失')
    if frame.height == 0:
        raise IvolPanelError(f'{path}: 上证指数日线为空')
    return frame.with_columns(
        _as_date(frame, 'date').alias('date'),
        (pl.col('close') / pl.col('pre_close') - 1.0).alias(MARKET_RETURN_FIELD),
    ).select(['date', MARKET_RETURN_FIELD]).sort('date')


def load_market_returns(store_root: Any = None) -> pl.DataFrame:
    """读取 ``000001.SH`` 日收益 ``(date, mkt_ret)``，口径与既有候选一致。"""
    return _load_market_cached(str(_paths(store_root)))


def attach_market_returns(frame: pl.DataFrame, code: str = '?',
                          market: pl.DataFrame | None = None) -> pl.DataFrame:
    """把 ``mkt_ret`` 按交易日左连接到逐票行情；已有该列则原样返回。"""
    if not isinstance(frame, pl.DataFrame) or frame.height == 0:
        raise IvolPanelError(f'{code}: 行情必须是非空 DataFrame')
    if MARKET_RETURN_FIELD in frame.columns:
        return frame
    if 'date' not in frame.columns:
        raise IvolPanelError(f'{code}: 行情缺 date 列')
    table = load_market_returns() if market is None else market
    missing = [name for name in ('date', MARKET_RETURN_FIELD)
               if name not in table.columns]
    if missing:
        raise IvolPanelError(f'market 缺列：{missing}')
    base = frame.with_columns(_as_date(frame, 'date').alias('date'))
    joined = base.join(
        table.select(['date', MARKET_RETURN_FIELD]), on='date', how='left')
    if joined.height != base.height:
        raise IvolPanelError(
            f'{code}: 市场收益连接后行数 {joined.height} 与原行情 {base.height} 不一致')
    return joined


def add_v_ivol_60(frame: pl.DataFrame, code: str = '?',
                  market: pl.DataFrame | None = None) -> pl.DataFrame:
    """按冻结公式追加 ``v_ivol_60``；前 59 行或有效样本不足 40 即置空。

    * ``r_t = close_t / close_{t-1} - 1``；
    * ``beta60`` 为 ``r`` 对 ``mkt_ret`` 的 60 日滚动回归斜率（``min_samples=40``，
      ``var_m<=0`` 时取 0）；
    * 残差 ``resid = r - beta60 * mkt_ret``；
    * ``v_ivol_60 = rolling_std(resid, 60, min_samples=40)``。
    """
    if not isinstance(frame, pl.DataFrame) or frame.height == 0:
        raise IvolPanelError(f'{code}: 行情必须是非空 DataFrame')
    missing = [name for name in ('date', 'close') if name not in frame.columns]
    if missing:
        raise IvolPanelError(f'{code}: 行情缺 ivol 输入列 {missing}')
    if not frame['date'].is_sorted():
        raise IvolPanelError(f'{code}: 行情日期未按升序，无法按行滚动')
    data = attach_market_returns(frame, code, market)
    data = data.with_columns([
        (pl.col('close') / pl.col('close').shift(1) - 1.0).alias(RETURN_FIELD),
        pl.col(MARKET_RETURN_FIELD).alias('_l3_m'),
    ])
    mean_r = pl.col(RETURN_FIELD).rolling_mean(WINDOW, min_samples=MIN_SAMPLES)
    mean_m = pl.col('_l3_m').rolling_mean(WINDOW, min_samples=MIN_SAMPLES)
    cov = (pl.col(RETURN_FIELD) * pl.col('_l3_m')).rolling_mean(
        WINDOW, min_samples=MIN_SAMPLES) - mean_r * mean_m
    var_m = (pl.col('_l3_m') * pl.col('_l3_m')).rolling_mean(
        WINDOW, min_samples=MIN_SAMPLES) - mean_m * mean_m
    beta = (pl.when(var_m > 0).then(cov / var_m).otherwise(0.0)
            .alias(BETA_FIELD))
    data = data.with_columns(beta)
    resid = (pl.col(RETURN_FIELD) - pl.col(BETA_FIELD) * pl.col('_l3_m')
             ).alias(RESID_FIELD)
    data = data.with_columns(resid)
    factor = pl.col(RESID_FIELD).rolling_std(
        WINDOW, min_samples=MIN_SAMPLES).alias(FACTOR_FIELD)
    return data.with_columns(factor).drop(
        [RETURN_FIELD, '_l3_m', BETA_FIELD, RESID_FIELD])


def attach_v_ivol_60(frames: Mapping[str, Any],
                     market: pl.DataFrame | None = None) -> dict[str, pl.DataFrame]:
    """对逐票行情批量追加 ``v_ivol_60``。"""
    if not isinstance(frames, Mapping):
        raise IvolPanelError('frames 必须是 {ts_code: DataFrame} 映射')
    return {code: add_v_ivol_60(frame, code, market)
            for code, frame in frames.items()}


__all__ = [
    'FACTOR_FIELD',
    'IvolPanelError',
    'MARKET_RETURN_FIELD',
    'MIN_SAMPLES',
    'WINDOW',
    'add_v_ivol_60',
    'attach_market_returns',
    'attach_v_ivol_60',
    'load_market_returns',
]
