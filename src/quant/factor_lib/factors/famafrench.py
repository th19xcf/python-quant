#!/usr/bin/env python3

"""
Fama-French 风格因子 —— 规模 / 价值 / 动量 / 反转 / 波动 / 流动性。

出处：
    - Fama & French (1993), "Common risk factors in the returns on stocks and bonds", JFE；
    - Fama & French (2015), "A five-factor asset pricing model", JFE；
    - Jegadeesh & Titman (1993), "Returns to Buying Winners and Selling Losers", JF；
    - Amihud (2002), "Illiquidity and stock returns", JFM。

口径与限制：
    - 规模（SMB）与价值（HML）在 2026-12-23 改判为「可算（approx）」：总股本取
      本地正式表 ``meta/factors/stock_shares.parquet``，估值取
      ``factors/factor_panel.parquet`` 的 ``bp`` / ``ep``，均按 as-of 前向对齐，
      不重算、不插值、不造占位数据（此前「本地库无股本/财务数据」的登记已过时）；
    - 投资（CMA）仍需连续两期财报总资产，本地财报派生表没有任何资产负债类列
      → 保持不可用；
    - 动量、短期反转、波动、Amihud 非流动性、市场 beta 可由量价数据计算，
      其中 beta 的市场代理为「股票池等权收益」（status=approx）；
    - Amihud 非流动性 ``mean(|ret| / amount)`` 的量纲随 amount 单位（元）走，
      统一乘 1e8 表示「每亿元成交额对应的日绝对收益」。
"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

import polars as pl

from src.quant.factor_lib import ops as o
from src.quant.factor_lib.registry import factor

SOURCE_FF93 = 'Fama & French (1993), JFE 49(3): 核心三因子定义'
SOURCE_FF2015 = 'Fama & French (2015), JFE 116(1): 五因子模型 RMW/CMA 定义'
SOURCE_MOM = 'Jegadeesh & Titman (1993), Journal of Finance 48(1): 动量 12-1'
SOURCE_AMIHUD = 'Amihud (2002), Journal of Financial Markets 5(1): 非流动性指标'
C = pl.col
RET = C('ret')


@factor('ff_mom_12_1', 'famafrench',
         'MOM(12-1) = close[t-20] / close[t-250] - 1',
         'close', '+', SOURCE_MOM, lookback=251)
def ff_mom_12_1(_panel: pl.DataFrame) -> pl.Expr:
    """12 个月动量、跳过最近 1 个月（规避短期反转污染）。"""
    return o.safe_div(o.delay(C('close'), 20), o.delay(C('close'), 250)) - 1.0


@factor('ff_reversal_1m', 'famafrench',
         'REV(1M) = -(close / delay(close, 20) - 1)',
         'close', '+', 'Jegadeesh (1990), Journal of Finance 45(3): 短期反转', lookback=21)
def ff_reversal_1m(_panel: pl.DataFrame) -> pl.Expr:
    """近 1 个月反转：跌得多的后续反弹（因子取负收益，数值越大越看多）。"""
    return -1.0 * (o.safe_div(C('close'), o.delay(C('close'), 20)) - 1.0)


@factor('ff_vol_60', 'famafrench',
         'VOL60 = std(ret, 60)', 'close', '-', SOURCE_FF93, lookback=60)
def ff_vol_60(_panel: pl.DataFrame) -> pl.Expr:
    """60 日已实现波动率；低波动异象要求方向为负。"""
    return o.ts_std(RET, 60)


@factor('ff_amihud_60', 'famafrench',
         'ILLIQ60 = mean(|ret| / amount, 60) * 1e8', 'close, amount', '+', SOURCE_AMIHUD,
         lookback=60)
def ff_amihud_60(_panel: pl.DataFrame) -> pl.Expr:
    """Amihud 非流动性：单位成交额引起的价格冲击，数值越大越不流动。"""
    impact = o.safe_div(RET.abs(), C('amount'))
    return o.ts_mean(impact, 60) * 1e8


@factor('ff_beta_60', 'famafrench',
         'BETA60 = cov(ret, mkt_ret, 60) / var(mkt_ret, 60)',
         'close, 股票池等权收益', '+', SOURCE_FF93, lookback=60, status='approx',
         note='市场组合用股票池等权日收益代理，非真实指数')
def ff_beta_60(panel: pl.DataFrame) -> pl.Series:
    """60 日市场 beta（市场代理 = 当日股票池等权收益）。"""
    # 市场收益是横截面均值，必须先落列再进滚动协方差：
    # rolling_cov 不接受带 over 的入参。
    staged = o.stage(panel, _mkt=RET.mean().over(o.CROSS))
    return o.out(
        staged,
        o.safe_div(
            o.covariance(RET, C('_mkt'), 60),
            o.ts_std(C('_mkt'), 60).pow(2),
        ),
    )


@factor('ff_turnover_20', 'famafrench',
         'TURN20 = amount / mean(amount, 20)', 'amount', '?',
         '换手率代理：成交额相对自身 20 日均值的放大倍数（非真实换手率；'
         '流通股本与换手率精确列均已具备）',
         lookback=20, status='approx',
         note='数据已具备（stock_shares.float_share / stock_turnover.turn），保留成交额'
              '放大倍数代理仅为历史一致性、不改计算；代理与精确口径的排序等价性未单独'
              '实测（见 work/近似因子与依赖盘点_2026-12-27 结论 §4），已发生的淘汰判决'
              '用精确换手率、不受影响')
def ff_turnover_20(_panel: pl.DataFrame) -> pl.Expr:
    return o.safe_div(C('amount'), o.ts_mean(C('amount'), 20))


@lru_cache(maxsize=1)
def _official_frames() -> tuple[pl.DataFrame, pl.DataFrame]:
    """只读本地正式估值表与股本表（同一进程只读一次）。

    - ``factors/factor_panel.parquet``：逐日信号截面 ``signal_date`` +
      ``bp`` / ``ep`` / ``roe_ttm`` / ``dy``；
    - ``meta/factors/stock_shares.parquet``：``effective_date`` + ``total_share``。
    """
    from src.quant.factor_lib import data as _data

    root = Path(_data._store().root)
    valuation = pl.read_parquet(
        root / 'factors' / 'factor_panel.parquet',
        columns=['ts_code', 'signal_date', 'bp', 'ep', 'roe_ttm', 'dy'],
    ).sort(['ts_code', 'signal_date'])
    shares = pl.read_parquet(
        root / 'meta' / 'factors' / 'stock_shares.parquet',
        columns=['ts_code', 'effective_date', 'total_share'],
    ).sort(['ts_code', 'effective_date'])
    return valuation, shares


def _asof_align(panel: pl.DataFrame, right: pl.DataFrame, right_key: str,
                value: pl.Expr, left_cols: tuple[str, ...] = ()) -> pl.Series:
    """按 ``(ts_code, date)`` 做向后 as-of 对齐，返回与面板行序一致的 Series。

    as-of 只取「观测日不晚于面板日期」的最新一条，故不会引入未来信息；
    行序用行号回排，避免排序后与面板错位。
    """
    left = panel.select(['ts_code', 'date', *left_cols]).with_row_index('_row')
    joined = left.sort(['ts_code', 'date']).join_asof(
        right, left_on='date', right_on=right_key, by='ts_code', strategy='backward',
    )
    return joined.sort('_row').select(value.alias('_v'))['_v']


@factor('ff_size', 'famafrench',
         'SIZE = ln(原始收盘价 × 生效总股本)',
         'raw_close, 总股本（meta/factors/stock_shares.parquet）', '+', SOURCE_FF93,
         status='approx',
         note='数据已具备：valuation_daily.total_mv 逐日 1,820 万行；实测 ln(总股本 '
              'as-of × 原始收盘价) 与 ln(total_mv) 两期 Spearman=1.0、|Δln|=0，排序等价；'
              '保留 as-of 股本口径仅为历史一致性，常数尺度不改变截面排序与标准化')
def ff_size(panel: pl.DataFrame) -> pl.Series:
    """规模因子：ln(市值)，市值 = 原始收盘价 × 当日生效总股本。"""
    shares = _official_frames()[1]
    mv = C('raw_close') * C('total_share')
    return _asof_align(
        panel, shares, 'effective_date',
        pl.when(mv > 0).then(mv.log()).otherwise(None),
        left_cols=('raw_close',),
    )


@factor('ff_value_bp', 'famafrench',
         'HML = 账面市值比 B/P',
         'factors/factor_panel.parquet 的 bp 列', '+', SOURCE_FF93, status='approx',
         note='直接取本地正式表 bp（月末信号截面），按 signal_date as-of 对齐到日频；'
              '不重算、不插值、不外推，前值沿用到下一期信号日')
def ff_value_bp(panel: pl.DataFrame) -> pl.Series:
    """价值因子：账面市值比，取自正式估值表的现成列。"""
    valuation = _official_frames()[0]
    return _asof_align(panel, valuation, 'signal_date', C('bp'))


@factor('ff_value_ep', 'famafrench',
         'E/P = 净利润 / 总市值',
         'factors/factor_panel.parquet 的 ep 列', '+', SOURCE_FF93, status='approx',
         note='直接取本地正式表 ep（月末信号截面），按 signal_date as-of 对齐到日频；'
              '不重算、不插值、不外推，前值沿用到下一期信号日')
def ff_value_ep(panel: pl.DataFrame) -> pl.Series:
    """价值因子：盈利收益率，取自正式估值表的现成列。"""
    valuation = _official_frames()[0]
    return _asof_align(panel, valuation, 'signal_date', C('ep'))


@factor('ff_profitability_roe', 'famafrench',
         'RMW = ROE(TTM) = 净利润 TTM / 净资产',
         'factors/factor_panel.parquet 的 roe_ttm 列', '+', SOURCE_FF2015, status='approx',
         note='直接取本地正式表 roe_ttm（逐日 signal_date 截面），按 signal_date as-of '
              '对齐到日频；不重算、不插值、不外推，前值沿用到下一期信号日')
def ff_profitability_roe(panel: pl.DataFrame) -> pl.Series:
    """盈利因子（RMW 的本地口径）：净资产收益率 TTM，取自正式估值表现成列。"""
    valuation = _official_frames()[0]
    return _asof_align(panel, valuation, 'signal_date', C('roe_ttm'))


@factor('ff_value_dy', 'famafrench',
         'DY = 近 12 个月现金股利 / 总市值（股息率）',
         'factors/factor_panel.parquet 的 dy 列', '+', SOURCE_FF93, status='approx',
         note='直接取本地正式表 dy（逐日 signal_date 截面），按 signal_date as-of '
              '对齐到日频；不重算、不插值、不外推，前值沿用到下一期信号日')
def ff_value_dy(panel: pl.DataFrame) -> pl.Series:
    """价值因子（股息率口径）：股息率越高越便宜，取自正式估值表现成列。"""
    valuation = _official_frames()[0]
    return _asof_align(panel, valuation, 'signal_date', C('dy'))


_UNAVAILABLE = {
    'ff_investment': (
        'CMA = 总资产同比增速',
        '资产负债表总资产（连续两期）',
        '需要财报总资产：行情列存与 ``factors/factor_panel.parquet`` 均无资产负债类列'
        '（该表只有 ep/bp/dy/b_ocf_ttm/roe_ttm/accruals/gross_margin，2026-12-23 核）；'
        '缺两期总资产即不可算，不造占位数据',
    ),
}


def register_unavailable() -> None:
    """登记规模/价值/投资类不可用因子（幂等）。"""
    from src.quant.factor_lib.registry import _REGISTRY
    from src.quant.factor_lib.registry import register_unavailable as _reg

    for name, (expression, deps, note) in _UNAVAILABLE.items():
        if name in _REGISTRY:
            continue
        _reg(
            name, 'famafrench', expression, deps, '+',
            'Fama & French (1993/2015), JFE', note,
        )


__all__ = ['register_unavailable']
