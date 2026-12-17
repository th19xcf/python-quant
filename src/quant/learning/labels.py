#!/usr/bin/env python3

"""标签构造与特征预处理。

标签严格按「T 日收盘出信号，T+1 开盘建仓，持有 H 个交易日」构造：
``label = open_hfq[t+1+H] / open_hfq[t+1] - 1``。
复权口径统一使用本地列存里的后复权因子（``hfq_factor``）实时乘出价格。
"""

from __future__ import annotations

from collections.abc import Sequence

import polars as pl

from src.alpha.cross_section.preprocess import standardize, winsorize_mad

LABEL_COL = 'fwd_ret'
DATE_IDX_COL = '__date_idx'


def coerce_is_st(value: object) -> bool | None:
    """把面板里的 ST 标记规范成三态：True / False / None（未知）。

    ``ExecutionRules.is_tradable`` 只接受 ``bool | None``；数据层可能给布尔、
    字符串（``st`` / ``normal``）或空值，这里统一收敛，未知一律返回 None，
    交给规则层按「未知只标记、不改判」处理，避免把未知当 False 静默放行。
    """
    if isinstance(value, bool):
        return value
    if value is None:
        return None
    text = str(value).strip().lower()
    if text in ('true', '1', 'yes', 'st', '*st'):
        return True
    if text in ('false', '0', 'no', 'normal'):
        return False
    return None


def add_date_index(panel: pl.DataFrame) -> pl.DataFrame:
    """为面板增加全局交易日索引列（按 panel 中出现过的交易日稠密编号）。"""
    return panel.with_columns(
        (pl.col('date').rank('dense').cast(pl.Int64) - 1).alias(DATE_IDX_COL)
    )


def add_adjusted_prices(panel: pl.DataFrame) -> pl.DataFrame:
    """按 ``hfq_factor`` 生成后复权 OHLC，保留原始价供涨跌停判定。

    成交量单位保持原始「手」，成交额保持原始「元」；这里不做任何单位换算。
    """
    factors = {
        'open': 'open_hfq',
        'high': 'high_hfq',
        'low': 'low_hfq',
        'close': 'close_hfq',
    }
    exprs = [
        (pl.col(src) * pl.col('hfq_factor')).alias(dst)
        for src, dst in factors.items()
    ]
    return panel.with_columns(exprs)


def attach_forward_labels(panel: pl.DataFrame, horizon: int,
                          price_col: str = 'open_hfq') -> pl.DataFrame:
    """按标的分区计算 T+1 开盘建仓、持有 H 日的前瞻收益标签。

    末尾 ``horizon + 1`` 行标签为空；调用方应将这些行从训练/测试中排除。
    """
    if horizon <= 0:
        raise ValueError(f'horizon 必须为正，实际 {horizon}')
    return panel.sort(['ts_code', 'date']).with_columns([
        pl.col(price_col).shift(-1).over('ts_code').alias('__entry_price'),
        pl.col(price_col).shift(-(horizon + 1)).over('ts_code').alias('__exit_price'),
    ]).with_columns([
        (pl.col('__exit_price') / pl.col('__entry_price') - 1.0).alias(LABEL_COL),
    ]).drop(['__entry_price', '__exit_price'])


def normalize_features(panel: pl.DataFrame, factor_cols: Sequence[str],
                       suffix: str = '__z') -> pl.DataFrame:
    """截面去极值 + 正态化排序（MAD 管线，委托 ``preprocess``）。

    兼容壳：实现已统一到 ``src/alpha/cross_section/preprocess.py``
    （``winsorize_mad`` + ``standardize(method='rank_gauss')``），本函数只做
    列名映射。

    .. deprecated::
        请直接调用
        ``preprocess.winsorize_mad`` + ``preprocess.standardize(..., method='rank_gauss')``；
        本壳仅为 ``src/quant/learning/walk_forward.py`` 的既有列名（``{factor}__z``）
        兼容保留，调用点替换完成后删除，见 ``docs/因子预处理口径统一_2026-12-14.md``。

    每一步都只用同一交易日的数据，因此可以在整个面板上一次性预计算，
    不会把未来信息带入训练窗。输出列名为 ``{factor}{suffix}``。

    数值差异（相对旧内联实现）：去极值由 1%/99% 分位截断改为
    ``med ± 3×1.4826×MAD``；排序由 ``(rank-1)/(n-1)`` 的百分位 z-score 改为
    ``ndtri((rank-0.5)/n)`` 的正态分位。两者都是秩单调变换，Rank IC / 分层
    结论不变，但线性模型的特征分布会变。

    缺失保持 null：因子原值为空的行不参与标准化，输出同样为 null。当日有效
    样本不足 2 个（``std`` 不可计算）或截面毫无离散度（所有值相同、``std == 0``）
    时 z 分值同样没有定义，也输出 null。这两类情况若填 0，等于把「没有数据」
    伪装成「截面中性」，下游 Rank IC、分层与排序都会把它当成有效观测。
    """
    if not factor_cols:
        return panel
    columns = list(factor_cols)
    out, _ = winsorize_mad(panel, columns, by='date', min_obs=2,
                           suffix='__win', collect_diagnostics=False)
    out, _ = standardize(out, [f'{col}__win' for col in columns], by='date',
                         method='rank_gauss', min_obs=2, suffix='__rank',
                         collect_diagnostics=False)
    out = out.with_columns([
        pl.col(f'{col}__win__rank').alias(f'{col}{suffix}') for col in columns])
    return out.drop([f'{col}__win' for col in columns]
                    + [f'{col}__win__rank' for col in columns])


def valid_label_filter(panel: pl.DataFrame) -> pl.DataFrame:
    """只保留有前瞻收益标签且标签有限的样本。"""
    return panel.filter(pl.col(LABEL_COL).is_finite())


def feature_columns(factor_cols: Sequence[str], suffix: str = '__z') -> list[str]:
    """返回标准化后的特征列名。"""
    return [f'{col}{suffix}' for col in factor_cols]
