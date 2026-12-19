#!/usr/bin/env python3

"""横截面打分、截面百分位与 top3 因子归因。

因子预处理只在 ``src/alpha/cross_section/preprocess.py`` 实现一份：生产打分
调用其中的 ``winsorize_mad``（``med ± 3×1.4826×MAD``）与 ``standardize``
（按交易日 z-score）两步，不再自带 1%/99% 分位截断的内联副本。研究侧同一
函数族再追加 ``neutralize_industry_mv``；推荐链路没有 ``ind_code``/``ln_mv``
暴露列，且中性化属研究口径，故生产打分只走前两步（见
``docs/因子预处理口径统一_2026-12-14.md``）。
"""

from __future__ import annotations

import polars as pl

from src.advice.config import TierConfig
from src.alpha.cross_section.preprocess import (
    DEFAULT_MAD_K,
    DEFAULT_STANDARDIZE,
    standardize,
    winsorize_mad,
)

WINSOR_SUFFIX = '__win'
STD_SUFFIX = '__z'
MIN_STD = 1e-9
#: 打分侧单期非空样本下限：旧实现只要求 std 可算（>=2），沿用该下限以不改
#: 「哪些票能打分」；preprocess 默认 30 是研究侧统计门槛，不适用于推荐链路。
SCORING_MIN_OBS = 2


def _std_columns(tier: TierConfig) -> list[str]:
    """标准化后的列名（``{column}__win__z``）。"""
    return [f'{spec.column}{WINSOR_SUFFIX}{STD_SUFFIX}' for spec in tier.factors]


def _winsor_columns(tier: TierConfig) -> list[str]:
    return [f'{spec.column}{WINSOR_SUFFIX}' for spec in tier.factors]


def attach_score(frame: pl.DataFrame, tier: TierConfig, *,
                 min_history_rows: int = 0,
                 min_coverage: float = 0.0) -> pl.DataFrame:
    """给因子面板追加 ``score`` 与 ``score_percentile``。

    流程：按交易日去极值（MAD 3σ）→ 标准化（z-score）→ 按档位权重/方向加权求和
    → 截面百分位（0~1，越高越看多）。不修改入参 DataFrame。

    去极值与标准化均由 ``src.alpha.cross_section.preprocess`` 提供，本函数只
    负责「取列 + 加权 + 百分位」，不再保留任何分位截断的内联实现。

    缺失一律走 reweight：
    - 缺失不填 0、不填均值；该票在该因子的权重从分母剔除，用剩余因子归一；
    - 历史不足 ``min_history_rows`` 或停牌（volume<=0）的票，因子先置空；
    - 全部因子缺失时 score 为 null，不参与候选；
    - ``min_coverage``：有效因子的权重占档位总权重低于该比例时 score 置 null
      （默认 0 = 只要有一个因子就打分，保持旧行为）。防止新股/复牌票只剩一两个
      短窗口因子时，被重新归一放大成 100% 权重、靠几根 K 线拿到高分。
    """
    if not 0.0 <= min_coverage <= 1.0:
        raise ValueError(f"min_coverage 必须在 [0, 1]，实际 {min_coverage}")
    columns = [spec.column for spec in tier.factors]
    missing = [column for column in columns if column not in frame.columns]
    if missing:
        raise ValueError(f"档位 {tier.key} 缺少因子列: {missing}")

    valid = pl.lit(True)
    if 'history_rows' in frame.columns and min_history_rows > 0:
        valid = valid & (pl.col('history_rows') >= min_history_rows)
    if 'volume' in frame.columns:
        valid = valid & (pl.col('volume') > 0)
    working = frame.with_columns([
        pl.when(valid).then(pl.col(column).cast(pl.Float64, strict=False))
        .otherwise(None).alias(column)
        for column in columns
    ])

    scored, _ = winsorize_mad(working, columns, by='date', k=DEFAULT_MAD_K,
                              min_obs=SCORING_MIN_OBS, suffix=WINSOR_SUFFIX,
                              collect_diagnostics=False)
    scored, _ = standardize(
        scored, [f'{column}{WINSOR_SUFFIX}' for column in columns], by='date',
        method=DEFAULT_STANDARDIZE, min_obs=SCORING_MIN_OBS,
        suffix=STD_SUFFIX, collect_diagnostics=False)
    z_columns = _std_columns(tier)
    score_expr: pl.Expr = pl.lit(0.0)
    available_expr: pl.Expr = pl.lit(0.0)
    for spec, z_column in zip(tier.factors, z_columns, strict=True):
        z = pl.col(z_column)
        contribution = pl.when(z.is_not_null()).then(
            spec.weight * spec.direction * z).otherwise(0.0)
        score_expr = score_expr + contribution
        available_expr = available_expr + pl.when(z.is_not_null()).then(
            abs(spec.weight)).otherwise(0.0)

    total_weight = sum(abs(spec.weight) for spec in tier.factors)
    # 1e-12：权重是浮点和，避免 0.5 与 0.49999999 之类的边界误判
    enough = (available_expr > 0) & (
        available_expr >= min_coverage * total_weight - 1e-12)
    scored = scored.with_columns(
        pl.when(enough).then(score_expr / available_expr)
        .otherwise(None).alias('score'))
    return add_score_percentile(scored)


def add_score_percentile(scored: pl.DataFrame) -> pl.DataFrame:
    """追加截面百分位 ``score_percentile``（0~1，越高越看多）。

    分母为当日**有分数**的样本数：null 与 NaN 既不参与排名也不占分母；
    0 是有效分数照常参与排名。旧实现分母用 ``pl.len()``（含缺失行），会让分位
    被缺失样本稀释、且在只有 k 个有效分数时最高分拿不到 1.0。NaN 原值保留在
    ``score`` 列（不填 0），只在该行把 ``score_percentile`` 置 null。
    """
    rank_src = (pl.when(pl.col('score').is_not_null() & pl.col('score').is_finite())
                .then(pl.col('score')).otherwise(None).alias('__score_rank'))
    return scored.with_columns(rank_src).with_columns(
        (pl.col('__score_rank').rank('average').over('date')
         / pl.col('__score_rank').count().over('date')).alias('score_percentile')
    ).drop('__score_rank')


def factor_stats(scored: pl.DataFrame, tier: TierConfig) -> pl.DataFrame:
    """按交易日汇总去极值后因子的均值/标准差（供 top3 归因）。"""
    columns = _winsor_columns(tier)
    exprs: list[pl.Expr] = []
    for column in columns:
        exprs.append(pl.col(column).mean().alias(f'{column}__mean'))
        exprs.append(pl.col(column).std().alias(f'{column}__std'))
    return scored.group_by('date').agg(exprs).sort('date')


def explain_factors(row: dict, stats: dict | None, tier: TierConfig,
                    top_n: int = 3,
                    prefer_negative: bool = False) -> list[tuple[str, float]]:
    """返回对综合得分贡献最大的 top_n 因子（按贡献绝对值降序）。

    ``row`` 为单行 dict（含去极值后的因子列），``stats`` 为同日均值/标准差。
    贡献 = 权重 × 方向 × z 值；``prefer_negative=True`` 时优先返回负贡献
    （供 SELL/AVOID 解释看空理由）。
    """
    contributions: list[tuple[str, float]] = []
    for spec in tier.factors:
        value = row.get(f'{spec.column}{WINSOR_SUFFIX}')
        if value is None or stats is None:
            continue
        mean = stats.get(f'{spec.column}{WINSOR_SUFFIX}__mean')
        std = stats.get(f'{spec.column}{WINSOR_SUFFIX}__std')
        if mean is None or std is None or std <= MIN_STD:
            continue
        z = max(-3.0, min(3.0, (float(value) - float(mean)) / float(std)))
        contribution = spec.weight * spec.direction * z
        contributions.append((spec.label, contribution))
    contributions.sort(key=lambda item: abs(item[1]), reverse=True)
    if prefer_negative:
        negative = [item for item in contributions if item[1] < 0]
        if negative:
            return negative[:top_n]
    return contributions[:top_n]


def confidence_from_score(score: float, percentile: float) -> float:
    """由 z 强度与截面极端程度推导置信度（0.30~0.95）。

    用 3.5 倍标准差作为满分强度，避免选中标的普遍顶到 0.95 上限，
    让细进度条能反映真实的强弱差异。
    """
    strength = min(1.0, abs(float(score)) / 3.5)
    extreme = min(1.0, abs(float(percentile) - 0.5) * 2.0)
    return round(min(0.95, 0.30 + 0.40 * strength + 0.25 * extreme), 3)
