"""``score_percentile`` 的分母与缺失语义用例。

历史缺陷：分母用 ``pl.len()``（当日全部行，含缺失/NaN），导致
1. 分位被缺失样本稀释，只有 k 个有效分数时最高分拿不到 1.0；
2. 缺失行虽然 rank 为 null，但分母仍被它撑大，跨日可比性变差。
现口径：分母 = 当日有分数的样本数；null 与 NaN 都不参与排名，NaN 原值保留
（不填 0），0 是有效分数照常参与排名。
"""

from __future__ import annotations

import math

import polars as pl
import pytest

from src.advice.scoring import add_score_percentile


def _frame(scores: list[float | None]) -> pl.DataFrame:
    return pl.DataFrame({'date': ['2026-12-18'] * len(scores), 'score': scores})


def test_denominator_uses_non_null_sample_count() -> None:
    """4 个有效分数 + 1 个 null：分位必须以 4 为分母，最高分=1.0。"""
    out = add_score_percentile(_frame([0.0, 1.0, 2.0, None, 4.0]).with_columns(
        pl.col('score').cast(pl.Float64)))
    percentiles = out['score_percentile'].to_list()
    assert percentiles == pytest.approx([0.25, 0.5, 0.75, None, 1.0], nan_ok=True)


def test_nan_excluded_from_rank_but_not_filled_as_zero() -> None:
    """NaN 不参与排名、分位置 null，但 score 仍是 NaN（不得被填成 0）。"""
    out = add_score_percentile(_frame([float('nan'), 1.0, 2.0]))
    scores = out['score'].to_list()
    percentiles = out['score_percentile'].to_list()
    assert math.isnan(scores[0])
    assert percentiles[0] is None
    assert percentiles[1] == pytest.approx(0.5)
    assert percentiles[2] == pytest.approx(1.0)


def test_zero_score_ranks_as_valid_lowest() -> None:
    """0 是有效分数：与缺失区分，参与排名并拿到最低分位。"""
    out = add_score_percentile(_frame([0.0, None]))
    scores = out['score'].to_list()
    percentiles = out['score_percentile'].to_list()
    assert scores[0] == 0.0 and scores[1] is None
    assert percentiles[0] == pytest.approx(1.0)
    assert percentiles[1] is None


def test_all_missing_day_keeps_null_percentile() -> None:
    """全日无分数：分母为 0，不得产生 inf/NaN 分位。"""
    out = add_score_percentile(_frame([None, None]))
    assert out['score_percentile'].to_list() == [None, None]
