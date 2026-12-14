#!/usr/bin/env python3

"""因子预处理「唯一实现」守卫：生产打分 / 研究评估 / 学习特征都走 preprocess。

2026-12-14 口径统一（P0）前的状态：
- ``src/advice/scoring.py`` 自带 1%/99% 分位截断 + 内联 z（±3 截断）；
- ``src/advice/factor_eval.py:build_composite`` 内联同一套 1/99 + z；
- ``src/quant/learning/labels.py:normalize_features`` 内联 1/99 + 百分位 z。

统一后三者都委托 ``src/alpha/cross_section/preprocess.py``（MAD 3σ 去极值 +
标准化）。本文件用独立 numpy 参照实现逐值对拍，并加静态守卫：任何一处重新
长出分位截断内联副本即失败。
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl
import pytest
from scipy.special import ndtri
from scipy.stats import rankdata

from src.advice.config import default_config
from src.advice.factor_eval import build_composite
from src.advice.scoring import SCORING_MIN_OBS, STD_SUFFIX, WINSOR_SUFFIX, attach_score
from src.alpha.cross_section.preprocess import (
    DEFAULT_MAD_K,
    MAD_SCALE,
    MIN_STD,
    standardize,
    winsorize_mad,
)
from src.quant.learning.labels import normalize_features

REPO_ROOT = Path(__file__).resolve().parents[1]


def _panel(days: int = 30, codes: int = 8, seed: int = 11) -> pl.DataFrame:
    """确定性面板：每票每日的 5 个短线因子都不同，并埋入极端值。"""
    rng = np.random.default_rng(seed)
    rows = []
    for day in range(days):
        for code in range(codes):
            base = rng.normal(0.0, 1.0)
            rows.append({
                'date': f'2026-01-{day + 1:02d}',
                'ts_code': f'{code:06d}.SZ',
                'momentum_1m': base,
                'volume_momentum_20': base * 0.5 + rng.normal(0.0, 1.0),
                'ma20_gap': base * 0.25 + rng.normal(0.0, 1.0),
                'rsi_14': 50.0 + base * 3.0,
                'atr_pct': abs(base) * 0.02,
            })
    frame = pl.DataFrame(rows)
    # 极端值：1/99 分位截断与 MAD 截断给出的上下界必然不同
    return frame.with_columns(
        pl.when((pl.col('date') == '2026-01-10') & (pl.col('ts_code') == '000000.SZ'))
        .then(pl.col('momentum_1m') * 40.0).otherwise(pl.col('momentum_1m'))
        .alias('momentum_1m'))


def _mad_clip(values: np.ndarray, k: float = DEFAULT_MAD_K) -> np.ndarray:
    x = np.asarray(values, dtype=float)
    med = np.nanmedian(x)
    mad = np.nanmedian(np.abs(x - med))
    half = k * MAD_SCALE * mad
    if mad <= MIN_STD or np.isfinite(x).sum() < 2:
        return x.copy()
    return np.clip(x, med - half, med + half)


def _zscore(values: np.ndarray) -> np.ndarray:
    x = np.asarray(values, dtype=float)
    std = np.nanstd(x, ddof=1)
    if np.isfinite(x).sum() < 2 or not std > MIN_STD:
        return np.full_like(x, np.nan)
    return (x - np.nanmean(x)) / std


def _table(frame: pl.DataFrame, column: str) -> tuple[list[str], np.ndarray]:
    """按日期升序、票序稳定地取一列，返回 (日期列表, 行=日期 列=票 的数组)。"""
    dates = sorted(frame['date'].unique().to_list())
    codes = sorted(frame['ts_code'].unique().to_list())
    wide = frame.pivot(index='ts_code', on='date', values=column).sort('ts_code')
    matrix = wide.select(dates).to_numpy().astype(float).T
    assert codes == wide['ts_code'].to_list()
    return dates, matrix


def test_attach_score_matches_mad_pipeline_value_by_value() -> None:
    """打分逐值等于「MAD 3σ 去极值 + z-score + 权重/方向加权」。"""
    frame = _panel()
    tier = default_config('legacy').tier('short')
    scored = attach_score(frame, tier)

    _, src = _table(frame, 'momentum_1m')
    z_by_factor: dict[str, np.ndarray] = {}
    win_by_factor: dict[str, np.ndarray] = {}
    for spec in tier.factors:
        _, matrix = _table(frame, spec.column)
        wins = np.vstack([_mad_clip(row) for row in matrix])
        win_by_factor[spec.column] = wins
        z_by_factor[spec.column] = np.vstack([_zscore(row) for row in wins])

    expected = np.zeros_like(src)
    for i in range(src.shape[0]):
        for j in range(src.shape[1]):
            num = 0.0
            den = 0.0
            for spec in tier.factors:
                z = z_by_factor[spec.column][i][j]
                if np.isnan(z):
                    continue
                num += spec.weight * spec.direction * z
                den += abs(spec.weight)
            expected[i, j] = num / den if den > 0 else np.nan

    _, actual = _table(scored, 'score')
    np.testing.assert_allclose(actual, expected, rtol=0, atol=1e-10)

    # 去极值列本身是 MAD 截断值（不是 1%/99% 分位截断值）
    _, win_actual = _table(scored, f'momentum_1m{WINSOR_SUFFIX}')
    np.testing.assert_allclose(win_actual, win_by_factor['momentum_1m'],
                               rtol=0, atol=1e-12)

    lo = np.nanquantile(src, 0.01, axis=1, keepdims=True)
    hi = np.nanquantile(src, 0.99, axis=1, keepdims=True)
    quantile_clip = np.clip(src, lo, hi)
    assert not np.allclose(quantile_clip, win_by_factor['momentum_1m'],
                           equal_nan=True), 'MAD 截断不应与 1/99 分位截断相同'


def test_attach_score_single_stock_day_is_null() -> None:
    """单票截面无法标准化：score 为 null（沿用 score 侧 min_obs=2 的下限）。"""
    tier = default_config('legacy').tier('short')
    row = {'date': '2026-01-01', 'ts_code': '000001.SZ'}
    row |= {spec.column: float(i) for i, spec in enumerate(tier.factors)}
    scored = attach_score(pl.DataFrame([row]), tier)
    assert scored['score'][0] is None
    assert SCORING_MIN_OBS == 2
    assert f'momentum_1m{WINSOR_SUFFIX}{STD_SUFFIX}' in scored.columns


def test_build_composite_delegates_to_preprocess() -> None:
    """build_composite 的 z 列等于 preprocess 两步输出，且不残留中间列。"""
    frame = _panel()
    weights = {'momentum_1m': 0.5, 'atr_pct': -0.5}
    out = build_composite(frame, weights)

    win, _ = winsorize_mad(frame, list(weights), by='date', min_obs=2,
                           suffix='__win', collect_diagnostics=False)
    std, _ = standardize(win, [f'{name}__win' for name in weights], by='date',
                         method='zscore', min_obs=2, suffix='__z',
                         collect_diagnostics=False)
    for name in weights:
        np.testing.assert_allclose(
            out[f'__z_{name}'].to_numpy(), std[f'{name}__win__z'].to_numpy(),
            rtol=0, atol=1e-12)
        assert f'__z_{name}' in out.columns
        assert f'{name}__win' not in out.columns
        assert f'{name}__win__z' not in out.columns
    assert '__score' in out.columns
    assert out.height == frame.height


def test_normalize_features_delegates_to_rank_gauss() -> None:
    """学习特征等于 ndtri((rank-0.5)/n)，缺失保持 null。"""
    frame = _panel(days=6, codes=9)
    frame = frame.with_columns(
        pl.when((pl.col('date') == '2026-01-03') & (pl.col('ts_code') == '000002.SZ'))
        .then(None).otherwise(pl.col('momentum_1m')).alias('momentum_1m'))
    out = normalize_features(frame, ['momentum_1m'])

    dates, matrix = _table(frame, 'momentum_1m')
    expected = np.full_like(matrix, np.nan)
    for row in range(matrix.shape[0]):
        values = matrix[row]
        ok = np.isfinite(values)
        clipped = _mad_clip(np.where(ok, values, np.nan))
        n = ok.sum()
        ranks = rankdata(clipped[ok], method='average')
        expected[row, ok] = ndtri((ranks - 0.5) / n)

    _, actual = _table(out, 'momentum_1m__z')
    np.testing.assert_allclose(actual, expected, rtol=0, atol=1e-12)
    assert 'momentum_1m__win' not in out.columns


def test_no_inline_quantile_winsorize_left_in_consumers() -> None:
    """静态守卫：三处调用方都不得再保留分位截断 / 内联 z 副本。"""
    scoring = (REPO_ROOT / 'src/advice/scoring.py').read_text(encoding='utf-8')
    assert 'from src.alpha.cross_section.preprocess import' in scoring
    assert 'cross_sectional import winsorize' not in scoring
    assert 'quantile(0.01' not in scoring
    assert 'def _z_expr' not in scoring

    for path in ('src/advice/factor_eval.py', 'src/quant/learning/labels.py'):
        text = (REPO_ROOT / path).read_text(encoding='utf-8')
        assert 'quantile(0.01' not in text, f'{path} 仍保留 1/99 分位截断内联副本'
        assert 'from src.alpha.cross_section.preprocess import' in text, path
        assert '.. deprecated::' in text, f'{path} 的兼容壳须标 deprecated'
