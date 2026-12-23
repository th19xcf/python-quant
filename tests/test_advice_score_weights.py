#!/usr/bin/env python3

"""生产打分权重文件（F2）的单测：默认一致、错误处置、改权重即变结果。"""

from __future__ import annotations

import json
import math

import polars as pl
import pytest

from src.advice.config import (
    SCORE_WEIGHTS_PATH,
    TIER_PRESETS,
    build_tier_presets,
    load_score_weights,
    score_weights_sha256,
)
from src.advice.scoring import attach_score
from src.backtest.runner.errors import SpecError

#: 2026-12-23 之前的硬编码权重（冻结基线，逐值对拍用；容差比较不用 ``==``）
FROZEN_WEIGHTS: dict[str, tuple[tuple[str, float, float], ...]] = {
    'short': (
        ('momentum_1m', 0.30, -1.0),
        ('volume_momentum_20', 0.20, -1.0),
        ('ma20_gap', 0.20, -1.0),
        ('rsi_14', 0.10, -1.0),
        ('atr_pct', 0.20, -1.0),
    ),
    'mid': (
        ('momentum_3m', 0.30, -1.0),
        ('momentum_6m', 0.15, -1.0),
        ('trend_slope_60', 0.20, -1.0),
        ('sharpe_ratio_20', 0.15, -1.0),
        ('volatility_20', 0.20, -1.0),
    ),
    'long': (
        ('momentum_6m', 0.25, -1.0),
        ('momentum_12m', 0.25, -1.0),
        ('trend_slope_60', 0.20, -1.0),
        ('sharpe_ratio_20', 0.20, -1.0),
        ('max_drawdown_20', 0.10, 1.0),
    ),
}


def _document() -> dict:
    return json.loads(SCORE_WEIGHTS_PATH.read_text(encoding='utf-8'))


def _write(tmp_path, document: dict):
    document = dict(document)
    document['sha256'] = score_weights_sha256(document)
    path = tmp_path / 'advice_score_weights.json'
    path.write_text(json.dumps(document, ensure_ascii=False, indent=2),
                    encoding='utf-8')
    return path


def _long_frame() -> pl.DataFrame:
    rows = []
    for day, date_str in enumerate(('2026-01-05', '2026-01-06', '2026-01-07')):
        for code in range(5):
            rows.append({
                'date': date_str,
                'ts_code': f'00000{code}.SZ',
                'momentum_6m': 0.01 * (code + 1) + 0.001 * day,
                'momentum_12m': 0.02 * (code + 1) - 0.001 * day,
                'trend_slope_60': 0.005 * (code + 1),
                'sharpe_ratio_20': 0.1 * (code - 2) + 0.01 * day,
                'max_drawdown_20': 0.05 * (code + 1),
                'volume': 1_000_000.0,
            })
    return pl.DataFrame(rows)


def test_shipped_file_hash_and_versions() -> None:
    document = _document()
    assert document['sha256'] == score_weights_sha256(document)
    assert document['version'].strip()
    assert document['as_of'].strip()
    assert document['created_at'].strip()
    weights = load_score_weights()
    # 新增档位 factor_lib5（F3 第一批）不在冻结基线内：默认三档仍须逐一相等
    assert set(weights) - {'factor_lib5'} == set(FROZEN_WEIGHTS)


def test_default_weights_match_frozen_baseline() -> None:
    for key, expected in FROZEN_WEIGHTS.items():
        actual = tuple((spec.column, spec.weight, float(spec.direction))
                       for spec in TIER_PRESETS[key].factors)
        assert [item[0] for item in actual] == [item[0] for item in expected]
        for (_, weight, direction), (_, frozen_weight, frozen_direction) in zip(
                actual, expected, strict=True):
            assert math.isclose(weight, frozen_weight, rel_tol=0.0,
                                abs_tol=1e-12)
            assert direction == frozen_direction


def test_missing_file_raises_spec_error(tmp_path) -> None:
    with pytest.raises(SpecError, match='不可读'):
        load_score_weights(tmp_path / 'absent.json')


def test_missing_version_raises_spec_error(tmp_path) -> None:
    document = _document()
    document.pop('version')
    with pytest.raises(SpecError, match='version'):
        load_score_weights(_write(tmp_path, document))


def test_sha256_mismatch_raises_spec_error(tmp_path) -> None:
    document = _document()
    document['sha256'] = '0' * 64
    path = tmp_path / 'advice_score_weights.json'
    path.write_text(json.dumps(document, ensure_ascii=False), encoding='utf-8')
    with pytest.raises(SpecError, match='sha256'):
        load_score_weights(path)


def test_column_mismatch_raises_spec_error(tmp_path) -> None:
    document = _document()
    document['tiers']['short'][0]['column'] = 'momentum_1m_x'
    with pytest.raises(SpecError, match='momentum_1m_x'):
        load_score_weights(_write(tmp_path, document))


def test_unused_declared_column_raises_spec_error(tmp_path) -> None:
    document = _document()
    document['columns'].append('unused_column')
    with pytest.raises(SpecError, match='unused_column'):
        load_score_weights(_write(tmp_path, document))


def test_abnormal_weight_sum_raises_spec_error(tmp_path) -> None:
    document = _document()
    document['tiers']['mid'][0]['weight'] = 0.31
    with pytest.raises(SpecError, match='权重和'):
        load_score_weights(_write(tmp_path, document))


def test_modified_weights_change_scores(tmp_path) -> None:
    document = _document()
    for entry in document['tiers']['long']:
        if entry['column'] == 'max_drawdown_20':
            entry['direction'] = -1.0
    weights = load_score_weights(_write(tmp_path, document))
    modified = build_tier_presets(weights)['long']

    frame = _long_frame()
    baseline = attach_score(frame, TIER_PRESETS['long'])
    changed = attach_score(frame, modified)
    joined = baseline.select(['date', 'ts_code', 'score']).join(
        changed.select(['date', 'ts_code', 'score']), on=['date', 'ts_code'],
        suffix='_mod')
    diff_rows = joined.filter(
        (pl.col('score') - pl.col('score_mod')).abs() > 1e-9).height
    assert diff_rows > 0
