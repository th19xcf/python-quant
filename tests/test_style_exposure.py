"""本地风格暴露面板单测：合成数据 + 临时列存，不依赖真实 data/。"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import polars as pl
import pytest
from loguru import logger

from src.risk.style_exposure import (
    STYLE_COLUMNS,
    build_style_exposure,
    load_local_style_features,
    panel_exposures_by_style,
)

DATES = [dt.date(2024, 1, day) for day in (2, 3, 4, 5, 8)]


def _panel(days: int = 5, codes: int = 8) -> pl.DataFrame:
    rows = []
    for step, day in enumerate(DATES[:days]):
        for index in range(codes):
            rows.append({
                'date': day,
                'ts_code': f'{index:06d}.SZ',
                'industry_l1': '银行' if index < codes / 2 else '电子',
                'total_mv': 1e5 * (index + 1) * (1 + 0.1 * step),
                'ep': 0.01 * (index + 1),
                'bp': 0.2 * (index + 1),
                'dy': 0.01 * (index + 1),
                'roe_ttm': 0.05 * (index + 1),
                'debt_ratio': 0.3 + 0.05 * index,
                'revenue_yoy': 0.1 * index,
                'net_profit_yoy': 0.08 * index,
                'ret': 0.01 * (index - codes / 2),
                'turn': 1.0 + 0.1 * index,
            })
    return pl.DataFrame(rows)


def _observed(result) -> list[str]:
    coverage = result.coverage
    return [row['style'] for row in coverage.to_dicts() if row['n_obs'] > 0]


def test_columns_status_and_zscore():
    result = build_style_exposure(_panel(), min_obs=4, min_group_size=2)
    assert list(result.frame.columns) == ['date', 'ts_code', *STYLE_COLUMNS.values()]
    assert set(result.status) == set(STYLE_COLUMNS.values())
    assert not result.unavailable()
    assert result.standardize == 'zscore'
    observed = _observed(result)
    assert 'local_style_size' in observed and 'local_style_value' in observed
    means = result.frame.select(
        [pl.col(name).mean().alias(name) for name in observed]).to_dicts()[0]
    for name in observed:
        assert abs(means[name]) < 1e-8, f'{name} 截面均值未归零：{means[name]}'
    stds = result.frame.select(
        [pl.col(name).std().alias(name) for name in observed]).to_dicts()[0]
    for name in observed:
        assert 0.5 < stds[name] < 1.2, f'{name} 不是 z-score 量级：{stds[name]}'


def test_size_is_industry_neutral_only():
    frame = _panel()
    result = build_style_exposure(frame, min_obs=4, min_group_size=2)
    merged = result.frame.join(
        frame.select('date', 'ts_code', 'industry_l1'), on=['date', 'ts_code'])
    grouped = merged.group_by(['date', 'industry_l1']).agg(
        pl.col('local_style_size').mean().alias('mean')).filter(
        pl.col('mean').is_not_null())
    assert grouped.height > 0
    assert grouped['mean'].abs().max() < 1e-8


def test_unavailable_is_null_not_zero():
    frame = _panel().drop(['dy', 'roe_ttm', 'debt_ratio'])
    result = build_style_exposure(frame, min_obs=4, min_group_size=2)
    for name in ('local_style_dividend', 'local_style_profitability',
                 'local_style_leverage'):
        assert result.status[name] == 'unavailable'
        assert result.frame[name].is_not_null().sum() == 0
        assert name in result.unavailable()
    exposures = result.daily_exposures(DATES[0])
    first = next(iter(exposures.values()))
    assert 'local_style_dividend' not in first
    coverage = result.coverage.filter(pl.col('style') == 'local_style_dividend')
    assert coverage['n_obs'][0] == 0


def test_momentum_and_volatility_with_history():
    dates = [dt.date(2023, 1, 1) + dt.timedelta(days=offset) for offset in range(300)]
    rows = []
    for step, day in enumerate(dates):
        for index, drift in enumerate((0.01, -0.01, 0.0)):
            rows.append({
                'date': day, 'ts_code': f'{index:06d}.SZ',
                'industry_l1': '银行', 'total_mv': 1e5 * (index + 1),
                'ret': drift,
            })
    result = build_style_exposure(pl.DataFrame(rows), min_obs=2, min_group_size=2,
                                  liquidity_window=5)
    for name in ('local_style_momentum', 'local_style_volatility',
                 'local_style_residual_vol'):
        assert result.status[name] == 'ok'
    last = result.frame.filter(pl.col('date') == dates[-1]).sort('ts_code')
    momentum = last['local_style_momentum'].to_list()
    assert momentum[0] is not None and momentum[0] > momentum[1]


def test_value_partial_component_is_counted_not_zero():
    """合法退化：个别行缺分量 → 按有效分量取均值，只在 diagnostics 计数。"""
    frame = _panel().with_columns(
        pl.when((pl.col('ts_code') == '000000.SZ') & (pl.col('date') == DATES[0]))
          .then(None).otherwise(pl.col('bp')).alias('bp'))
    messages: list[str] = []
    sink_id = logger.add(messages.append, level='DEBUG', format='{message}')
    try:
        result = build_style_exposure(frame, min_obs=4, min_group_size=2)
    finally:
        logger.remove(sink_id)
    entry = result.diagnostics['local_style_value']
    assert entry['used'] == ['ep', 'bp']
    assert entry['missing_column'] == [] and entry['all_null_column'] == []
    assert entry['n_partial'] == 1 and entry['n_no_component'] == 0
    assert result.status['local_style_value'] == 'ok'
    # 该行仍用 ep 单独算出暴露（不是 0、也不是空）
    value = result.frame.filter(
        (pl.col('ts_code') == '000000.SZ') & (pl.col('date') == DATES[0])
    )['local_style_value'][0]
    assert value is not None and abs(value) > 1e-8
    assert any('仅用部分分量' in m for m in messages), messages


def test_component_all_missing_warns_and_stays_unavailable():
    """计算失败：分量列全缺 → 风格 unavailable，整列 null 并告警。"""
    frame = _panel().drop(['ep', 'bp'])
    messages: list[str] = []
    sink_id = logger.add(messages.append, level='WARNING', format='{message}')
    try:
        result = build_style_exposure(frame, min_obs=4, min_group_size=2)
    finally:
        logger.remove(sink_id)
    assert result.status['local_style_value'] == 'unavailable'
    assert result.frame['local_style_value'].is_not_null().sum() == 0
    entry = result.diagnostics['local_style_value']
    assert entry['used'] == []
    assert entry['missing_column'] == ['ep', 'bp']
    assert entry['n_no_component'] == frame.height
    assert any('分量全缺' in m for m in messages), messages


def test_required_columns_raise():
    with pytest.raises(ValueError, match='industry_l1'):
        build_style_exposure(_panel().drop('industry_l1'))
    with pytest.raises(ValueError, match='total_mv'):
        build_style_exposure(_panel().drop('total_mv'))


def test_panel_exposures_by_style():
    result = build_style_exposure(_panel(), min_obs=4, min_group_size=2)
    panels = panel_exposures_by_style(result)
    assert set(panels) == set(STYLE_COLUMNS.values())
    assert panels['local_style_size'].columns == ['date', 'ts_code', 'exposure']


def _write_store(root: Path) -> None:
    (root / 'meta' / 'financials').mkdir(parents=True)
    (root / 'factors').mkdir()
    (root / 'quotes' / 'stock' / 'sz').mkdir(parents=True)
    days = [dt.date(2024, 1, day) for day in (2, 3, 4)]
    codes = ['000001.SZ', '000002.SZ', '000004.SZ', '000005.SZ', '000006.SZ']
    pl.DataFrame([{
        'ts_code': code, 'trade_date': day, 'total_mv': 1e5 * (index + 1),
        'dv_ratio': 0.01 * (index + 1),
    } for index, code in enumerate(codes) for day in days]).write_parquet(
        root / 'meta' / 'financials' / 'valuation_daily.parquet')
    pl.DataFrame([{
        'ts_code': code, 'signal_date': day, 'ep': 0.01 * (index + 1),
        'bp': 0.2 * (index + 1), 'dy': 0.01 * (index + 1),
        'roe_ttm': 0.1 * (index + 1), 'industry_l1': '银行',
    } for index, code in enumerate(codes) for day in days]).write_parquet(
        root / 'factors' / 'factor_panel.parquet')
    pl.DataFrame([{
        'ts_code': code, 'trade_date': day, 'turn': 1.0 + index,
    } for index, code in enumerate(codes) for day in days]).write_parquet(
        root / 'factors' / 'stock_turnover.parquet')
    pl.DataFrame([{
        'ts_code': code, 'ann_date': dt.date(2023, 12, 1),
        'end_date': dt.date(2023, 9, 30),
        'revenue_yoy': 0.1 * (index + 1),
        'net_profit_yoy': 0.08 * (index + 1),
    } for index, code in enumerate(codes)]).write_parquet(
        root / 'meta' / 'financials' / 'income.parquet')
    pl.DataFrame([{
        'ts_code': code, 'ann_date': dt.date(2023, 12, 1),
        'end_date': dt.date(2023, 9, 30), 'debt_ratio': 0.3 + 0.1 * index,
    } for index, code in enumerate(codes)]).write_parquet(
        root / 'meta' / 'financials' / 'balance.parquet')
    for index, code in enumerate(codes):
        pl.DataFrame([{
            'date': day, 'ts_code': code, 'close': 10.0 + step + index,
            'hfq_factor': 1.0,
        } for step, day in enumerate(days)]).write_parquet(
            root / 'quotes' / 'stock' / 'sz' / f'{code}.parquet')


def test_load_local_style_features_from_tmp_store(tmp_path):
    _write_store(tmp_path)
    frame = load_local_style_features('2024-01-01', '2024-01-10', root=tmp_path)
    assert frame.height == 15
    assert frame['ret'].is_not_null().sum() == 10
    assert frame['debt_ratio'].is_not_null().sum() == 15
    assert frame['turn'].is_not_null().sum() == 15
    result = build_style_exposure(frame, min_obs=2, min_group_size=1)
    assert 'local_style_profitability' in _observed(result)


def test_loader_requires_valuation(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_local_style_features('2024-01-01', '2024-01-10', root=tmp_path)
