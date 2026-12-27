"""原生因子评估单测：IC、分层、换手、覆盖率、空数据与 CLI。

全部使用构造面板，不联网、不读写 ``data/``；输出只落 ``tmp_path``。
"""

from __future__ import annotations

import json
import math
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.alpha.evaluation.factor_analysis import (
    FactorAnalysisConfig,
    analyze_factor,
    assign_quantiles,
    compute_factor_rank_autocorr,
    compute_information_coefficient,
    compute_quantile_autocorr,
    compute_quantile_turnover,
    compute_rank_autocorrelation,
    render_html,
    render_markdown,
)
from tools.factor_report import main as factor_report_main


def synthetic_panel(n_days: int = 40, n_assets: int = 20,
                    noise: float = 0.002, seed: int = 11) -> pd.DataFrame:
    """构造"因子经 T+1 建仓后驱动前向收益"的面板，保证 1D IC 明显为正。

    评估口径为：信号日 T 的因子在 T+1 建仓，1D 收益取 T+1 → T+2 的价格变化，
    因此把收益写成由 T 日因子驱动（价格数组上落后两格）。
    """
    rng = np.random.default_rng(seed)
    dates = pd.bdate_range('2022-01-03', periods=n_days)
    factors = rng.normal(size=(n_days, n_assets))
    daily_return = np.zeros_like(factors)
    daily_return[2:] = 0.01 * factors[:-2] + noise * rng.normal(
        size=(n_days - 2, n_assets))
    prices = 10.0 * np.cumprod(1.0 + daily_return, axis=0)
    codes = [f'{index:06d}.SZ' for index in range(n_assets)]
    rows = [
        {
            'ts_code': code,
            'date': dates[day],
            'open': prices[day, asset],
            'close': prices[day, asset],
            'factor': factors[day, asset],
        }
        for asset, code in enumerate(codes)
        for day in range(n_days)
    ]
    return pd.DataFrame(rows)


@pytest.fixture()
def config() -> FactorAnalysisConfig:
    return FactorAnalysisConfig(factor_column='factor', periods=(1, 2),
                                quantiles=5)


def test_ic_and_quantile_signal(config):
    result = analyze_factor(synthetic_panel(), config)
    row = result.summary.loc['1D']

    assert row['n_dates'] > 20
    assert row['ic_mean'] > 0.5
    assert row['rank_ic_mean'] > 0.5
    assert row['rank_icir'] > 0
    assert row['ic_positive_ratio'] > 0.8
    assert row['long_short_return'] > 0
    assert row['long_short_win_ratio'] > 0.8
    assert row['quantile_monotonicity'] > 0.8
    # 首日无前一日信号、末日无后继交易日，覆盖率略低于 1
    assert 0.95 <= row['coverage_mean'] <= 1.0
    # 分层收益首尾应明显分开
    quantiles = result.quantile_returns['1D']
    assert quantiles.loc[5] > quantiles.loc[1]
    assert result.meta['n_dates'] == 40
    assert result.meta['n_assets'] == 20


def test_pearson_and_spearman_differ_on_nonlinear_relation():
    index = pd.DatetimeIndex(['2024-01-02'])
    factor = pd.DataFrame([[-3.0, -2.0, -1.0, 1.0, 2.0, 3.0]],
                          columns=list('abcdef'), index=index)
    forward = factor ** 3

    pearson = compute_information_coefficient(factor, forward, 'pearson')
    spearman = compute_information_coefficient(factor, forward, 'spearman')

    assert spearman.iloc[0] == pytest.approx(1.0)
    assert pearson.iloc[0] < spearman.iloc[0]


def test_quantile_turnover_and_rank_autocorrelation():
    dates = pd.date_range('2024-01-02', periods=2, freq='B')
    stable = pd.DataFrame(
        {'A': [1, 1], 'B': [1, 1], 'C': [2, 2], 'D': [2, 2]}, index=dates)
    turnover = compute_quantile_turnover(stable, 2)
    assert math.isnan(turnover.iloc[0])
    assert turnover.iloc[1] == pytest.approx(0.0)
    assert compute_rank_autocorrelation(stable).iloc[1] == pytest.approx(1.0)

    rotated = pd.DataFrame(
        {'A': [1, 2], 'B': [1, 2], 'C': [2, 1], 'D': [2, 1]}, index=dates)
    rotated_turnover = compute_quantile_turnover(rotated, 2)
    assert rotated_turnover.iloc[1] == pytest.approx(1.0)


def test_autocorrelation_three_keys_coexist_with_legacy_values(config):
    """三键并存：旧键 rank_autocorrelation 与 quantile_autocorr 数值逐位一致。"""
    result = analyze_factor(synthetic_panel(), config)
    turnover = result.turnover

    for key in ('rank_autocorrelation', 'quantile_autocorr',
                'factor_rank_autocorr'):
        assert key in turnover.columns
    pd.testing.assert_series_equal(
        turnover['rank_autocorrelation'], turnover['quantile_autocorr'],
        check_names=False)
    # 因子秩自相关与分位归属自相关不是同一条序列（语义不同）
    assert turnover['factor_rank_autocorr'].notna().sum() > 0
    assert abs(float(turnover['factor_rank_autocorr'].mean()
                     - turnover['quantile_autocorr'].mean())) > 1e-6


def test_factor_rank_autocorr_distinguishes_raw_rank_jitter():
    """分组不变、组内原始秩互换：分位归属自相关=1，原始因子秩自相关下降。"""
    dates = pd.date_range('2024-01-02', periods=2, freq='B')
    day1 = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]
    day2 = [2.0, 1.0, 3.0, 5.0, 4.0, 6.0]   # 两层成员不变，仅组内前后互换
    factor = pd.DataFrame([day1, day2], index=dates, columns=list('abcdef'))

    assigned = assign_quantiles(factor, 2)
    assert assigned.iloc[0].tolist() == assigned.iloc[1].tolist()

    assert compute_quantile_autocorr(assigned).iloc[1] == pytest.approx(1.0)
    raw = compute_factor_rank_autocorr(factor)
    assert raw.iloc[1] == pytest.approx(15.5 / 17.5, abs=1e-12)
    assert raw.iloc[1] < compute_quantile_autocorr(assigned).iloc[1]

    same = pd.DataFrame([day1, day1], index=dates, columns=list('abcdef'))
    assert compute_factor_rank_autocorr(same).iloc[1] == pytest.approx(1.0)


def test_missing_values_reduce_coverage_without_crash(config):
    panel = synthetic_panel()
    panel.loc[panel.index % 7 == 0, 'factor'] = np.nan
    panel.loc[panel.index % 11 == 0, 'open'] = np.nan

    result = analyze_factor(panel, config)
    row = result.summary.loc['1D']

    assert 0 < row['coverage_mean'] < 1
    assert math.isfinite(row['rank_ic_mean'])
    assert result.meta['n_valid_pairs'] > 0
    assert result.coverage['coverage'].max() <= 1.0


def test_empty_and_short_panel_raise(config):
    empty = pd.DataFrame(columns=['ts_code', 'date', 'open', 'factor'])
    with pytest.raises(ValueError, match='为空'):
        analyze_factor(empty, config)

    short = synthetic_panel()
    short = short[short['date'] == short['date'].iloc[0]]
    with pytest.raises(ValueError, match='交易日'):
        analyze_factor(short, config)


def test_long_short_is_nan_when_bottom_quantile_empty():
    """5 分位但只有 4 只股票（Q1 恒空）：多空必须是 NaN，不是「最大−最小」。"""
    config = FactorAnalysisConfig(factor_column='factor', periods=(1,),
                                  quantiles=5)
    result = analyze_factor(synthetic_panel(n_assets=4), config)

    spread = result.long_short['1D']
    assert spread.isna().all(), (
        f'Q1 为空时多空应为 NaN（不可比），旧算法会把 Q5−Q2 当多空：'
        f'非空 {spread.dropna().head(3).to_dict()}')
    row = result.summary.loc['1D']
    assert math.isnan(row['long_short_return'])
    assert row['long_short_comparable_days'] == 0
    assert row['long_short_uncomparable_days'] == len(spread)


def test_long_short_equals_top_minus_bottom_quantile(config):
    """正常分组时多空 = Q5 − Q1（不是「可用组最大−最小」）。"""
    result = analyze_factor(synthetic_panel(n_assets=20), config)
    quantiles = result.quantile_returns['1D']

    assert result.summary.loc['1D', 'long_short_return'] == pytest.approx(
        quantiles.loc[5] - quantiles.loc[1], abs=1e-12)
    assert result.summary.loc['1D', 'long_short_uncomparable_days'] == 0


def test_yearly_and_segment_summary():
    config = FactorAnalysisConfig(
        factor_column='factor',
        periods=(1,),
        quantiles=4,
        segments=(('H1', '2022-01-01', '2022-06-30'),
                  ('H2', '2022-07-01', '2022-12-31')),
    )
    result = analyze_factor(synthetic_panel(), config)

    assert set(result.yearly['label']) == {'2022'}
    assert set(result.yearly['scope']) == {'year'}
    assert list(result.segments['label'].unique()) == ['H1', 'H2']
    assert result.segments.loc[result.segments['label'] == 'H1',
                               'n_dates'].iloc[0] > 0
    assert result.segments.loc[result.segments['label'] == 'H2',
                               'n_dates'].iloc[0] == 0


def test_tear_sheet_renderers_contain_sections(config):
    result = analyze_factor(synthetic_panel(), config)

    markdown = render_markdown(result)
    assert '# 因子评估报告' in markdown
    assert '关键指标' in markdown
    assert '年度汇总' in markdown
    assert '分层平均收益' in markdown
    assert 'nan' not in markdown.lower()

    html = render_html(result)
    assert '<table' in html
    assert '关键指标' in html
    assert 'factor' in html


def test_cli_requires_data_for_missing_panel(tmp_path, capsys):
    output_dir = tmp_path / 'out'
    code = factor_report_main([
        '--panel', str(tmp_path / 'missing.parquet'),
        '--factor', 'factor',
        '--output-dir', str(output_dir),
    ])
    payload = json.loads(capsys.readouterr().out.strip())

    assert code == 0
    assert payload['status'] == 'requires_data'
    assert '不存在' in payload['reason']
    assert not output_dir.exists()


def test_cli_writes_reports_from_parquet(tmp_path, capsys):
    panel_path = tmp_path / 'panel.parquet'
    synthetic_panel().to_parquet(panel_path)
    output_dir = tmp_path / 'out'

    code = factor_report_main([
        '--panel', str(panel_path),
        '--factor', 'factor',
        '--periods', '1,2',
        '--quantiles', '4',
        '--output-dir', str(output_dir),
        '--format', 'both',
    ])
    payload = json.loads(capsys.readouterr().out.strip())

    assert code == 0, payload
    assert payload['status'] == 'ok'
    for key in ('markdown', 'html', 'json'):
        path = Path(payload['reports'][key])
        assert path.exists() and path.stat().st_size > 0
    markdown = Path(payload['reports']['markdown']).read_text(encoding='utf-8')
    assert 'factor' in markdown
    assert '关键指标' in markdown


def test_cli_merges_separate_price_panel(tmp_path, capsys):
    panel = synthetic_panel()
    price_panel = panel[['ts_code', 'date', 'open']].copy()
    factor_panel = panel[['ts_code', 'date', 'factor']].copy()
    factor_path = tmp_path / 'factor.parquet'
    price_path = tmp_path / 'price.parquet'
    factor_panel.to_parquet(factor_path)
    price_panel.to_parquet(price_path)

    code = factor_report_main([
        '--panel', str(factor_path),
        '--factor', 'factor',
        '--price-panel', str(price_path),
        '--periods', '1',
        '--output-dir', str(tmp_path / 'out'),
        '--format', 'md',
    ])
    payload = json.loads(capsys.readouterr().out.strip())

    assert code == 0, payload
    assert payload['status'] == 'ok'
    assert payload['n_assets'] == 20
    assert Path(payload['reports']['markdown']).exists()


def test_cli_requires_separate_price_panel_when_price_column_missing(
        tmp_path, capsys):
    factor_panel = synthetic_panel()[['ts_code', 'date', 'factor']].copy()
    factor_path = tmp_path / 'factor.parquet'
    factor_panel.to_parquet(factor_path)

    code = factor_report_main([
        '--panel', str(factor_path),
        '--factor', 'factor',
        '--output-dir', str(tmp_path / 'out'),
    ])
    payload = json.loads(capsys.readouterr().out.strip())

    assert code == 0
    assert payload['status'] == 'requires_data'
    assert '--price-panel' in payload['reason']
