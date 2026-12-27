"""因子分层与 IC 链的合成面板测试。

覆盖：已知 IC 符号、分层单调性、缺失值处理、前视检测、宽/长表一致性、
requires_data 与 CLI 退出码。收益面板中的 ``ret`` 是当日已实现收益，
默认链路取下一交易日（``shift(-1)``）。
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.quant.factor_ic import (
    FactorICConfig,
    RequiresDataError,
    analyze_factor_ic,
    build_layer_portfolios,
    summarize_layers,
)
from src.quant.factor_ic.layers import _build_layer_portfolios_loop

ROOT = Path(__file__).resolve().parents[1]
CLI = ROOT / 'tools' / 'factor_ic.py'

DATES = pd.bdate_range('2024-01-02', periods=40)
CODES = [f'{index:06d}' for index in range(30)]


def _factor_wide(dates: pd.DatetimeIndex = DATES,
                 codes: list[str] = CODES, seed: int = 7) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    values = np.arange(len(codes), dtype='float64')[None, :]
    values = values + rng.normal(0.0, 0.1, size=(len(dates), len(codes)))
    return pd.DataFrame(values, index=dates, columns=codes)


def _return_wide(slope: float = 0.01, seed: int = 11,
                 dates: pd.DatetimeIndex = DATES,
                 codes: list[str] = CODES) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    values = slope * np.arange(len(codes), dtype='float64')[None, :]
    values = values + rng.normal(0.0, 0.0005, size=(len(dates), len(codes)))
    return pd.DataFrame(values, index=dates, columns=codes)


def _to_long(frame: pd.DataFrame, name: str) -> pd.DataFrame:
    wide = frame.copy()
    wide.index.name = 'date'
    long = wide.stack().rename(name).reset_index()
    long.columns = ['date', 'code', name]
    return long


def _validate(result) -> None:
    assert result.ic_daily['ic'].notna().all()
    assert result.ic_daily['rank_ic'].notna().all()
    assert np.isfinite(result.ic_summary['ic_mean'])
    assert np.isfinite(result.long_short['final_nav'])


def test_positive_ic_and_monotone_layers():
    result = analyze_factor_ic(_factor_wide(), _return_wide())
    _validate(result)
    assert result.config.quantiles == 5
    assert result.config.return_mode == 'next'
    assert result.ic_summary['rank_ic_mean'] > 0.9
    assert result.ic_summary['ic_mean'] > 0.9
    assert result.monotonicity > 0.9
    layers = result.layer_summary
    assert len(layers) == 5
    assert layers.loc['layer_1', 'ann_return'] < layers.loc['layer_5', 'ann_return']
    assert (layers['ann_return'].diff().dropna() > 0).all()
    assert result.long_short['final_nav'] > 1.0


def test_negative_ic_flips_direction():
    result = analyze_factor_ic(_factor_wide(), _return_wide(slope=-0.01))
    _validate(result)
    assert result.ic_summary['rank_ic_mean'] < -0.9
    assert result.monotonicity < -0.9
    assert result.layer_summary.loc['layer_1', 'ann_return'] > \
        result.layer_summary.loc['layer_5', 'ann_return']
    assert result.long_short['final_nav'] < 1.0


def test_ten_quantiles_supported():
    codes = [f'{index:06d}' for index in range(40)]
    result = analyze_factor_ic(
        _factor_wide(codes=codes), _return_wide(codes=codes),
        config=FactorICConfig(quantiles=10))
    _validate(result)
    assert len(result.layer_summary) == 10
    assert result.monotonicity > 0.9


def test_missing_values_are_dropped_not_filled():
    factor = _factor_wide()
    returns = _return_wide()
    factor.iloc[:5, :4] = np.nan
    returns.iloc[10, 5:9] = np.nan
    # 某天只留 3 只有效样本，低于 min_obs=5，应整体跳过该日 IC
    factor.iloc[20, 3:] = np.nan

    result = analyze_factor_ic(factor, returns)
    _validate(result)
    assert len(result.ic_daily) < len(DATES) - 1
    assert result.ic_daily['n_obs'].max() <= len(CODES)
    # 收益在 t 日缺失，影响的是 t-1 日的前瞻收益（fwd[t-1] = ret[t]）
    assert result.ic_daily.loc[DATES[9], 'n_obs'] == len(CODES) - 4
    assert DATES[20] not in result.ic_daily.index
    # 分层同样只用有效样本，缺值不补零
    assert (result.layer_daily.notna().all()).all()


def test_lookahead_switch_changes_ic_materially():
    """把 t+1 收益换成 t 收益（given 模式）后逐日 IC 应整体反号。"""
    factor = pd.DataFrame(
        np.tile(np.arange(len(CODES), dtype='float64'), (len(DATES), 1)),
        index=DATES, columns=CODES)
    sign = np.where(np.arange(len(DATES)) % 2 == 0, 1.0, -1.0)[:, None]
    returns = pd.DataFrame(
        0.01 * np.arange(len(CODES), dtype='float64')[None, :] * sign,
        index=DATES, columns=CODES)

    forward = analyze_factor_ic(factor, returns)
    peek = analyze_factor_ic(
        factor, returns, config=FactorICConfig(return_mode='given'))

    forward_ic = forward.ic_daily['rank_ic']
    peek_ic = peek.ic_daily['rank_ic']
    shared = forward_ic.index.intersection(peek_ic.index)
    assert len(shared) > 20
    diff = (forward_ic.loc[shared] - peek_ic.loc[shared]).abs()
    assert diff.mean() > 1.5
    assert (forward_ic.loc[shared] + peek_ic.loc[shared]).abs().max() < 1e-9
    # 默认链路必须是「下一交易日」，不允许拿当日收益冒名
    assert forward.config.return_mode == 'next'
    assert forward.ic_daily.loc[DATES[0], 'rank_ic'] == pytest.approx(-1.0, abs=1e-9)


def test_wide_and_long_inputs_agree():
    factor = _factor_wide()
    returns = _return_wide()
    wide = analyze_factor_ic(factor, returns)
    long = analyze_factor_ic(_to_long(factor, 'factor'), _to_long(returns, 'ret'))
    assert wide.ic_summary['rank_ic_mean'] == pytest.approx(
        long.ic_summary['rank_ic_mean'], abs=1e-12)
    assert wide.layer_summary.equals(long.layer_summary)


def test_explicit_value_columns():
    factor = _factor_wide()
    returns = _return_wide()
    # 数值列名不在别名表里，必须靠 factor_col 显式指定
    factor_long = _to_long(factor, 'raw_signal')
    result = analyze_factor_ic(factor_long, returns, factor_col='raw_signal')
    _validate(result)
    assert result.ic_summary['rank_ic_mean'] > 0.9


def test_requires_data_on_empty_and_missing_columns():
    with pytest.raises(RequiresDataError):
        analyze_factor_ic(pd.DataFrame(), _return_wide())
    with pytest.raises(RequiresDataError):
        # 长表有多个候选数值列，无法判定因子列
        analyze_factor_ic(
            pd.DataFrame({'date': DATES, 'code': CODES[0],
                          'a': 1.0, 'b': 2.0}),
            _return_wide())
    with pytest.raises(RequiresDataError):
        # 长表只有日期与代码，缺少数值列
        analyze_factor_ic(
            pd.DataFrame({'date': DATES[:5], 'code': CODES[0]}),
            _return_wide())


def test_requires_data_when_no_common_trading_days():
    factor = _factor_wide(dates=pd.bdate_range('2023-01-02', periods=10),
                          codes=CODES[:10])
    returns = _return_wide(dates=pd.bdate_range('2024-06-03', periods=10),
                           codes=CODES[:10])
    with pytest.raises(RequiresDataError):
        analyze_factor_ic(factor, returns)


def test_requires_data_when_too_few_codes_for_layers():
    codes = CODES[:6]
    with pytest.raises(RequiresDataError):
        analyze_factor_ic(_factor_wide(codes=codes), _return_wide(codes=codes))


def test_cli_requires_data_exit_code(tmp_path: Path):
    factor_path = tmp_path / 'factor.csv'
    returns_path = tmp_path / 'returns.csv'
    _to_long(_factor_wide(), 'factor').to_csv(factor_path, index=False)
    other_dates = pd.bdate_range('2025-01-02', periods=len(DATES))
    _to_long(_return_wide(dates=other_dates), 'ret').to_csv(
        returns_path, index=False)
    completed = subprocess.run(
        [sys.executable, str(CLI), '--factor', str(factor_path),
         '--returns', str(returns_path), '--output-dir', str(tmp_path / 'out')],
        cwd=str(ROOT), capture_output=True, text=True, encoding='utf-8')
    assert completed.returncode == 3, completed.stderr
    payload = json.loads(completed.stdout)
    assert payload['status'] == 'requires_data'
    assert payload['reason']
    assert not (tmp_path / 'out').exists()


def test_cli_parses_chinese_output_under_cp936(tmp_path: Path):
    """父进程按 UTF-8 读子进程 stdout：中文原因不得触发 UnicodeDecodeError。

    子进程在 Windows 下默认按 cp936 写管道，父进程按 UTF-8 解码会失败
    （``completed.stdout`` 为 None，随后 ``json.loads`` 崩）；用例覆盖这条路径。
    """
    factor_path = tmp_path / '因子面板_缺失.csv'
    returns_path = tmp_path / '收益面板.csv'
    _to_long(_return_wide(), 'ret').to_csv(returns_path, index=False)
    completed = subprocess.run(
        [sys.executable, str(CLI), '--factor', str(factor_path),
         '--returns', str(returns_path)],
        cwd=str(ROOT), capture_output=True, text=True, encoding='utf-8')
    assert completed.returncode == 3, completed.stderr
    assert completed.stdout is not None, '子进程输出中文后父进程解码失败'
    assert '\ufffd' not in completed.stdout, (
        f'父进程按 UTF-8 解码出现替换字符，说明子进程未按 UTF-8 写出：'
        f'{completed.stdout[:200]!r}')
    payload = json.loads(completed.stdout)
    assert payload['status'] == 'requires_data'
    assert '因子面板_缺失.csv' in payload['reason']


def test_default_min_obs_is_five_and_legacy_uses_three():
    assert FactorICConfig().min_obs == 5
    factor = _factor_wide()
    returns = _return_wide()
    # 某天只剩 3 只因子/收益均有效：默认 min_obs=5 跳过，legacy（min_obs=3）保留
    factor.iloc[20, 3:] = np.nan
    returns.iloc[21, 3:] = np.nan  # fwd[20] = ret[21]
    default = analyze_factor_ic(factor, returns)
    legacy = analyze_factor_ic(
        factor, returns, config=FactorICConfig(legacy=True))
    assert DATES[20] not in default.ic_daily.index
    assert DATES[20] in legacy.ic_daily.index
    assert legacy.config.legacy is True


def test_rank_domain_default_is_factor_full_domain():
    """默认在因子非空全域排名；legacy 在因子∩收益子集排名，层收益应不同。"""
    factor = _factor_wide()
    returns = _return_wide()
    returns.iloc[:, 5:15] = np.nan  # 中段标的收益缺失，仍参与默认排序域
    default = analyze_factor_ic(factor, returns)
    legacy = analyze_factor_ic(
        factor, returns, config=FactorICConfig(legacy=True))
    shared = default.layer_daily.index.intersection(legacy.layer_daily.index)
    diff = (default.layer_daily.loc[shared, 'layer_1']
            - legacy.layer_daily.loc[shared, 'layer_1']).abs().max()
    assert diff > 0.0 or (
        default.layer_daily.loc[shared, 'layer_5']
        - legacy.layer_daily.loc[shared, 'layer_5']).abs().max() > 0.0


def test_period_days_annualization_matches_actual_grid():
    """21 日网格：年化因子 = 252/21，不得按每期 1 交易日乘 252。"""
    result = analyze_factor_ic(
        _factor_wide(), _return_wide(),
        config=FactorICConfig(period_days=21))

    def expected_ann(series: pd.Series) -> float:
        values = series.dropna()
        return float((1.0 + values).prod()) ** (252 / 21 / len(values)) - 1.0

    assert result.long_short['ann_return'] == pytest.approx(
        expected_ann(result.layer_daily['long_short']), rel=1e-12, abs=1e-12)
    assert result.layer_summary.loc['layer_1', 'ann_return'] == pytest.approx(
        expected_ann(result.layer_daily['layer_1']), rel=1e-12, abs=1e-12)
    ls_std = float(result.layer_daily['long_short'].dropna().std(ddof=1))
    assert result.long_short['ann_vol'] == pytest.approx(
        ls_std * np.sqrt(252 / 21), rel=1e-12)


def test_period_days_must_be_positive():
    with pytest.raises(ValueError):
        FactorICConfig(period_days=0).validate()


def test_vectorized_layers_match_loop_reference():
    """向量化默认实现与逐日参考实现（同排序域）数值一致到 1e-12。"""
    rng = np.random.default_rng(23)
    factor = pd.DataFrame(rng.normal(size=(30, 40)), index=DATES[:30],
                          columns=[f'{i:06d}' for i in range(40)])
    returns = pd.DataFrame(rng.normal(0.001, 0.02, size=(30, 40)),
                           index=DATES[:30], columns=factor.columns)
    factor.iloc[3, :7] = np.nan
    returns.iloc[5, 10:19] = np.nan
    fast = build_layer_portfolios(factor, returns, quantiles=5,
                                  min_names_per_layer=2, rank_domain='factor')
    ref = _build_layer_portfolios_loop(factor, returns, quantiles=5,
                                       min_names_per_layer=2,
                                       rank_domain='factor')
    assert fast.daily.index.equals(ref.daily.index)
    for column in fast.daily.columns:
        gap = (fast.daily[column] - ref.daily[column]).abs().max()
        assert gap <= 1e-12, f'{column} 与参考实现差 {gap}'
    fast_summary, fast_ls, fast_mono = summarize_layers(fast, quantiles=5)
    ref_summary, ref_ls, ref_mono = summarize_layers(ref, quantiles=5)
    assert (fast_summary - ref_summary).abs().max().max() <= 1e-12
    assert abs(fast_mono - ref_mono) <= 1e-12
    for key, value in fast_ls.items():
        assert abs(value - ref_ls[key]) <= 1e-12, key


def test_cli_legacy_flag_marks_config(tmp_path: Path):
    factor_path = tmp_path / 'factor.csv'
    returns_path = tmp_path / 'returns.csv'
    _to_long(_factor_wide(), 'factor').to_csv(factor_path, index=False)
    _to_long(_return_wide(), 'ret').to_csv(returns_path, index=False)
    completed = subprocess.run(
        [sys.executable, str(CLI), '--factor', str(factor_path),
         '--returns', str(returns_path), '--legacy', '--period-days', '21'],
        cwd=str(ROOT), capture_output=True, text=True, encoding='utf-8')
    assert completed.returncode == 0, completed.stderr
    payload = json.loads(completed.stdout)
    assert payload['config']['legacy'] is True
    assert payload['config']['period_days'] == 21
    assert 'src/alpha/evaluation' in payload['caliber']


def test_cli_writes_outputs(tmp_path: Path):
    factor_path = tmp_path / 'factor.csv'
    returns_path = tmp_path / 'returns.csv'
    _to_long(_factor_wide(), 'factor').to_csv(factor_path, index=False)
    _to_long(_return_wide(), 'ret').to_csv(returns_path, index=False)
    out = tmp_path / 'out'
    completed = subprocess.run(
        [sys.executable, str(CLI), '--factor', str(factor_path),
         '--returns', str(returns_path), '--quantiles', '10',
         '--output-dir', str(out)],
        cwd=str(ROOT), capture_output=True, text=True, encoding='utf-8')
    assert completed.returncode == 0, completed.stderr
    payload = json.loads(completed.stdout)
    assert payload['status'] == 'ok'
    assert payload['config']['quantiles'] == 10
    assert (out / 'factor_ic_metrics.json').is_file()
    assert (out / 'factor_ic_report.md').is_file()
    daily = pd.read_csv(out / 'factor_ic_daily.csv')
    assert len(daily) == payload['n_ic_days']
    assert set(daily.columns) == {'date', 'ic', 'rank_ic', 'n_obs'}
    assert '分层组合' in (out / 'factor_ic_report.md').read_text(encoding='utf-8')
