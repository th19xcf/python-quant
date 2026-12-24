"""L3 横截面输入（S4 残留样本段）单元与端到端测试。"""

from __future__ import annotations

import math
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from tools import l3_contract as contract
from tools import l3_cross_section as cross_section
from tools import l3_frozen_sample as frozen_sample
from tools import l3_pipeline as pipeline
from tools import l3_shadow_guard as guard
from tools import l3_windows as windows_mod


def _weekdays(start: date, count: int) -> list[date]:
    out: list[date] = []
    day = start
    while len(out) < count:
        if day.weekday() < 5:
            out.append(day)
        day += timedelta(days=1)
    return out


def _frames(codes: list[str], days: list[date], *, seed: int = 1,
            noise: float = 0.008) -> dict[str, pl.DataFrame]:
    rng = np.random.default_rng(seed)
    n_days = len(days)
    n_codes = len(codes)
    state = rng.normal(0.0, 1.0, n_codes)
    returns = np.empty((n_days, n_codes), dtype=float)
    for index in range(n_days):
        state = 0.95 * state + rng.normal(0.0, 0.3, n_codes)
        returns[index] = 0.0002 + 0.0008 * state + rng.normal(0.0, noise, n_codes)
    frames: dict[str, pl.DataFrame] = {}
    for column, code in enumerate(codes):
        close = 100.0 * np.cumprod(1.0 + returns[:, column])
        open_ = close * (1.0 + rng.normal(0.0, 0.0004, n_days))
        frames[code] = pl.DataFrame({
            'date': days,
            'open': open_,
            'high': np.maximum(open_, close) * 1.002,
            'low': np.minimum(open_, close) * 0.998,
            'close': close,
            'volume': np.full(n_days, 1_000_000.0),
        })
    return frames


def _provider(frames: dict[str, pl.DataFrame]):
    def provider(codes, start, end, frequency, adjustment, as_of):
        return {code: frames[code] for code in codes}

    return provider


def _unit_spec(codes: list[str], start: str) -> dict:
    return {
        'hold_period_h': 5,
        'signal_definition': {
            'input_fields': ['close', 'high', 'low', 'open', 'volume'],
            'lookback': 3,
            'lag': 1,
            'transform_params': {
                'winsorize': 'none', 'winsorize_threshold': None,
                'standardize': 'zscore', 'missing': 'drop',
            },
        },
        'ic_definition': {'method': 'spearman', 'forward_price': 'open'},
        'stock_universe': {'codes': codes, 'start': start},
    }


def _frozen(spec: dict, frames: dict[str, pl.DataFrame], start: str,
            end: str, *, full: bool = True) -> dict:
    return frozen_sample.build_frozen_sample(
        spec, end, start=start, provider=_provider(frames),
        require_full_coverage=full)


def _codes(count: int) -> list[str]:
    return [f'{600000 + index:06d}.SH' for index in range(count)]


@pytest.fixture(autouse=True)
def _isolated_st_names(monkeypatch):
    """单测不依赖本地 ST 原始表；ST 用例显式传 ``st_intervals``。"""
    monkeypatch.setattr(cross_section, 'load_st_intervals',
                        lambda path=None: {})


def test_normal_cross_section_builds_rank_ic_sequence():
    codes = _codes(130)
    days = _weekdays(date(2020, 1, 1), 200)
    frames = _frames(codes, days, seed=3)
    spec = _unit_spec(codes, days[0].isoformat())
    frozen = _frozen(spec, frames, days[0].isoformat(), days[-1].isoformat())
    windows = windows_mod.build_windows(
        frozen, frames, h=5, line='cs_top_decile_long', min_valid_stocks=100)

    result = cross_section.build_cross_section(spec, frozen, frames, windows)

    assert result['data_sufficient'] is True
    assert len(result['rank_ic']) >= 30
    assert np.isfinite(result['rank_ic']).all()
    assert result['panel']['signal'].shape == (len(result['rank_ic']), 130)
    assert len(result['decile_annual_net_excess']) == 10
    assert result['metadata']['neutralization'] == 'none'
    assert result['execution_signal']
    assert result['metadata']['new_stock_days'] == 60


def test_single_symbol_cross_section_reports_insufficient():
    codes = _codes(1)
    days = _weekdays(date(2020, 1, 1), 200)
    frames = _frames(codes, days, seed=4)
    spec = _unit_spec(codes, days[0].isoformat())
    frozen = _frozen(spec, frames, days[0].isoformat(), days[-1].isoformat())
    windows = windows_mod.build_windows(
        frozen, frames, h=5, line='cs_top_decile_long', min_valid_stocks=1)

    result = cross_section.build_cross_section(
        spec, frozen, frames, windows, min_valid_stocks=1)

    assert result['data_sufficient'] is False
    assert result['reasons'] == ['no_valid_cross_section_window']
    assert result['rank_ic'] == []


def test_frozen_range_too_short_raises_window_error():
    codes = _codes(1)
    days = _weekdays(date(2020, 1, 1), 10)
    frames = _frames(codes, days, seed=5)
    spec = _unit_spec(codes, days[0].isoformat())
    frozen = _frozen(spec, frames, days[0].isoformat(), days[-1].isoformat())

    with pytest.raises(windows_mod.WindowDataError):
        windows_mod.build_windows(
            frozen, frames, h=5, line='cs_top_decile_long', min_valid_stocks=1)


def test_new_stock_excluded_until_sixty_trading_days():
    codes = _codes(120)
    days = _weekdays(date(2020, 1, 1), 200)
    frames = _frames(codes, days, seed=6)
    spec = _unit_spec(codes, days[0].isoformat())
    frozen = _frozen(spec, frames, days[0].isoformat(), days[-1].isoformat())
    windows = windows_mod.build_windows(
        frozen, frames, h=5, line='cs_top_decile_long', min_valid_stocks=100)
    new_code = codes[-1]
    list_dates = {new_code: days[20].isoformat()}

    result = cross_section.build_cross_section(
        spec, frozen, frames, windows, list_dates=list_dates)

    assert result['data_sufficient'] is True
    assert result['stock_counts'][0] == 119
    assert max(result['stock_counts']) == 120


def _delisting_env():
    codes = _codes(12)
    days = _weekdays(date(2020, 1, 1), 200)
    frames = _frames(codes, days, seed=7)
    delisted = codes[-1]
    frames[delisted] = frames[delisted].head(100)
    spec = _unit_spec(codes, days[0].isoformat())
    frozen = _frozen(
        spec, frames, days[0].isoformat(), days[-1].isoformat(), full=False)
    windows = windows_mod.build_windows(
        frozen, frames, h=5, line='cs_top_decile_long', min_valid_stocks=11)
    return delisted, frames, spec, frozen, windows


def _open_entry(frames: dict[str, pl.DataFrame], code: str,
                signal_date: date) -> tuple[date, float]:
    frame = frames[code]
    dates = frame['date'].to_list()
    entry = next(day for day in dates if day > signal_date)
    values = dict(zip(dates, frame['open'].to_list(), strict=True))
    return entry, values[entry]


def test_delisting_default_recovery_is_half_last_close():
    delisted, frames, spec, frozen, windows = _delisting_env()

    result = cross_section.build_cross_section(
        spec, frozen, frames, windows, min_pairs=3, min_valid_stocks=11)

    assert result['delisting']
    record = result['delisting'][0]
    assert record['basis'] == '折价'
    assert record['forward_return_zero_recovery'] is None
    window = next(item for item in windows['windows']
                  if item['window_id'] == record['window_id'])
    frame = frames[delisted]
    dates = frame['date'].to_list()
    close = dict(zip(dates, frame['close'].to_list(), strict=True))
    _, start = _open_entry(frames, delisted,
                           date.fromisoformat(window['signal_date']))
    last_close = close[dates[-1]]
    expected = 0.5 * last_close / start - 1.0
    assert math.isclose(record['forward_return'], expected,
                        rel_tol=0, abs_tol=1e-12)


def test_delisting_recovery_override_uses_provided_price():
    delisted, frames, spec, frozen, windows = _delisting_env()
    frame = frames[delisted]
    dates = frame['date'].to_list()
    close = dict(zip(dates, frame['close'].to_list(), strict=True))
    last_close = close[dates[-1]]

    result = cross_section.build_cross_section(
        spec, frozen, frames, windows, min_pairs=3, min_valid_stocks=11,
        delisting_recovery={delisted: {'price': last_close, 'basis': '清算'}})

    record = result['delisting'][0]
    assert record['basis'] == '清算'
    window = next(item for item in windows['windows']
                  if item['window_id'] == record['window_id'])
    _, start = _open_entry(frames, delisted,
                           date.fromisoformat(window['signal_date']))
    assert math.isclose(record['forward_return'], last_close / start - 1.0,
                        rel_tol=0, abs_tol=1e-12)


def test_zero_recovery_sensitivity_column_is_reported_alongside_discount():
    delisted, frames, spec, frozen, windows = _delisting_env()

    result = cross_section.build_cross_section(
        spec, frozen, frames, windows, min_pairs=3, min_valid_stocks=11)

    assert result['metadata']['delisting_default_basis'] == '折价'
    assert result['metadata']['zero_recovery_basis'] == 'drop_delisted'
    assert len(result['long_excess_zero_recovery']) == result['n_windows']
    assert result['long_excess'] and all(
        math.isfinite(value) for value in result['long_excess'])
    assert result['delisting']
    assert all(record['forward_return_zero_recovery'] is None
               for record in result['delisting'])
    discounted = {record['window_id'] for record in result['delisting']}
    for position, window_id in enumerate(result['window_ids']):
        if window_id in discounted:
            value = result['long_excess_zero_recovery'][position]
            assert math.isnan(value) or math.isfinite(value)


def _manual_env(h: int = 2):
    codes = [f'{600000 + index:06d}.SH' for index in range(5)]
    days = _weekdays(date(2020, 1, 1), 8)
    frames: dict[str, pl.DataFrame] = {}
    for index, code in enumerate(codes):
        base = 10.0 + index
        entry = 100.0 + index
        forward = 0.05 * (index + 1)
        frames[code] = pl.DataFrame({
            'date': days,
            'open': [7.0, 8.0, entry, entry * 1.02,
                     entry * (1.0 + forward), entry, entry, entry],
            'close': [base + 0.1 * (index + 1) * step for step in range(8)],
            'volume': [1_000_000.0] * len(days),
        })
    frozen = {'universe': codes, 'sample_start': days[0].isoformat()}
    windows = {
        'line': 'cs_bottom_decile_long', 'h': h, 'K_void': 0,
        'windows': [{
            'window_id': 'cs#0000', 'index': 0,
            'line': 'cs_bottom_decile_long',
            'segment': 0, 'start': days[2].isoformat(),
            'end': days[2 + h].isoformat(),
            'days': [day.isoformat() for day in days[2:2 + h]],
            'day_count': h, 'signal_date': days[1].isoformat(),
            'observation_start': None, 'observation_end': None,
            'void': False, 'void_reason': None, 'missing_days': [],
        }],
    }
    spec = {
        'hold_period_h': h,
        'signal_definition': {'lookback': 1},
        'ic_definition': {'method': 'spearman', 'forward_price': 'open'},
    }
    return codes, days, frames, frozen, windows, spec


def test_forward_return_uses_next_open_to_open_at_h_plus_one():
    codes, days, frames, frozen, windows, spec = _manual_env()

    result = cross_section.build_cross_section(
        spec, frozen, frames, windows, st_intervals={},
        min_pairs=3, min_valid_stocks=3)

    assert result['n_windows'] == 1
    forwards = result['panel']['forward_returns'][0]
    # t+1 开盘 100 → t+3（h=2）开盘 105；收盘价（约 10 元）完全不参与
    assert forwards[0] == pytest.approx(105.0 / 100.0 - 1.0, rel=0, abs=1e-12)
    assert forwards[-1] == pytest.approx(0.25, rel=0, abs=1e-12)
    assert result['metadata']['forward'] == (
        'open[signal_date+1]/open[signal_date+h+1]-1')
    assert result['metadata']['forward_price'] == 'open'


def test_st_codes_are_removed_from_pool_and_groups():
    codes, days, frames, frozen, windows, spec = _manual_env()

    result = cross_section.build_cross_section(
        spec, frozen, frames, windows,
        st_intervals={codes[0]: [(days[0], days[-1])]},
        min_pairs=2, min_valid_stocks=2)

    assert result['metadata']['st_filter'] == 'wired:tushare_namechange'
    assert result['stock_counts'] == [len(codes) - 1]
    assert np.isnan(result['panel']['signal'][0][0])
    assert np.isnan(result['panel']['forward_returns'][0][0])
    assert set(result['execution_signal']['cs#0000']) == {codes[1]}


def _e2e_spec(codes: list[str]) -> dict:
    return {
        'hold_period_h': 8,
        'signal_definition': {
            'input_fields': ['close', 'high', 'low', 'open', 'volume'],
            'lookback': 5,
            'lag': 1,
            'transform_params': {
                'winsorize': 'none', 'winsorize_threshold': None,
                'standardize': 'zscore', 'missing': 'drop',
                'formula_digest': 'a' * 64,
                'formula_canonicalizer_version': contract.FORMULA_CANON_VERSION,
                'formula_digest_algorithm': contract.FORMULA_DIGEST_ALGORITHM,
                'formula_registry_version': 'L3-FORMULA-REG-v1',
            },
        },
        'ic_definition': {
            'method': 'spearman', 'neutralization': 'none',
            'forward_price': 'open',
        },
        'stock_universe': {'codes': codes},
        'nw_lag_rule': contract.NW_LAG_RULE,
        'n_groups': 10,
        'segment_splits': list(contract.SEGMENT_SPLITS),
        'nominal_portfolio': {
            'name': 'cs_top_decile_long', 'etf_code': '',
            'etf_round_trip_bp': 16.5,
        },
        'null_distribution': {
            'method': 'cross_section_permutation', 'B': 500,
            'batch_key': 'b-cs-e2e',
        },
        'exit_rules': dict(contract.EXIT_RULES),
        'etf_round_trip_bp': 16.5,
        'direction': 'long',
        'v_rule': 'V1',
        'benchmark_definition': dict(contract.BENCHMARK_FIXED['cs_top_decile_long']),
    }


def test_cross_section_pipeline_end_to_end(tmp_path, monkeypatch):
    monkeypatch.setattr(guard, 'SHADOW_ROOT', tmp_path / 'shadow')
    monkeypatch.setattr(contract, 'SHADOW_ROOT', tmp_path / 'shadow')
    monkeypatch.setattr(guard, 'EVIDENCE_DIR', tmp_path / 'docs' / 'evidence')

    codes = _codes(130)
    days = _weekdays(date(2020, 1, 1), 780)
    frames = _frames(codes, days, seed=11)
    spec = _e2e_spec(codes)
    case = {
        'family_id': 'fam-cs',
        'batch_key': 'b-cs-e2e',
        'spec': spec,
        'sample_start': days[0].isoformat(),
        'segment_rule': 'alternative_three',
        'segment_boundaries': [
            days[len(days) // 3].isoformat(),
            days[2 * len(days) // 3].isoformat(),
        ],
    }
    summary = pipeline.run_batch(
        [case], data_end=days[-1].isoformat(), mode='shadow',
        provider=_provider(frames),
        out_root=tmp_path / 'shadow' / 'runs',
        ledger_path=tmp_path / 'shadow' / 'runs' / 'ledger.json',
        limit_table=False)

    assert summary['exit_code'] == 0
    result = summary['cases'][0]
    assert result['status'] == 'ok'
    verdict = Path(result['verdict_path'])
    assert verdict.is_file()
    fields, evidence = contract.load_verdict_document(verdict)
    assert fields['state'] == result['state']
    diag = evidence['diag_values']
    for key in ('1_rank_ic_mean', '3_monotonicity', '4_year_positive_ratio',
                '7_max_abs_corr', '8_count_percentiles', '9_windows',
                '10_weight_p95'):
        assert key in diag, key
    assert diag['9_windows']['value'] > 0
    assert evidence['p_stage']['stage'] == 'cross_section_permutation'
    assert evidence['B'] >= 500
