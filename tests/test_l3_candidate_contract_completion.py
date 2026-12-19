"""12 个 L3 代表候选的契约补齐：公式摘要登记 + 低端做多组线。

对应盘点 `因子与策略实现度_2026-12-19.md` §7 第 2 条（本地可补）：
- 11 个代表缺 ``formula_digest``（仅 ``v_ivol_60`` 已登记）；
- 4 个代表（``q_accruals``、``v_ivol_60``、``v_max_5d_21``、``v_skew_60``）走
  「第 1 组低端做多」，而 ``tools/l3_cross_section.py`` 原先硬校验只许
  ``cs_top_decile_long``。

本文件只验证「登记可复算 / 组线口径一致」，不产出任何绩效数字，也不放宽阈值。
"""

from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import polars as pl
import pytest

from tools import l3_contract as contract
from tools import l3_cross_section as cross_section
from tools import l3_formula_registry as registry
from tools import l3_frozen_sample as frozen_sample
from tools import l3_windows as windows_mod

#: 预注册 §二的 12 个代表（顺序与文档一致）。
PREREGISTERED = (
    'v_cfp', 'v_sp', 'q_roe_ttm', 'q_accruals', 'q_gross_margin',
    'g_revenue_yoy', 'g_profit_yoy', 'v_ivol_60', 'v_max_5d_21',
    'v_skew_60', 'l_amihud_20', 'm_dist_52w_high',
)


def test_all_twelve_representatives_registered():
    table = registry.entries(registry.load_registry())
    for name in PREREGISTERED:
        assert (name, 1) in table, f'{name} 未登记 formula_digest'
        entry = table[(name, 1)]
        assert entry['status'] == 'economic'
        assert entry['panel'] == name
        assert entry['formula_digest'] == registry.formula_digest(entry['canonical'])


def test_digests_are_unique_and_resolvable_by_digest():
    table = registry.load_registry()
    digests = [item['formula_digest'] for item in table['formulas']]
    assert len(digests) == len(set(digests)), '摘要重复会让 digest-only 入口无法唯一解析'
    for name in PREREGISTERED:
        digest = registry.entries(table)[(name, 1)]['formula_digest']
        resolved = registry.resolve({'formula_digest': digest}, table)
        assert resolved['formula_id'] == name


def test_bottom_line_shares_benchmark_with_top_line():
    top = contract.BENCHMARK_FIXED['cs_top_decile_long']
    bottom = contract.BENCHMARK_FIXED['cs_bottom_decile_long']
    assert bottom == top
    assert set(contract.BENCHMARK_REQUIRED) - set(bottom) == {'benchmark_rebalance'}


def test_long_group_index_mapping_is_fixed():
    assert cross_section.CS_LINES == ('cs_top_decile_long', 'cs_bottom_decile_long')
    assert cross_section.LONG_GROUP_INDEX == {
        'cs_top_decile_long': 9, 'cs_bottom_decile_long': 0}


def _weekdays(start: date, count: int) -> list[date]:
    out: list[date] = []
    day = start
    while len(out) < count:
        if day.weekday() < 5:
            out.append(day)
        day += timedelta(days=1)
    return out


def _frames(codes: list[str], days: list[date]) -> dict[str, pl.DataFrame]:
    rng = np.random.default_rng(11)
    n_days, n_codes = len(days), len(codes)
    state = rng.normal(0.0, 1.0, n_codes)
    returns = np.empty((n_days, n_codes), dtype=float)
    for index in range(n_days):
        state = 0.95 * state + rng.normal(0.0, 0.3, n_codes)
        returns[index] = 0.0002 + 0.0008 * state + rng.normal(0.0, 0.008, n_codes)
    frames: dict[str, pl.DataFrame] = {}
    for column, code in enumerate(codes):
        close = 100.0 * np.cumprod(1.0 + returns[:, column])
        open_ = close * (1.0 + rng.normal(0.0, 0.0004, n_days))
        frames[code] = pl.DataFrame({
            'date': days, 'open': open_,
            'high': np.maximum(open_, close) * 1.002,
            'low': np.minimum(open_, close) * 0.998,
            'close': close, 'volume': np.full(n_days, 1_000_000.0),
        })
    return frames


def _provider(frames: dict[str, pl.DataFrame]):
    def provider(codes, start, end, frequency, adjustment, as_of):
        return {code: frames[code] for code in codes}

    return provider


def _case(seed_codes: int = 130):
    codes = [f'{600000 + index:06d}.SH' for index in range(seed_codes)]
    days = _weekdays(date(2020, 1, 1), 200)
    frames = _frames(codes, days)
    spec = {
        'hold_period_h': 5,
        'signal_definition': {
            'input_fields': ['close', 'high', 'low', 'open', 'volume'],
            'lookback': 3, 'lag': 1,
            'transform_params': {'winsorize': 'none', 'winsorize_threshold': None,
                                 'standardize': 'zscore', 'missing': 'drop'},
        },
        'ic_definition': {'method': 'spearman'},
        'stock_universe': {'codes': codes, 'start': days[0].isoformat()},
    }
    frozen = frozen_sample.build_frozen_sample(
        spec, days[-1].isoformat(), start=days[0].isoformat(),
        provider=_provider(frames), require_full_coverage=True)
    windows = windows_mod.build_windows(
        frozen, frames, h=5, line='cs_top_decile_long', min_valid_stocks=100)
    return spec, frozen, frames, windows


def test_bottom_line_targets_lowest_decile():
    spec, frozen, frames, windows = _case()
    top = cross_section.build_cross_section(spec, frozen, frames, windows)
    bottom_windows = dict(windows)
    bottom_windows['line'] = 'cs_bottom_decile_long'
    bottom = cross_section.build_cross_section(spec, frozen, frames, bottom_windows)

    assert top['metadata']['line'] == 'cs_top_decile_long'
    assert top['metadata']['long_group_index'] == 9
    assert bottom['metadata']['line'] == 'cs_bottom_decile_long'
    assert bottom['metadata']['long_group_index'] == 0
    assert bottom['window_ids'] == top['window_ids']
    assert bottom['decile_rows'] == top['decile_rows'], '十组超额与线选择无关'
    assert bottom['n_windows'] == top['n_windows'] >= 30

    universe = list(frozen['universe'])
    signal = bottom['panel']['signal']
    checked = 0
    for row_index, window_id in enumerate(bottom['window_ids']):
        row = signal[row_index]
        scores = {code: float(row[position])
                  for position, code in enumerate(universe)
                  if np.isfinite(row[position])}
        groups = cross_section._decile_groups(sorted(scores), scores)
        assert set(bottom['execution_signal'][window_id]) == set(groups[0])
        assert set(top['execution_signal'][window_id]) == set(groups[-1])
        assert bottom['long_excess'][row_index] == pytest.approx(
            bottom['decile_rows'][row_index][0], rel=1e-12, abs=1e-15)
        assert top['long_excess'][row_index] == pytest.approx(
            top['decile_rows'][row_index][-1], rel=1e-12, abs=1e-15)
        checked += 1
    assert checked >= 30


def test_unknown_line_is_rejected():
    spec, frozen, frames, windows = _case()
    bad = dict(windows)
    bad['line'] = 'cs_mid_decile_long'
    with pytest.raises(cross_section.CrossSectionError, match='windows.line 必须取'):
        cross_section.build_cross_section(spec, frozen, frames, bad)


def test_execution_cost_is_charged_to_the_selected_group():
    spec, frozen, frames, windows = _case()
    bottom_windows = dict(windows)
    bottom_windows['line'] = 'cs_bottom_decile_long'
    bottom = cross_section.build_cross_section(spec, frozen, frames, bottom_windows)
    window_ids = bottom['window_ids']
    exec_result = {'window_returns': [
        {'window_id': window_id, 'gross_return': 0.02, 'net_return': 0.018}
        for window_id in window_ids]}
    charged = cross_section.attach_execution_costs(bottom, exec_result)
    assert charged['metadata']['long_group_index'] == 0
    # 成本只冲减被选中的多头组：第 1 组年化净超额 < 毛超额，其余组不变
    gross = [row[0] for row in charged['decile_rows']]
    net = [charged['decile_annual_net_excess'][0]]
    assert all(np.isfinite(value) for value in net)
    assert net[0] < cross_section._annualize(gross, bottom['h']) + 1e-12
