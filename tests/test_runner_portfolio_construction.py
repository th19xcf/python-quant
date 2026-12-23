"""runner 组合构建与约束（2026-12-20）：三种权重、threshold 触发与约束三态。

数值断言全部手算：权重和、单票上限、整手现金残差、threshold 漂移触发与
换手、约束命中/未命中/缺数据（``requires_data`` 且 ``value is None``）。
默认路径（equal + 约束全关 + 非 threshold）结果键集合与解冻前一致。
"""
from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pytest

from src.backtest.runner import compute, constraints, pipeline, portfolio, records
from src.backtest.runner import threshold as threshold_mod
from src.backtest.runner.errors import SpecError
from src.backtest.runner.spec import validate_spec


def _raw(**over) -> dict:
    raw = {
        'spec_version': 'backtest_spec/v1',
        'name': 'portfolio_probe',
        'period': {'warmup_start': '2020-01-01', 'start': '2020-02-01',
                   'end': '2020-03-31'},
        'universe': {'mode': 'explicit', 'codes': ['000001.SZ', '000002.SZ']},
        'factor': None,
        'rebalance': {'frequency': 'monthly', 'first_date': '2020-02-01'},
        'portfolio': {'initial_capital': 1000000},
        'cost': {'slippage_bps': 10, 'stamp_tax_basis': 'historical'},
    }
    raw.update(over)
    return raw


def _close(a: float, b: float) -> bool:
    return abs(a - b) <= 1e-12


# ---------------------------------------------------------------------------
# 三种权重
# ---------------------------------------------------------------------------

def test_score_weights_proportional_after_min_shift():
    got = portfolio.score_weights({'A': 1.0, 'B': 2.0, 'C': 3.0}, 'desc')
    assert _close(sum(got.values()), 1.0)
    assert _close(got.get('A', 0.0), 0.0)
    assert _close(got['B'], 1.0 / 3.0)
    assert _close(got['C'], 2.0 / 3.0)
    # asc 方向：低值优先
    asc = portfolio.score_weights({'A': 1.0, 'B': 2.0, 'C': 3.0}, 'asc')
    assert _close(asc['A'], 2.0 / 3.0) and _close(asc.get('C', 0.0), 0.0)


def test_score_weights_degenerate_falls_back_equal():
    got = portfolio.score_weights({'A': 2.0, 'B': 2.0}, 'desc')
    assert got == {'A': 0.5, 'B': 0.5}


def test_inverse_vol_weights_exact():
    got = portfolio.inverse_vol_weights({'A': 0.1, 'B': 0.2, 'C': 0.4})
    assert _close(got['A'], 10.0 / 17.5)
    assert _close(got['B'], 5.0 / 17.5)
    assert _close(got['C'], 2.5 / 17.5)


def _returns_map(series: dict, start: date = date(2020, 1, 1)) -> dict:
    out = {}
    for code, values in series.items():
        out[code] = {start + timedelta(days=i): v
                     for i, v in enumerate(values)}
    return out


def test_risk_parity_diagonal_equals_inverse_vol():
    # 方差 4 倍 → 风险平价退化为逆波动 [2/3, 1/3]
    returns = _returns_map({'A': [0.01, -0.01] * 10,
                            'B': [0.02, -0.02] * 10})
    got, usable, reason = portfolio.risk_parity_weights(
        returns, ['A', 'B'], date(2020, 1, 20), 20)
    assert reason == '' and sorted(usable) == ['A', 'B']
    assert abs(got['A'] - 2.0 / 3.0) < 1e-6
    assert abs(got['B'] - 1.0 / 3.0) < 1e-6
    assert _close(sum(got.values()), 1.0)


def test_risk_parity_insufficient_history_returns_empty():
    returns = _returns_map({'A': [0.01], 'B': [0.02]})
    got, _usable, reason = portfolio.risk_parity_weights(
        returns, ['A', 'B'], date(2020, 1, 20), 20)
    assert got == {} and reason == 'insufficient_history'


# ---------------------------------------------------------------------------
# 单票上限与整手现金残差
# ---------------------------------------------------------------------------

def test_position_cap_water_filling():
    weights, binding, cash = portfolio.apply_position_cap(
        {'A': 0.6, 'B': 0.2, 'C': 0.2}, 0.5)
    assert binding and _close(cash, 0.0)
    assert _close(weights['A'], 0.5)
    assert _close(weights['B'], 0.25) and _close(weights['C'], 0.25)
    assert _close(sum(weights.values()), 1.0)


def test_position_cap_all_binding_keeps_cash_residual():
    weights, binding, cash = portfolio.apply_position_cap(
        portfolio.equal_weights(['A', 'B', 'C', 'D']), 0.2)
    assert binding
    assert all(_close(w, 0.2) for w in weights.values())
    assert _close(cash, 0.2)


def test_round_to_lots_leaves_cash_residual():
    got = portfolio.round_to_lots({'A': 0.5, 'B': 0.5},
                                  {'A': 10.0, 'B': 30.0}, 10000.0, 100)
    assert got['shares'] == {'A': 500, 'B': 100}
    assert _close(got['invested_weight'], 0.8)
    assert _close(got['residual_cash_weight'], 0.2)


# ---------------------------------------------------------------------------
# threshold 触发 / 不触发
# ---------------------------------------------------------------------------

def _price_map(closes: dict, start: date = date(2020, 1, 1)):
    days = [start + timedelta(days=i) for i in range(len(next(iter(closes.values()))))]
    return {code: (np_dates(days), np_values(values))
            for code, values in closes.items()}, days


def np_dates(days):
    import numpy as np

    return np.array(days, dtype='datetime64[D]')


def np_values(values):
    import numpy as np

    return np.array(values, dtype='float64')


def test_threshold_no_drift_only_initial_trigger():
    prices, days = _price_map({'A': [10.0] * 5, 'B': [20.0] * 5})
    targets = {days[0]: {'A': 0.5, 'B': 0.5}}
    triggers, events, checks = threshold_mod.simulate(
        days, prices, targets, 0.05, days[0])
    assert triggers == [days[0]]
    assert checks == 4
    assert events[0]['reason'] == 'initial'


def test_threshold_drift_triggers_and_records_turnover():
    prices, days = _price_map({'A': [10.0, 10.0, 20.0, 20.0, 20.0],
                               'B': [20.0] * 5})
    targets = {days[0]: {'A': 0.5, 'B': 0.5}}
    triggers, events, _checks = threshold_mod.simulate(
        days, prices, targets, 0.10, days[0])
    assert triggers == [days[0], days[2]]
    assert events[1]['reason'] == 'drift'
    # 漂移权重 [2/3, 1/3] 对目标 [0.5, 0.5]：drift=1/6，换手=1/6
    assert abs(events[1]['max_drift'] - 1.0 / 6.0) < 1e-6
    assert abs(events[1]['turnover_one_way'] - 1.0 / 6.0) < 1e-6


# ---------------------------------------------------------------------------
# 约束：命中 / 未命中 / 缺数据
# ---------------------------------------------------------------------------

def _returns_series(values, start=date(2020, 1, 1)) -> dict:
    return {start + timedelta(days=i): float(v) for i, v in enumerate(values)}


def test_industry_neutral_applied_and_requires_data():
    labels = {'A': 'x', 'B': 'x', 'C': 'x', 'D': 'y'}
    weights = {'A': 0.25, 'B': 0.25, 'C': 0.25, 'D': 0.25}
    got, report = constraints.apply_constraints(
        weights, {'industry_neutral': True}, day=date(2020, 2, 28),
        industry_labels=labels)
    assert report['industry_neutral']['status'] == 'applied'
    assert _close(got['D'], 0.5)
    assert _close(got['A'] + got['B'] + got['C'], 0.5)
    assert _close(got['A'], 1.0 / 6.0)

    same, missing = constraints.apply_constraints(
        weights, {'industry_neutral': True}, day=date(2020, 2, 28),
        industry_labels=None)
    assert same == weights
    assert missing['industry_neutral']['status'] == 'requires_data'
    assert missing['industry_neutral']['value'] is None


def test_style_neutral_applied_and_requires_data():
    labels = {'A': 'large', 'B': 'large', 'C': 'small', 'D': 'small'}
    weights = {'A': 0.4, 'B': 0.2, 'C': 0.2, 'D': 0.2}
    got, report = constraints.apply_constraints(
        weights, {'style_neutral': True}, day=date(2020, 2, 28),
        style_labels=labels)
    assert report['style_neutral']['status'] == 'applied'
    assert _close(got['A'] + got['B'], 0.5)
    assert _close(got['C'] + got['D'], 0.5)
    _, missing = constraints.apply_constraints(
        weights, {'style_neutral': True}, day=date(2020, 2, 28))
    assert missing['style_neutral']['status'] == 'requires_data'


def _var_returns():
    # 20 日窗口：5 天 -10%、15 天 +1% → 95% 分位 VaR 与 CVaR 均为 10%
    values = [-0.10] * 5 + [0.01] * 15
    return {'A': _returns_series(values)}


def test_var_limit_applied_not_binding_and_requires_data():
    returns = _var_returns()
    day = date(2020, 1, 20)
    weights = {'A': 1.0}
    scaled, report = constraints.apply_constraints(
        weights, {'var_limit': 0.05, 'var_window': 20}, day=day, returns=returns)
    assert report['var_limit']['status'] == 'applied'
    assert report['var_limit']['value'] > 0.05
    assert _close(scaled['A'], report['var_limit']['scale'])

    _same, loose = constraints.apply_constraints(
        {'A': 1.0}, {'var_limit': 0.5, 'var_window': 20}, day=day,
        returns=returns)
    assert loose['var_limit']['status'] == 'not_binding'

    _w, short = constraints.apply_constraints(
        {'A': 1.0}, {'var_limit': 0.05, 'var_window': 20}, day=day,
        returns={'A': _returns_series([0.01] * 5)})
    assert short['var_limit']['status'] == 'requires_data'
    assert short['var_limit']['value'] is None


def test_cvar_limit_applied():
    returns = _var_returns()
    scaled, report = constraints.apply_constraints(
        {'A': 1.0}, {'cvar_limit': 0.05, 'var_window': 20},
        day=date(2020, 1, 20), returns=returns)
    assert report['cvar_limit']['status'] == 'applied'
    assert report['cvar_limit']['value'] > 0.05
    assert scaled['A'] < 1.0


def test_te_limit_hit_miss_and_missing_benchmark():
    values = _returns_series([0.01, -0.005] * 10)
    returns = {'A': values}
    day = date(2020, 1, 20)
    same_bench = dict(values)
    _w, ok = constraints.apply_constraints(
        {'A': 1.0}, {'te_limit': 0.05, 'te_window': 20}, day=day,
        returns=returns, benchmark_returns=same_bench)
    assert ok['te_limit']['status'] == 'not_binding'
    opposite = {d: -v for d, v in values.items()}
    scaled, hit = constraints.apply_constraints(
        {'A': 1.0}, {'te_limit': 0.01, 'te_window': 20}, day=day,
        returns=returns, benchmark_returns=opposite)
    assert hit['te_limit']['status'] == 'applied'
    assert hit['te_limit']['value'] > 0.01
    assert scaled['A'] < 1.0
    _w, missing = constraints.apply_constraints(
        {'A': 1.0}, {'te_limit': 0.01, 'te_window': 20}, day=day,
        returns=returns)
    assert missing['te_limit']['status'] == 'requires_data'
    assert missing['te_limit']['value'] is None


def test_turnover_limit_applied_not_binding_and_first_period():
    prev = {'A': 0.5, 'B': 0.5}
    got, report = constraints.apply_constraints(
        {'A': 0.2, 'B': 0.8}, {'turnover_limit': 0.1}, day=date(2020, 2, 28),
        prev_weights=prev)
    assert report['turnover_limit']['status'] == 'applied'
    assert _close(got['A'], 0.4) and _close(got['B'], 0.6)
    _w, loose = constraints.apply_constraints(
        {'A': 0.2, 'B': 0.8}, {'turnover_limit': 0.5},
        day=date(2020, 2, 28), prev_weights=prev)
    assert loose['turnover_limit']['status'] == 'not_binding'
    _w, first = constraints.apply_constraints(
        {'A': 0.2, 'B': 0.8}, {'turnover_limit': 0.1}, day=date(2020, 2, 28))
    assert first['turnover_limit']['status'] == 'not_binding'


def test_default_constraints_noop():
    weights = {'A': 0.5, 'B': 0.5}
    got, report = constraints.apply_constraints(
        weights, {}, day=date(2020, 2, 28))
    assert got == weights and report == {}


# ---------------------------------------------------------------------------
# 规格解析
# ---------------------------------------------------------------------------

def test_weighting_object_parsed_and_validated():
    spec = validate_spec(_raw(weighting={'method': 'inverse_vol',
                                         'max_weight': 0.1,
                                         'vol_window': 20}))
    assert spec['weighting'] == {'method': 'inverse_vol', 'max_weight': 0.1,
                                 'vol_window': 20}
    info = spec['_resolved']['extensions']['weighting']
    assert info['parameters'] == {'max_weight': 0.1, 'vol_window': 20}
    with pytest.raises(SpecError, match='max_weight'):
        validate_spec(_raw(weighting={'method': 'equal', 'max_weight': 0.2}))
    with pytest.raises(SpecError, match='vol_window'):
        validate_spec(_raw(weighting={'method': 'inverse_vol', 'vol_window': 1}))


def test_constraints_tuning_fields_and_validation():
    spec = validate_spec(_raw(constraints={'var_limit': 0.02,
                                           'var_window': 30,
                                           'var_confidence': 0.99,
                                           'te_window': 40}))
    conf = spec['_resolved']['extensions']['constraints']['requested']
    assert conf['var_window'] == 30 and conf['te_window'] == 40
    assert conf['var_confidence'] == 0.99
    with pytest.raises(SpecError, match='var_confidence'):
        validate_spec(_raw(constraints={'var_limit': 0.02, 'var_confidence': 1.5}))


# ---------------------------------------------------------------------------
# 信号表与默认结果键集合
# ---------------------------------------------------------------------------

def test_build_schedules_uses_explicit_weights_and_cash_buffer():
    day = date(2020, 2, 28)
    prev = date(2020, 2, 27)
    got = pipeline.build_schedules(
        {day: ['A', 'B']}, {day: prev}, 0.01, 'score',
        {day: {'A': 0.75, 'B': 0.25}})
    assert _close(got['A'][day][1], 0.75 * 0.99)
    assert _close(got['B'][prev][1], 0.25 * 0.99)


def test_records_write_run_adds_reports_only_when_present(tmp_path: Path):
    spec = validate_spec(_raw())
    repro = {'code_head': {'full': 'x' * 40, 'short': 'x' * 7},
             'spec_sha256': '', 'recipe_sha256': None,
             'script': {}, 'data_version': {}}
    base = {'metrics': {}, 'skipped': {}, 'contract_violations': [],
            'nav': [], 'extensions': spec['_resolved']['extensions']}
    run_dir = tmp_path / 'run_default'
    records.write_run(run_dir, b'{}\n', base, repro, spec)
    payload = json.loads((run_dir / 'metrics.json').read_text(encoding='utf-8'))
    assert 'weights_report' not in payload
    assert 'constraints_report' not in payload
    assert 'rebalance_events' not in payload

    extra = dict(base, weights_report={'method': 'score'},
                 constraints_report={'days': 1},
                 rebalance_events={'frequency': 'threshold'})
    run_dir2 = tmp_path / 'run_extra'
    records.write_run(run_dir2, b'{}\n', extra, repro, spec)
    payload2 = json.loads((run_dir2 / 'metrics.json').read_text(encoding='utf-8'))
    assert payload2['weights_report'] == {'method': 'score'}
    assert payload2['constraints_report'] == {'days': 1}
    assert payload2['rebalance_events'] == {'frequency': 'threshold'}


# ---------------------------------------------------------------------------
# execute 接线：默认键集合不变、非默认追加报告
# ---------------------------------------------------------------------------

def _frames(start: date, end: date, codes: list[str]) -> dict:
    days = []
    cur = start
    while cur <= end:
        if cur.weekday() < 5:
            days.append(cur)
        cur += timedelta(days=1)
    return {code: pl.DataFrame({
        'date': days,
        'open': [10.0] * len(days),
        'high': [10.0] * len(days),
        'low': [10.0] * len(days),
        'close': [10.0] * len(days),
        'volume': [1e6] * len(days),
    }) for code in codes}


def _fake_engine_result():
    days = [date(2020, 2, 28), date(2020, 3, 31)]
    return {
        'equity_curve': [{'date': d, 'equity': 1_000_000.0 + i * 1000.0}
                         for i, d in enumerate(days)],
        'trades': [], 'rejected_orders': [], 'position_snapshots': [],
    }


def _patch_runner(monkeypatch):
    frames = _frames(date(2020, 1, 1), date(2020, 3, 31),
                     ['000001.SZ', '000002.SZ'])
    monkeypatch.setattr(compute, 'load_universe', lambda *a, **k: frames)
    monkeypatch.setattr(compute, 'drop_contract_violations',
                        lambda data: (data, []))
    monkeypatch.setattr(compute, 'load_industry_map', lambda *a, **k: {})
    monkeypatch.setattr(pipeline, 'load_st_status', lambda *a, **k: {})
    monkeypatch.setattr(pipeline, 'load_local_dividends', lambda *a, **k: {})
    monkeypatch.setattr(pipeline, 'run_engine',
                        lambda *a, **k: (_fake_engine_result(), 2, 0.0))


def test_execute_default_result_keys_unchanged(monkeypatch):
    _patch_runner(monkeypatch)
    result = pipeline.execute(validate_spec(_raw()))
    assert set(result) == {
        'metrics', 'timing', 'nav', 'trades', 'position_snapshots', 'skipped',
        'contract_violations', 'factor', 'exclusions', 'industry_mapping',
        'extensions', 'risk_profile', 'solver_state_summary'}
    assert result['metrics']['rebalances'] == 2
    # 假引擎结果不带 risk_profile：仍要给出可读结构，不得缺键或抛错
    assert result['risk_profile']['rejected_by_rule'] == {}
    assert result['risk_profile']['not_evaluable'] == []


def test_style_neutral_te_limit_fail_when_dependency_missing(
        monkeypatch, tmp_path: Path):
    """开关打开 + 依赖文件缺失 → 显式失败；开关关闭 → 照常跑完。"""
    _patch_runner(monkeypatch)
    monkeypatch.setattr(pipeline, 'STYLE_LABELS_FILE',
                        tmp_path / 'style_labels.parquet')
    monkeypatch.setattr(pipeline, 'BENCHMARK_DAILY_FILE',
                        tmp_path / 'benchmark_daily.parquet')
    with pytest.raises(SpecError, match='style_neutral') as style_err:
        pipeline.execute(validate_spec(_raw(constraints={'style_neutral': True})))
    assert 'style_labels.parquet' in str(style_err.value)
    with pytest.raises(SpecError, match='te_limit') as te_err:
        pipeline.execute(validate_spec(_raw(constraints={'te_limit': 0.05})))
    assert 'benchmark_daily.parquet' in str(te_err.value)
    result = pipeline.execute(validate_spec(
        _raw(constraints={'style_neutral': False, 'te_limit': None})))
    assert 'constraints_report' not in result


def test_style_neutral_te_limit_use_dependency_when_present(
        monkeypatch, tmp_path: Path):
    """依赖文件存在时开关生效：不报错且报告落盘。"""
    _patch_runner(monkeypatch)
    labels = tmp_path / 'style_labels.parquet'
    pl.DataFrame({'ts_code': ['000001.SZ', '000002.SZ'],
                  'style': ['growth', 'value']}).write_parquet(labels)
    days = _frames(date(2020, 1, 1), date(2020, 3, 31),
                   ['000001.SZ'])['000001.SZ']['date'].to_list()
    bench = tmp_path / 'benchmark_daily.parquet'
    pl.DataFrame({'trade_date': days,
                  'close': [100.0 + i for i in range(len(days))]}).write_parquet(bench)
    monkeypatch.setattr(pipeline, 'STYLE_LABELS_FILE', labels)
    monkeypatch.setattr(pipeline, 'BENCHMARK_DAILY_FILE', bench)
    result = pipeline.execute(validate_spec(
        _raw(constraints={'style_neutral': True, 'te_limit': 0.5,
                          'te_window': 20})))
    report = result['constraints_report']
    assert report['style_neutral']['status'] in {'applied', 'not_binding'}
    assert report['te_limit']['status'] in {'applied', 'not_binding'}


def test_industry_neutral_fails_when_labels_missing(monkeypatch, tmp_path: Path):
    """industry_neutral 打开 + 行业标签缺失/为空 → 显式失败；关闭 → 照常跑完。"""
    _patch_runner(monkeypatch)
    monkeypatch.setattr(compute, 'INDUSTRY_PIT',
                        tmp_path / 'industry_pit_sw.parquet')
    with pytest.raises(SpecError, match='industry_neutral') as missing_err:
        pipeline.execute(validate_spec(
            _raw(constraints={'industry_neutral': True})))
    assert 'industry_l1_name' in str(missing_err.value)
    empty = tmp_path / 'industry_pit_sw.parquet'
    pl.DataFrame({
        'ts_code': pl.Series([], dtype=pl.Utf8),
        'industry_l1_name': pl.Series([], dtype=pl.Utf8),
        'in_date': pl.Series([], dtype=pl.Date),
        'out_date': pl.Series([], dtype=pl.Date),
    }).write_parquet(empty)
    with pytest.raises(SpecError, match='industry_neutral'):
        pipeline.execute(validate_spec(
            _raw(constraints={'industry_neutral': True})))
    result = pipeline.execute(validate_spec(
        _raw(constraints={'industry_neutral': False})))
    assert 'constraints_report' not in result


def test_industry_neutral_uses_labels_when_present(monkeypatch, tmp_path: Path):
    """行业标签表可覆盖调仓日时开关生效：不报错且报告落盘。"""
    _patch_runner(monkeypatch)
    industry = tmp_path / 'industry_pit_sw.parquet'
    pl.DataFrame({
        'ts_code': pl.Series(['000001.SZ', '000002.SZ'], dtype=pl.Utf8),
        'industry_l1_name': pl.Series(['银行', '地产'], dtype=pl.Utf8),
        'in_date': pl.Series([date(2000, 1, 1)] * 2, dtype=pl.Date),
        'out_date': pl.Series([None, None], dtype=pl.Date),
    }).write_parquet(industry)
    monkeypatch.setattr(compute, 'INDUSTRY_PIT', industry)
    result = pipeline.execute(validate_spec(
        _raw(constraints={'industry_neutral': True})))
    report = result['constraints_report']
    assert report['industry_neutral']['status'] in {'applied', 'not_binding'}


def test_execute_non_default_adds_reports(monkeypatch):
    _patch_runner(monkeypatch)
    spec = validate_spec(_raw(weighting='inverse_vol',
                              constraints={'turnover_limit': 0.5}))
    result = pipeline.execute(spec)
    assert 'weights_report' in result and 'constraints_report' in result
    assert result['weights_report']['method'] == 'inverse_vol'
    assert result['constraints_report']['turnover_limit']['status'] \
        in {'not_binding', 'applied'}
