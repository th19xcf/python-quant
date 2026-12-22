"""runner 扩展点（#24）：默认逐值不变、非法值拒绝、未实现能力显式 not_executed。

扩展点是「默认等于现状」的占位：``weighting=equal``、月/季/半年/周频调仓、
组合约束全关时，执行路径与解冻前逐值一致；其余取值解析通过但在
``_resolved['extensions']['not_executed']`` 中登记，并在执行前被拒绝。
"""
from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from src.backtest.runner import compute, extensions, records
from src.backtest.runner.errors import SpecError
from src.backtest.runner.pipeline import build_schedules
from src.backtest.runner.spec import validate_spec


def _raw(**over) -> dict:
    raw = {
        'spec_version': 'backtest_spec/v1',
        'name': 'foundation_probe',
        'period': {'warmup_start': '2020-01-01', 'start': '2020-02-01',
                   'end': '2020-12-31'},
        'universe': {'mode': 'explicit', 'codes': ['000001.SZ']},
        'factor': None,
        'rebalance': {'frequency': 'monthly', 'first_date': '2020-02-01'},
        'portfolio': {'initial_capital': 1000000},
        'cost': {'slippage_bps': 10, 'stamp_tax_basis': 'historical'},
    }
    raw.update(over)
    return raw


# ---------------------------------------------------------------------------
# 默认逐值不变
# ---------------------------------------------------------------------------

def test_default_extensions_are_equal_and_all_executed():
    spec = validate_spec(_raw())
    ext = spec['_resolved']['extensions']
    assert ext['weighting'] == {'requested': 'equal', 'effective': 'equal',
                                'status': 'executed'}
    assert ext['rebalance_frequency']['status'] == 'executed'
    assert ext['constraints']['status'] == 'disabled'
    assert ext['constraints']['requested'] == extensions.constraint_defaults()
    assert ext['not_executed'] == []
    # 未显式配置不写入公开 spec，canonical 字节与解冻前一致
    assert 'weighting' not in spec and 'constraints' not in spec


def test_default_equal_weight_schedules_unchanged():
    path = {date(2020, 2, 28): ['A', 'B', 'C'], date(2020, 3, 31): ['A', 'D']}
    prev_day = {date(2020, 2, 28): date(2020, 2, 27),
                date(2020, 3, 31): date(2020, 3, 30)}
    got = build_schedules(path, prev_day, 0.01)
    assert got == build_schedules(path, prev_day, 0.01, 'equal')
    assert got['A'][date(2020, 2, 28)] == ('buy', (1.0 - 0.01) / 3)
    assert got['C'][date(2020, 2, 28)] == ('buy', (1.0 - 0.01) / 3)
    assert got['A'][date(2020, 3, 30)] == ('sell', (1.0 - 0.01) / 2)
    assert got['B'][date(2020, 3, 30)] == ('sell', 0.0)
    with pytest.raises(SpecError, match='weights_by_day'):
        build_schedules(path, prev_day, 0.01, 'score')


def test_monthly_rebalance_days_unchanged():
    month_ends = [date(2023, 3, 31), date(2023, 6, 30),
                  date(2023, 9, 29), date(2023, 12, 29)]
    assert compute.rebalance_days(month_ends, 'monthly', date(2023, 4, 1)) == [
        date(2023, 6, 30), date(2023, 9, 29), date(2023, 12, 29)]
    assert compute.rebalance_days(month_ends, 'quarterly', date(2023, 1, 1)) == month_ends
    assert compute.rebalance_days(month_ends, 'semi', date(2023, 1, 1)) == [
        date(2023, 6, 30), date(2023, 12, 29)]


# ---------------------------------------------------------------------------
# 新增能力：周频
# ---------------------------------------------------------------------------

def test_weekly_rebalance_uses_last_trading_day_of_week():
    calendar = [date(2024, 1, 1), date(2024, 1, 3), date(2024, 1, 5),
                date(2024, 1, 8), date(2024, 1, 12)]
    spec = validate_spec(_raw(rebalance={'frequency': 'weekly',
                                         'first_date': '2024-01-01'}))
    assert spec['_resolved']['extensions']['rebalance_frequency']['status'] == 'executed'
    assert compute.rebalance_days([], 'weekly', date(2024, 1, 1),
                                  calendar=calendar) == [date(2024, 1, 5),
                                                         date(2024, 1, 12)]
    assert compute.rebalance_days([], 'weekly', date(2024, 1, 8),
                                  calendar=calendar) == [date(2024, 1, 12)]
    with pytest.raises(SpecError, match='交易日历'):
        compute.rebalance_days([], 'weekly', date(2024, 1, 1))


# ---------------------------------------------------------------------------
# 非法值一律 SpecError
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('bad', ['momentum', 'Equal', '', 1, True])
def test_invalid_weighting_rejected(bad):
    with pytest.raises(SpecError, match='weighting'):
        validate_spec(_raw(weighting=bad))


@pytest.mark.parametrize('conf', [
    {'unknown_limit': 0.1},
    {'var_limit': -0.1},
    {'cvar_limit': 0},
    {'te_limit': '0.05'},
    {'turnover_limit': True},
    {'industry_neutral': 'yes'},
])
def test_invalid_constraints_rejected(conf):
    with pytest.raises(SpecError, match='constraints'):
        validate_spec(_raw(constraints=conf))


@pytest.mark.parametrize('freq', ['daily', 'monthly ', 'MONTHLY', None])
def test_invalid_rebalance_frequency_rejected(freq):
    with pytest.raises(SpecError, match='rebalance.frequency'):
        validate_spec(_raw(rebalance={'frequency': freq, 'first_date': '2020-02-01'}))


def test_threshold_requires_object_and_valid_drift():
    with pytest.raises(SpecError, match='threshold 对象'):
        validate_spec(_raw(rebalance={'frequency': 'threshold',
                                      'first_date': '2020-02-01'}))
    with pytest.raises(SpecError, match='max_drift'):
        validate_spec(_raw(rebalance={'frequency': 'threshold',
                                      'first_date': '2020-02-01',
                                      'threshold': {'max_drift': 1.5}}))
    with pytest.raises(SpecError, match='语义冲突'):
        validate_spec(_raw(rebalance={'frequency': 'monthly',
                                      'first_date': '2020-02-01',
                                      'threshold': {'max_drift': 0.05}}))


# ---------------------------------------------------------------------------
# 新增能力：三种非等权与 threshold / constraints 均已实现
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('method', ['score', 'inverse_vol', 'risk_parity'])
def test_weighting_methods_execute(method):
    over: dict = {'weighting': method}
    if method == 'score':
        over['factor'] = {'name': 'vol', 'params': {'window': 60},
                          'quantile': {'buckets': 5, 'direction': 'asc',
                                       'action': 'hold_bucket', 'bucket': 1}}
    spec = validate_spec(_raw(**over))
    ext = spec['_resolved']['extensions']
    assert spec['weighting'] == method
    assert ext['weighting']['status'] == 'executed'
    assert ext['weighting']['parameters'] == {'max_weight': None,
                                             'vol_window': 60}
    assert ext['not_executed'] == []
    extensions.assert_executable(ext)


def test_score_weighting_requires_factor():
    with pytest.raises(SpecError, match='weighting=score'):
        validate_spec(_raw(weighting='score'))


def test_threshold_rebalance_executes():
    spec = validate_spec(_raw(rebalance={'frequency': 'threshold',
                                         'first_date': '2020-02-01',
                                         'threshold': {'max_drift': 0.05}}))
    ext = spec['_resolved']['extensions']
    assert spec['rebalance']['threshold'] == {'max_drift': 0.05}
    assert ext['rebalance_frequency']['status'] == 'executed'
    assert ext['not_executed'] == []
    extensions.assert_executable(ext)


def test_enabled_constraints_execute():
    spec = validate_spec(_raw(constraints={'industry_neutral': True,
                                           'te_limit': 0.05}))
    ext = spec['_resolved']['extensions']
    assert ext['constraints']['status'] == 'enabled'
    assert ext['constraints']['enabled'] == ['industry_neutral', 'te_limit=0.05']
    assert ext['not_executed'] == []
    extensions.assert_executable(ext)


# ---------------------------------------------------------------------------
# 结果元数据记录实际生效配置
# ---------------------------------------------------------------------------

def test_run_metadata_records_effective_extensions(tmp_path: Path):
    spec = validate_spec(_raw())
    result = {
        'metrics': {},
        'skipped': {},
        'contract_violations': [],
        'nav': [],
        'extensions': spec['_resolved']['extensions'],
    }
    repro = {'code_head': {'full': 'x' * 40, 'short': 'x' * 7},
             'spec_sha256': '', 'recipe_sha256': None,
             'script': {}, 'data_version': {}}
    run_dir = tmp_path / 'run'
    records.write_run(run_dir, b'{}\n', result, repro, spec)
    payload = json.loads((run_dir / 'metrics.json').read_text(encoding='utf-8'))
    assert payload['extensions']['weighting']['effective'] == 'equal'
    assert payload['extensions']['rebalance_frequency']['effective'] == 'monthly'
    assert payload['extensions']['not_executed'] == []
    # 历史结果没有 risk_profile：不补写空结构，保持原样可回读
    assert 'risk_profile' not in payload


def test_risk_profile_lands_into_metrics_json(tmp_path: Path):
    """风险约束状态（生效规则 / 未判定项 / 拦单分布）必须随 metrics.json 落盘。"""
    spec = validate_spec(_raw())
    repro = {'code_head': {'full': 'x' * 40, 'short': 'x' * 7},
             'spec_sha256': '', 'recipe_sha256': None,
             'script': {}, 'data_version': {}}
    profile = {
        'source': 'pipeline', 'mode': 'portfolio',
        'enabled': True, 'shadow': True,
        'rules': ['no_suspended_trade', 'max_drawdown_circuit'],
        'effective_limits': {'max_drawdown': 0.15, 'drawdown_window': 252},
        'notes': ['影子期（shadow=true）：组合限额违规只记入 shadow_rejected_orders'],
        'not_evaluable': [{'rule': 'max_portfolio_volatility',
                           'reason': 'max_portfolio_volatility=null（未启用）'}],
        'rejected_by_rule': {},
        'shadow_rejected_by_rule': {'max_drawdown_circuit': 7},
    }
    result = {
        'metrics': {},
        'skipped': {},
        'contract_violations': [],
        'nav': [],
        'extensions': spec['_resolved']['extensions'],
        'risk_profile': profile,
    }
    run_dir = tmp_path / 'run_profile'
    records.write_run(run_dir, b'{}\n', result, repro, spec)
    payload = json.loads((run_dir / 'metrics.json').read_text(encoding='utf-8'))

    assert payload['risk_profile'] == profile
    assert payload['risk_profile']['not_evaluable'][0]['rule'] == \
        'max_portfolio_volatility'
    assert payload['risk_profile']['shadow_rejected_by_rule'] == {
        'max_drawdown_circuit': 7}
