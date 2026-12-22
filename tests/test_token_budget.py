"""分类预算基线、超支二分（structural/waste）与固定交接开销。"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from tools import token_budget


def _config(tmp_path: Path, payload: dict) -> Path:
    path = tmp_path / 'budgets.json'
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding='utf-8')
    return path


def test_baseline_and_budget_read_from_config(tmp_path):
    path = _config(tmp_path, {
        'version': 2,
        'submit_overhead': {'default': 7},
        'classes': {'engineering': {'budget': 30, 'baseline': 25}},
    })
    assert token_budget.class_budget('engineering', path) == 30
    assert token_budget.class_baseline('engineering', path) == 25
    assert token_budget.submit_overhead(path) == 7
    # 未登记类回退内置基线，不静默为 0。
    assert token_budget.class_baseline('docs', path) == 12


def test_missing_config_falls_back_to_builtin_baseline(tmp_path):
    path = tmp_path / 'absent.json'
    assert token_budget.class_budget('verification', path) == 10
    assert token_budget.class_baseline('verification', path) == 10
    assert token_budget.submit_overhead(path) == token_budget.SUBMIT_OVERHEAD_DEFAULT


def test_override_below_baseline_requires_reason():
    plan = token_budget.resolve_budget('engineering', 10, reason='只改一行')
    assert plan['structural'] is True and plan['source'] == 'override'
    with pytest.raises(ValueError, match='必须写明理由'):
        token_budget.resolve_budget('engineering', 10)
    # 不低于基线时无需理由，也不算 structural。
    plain = token_budget.resolve_budget('engineering', 25)
    assert plain['structural'] is False


def test_classify_splits_structural_and_waste():
    # 工作量 = 调用 - 固定开销；超预算但无浪费证据 → structural。
    structural = token_budget.classify_overrun(
        33, 12, task_class='docs', attribution='-', overhead=6)
    assert structural['kind'] == 'structural'
    assert structural['work_calls'] == 27
    assert structural['underfunded'] is False  # 预算 12 不低于基线 12
    assert structural['structural_reason'] == 'above_empirical_p75'
    # 工作量超预算但未超类经验基线 P75 → within_band（基线定低），不计超支。
    band = token_budget.classify_overrun(33, 12, task_class='docs', attribution='-',
                                         overhead=6, structural_floor=30)
    assert band['kind'] == 'none' and band['within_band'] is True
    assert token_budget.classify_overrun(40, 12, task_class='docs', overhead=6,
                                         structural_floor=30)['kind'] == 'structural'
    # 有浪费证据（人工归因四类）→ waste。
    waste = token_budget.classify_overrun(
        33, 12, task_class='docs', attribution='无效重试', overhead=6)
    assert waste['kind'] == 'waste'
    assert waste['waste_signals'] == ['attribution=无效重试']
    # 命中坑位编号也计 waste。
    pitfall = token_budget.classify_overrun(
        20, 10, task_class='verification', pitfalls=['KP-01'], overhead=6)
    assert pitfall['kind'] == 'waste'
    # 扣掉固定开销后未超预算 → none，不计红灯。
    assert token_budget.classify_overrun(
        18, 12, task_class='docs', overhead=6)['kind'] == 'none'
    # 无法判定时不给结论。
    assert token_budget.classify_overrun(
        None, 12, task_class='docs', overhead=6)['judgeable'] is False


def test_classify_underfunded_flag():
    result = token_budget.classify_overrun(
        20, 8, task_class='engineering', baseline=25, overhead=6)
    assert result['kind'] == 'structural'
    assert result['underfunded'] is True


def test_empirical_baseline_reads_config(tmp_path):
    config = tmp_path / 'budgets.json'
    config.write_text(json.dumps({
        'version': 3,
        'submit_overhead': {'default': 6, 'target': 4,
                            'breakdown': [{'name': '读规则', 'calls': 1}]},
        'structural': {'min_samples': 9, 'samples': 20,
                       'empirical_p75': {'docs': 34, 'ops': 40}},
        'classes': {'docs': {'budget': 12, 'baseline': 12}},
    }, ensure_ascii=False), encoding='utf-8')
    assert token_budget.empirical_baseline('docs', config, class_samples=20) == 34
    # 本类样本不足 min_samples → 不启用经验基线。
    assert token_budget.empirical_baseline('docs', config, class_samples=3) is None
    # 未配置的类同样不给值。
    assert token_budget.empirical_baseline('data', config, class_samples=20) is None
    breakdown = token_budget.overhead_breakdown(config)
    assert breakdown['default'] == 6 and breakdown['target'] == 4
    assert breakdown['items'][0]['name'] == '读规则'


def test_downgrade_never_below_baseline(tmp_path):
    plan = token_budget.plan_downgrade('engineering', [30, 31], current=25, baseline=25)
    assert plan is None  # 已等于基线，不再下调
    lower = token_budget.plan_downgrade('engineering', [40, 41], current=30, baseline=25)
    assert lower is None or lower['to'] >= 25
    persisted = token_budget.persist(tmp_path / 'budgets.json', 'engineering', 20)
    payload = json.loads(persisted.read_text(encoding='utf-8'))
    assert payload['classes']['engineering']['budget'] == 20
    assert payload['classes']['engineering']['baseline'] == 20


def test_replay_counts_from_real_rows(tmp_path):
    log = tmp_path / 'token_log.csv'
    log.write_text(
        'date,task_id,topic,task_class,source,model,tool_calls,duration_min,'
        'input_tokens,output_tokens,total_tokens,overrun,attribution,'
        'missing_reason,project,legacy_kind\n'
        '2026-12-17,T1,t1,docs,manual,unmeasured,33,9,unmeasured,unmeasured,'
        'unmeasured,否,-,,量化,\n'
        '2026-12-17,T2,t2,verification,manual,unmeasured,20,5,unmeasured,'
        'unmeasured,unmeasured,否,无效重试,,量化,\n'
        '2026-12-17,T3,t3,docs,manual,unmeasured,8,3,unmeasured,unmeasured,'
        'unmeasured,否,-,,量化,\n',
        encoding='utf-8')
    ledger = tmp_path / 'task_ledger.csv'
    ledger.write_text('dispatched_at,session_id,title,phase,note,budget_calls\n'
                      '2026-12-17T01:00,s,T1,dispatch,,10\n', encoding='utf-8')
    out = tmp_path / 'replay.csv'
    summary = token_budget.replay(log, ledger, '2026-12-17',
                                  config=_config(tmp_path, {
                                      'version': 2,
                                      'submit_overhead': {'default': 6},
                                      'classes': {'docs': {'budget': 12, 'baseline': 12},
                                                  'verification': {'budget': 10,
                                                                   'baseline': 10}},
                                  }), out=out)
    assert summary['rows'] == 3
    assert summary['measured'] == 3
    assert summary['before_red'] == 1  # T1 33 > 台账预算 10
    assert summary['after_structural'] == 1  # T1：预算 10 低于类基线 12
    assert summary['after_waste'] == 1  # T2：有浪费归因且超预算
    assert summary['after_none'] == 1
    assert out.is_file()
