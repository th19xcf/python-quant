"""日更质量闸门（L0 体检 + 行情 15 条规则）与 L8 对账步骤的回归用例。

覆盖：
1. 行情 15 条规则的日更闸门：critical（error 级）违规 → 步骤失败、退出码非 0，
   违规清单落 reports/；warning 级违规只告警、退出码不变；
2. ``--allow-quality-gate-violations`` 放行 critical 违规并留证（规则 + 条数）；
3. 无违规时判 ok、不落清单；``--skip-quality-gate`` 可整步关闭；
4. L8 ``--status`` 的 awaiting_settlement 记非 0，日更步按非 0 记 warning；
5. 收尾汇总显式打印质量闸门违规条数、L8 状态与退出码；
6. 两步都注册在 STEP_PLAN 的约定位置（质量闸门为致命步）。
"""

import json
import types
from datetime import date
from pathlib import Path

import polars as pl

from tools import daily_update as du

TRADE = date(2026, 12, 16)
PREV = date(2026, 12, 15)


def _store(tmp_path: Path, *, close_last: float,
           amount_last: float | None = None) -> Path:
    """两份 bar 的个股列存：最后一根按 ``close_last`` 决定是否注入违规。"""
    root = tmp_path / 'store'
    path = root / 'quotes' / 'stock' / 'sh' / '600000.SH.parquet'
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': ['600000.SH', '600000.SH'],
        'date': [PREV, TRADE],
        'open': [10.0, 10.2],
        'high': [10.5, 10.6],
        'low': [9.8, 10.0],
        'close': [10.0, close_last],
        'volume': [1000.0, 1000.0],
        # amount 按 close*volume*100 口径给（量纲规则 1±0.25 带内）
        'amount': [1_000_000.0,
                   1000 * 100 * close_last if amount_last is None else amount_last],
        'pre_close': [None, 10.0],
        'change': [None, close_last - 10.0],
        'pct_chg': [None, (close_last / 10.0 - 1) * 100],
    }).write_parquet(path)
    return root


def _plan(root: Path) -> types.SimpleNamespace:
    return types.SimpleNamespace(root=root, latest=TRADE, range_label=f'{TRADE} 日更')


def _args(**overrides) -> types.SimpleNamespace:
    base = types.SimpleNamespace(skip_quality_gate=False, skip_live_reconcile=False,
                                 allow_quality_gate_violations=False)
    for key, value in overrides.items():
        setattr(base, key, value)
    return base


def test_stock_rules_are_the_fifteen_quote_rules():
    from src.data.quality.daily_quality_gate import stock_rules

    rules = stock_rules()
    assert len(rules) == 15
    assert 'placeholder_bar' not in {rule.rule_id for rule in rules}


def test_blocking_scope_is_existing_error_severity_only():
    """拦截范围只覆盖既有 ``error`` 级规则，不新增判据、不改阈值。"""
    from src.data.quality.daily_quality_gate import (
        BLOCKING_SEVERITIES,
        DailyQuoteGateReport,
        blocking_violations,
        rule_severities,
    )

    assert BLOCKING_SEVERITIES == frozenset({'error'})
    severities = rule_severities()
    assert {rule_id for rule_id, severity in severities.items()
            if severity == 'error'} == {
        'required_columns', 'price_non_positive', 'volume_invalid',
        'future_trade_date', 'duplicate_key', 'qfq_factor_invalid',
        'high_lt_open_close', 'low_gt_open_close', 'high_lt_low'}
    report = DailyQuoteGateReport(trade_date=TRADE,
                                  by_rule={'price_non_positive': 2,
                                           'pre_close_mismatch': 5})
    # 未知规则一律按不拦截处理（宁可漏拦也不因未知规则改口径）
    report.by_rule['unknown_rule'] = 9
    assert blocking_violations(report) == {'price_non_positive': 2}


def test_quality_gate_critical_violation_blocks_and_writes_list(tmp_path, monkeypatch):
    """error 级违规 → 步骤失败（致命步 → 退出码非 0），且 reports/ 清单可查。"""
    root = _store(tmp_path, close_last=-1.0)
    reports = tmp_path / 'reports'
    monkeypatch.setattr(du, 'QUALITY_GATE_REPORTS', reports)
    monkeypatch.setattr(du, '_l0_gate_items', lambda plan, out: ([], ''))
    state: dict = {}

    ok, detail = du._step_quality_gate(_plan(root), _args(), state)

    assert ok is False
    assert '拦截' in detail
    assert state['quality_gate']['rule_violations'] >= 1
    assert state['quality_gate']['critical_violations'] >= 1
    assert state['quality_gate']['released'] is None
    assert state['quality_gate']['violations'] == state['quality_gate']['rule_violations']
    out_dir = reports / f'quality_gate_{TRADE.isoformat()}'
    assert (out_dir / 'summary.md').is_file()
    csv_path = out_dir / 'violations.csv'
    assert csv_path.is_file()
    text = csv_path.read_text(encoding='utf-8')
    assert 'price_non_positive' in text
    assert '600000.SH' in text
    assert (out_dir / 'summary.md').read_text(
        encoding='utf-8').count('违规') >= 1

    outcomes = du._run_steps([
        ('quality_gate', '质量闸门', True, lambda: (ok, detail)),
    ], state)
    assert outcomes[0].status == 'failed'
    assert du._print_run_summary(_plan(root), outcomes, state, 0.0) == 1


def test_quality_gate_warning_violation_only_warns(tmp_path, monkeypatch):
    """warning 级违规（量纲/vwap）只告警：步骤 True + warning 终态，退出码 0。"""
    root = _store(tmp_path, close_last=10.5, amount_last=1e9)
    reports = tmp_path / 'reports'
    monkeypatch.setattr(du, 'QUALITY_GATE_REPORTS', reports)
    monkeypatch.setattr(du, '_l0_gate_items', lambda plan, out: ([], ''))
    state: dict = {}

    ok, detail = du._step_quality_gate(_plan(root), _args(), state)

    assert ok is True
    assert detail.startswith(du.WARNING_TAG)
    assert state['quality_gate']['critical_violations'] == 0
    assert state['quality_gate']['warning_violations'] >= 1

    outcomes = du._run_steps([
        ('quality_gate', '质量闸门', True, lambda: (ok, detail)),
    ], state)
    assert outcomes[0].status == 'warning'
    assert outcomes[0].detail.startswith('违规')
    assert du._print_run_summary(_plan(root), outcomes, state, 0.0) == 0


def test_quality_gate_release_switch_records_evidence(tmp_path, monkeypatch):
    """显式放行：步骤通过，且被放行的规则与条数进 state 与结构化事件。"""
    root = _store(tmp_path, close_last=-1.0)
    reports = tmp_path / 'reports'
    monkeypatch.setattr(du, 'QUALITY_GATE_REPORTS', reports)
    monkeypatch.setattr(du, '_l0_gate_items', lambda plan, out: ([], ''))
    events: list[dict] = []
    monkeypatch.setattr(du, '_log_event', events.append)
    state: dict = {}

    ok, detail = du._step_quality_gate(
        _plan(root), _args(allow_quality_gate_violations=True), state)

    assert ok is True
    assert '已放行' in detail
    released = state['quality_gate']['released']
    assert released['rules'].get('price_non_positive', 0) >= 1
    assert released['violations'] == state['quality_gate']['critical_violations']
    assert any(item.get('event') == 'quality_gate_release'
               and item.get('rules', {}).get('price_non_positive', 0) >= 1
               for item in events)
    summary = (reports / f'quality_gate_{TRADE.isoformat()}' / 'summary.md').read_text(
        encoding='utf-8')
    assert '已由 --allow-quality-gate-violations 放行' in summary
    outcomes = du._run_steps([
        ('quality_gate', '质量闸门', True, lambda: (ok, detail)),
    ], state)
    # 放行不等于「无事发生」：仍记 warning 终态并保留明细，只是不改退出码。
    assert outcomes[0].status == 'warning'
    assert '已放行' in outcomes[0].detail
    assert du._print_run_summary(_plan(root), outcomes, state, 0.0) == 0


def test_quality_gate_step_ok_without_violation(tmp_path, monkeypatch):
    root = _store(tmp_path, close_last=10.5)
    reports = tmp_path / 'reports'
    monkeypatch.setattr(du, 'QUALITY_GATE_REPORTS', reports)
    monkeypatch.setattr(du, '_l0_gate_items', lambda plan, out: ([], ''))
    state: dict = {}

    ok, detail = du._step_quality_gate(_plan(root), _args(), state)

    assert ok is True
    assert '违规 0 条' in detail
    assert not detail.startswith(du.WARNING_TAG)
    assert state['quality_gate']['violations'] == 0
    assert not (reports / f'quality_gate_{TRADE.isoformat()}' / 'violations.csv').exists()


def test_quality_gate_step_skipped_by_flag(tmp_path, monkeypatch):
    monkeypatch.setattr(du, 'QUALITY_GATE_REPORTS', tmp_path / 'reports')
    state: dict = {}
    ok, detail = du._step_quality_gate(
        _plan(_store(tmp_path, close_last=-1.0)),
        _args(skip_quality_gate=True), state)
    assert ok is True
    assert '跳过' in detail
    assert 'quality_gate' not in state


def test_quality_gate_counts_l0_items_as_warning(tmp_path, monkeypatch):
    """L0 体检违规计入总数并告警，但不属于本次拦截范围（不凭空新增判据）。"""
    monkeypatch.setattr(du, 'QUALITY_GATE_REPORTS', tmp_path / 'reports')
    monkeypatch.setattr(du, '_l0_gate_items', lambda plan, out: (
        [{'key': 'A5', 'title': '涨跌停', 'violations': 2, 'detail': 'x'}], ''))
    state: dict = {}
    ok, detail = du._step_quality_gate(
        _plan(_store(tmp_path, close_last=10.5)), _args(), state)
    assert ok is True
    assert detail.startswith(du.WARNING_TAG)
    assert state['quality_gate']['l0_violations'] == 2
    assert state['quality_gate']['critical_violations'] == 0
    assert 'L0 体检 2' in detail


def test_live_reconcile_step_nonzero_becomes_warning(tmp_path, monkeypatch, capsys):
    """--status 非 0（未结算）→ 日更步 warning，退出码 0，汇总带状态与退出码。"""
    payload = {'reconcile_state': 'awaiting_settlement', 'reconciled_rows': 0,
               'filled_actual_rows': 0}
    proc = types.SimpleNamespace(returncode=1, stdout=json.dumps(payload), stderr='')
    monkeypatch.setattr(du.subprocess, 'run', lambda *a, **k: proc)
    state: dict = {}

    ok, detail = du._step_live_reconcile(_plan(tmp_path), _args(), state)

    assert ok is False
    assert 'awaiting_settlement' in detail and 'exit=1' in detail
    assert state['live_reconcile']['exit_code'] == 1
    outcomes = du._run_steps([
        ('live_reconcile', 'L8 订单三方对账状态', False, lambda: (ok, detail)),
    ], state)
    assert outcomes[0].status == 'warning'
    assert du._print_run_summary(_plan(tmp_path), outcomes, state, 0.0) == 0
    printed = capsys.readouterr().out
    assert 'L8 对账 | 状态 awaiting_settlement | exit=1' in printed


def test_live_reconcile_step_ok_zero(tmp_path, monkeypatch):
    payload = {'reconcile_state': 'match', 'reconciled_rows': 3,
               'filled_actual_rows': 3}
    proc = types.SimpleNamespace(returncode=0, stdout=json.dumps(payload), stderr='')
    monkeypatch.setattr(du.subprocess, 'run', lambda *a, **k: proc)
    state: dict = {}
    ok, detail = du._step_live_reconcile(_plan(tmp_path), _args(), state)
    assert ok is True
    assert 'match' in detail and 'exit=0' in detail
    assert state['live_reconcile']['state'] == 'match'


def test_live_reconcile_step_skipped_by_flag(tmp_path):
    state: dict = {}
    ok, detail = du._step_live_reconcile(
        _plan(tmp_path), _args(skip_live_reconcile=True), state)
    assert ok is True and '跳过' in detail
    assert 'live_reconcile' not in state


def test_new_steps_registered_in_plan_with_expected_criticality():
    plan = {key: (name, critical) for key, name, critical in du.STEP_PLAN}
    keys = [key for key, _, _ in du.STEP_PLAN]
    # 2026-12-19：质量闸门按规则既有 severity 分级，error 级违规拦截 → 致命步。
    assert plan['quality_gate'][1] is True
    assert plan['live_reconcile'][1] is False
    # 数据入库之后（factor_cover 之后）、下游派生计算之前
    assert keys.index('factor_cover') < keys.index('quality_gate') < keys.index('dividend_monthly')
    assert keys.index('factor') < keys.index('quality_gate') < keys.index('valuation')
    # L8 对账在每日门禁之后、备份之后的只读告警段里
    assert keys.index('gate') < keys.index('live_reconcile') < keys.index('verdict_gate')
    assert 'live_reconcile' in du.WARNING_STEP_KEYS
