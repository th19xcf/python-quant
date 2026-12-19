"""日更质量闸门（L0 体检 + 行情 15 条规则）与 L8 对账步骤的回归用例。

覆盖：
1. 行情 15 条规则的日更闸门：注入一条违规行情即判 warning，违规清单落 reports/；
2. 无违规时判 ok、不落清单；``--skip-quality-gate`` 可整步关闭；
3. L8 ``--status`` 的 awaiting_settlement 记非 0，日更步按非 0 记 warning；
4. 收尾汇总显式打印质量闸门违规条数、L8 状态与退出码；
5. 两步都注册在 STEP_PLAN 的约定位置且非致命。
"""

import json
import types
from datetime import date
from pathlib import Path

import polars as pl

from tools import daily_update as du

TRADE = date(2026, 12, 16)
PREV = date(2026, 12, 15)


def _store(tmp_path: Path, *, close_last: float) -> Path:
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
        'amount': [1_000_000.0, close_last * 1000 * 100],
        'pre_close': [None, 10.0],
        'change': [None, close_last - 10.0],
        'pct_chg': [None, (close_last / 10.0 - 1) * 100],
    }).write_parquet(path)
    return root


def _plan(root: Path) -> types.SimpleNamespace:
    return types.SimpleNamespace(root=root, latest=TRADE, range_label=f'{TRADE} 日更')


def _args(**overrides) -> types.SimpleNamespace:
    base = types.SimpleNamespace(skip_quality_gate=False, skip_live_reconcile=False)
    for key, value in overrides.items():
        setattr(base, key, value)
    return base


def test_stock_rules_are_the_fifteen_quote_rules():
    from src.data.quality.daily_quality_gate import stock_rules

    rules = stock_rules()
    assert len(rules) == 15
    assert 'placeholder_bar' not in {rule.rule_id for rule in rules}


def test_quality_gate_step_warns_and_writes_violation_list(tmp_path, monkeypatch):
    """注入一条违规行情 → 步骤 warning，且 reports/ 清单里能查到该违规。"""
    root = _store(tmp_path, close_last=-1.0)
    reports = tmp_path / 'reports'
    monkeypatch.setattr(du, 'QUALITY_GATE_REPORTS', reports)
    monkeypatch.setattr(du, '_l0_gate_items', lambda plan, out: ([], ''))
    state: dict = {}

    ok, detail = du._step_quality_gate(_plan(root), _args(), state)

    assert ok is False
    assert '违规' in detail
    assert state['quality_gate']['rule_violations'] >= 1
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
        ('quality_gate', '质量闸门', False, lambda: (ok, detail)),
    ], state)
    assert outcomes[0].status == 'warning'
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


def test_quality_gate_counts_l0_items(tmp_path, monkeypatch):
    """L0 体检违规同样计入总数，并要求修复后才判 ok。"""
    monkeypatch.setattr(du, 'QUALITY_GATE_REPORTS', tmp_path / 'reports')
    monkeypatch.setattr(du, '_l0_gate_items', lambda plan, out: (
        [{'key': 'A5', 'title': '涨跌停', 'violations': 2, 'detail': 'x'}], ''))
    state: dict = {}
    ok, detail = du._step_quality_gate(
        _plan(_store(tmp_path, close_last=10.5)), _args(), state)
    assert ok is False
    assert state['quality_gate']['l0_violations'] == 2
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


def test_new_steps_registered_noncritical_in_plan():
    plan = {key: (name, critical) for key, name, critical in du.STEP_PLAN}
    keys = [key for key, _, _ in du.STEP_PLAN]
    assert plan['quality_gate'][1] is False
    assert plan['live_reconcile'][1] is False
    # 数据入库之后（factor_cover 之后）、下游派生计算之前
    assert keys.index('factor_cover') < keys.index('quality_gate') < keys.index('dividend_monthly')
    assert keys.index('factor') < keys.index('quality_gate') < keys.index('valuation')
    # L8 对账在每日门禁之后、备份之后的只读告警段里
    assert keys.index('gate') < keys.index('live_reconcile') < keys.index('verdict_gate')
    assert {'quality_gate', 'live_reconcile'} <= du.WARNING_STEP_KEYS
