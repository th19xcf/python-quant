"""日更周频门控与到期未自动提示的测试。"""

from datetime import date
from types import SimpleNamespace

from tools.daily_update import STEP_PLAN, _due_not_automated, _weekly_gate


def _plan(tmp_path, latest):
    return SimpleNamespace(root=tmp_path, latest=latest)


def test_new_steps_registered():
    keys = {key for key, _, _ in STEP_PLAN}
    assert {'new_share_weekly', 'exclusions_weekly'} <= keys


def test_weekly_gate_skips_weekend(tmp_path):
    skip, why = _weekly_gate(_plan(tmp_path, date(2026, 11, 29)), 'new_share_weekly')
    assert skip and '非交易日' in why


def test_weekly_gate_once_per_iso_week(tmp_path):
    plan = _plan(tmp_path, date(2026, 11, 27))
    skip, week = _weekly_gate(plan, 'exclusions_weekly')
    assert not skip and week == '2026-W48'
    (tmp_path / 'meta' / 'registry').mkdir(parents=True)
    (tmp_path / 'meta' / 'registry' / 'weekly_steps.json').write_text(
        '{"exclusions_weekly": "2026-W48"}', encoding='utf-8')
    skip, why = _weekly_gate(plan, 'exclusions_weekly')
    assert skip and '本周已执行' in why


def test_due_list_covers_manual_tables_once(tmp_path):
    plan = _plan(tmp_path, date(2026, 11, 27))
    first = _due_not_automated(plan)
    assert any('etf_fee' in line for line in first)
    assert any('stock_shares' in line for line in first)
    assert all(line.startswith('[到期未自动]') for line in first)
    # 同一周期内不重复提示
    assert _due_not_automated(plan) == []
