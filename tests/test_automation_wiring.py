"""自动化接线测试：月频推导、日历超集守卫、信用债探测、入口自检。"""

from datetime import date
from types import SimpleNamespace

import tools.daily_update as du
from src.data.quality.dataset_cadence import CADENCE
from tools.build_trading_calendar import _future_after, _superset_gap
from tools.pull_index_weight import _default_end_month


def test_end_month_defaults_to_previous_month():
    assert _default_end_month(date(2026, 11, 29)) == '202610'
    assert _default_end_month(date(2026, 1, 15)) == '202512'


def test_calendar_superset_gap_rejects_retro_removal():
    old = [date(2026, 11, 27), date(2026, 11, 30)]
    assert _superset_gap(old, old + [date(2026, 12, 1)]) == []
    assert _superset_gap(old, [date(2026, 11, 30)]) == [date(2026, 11, 27)]


def test_calendar_guard_allows_historical_segment_to_roll_off():
    # 边界前移后，已经过去的日期不再属于「未来日历」，允许从文件中移除
    dates = [date(2026, 11, 23), date(2026, 11, 30), date(2026, 12, 1)]
    assert _future_after(dates, date(2026, 11, 27)) == [date(2026, 11, 30),
                                                        date(2026, 12, 1)]
    old_future = _future_after(dates, date(2026, 11, 27))
    assert _superset_gap(old_future, [date(2026, 11, 30), date(2026, 12, 1)]) == []


def test_new_cadence_steps_registered_and_gated():
    keys = {key for key, _, _ in du.STEP_PLAN}
    assert {'index_weight_monthly', 'calendar_monthly', 'st_raw_weekly',
            'credit_curve_weekly', 'session_ledger_monthly',
            'cn_bond_weekly', 'treasury_10y_weekly'} <= keys
    assert CADENCE['session_ledger'].gate == 'iso_month'
    for key in ('cn_bond_index', 'cn_treasury_yield_curve', 'cn_treasury_yield_10y'):
        assert CADENCE[key].gate == 'iso_week'
    assert not [k for k, e in CADENCE.items() if e.gate == 'manual']
    assert CADENCE['index_weight_monthly'].gate == 'iso_month'
    assert CADENCE['trading_calendar'].gate == 'iso_month'
    assert CADENCE['st_namechange_intervals_tushare'].gate == 'iso_week'


def test_credit_probe_treats_empty_as_ok(tmp_path, monkeypatch):
    plan = SimpleNamespace(root=tmp_path, latest=date(2026, 11, 27))
    monkeypatch.setattr(du, '_run_module', lambda *a, **k: 3)
    ok, detail = du._step_credit_probe(plan)
    assert ok and 'EMPTY' in detail
    state = tmp_path / 'meta' / 'registry' / 'weekly_steps.json'
    assert '2026-W48' in state.read_text(encoding='utf-8')


def test_entrypoint_check_flags_missing_script():
    issues = du._check_entrypoint('python tools/not_exist_anywhere.py --apply')
    assert len(issues) == 1 and '脚本不存在' in issues[0]


def test_registered_entrypoints_are_executable():
    assert du._entrypoint_issues() == []
