"""日更周频门控与到期未自动提示的测试。"""

from datetime import date
from types import SimpleNamespace

from tools.daily_update import STEP_PLAN, _due_not_automated, _period_gate, _weekly_gate


def _plan(tmp_path, latest):
    return SimpleNamespace(root=tmp_path, latest=latest)


def test_new_steps_registered():
    keys = {key for key, _, _ in STEP_PLAN}
    assert {'new_share_weekly', 'exclusions_weekly', 'fund_corporate_actions_monthly',
            'etf_fee_monthly', 'stock_shares_weekly'} <= keys


def test_monthly_writer_steps_declare_datasets():
    """月频重建步骤必须声明写入数据集，否则 run token 缺项会判越界写入。"""
    from src.data.dataset_contracts import STEP_DATASETS

    assert STEP_DATASETS['index_weight_monthly'] == ('index_weight_monthly',)
    assert STEP_DATASETS['calendar_monthly'] == ('trading_calendar',)
    assert STEP_DATASETS['session_ledger_monthly'] == ('session_ledger',)


def test_limit_step_declares_reconcile_table():
    """涨跌停逐日重建同脚本写分片表与对拍表，两张都必须声明。"""
    from src.data.dataset_contracts import STEP_DATASETS

    assert set(STEP_DATASETS['limit_daily']) == {'limit_daily', 'limit_reconcile_daily'}


def test_credit_weekly_declares_dataset():
    """信用债周更落 cn_credit_yield_curve，未声明会被 run token 判越界写入。"""
    from src.data.dataset_contracts import STEP_DATASETS

    assert STEP_DATASETS['credit_curve_weekly'] == ('cn_credit_yield_curve',)


def test_step_declarations_cover_literal_writes():
    """步骤声明必须覆盖脚本里的字面量 write_dataset 键（不再靠跑失败才发现）。"""
    from src.data.dataset_contracts import step_declaration_gaps

    assert step_declaration_gaps() == []


def test_month_gate_once_per_month(tmp_path):
    plan = _plan(tmp_path, date(2026, 11, 27))
    skip, period = _period_gate(plan, 'etf_fee_monthly', 'monthly')
    assert not skip and period == '2026-11'
    (tmp_path / 'meta' / 'registry').mkdir(parents=True)
    (tmp_path / 'meta' / 'registry' / 'weekly_steps.json').write_text(
        '{"etf_fee_monthly": "2026-11"}', encoding='utf-8')
    skip, why = _period_gate(plan, 'etf_fee_monthly', 'monthly')
    assert skip and '本周期已执行' in why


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
    assert all(line.startswith('[到期未自动]') for line in first)
    # 已接线/已停更登记的表不再出现（手工表已清零）
    for key in ('fund_corporate_actions', 'etf_fee', 'stock_shares', 'fund_share_change',
                'index_weight_monthly', 'trading_calendar', 'cn_bond_index',
                'cn_treasury_yield_curve', 'cn_treasury_yield_10y'):
        assert not any(f' {key}（' in line for line in first)
    # 同一周期内不重复提示
    assert _due_not_automated(plan) == []
