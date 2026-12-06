"""每日收盘链（tools/ops_daily_chain.py）的回归测试。

覆盖：
1. 两档编排：交易日全量 / 休市日维护档（含周六、周日与节假日）；
2. 月首交易日挂月频、周一挂周频；
3. critical（日更/维护档）失败后跳过依赖步骤、独立步骤照跑、汇总标红；
4. 非 critical 失败只记录并继续；
5. dry-run 只打印、不执行，并显示档位。
"""

from datetime import date

import pytest

from tools import ops_daily_chain as oc

#: 测试用交易日集合（覆盖本文件用到的日期；休市日故意不在内）。
TRADING_DAYS = {
    date(2026, 11, 2),   # 周一（11 月首个交易日）
    date(2026, 11, 24),  # 周二
    date(2026, 11, 27),  # 周五
    date(2026, 11, 30),  # 周一
    date(2026, 12, 1),   # 周二（12 月首个交易日）
}


@pytest.fixture(autouse=True)
def _fixed_calendar(monkeypatch):
    """用固定交易日集合替换日历，避免单测依赖真实数据。"""
    monkeypatch.setattr(
        oc, '_market_status',
        lambda day: (day in TRADING_DAYS, '测试日历'))


class FakeRunner:
    """按命令所属步骤返回预设退出码，并记录实际调用。"""

    def __init__(self, codes: dict[str, int] | None = None):
        self.codes = codes or {}
        self.calls: list[list[str]] = []

    @staticmethod
    def _key(cmd: list[str]) -> str:
        joined = ' '.join(cmd)
        if 'maintenance_entry.py' in joined:
            return 'maintenance' if '--force maintenance' in joined else 'daily'
        for name, key in (
            ('daily_data_gate.py', 'gate'),
            ('todo_ledger.py', 'todo'),
            ('l3_lineage_check.py', 'l3_lineage'),
            ('source_drift_probe.py', 'drift'),
            ('mirror_backup.py', 'backup'),
            ('sync_work_backup.py', 'backup'),
            ('settle.py', 'paper'),
            ('scan.py', 'paper'),
            ('refresh_dividend_monthly.py', 'dividend'),
            ('oos_forward_monthly.py', 'oos'),
            ('dispatch_cost_report.py', 'token'),
            ('external_rule_monitor.py', 'external_rule'),
        ):
            if name in joined:
                return key
        raise AssertionError(f'未识别的命令：{cmd}')

    def __call__(self, cmd, cwd=None, check=False):
        self.calls.append(list(cmd))
        rc = self.codes.get(self._key(cmd), 0)
        return type('Completed', (), {'returncode': rc})()


def _keys(plan: oc.Plan) -> list[str]:
    return [step.key for step in plan.steps]


def _status(results: list[oc.StepResult]) -> dict[str, str]:
    return {item.step.key: item.status for item in results}


def test_plan_trading_day_runs_all_base_steps():
    plan = oc.build_plan(date(2026, 11, 24))  # 周二
    assert plan.tier == 'full'
    assert _keys(plan) == ['daily', 'gate', 'todo', 'l3_lineage', 'drift',
                           'paper', 'backup']
    assert plan.steps[0].critical
    assert plan.steps[-1].key == 'backup'  # 交易日备份兜底排在最后
    assert any('交易日' in gate for gate in plan.gates)


def test_plan_saturday_runs_maintenance_tier():
    plan = oc.build_plan(date(2026, 11, 28))  # 周六
    assert plan.tier == 'maintenance'
    assert _keys(plan) == ['maintenance']
    assert plan.steps[0].critical
    assert any(gate.startswith('休市日') for gate in plan.gates)
    assert 'daily' not in _keys(plan)


def test_plan_sunday_runs_maintenance_tier():
    plan = oc.build_plan(date(2026, 11, 29))  # 周日
    assert plan.tier == 'maintenance'
    assert _keys(plan) == ['maintenance']


def test_plan_holiday_weekday_runs_maintenance_tier():
    plan = oc.build_plan(date(2026, 10, 1))  # 国庆（周四，非交易日）
    assert plan.tier == 'maintenance'
    assert _keys(plan) == ['maintenance']


def test_plan_month_open_appends_monthly_steps():
    plan = oc.build_plan(date(2026, 12, 1))  # 周二且 12 月首个交易日
    assert plan.tier == 'full'
    assert _keys(plan) == [
        'daily', 'gate', 'todo', 'l3_lineage', 'drift', 'paper', 'backup',
        'dividend', 'oos']
    assert any(gate.startswith('月首交易日') for gate in plan.gates)


def test_plan_month_open_moves_to_first_trading_day():
    """月初落在周末时，月频步骤挂到当月首个交易日，不丢整月。"""
    plan = oc.build_plan(date(2026, 11, 2))  # 周一，11 月首个交易日
    assert plan.tier == 'full'
    assert 'dividend' in _keys(plan) and 'oos' in _keys(plan)
    assert any(gate.startswith('月首交易日') for gate in plan.gates)


def test_plan_monday_appends_token_review_and_external_rule():
    plan = oc.build_plan(date(2026, 11, 30))  # 周一
    assert _keys(plan) == [
        'daily', 'gate', 'todo', 'l3_lineage', 'drift', 'paper', 'backup',
        'token', 'external_rule']
    assert any(gate.startswith('周一') for gate in plan.gates)
    external = plan.steps[-1]
    assert len(external.commands) == 2
    assert '--probe' in external.commands[1] and '--strict' in external.commands[1]


def test_critical_failure_skips_dependents_and_marks_red(tmp_path):
    plan = oc.build_plan(date(2026, 11, 24))
    runner = FakeRunner({'daily': 1})
    log_path = tmp_path / 'ops_chain.log'

    rc, results = oc.run_plan(plan, log_path=log_path, runner=runner)

    status = _status(results)
    assert rc == 1
    assert status['daily'] == 'failed'
    assert status['gate'] == 'skipped'
    assert status['todo'] == 'ok'  # 待办门禁不依赖当日数据
    assert status['drift'] == 'skipped'
    assert status['paper'] == 'skipped'
    assert status['backup'] == 'ok'  # 不依赖当日数据的步骤照跑

    lines = oc.summarize(plan, results, log_path)
    assert len(lines) <= 6
    assert any('档位=full' in line for line in lines)
    assert any('红：daily' in line for line in lines)

    text = log_path.read_text(encoding='utf-8')
    assert '[plan] tier=full' in text
    assert '[start] 01 daily' in text
    assert '[red] 01 daily' in text
    assert 'rc=1' in text and 'elapsed=' in text


def test_maintenance_failure_is_critical_and_logged(tmp_path):
    plan = oc.build_plan(date(2026, 11, 28))
    runner = FakeRunner({'maintenance': 1})
    log_path = tmp_path / 'ops_chain.log'

    rc, results = oc.run_plan(plan, log_path=log_path, runner=runner)

    assert rc == 1
    assert _status(results)['maintenance'] == 'failed'
    lines = oc.summarize(plan, results, log_path)
    assert any('档位=maintenance' in line for line in lines)
    assert any('红：maintenance' in line for line in lines)
    assert '[plan] tier=maintenance' in log_path.read_text(encoding='utf-8')


def test_noncritical_failure_continues(tmp_path):
    plan = oc.build_plan(date(2026, 11, 24))
    runner = FakeRunner({'gate': 2})
    log_path = tmp_path / 'ops_chain.log'

    rc, results = oc.run_plan(plan, log_path=log_path, runner=runner)

    status = _status(results)
    assert rc == 1
    assert status['gate'] == 'failed'
    assert status['todo'] == 'ok'
    assert status['drift'] == 'ok'
    assert status['backup'] == 'ok'
    assert status['paper'] == 'ok'

    lines = oc.summarize(plan, results, log_path)
    assert any('失败：gate(rc=2)' in line for line in lines)
    assert not any('红：' in line for line in lines)


def test_daily_rc3_is_lock_skip_not_failure(tmp_path):
    plan = oc.build_plan(date(2026, 11, 24))
    runner = FakeRunner({'daily': 3})
    log_path = tmp_path / 'ops_chain.log'

    rc, results = oc.run_plan(plan, log_path=log_path, runner=runner)

    status = _status(results)
    assert rc == 0  # 撞锁不算失败，链退出码不为 1
    assert status['daily'] == 'skipped'
    assert status['gate'] == 'skipped'
    assert status['drift'] == 'skipped'
    assert status['paper'] == 'skipped'
    assert status['todo'] == 'ok'
    assert status['backup'] == 'ok'
    assert all(item.status != 'failed' for item in results)

    lines = oc.summarize(plan, results, log_path)
    assert any('失败：无' in line for line in lines)
    assert any('跳过：daily' in line for line in lines)
    assert not any('红：' in line for line in lines)

    text = log_path.read_text(encoding='utf-8')
    assert '[skip] 01 daily 另一实例持锁，日更已在运行' in text
    assert '[red]' not in text


def test_maintenance_rc3_is_lock_skip_not_failure(tmp_path):
    plan = oc.build_plan(date(2026, 11, 28))
    runner = FakeRunner({'maintenance': 3})
    log_path = tmp_path / 'ops_chain.log'

    rc, results = oc.run_plan(plan, log_path=log_path, runner=runner)

    assert rc == 0
    assert _status(results)['maintenance'] == 'skipped'
    assert not any('红：' in line for line in oc.summarize(plan, results, log_path))


def test_daily_other_nonzero_still_failed(tmp_path):
    plan = oc.build_plan(date(2026, 11, 24))
    runner = FakeRunner({'daily': 4})
    log_path = tmp_path / 'ops_chain.log'

    rc, results = oc.run_plan(plan, log_path=log_path, runner=runner)

    status = _status(results)
    assert rc == 1
    assert status['daily'] == 'failed'
    assert status['gate'] == 'skipped'
    assert any('失败：daily(rc=4)' in line
               for line in oc.summarize(plan, results, log_path))


def test_dry_run_prints_without_executing(capsys, monkeypatch):
    def boom(*args, **kwargs):
        raise AssertionError('dry-run 不应执行任何命令')

    monkeypatch.setattr(oc.subprocess, 'run', boom)
    assert oc.main(['--date', '2026-12-01', '--dry-run']) == 0
    out = capsys.readouterr().out
    assert '档位=full' in out
    assert 'daily' in out
    assert 'dividend' in out and 'oos' in out
    assert 'dry-run，不执行' in out


def test_dry_run_maintenance_tier(capsys):
    assert oc.main(['--date', '2026-11-28', '--dry-run']) == 0
    out = capsys.readouterr().out
    assert '档位=maintenance' in out
    assert 'maintenance' in out
    assert 'daily' not in out.split('门控：')[1].split('\n')[0]
