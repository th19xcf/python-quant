"""每日收盘链（tools/ops_daily_chain.py）的回归测试。

覆盖：
1. 两档编排：交易日全量 / 休市日维护档（含周六、周日与节假日）；
2. 月首交易日挂月频、周一挂周频；
3. 周期补跑：窗口已过未跑则下一交易日补跑、本期已跑则不重复、成功后记状态；
4. critical（日更/维护档）失败后跳过依赖步骤、独立步骤照跑、汇总标红；
5. 非 critical 失败只记录并继续；
6. dry-run 只打印、不执行，并显示档位。
"""

import json
from datetime import date

import pytest

from tools import ops_daily_chain as oc

#: 测试用交易日集合（覆盖本文件用到的日期；休市日故意不在内）。
TRADING_DAYS = {
    date(2026, 10, 9),   # 周五（10 月/四季度首个交易日）
    date(2026, 10, 12),  # 周一（季首窗口已过）
    date(2026, 11, 2),   # 周一（11 月首个交易日）
    date(2026, 11, 24),  # 周二
    date(2026, 11, 27),  # 周五
    date(2026, 11, 30),  # 周一
    date(2026, 12, 1),   # 周二（12 月首个交易日）
}

#: 本期月频/季频已成功，用于只关注基础步骤编排的用例。
DONE_STATE = {'monthly': '2026-11-02', 'quarterly': '2026-10-12'}


@pytest.fixture(autouse=True)
def _fixed_calendar(monkeypatch):
    """用固定交易日集合替换日历，避免单测依赖真实数据。"""
    monkeypatch.setattr(
        oc, '_market_status',
        lambda day: (day in TRADING_DAYS, '测试日历'))


@pytest.fixture(autouse=True)
def _isolated_gate_artifacts(tmp_path_factory, monkeypatch):
    """门禁产物目录指向临时目录，避免复用真实 artifacts/data_gate 里的历史产物。"""
    monkeypatch.setattr(oc, 'GATE_ARTIFACT_DIR', tmp_path_factory.mktemp('gate_artifacts'))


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
            ('backup_consistency_check.py', 'backup'),
            ('external_source_probe.py', 'ext_probe'),
            ('settle.py', 'paper'),
            ('scan.py', 'paper'),
            ('refresh_dividend_monthly.py', 'dividend'),
            ('oos_forward_monthly.py', 'oos'),
            ('a5_limit_reconcile.py', 'a5_reconcile'),
            ('dispatch_cost_report.py', 'token'),
            ('external_rule_monitor.py', 'external_rule'),
        ):
            if name in joined:
                return key
        raise AssertionError(f'未识别的命令：{cmd}')

    def __call__(self, cmd, cwd=None, check=False, stdout=None, stderr=None):
        self.calls.append(list(cmd))
        key = self._key(cmd)
        rc = self.codes.get(key, 0)
        if stdout is not None:
            stdout.write(f'fake-output {key} rc={rc}\n')
        return type('Completed', (), {'returncode': rc})()


def _keys(plan: oc.Plan) -> list[str]:
    return [step.key for step in plan.steps]


def _status(results: list[oc.StepResult]) -> dict[str, str]:
    return {item.step.key: item.status for item in results}


def _gate_artifact(dir_path, day: date, *, passed: bool = True,
                   as_of: str | None = None):
    """写一份日更 gate 产物（结构与 tools/daily_data_gate.py 输出一致）。"""
    payload = {
        'generated_at': f'{day.isoformat()}T17:00:00',
        'as_of': as_of or day.isoformat(),
        'store_root': 'local_store',
        'checks': {'freshness': {'passed': True}, 'backup': {'passed': True}},
        'passed': passed,
    }
    path = dir_path / f'gate_{day:%Y%m%d}.json'
    path.write_text(json.dumps(payload), encoding='utf-8')
    return path


def test_gate_step_reuses_daily_artifact(tmp_path, monkeypatch):
    """同日 gate 产物完整时 02 gate 直接复用，不再重复执行 daily_data_gate.py。"""
    monkeypatch.setattr(oc, 'GATE_ARTIFACT_DIR', tmp_path)
    day = date(2026, 12, 1)
    _gate_artifact(tmp_path, day)

    runner = FakeRunner()
    rc, results = oc.run_plan(oc.build_plan(day, state=DONE_STATE),
                              log_path=tmp_path / 'chain.log', runner=runner)

    assert rc == 0
    assert not any('daily_data_gate.py' in ' '.join(call) for call in runner.calls)
    gate = next(item for item in results if item.step.key == 'gate')
    assert gate.status == 'ok'
    assert '复用' in gate.note


def test_gate_step_falls_back_when_artifact_stale(tmp_path, monkeypatch):
    """产物日期不符时回退执行原 gate 命令（fail-closed，不跳过门禁）。"""
    monkeypatch.setattr(oc, 'GATE_ARTIFACT_DIR', tmp_path)
    day = date(2026, 12, 1)
    _gate_artifact(tmp_path, day, as_of='2026-11-30')

    runner = FakeRunner()
    oc.run_plan(oc.build_plan(day, state=DONE_STATE),
                log_path=tmp_path / 'chain.log', runner=runner)

    assert any('daily_data_gate.py' in ' '.join(call) for call in runner.calls)


def test_gate_artifact_invalid_schema_is_not_reused(tmp_path):
    """schema 不符（缺 checks / passed 非布尔）一律不复用。"""
    day = date(2026, 12, 1)
    path = tmp_path / f'gate_{day:%Y%m%d}.json'
    path.write_text(json.dumps({'as_of': day.isoformat(), 'passed': True}),
                    encoding='utf-8')
    assert oc.gate_artifact_rc(day, tmp_path) is None

    path.write_text(json.dumps({'as_of': day.isoformat(), 'passed': 'yes',
                                'checks': {'a': {'passed': True}}}), encoding='utf-8')
    assert oc.gate_artifact_rc(day, tmp_path) is None


def test_plan_trading_day_runs_all_base_steps():
    plan = oc.build_plan(date(2026, 11, 24), state=DONE_STATE)  # 周二
    assert plan.tier == 'full'
    assert _keys(plan) == ['daily', 'gate', 'todo', 'l3_lineage', 'drift',
                           'paper', 'backup', 'ext_probe']
    assert plan.steps[0].critical
    assert _keys(plan)[-2:] == ['backup', 'ext_probe']  # 备份兜底后接链尾只读探活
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
    plan = oc.build_plan(date(2026, 12, 1),  # 周二且 12 月首个交易日
                         state={'quarterly': '2026-10-12'})
    assert plan.tier == 'full'
    assert _keys(plan) == [
        'daily', 'gate', 'todo', 'l3_lineage', 'drift', 'paper', 'backup',
        'ext_probe', 'dividend', 'oos']
    assert any(gate.startswith('月首交易日') for gate in plan.gates)
    dividend = next(step for step in plan.steps if step.key == 'dividend')
    # 链上独立运行没有调度令牌，必须走显式独立写入放行（会记 standalone ledger）。
    assert '--apply' in dividend.commands[0]
    assert '--allow-standalone' in dividend.commands[0]
    assert '--standalone-reason' in dividend.commands[0]


def test_plan_month_open_moves_to_first_trading_day():
    """月初落在周末时，月频步骤挂到当月首个交易日，不丢整月。"""
    plan = oc.build_plan(date(2026, 11, 2))  # 周一，11 月首个交易日
    assert plan.tier == 'full'
    assert 'dividend' in _keys(plan) and 'oos' in _keys(plan)
    assert any(gate.startswith('月首交易日') for gate in plan.gates)


def test_plan_monday_appends_token_review_and_external_rule():
    plan = oc.build_plan(date(2026, 11, 30), state=DONE_STATE)  # 周一
    assert _keys(plan) == [
        'daily', 'gate', 'todo', 'l3_lineage', 'drift', 'paper', 'backup',
        'ext_probe', 'token', 'external_rule']
    assert any(gate.startswith('周一') for gate in plan.gates)
    external = plan.steps[-1]
    assert len(external.commands) == 2
    assert '--probe' in external.commands[1] and '--strict' in external.commands[1]


def test_monthly_catch_up_when_window_missed():
    """月首交易日未跑：同一月份后面的交易日补跑，并打补跑标记。"""
    plan = oc.build_plan(date(2026, 11, 24), state={})
    keys = _keys(plan)
    assert 'dividend' in keys and 'oos' in keys
    assert all(step.catch_up for step in plan.steps
               if step.key in ('dividend', 'oos'))
    assert any(gate.startswith('月频补跑') for gate in plan.gates)


def test_quarterly_catch_up_when_window_missed():
    """季度首个交易日未跑：当季后续交易日补跑 A5 对拍。"""
    plan = oc.build_plan(date(2026, 10, 12), state={})
    target = next(step for step in plan.steps if step.key == 'a5_reconcile')
    assert target.catch_up
    assert any(gate.startswith('季度补跑') for gate in plan.gates)


def test_period_steps_not_repeated_when_already_done():
    """本期已有成功记录：不再追加月频/季频步骤。"""
    plan = oc.build_plan(date(2026, 11, 24), state=DONE_STATE)
    keys = _keys(plan)
    assert 'dividend' not in keys and 'oos' not in keys
    assert 'a5_reconcile' not in keys
    assert not any('补跑' in gate for gate in plan.gates)


def test_month_open_window_runs_normal_not_catch_up():
    """窗口当天执行属正常步骤，不打补跑标记。"""
    plan = oc.build_plan(date(2026, 12, 1),  # 12 月首个交易日
                         state={'quarterly': '2026-10-12'})
    assert all(not step.catch_up for step in plan.steps
               if step.key in ('dividend', 'oos'))


def test_catch_up_success_recorded_and_not_repeated(tmp_path):
    """补跑全部成功 → 写入状态；同月再跑不重复，日志与汇总可区分补跑。"""
    state_path = tmp_path / 'periodic_state.json'
    log_path = tmp_path / 'ops_chain.log'
    plan = oc.build_plan(date(2026, 11, 24), state={})

    rc, results = oc.run_plan(plan, log_path=log_path,
                              runner=FakeRunner(), state_path=state_path)

    assert rc == 0
    state = oc.load_periodic_state(state_path)
    assert state['monthly'] == '2026-11-24'
    assert state['quarterly'] == '2026-11-24'
    text = log_path.read_text(encoding='utf-8')
    assert '[catch-up]' in text and '[periodic]' in text
    assert any('dividend(补跑)' in line for line in
               oc.summarize(plan, results, log_path))

    later = oc.build_plan(date(2026, 11, 27), state=state)
    keys = _keys(later)
    assert 'dividend' not in keys and 'a5_reconcile' not in keys


def test_catch_up_failure_not_recorded(tmp_path):
    """补跑失败不记状态，留待下一次继续补跑。"""
    state_path = tmp_path / 'periodic_state.json'
    log_path = tmp_path / 'ops_chain.log'
    plan = oc.build_plan(date(2026, 11, 24), state={})

    rc, _ = oc.run_plan(plan, log_path=log_path,
                        runner=FakeRunner({'dividend': 1}), state_path=state_path)

    assert rc == 1
    assert 'monthly' not in oc.load_periodic_state(state_path)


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


def test_each_command_logs_and_failure_is_aggregated(tmp_path):
    """每条命令留 [cmd]/[cmd-end]（命令、rc、耗时），失败步骤追加 [error] 聚合。"""
    plan = oc.build_plan(date(2026, 11, 24))  # 周二
    runner = FakeRunner({'backup': 8})
    log_path = tmp_path / 'ops_chain_20261124.log'

    rc, _ = oc.run_plan(plan, log_path=log_path, runner=runner)

    assert rc == 1
    text = log_path.read_text(encoding='utf-8')
    assert '[cmd] 07 backup (1/2) $ ' in text
    assert '[cmd-end] 07 backup (1/2) rc=8' in text
    assert '[cmd] 07 backup (2/2)' not in text  # 首条非零即止，rc 语义不变
    assert '[error] 07 backup 第 1/2 条命令失败 rc=8' in text
    side = tmp_path / 'ops_chain_20261124_backup.log'
    assert 'fake-output backup rc=8' in side.read_text(encoding='utf-8')
    assert side.name in text


def test_dry_run_prints_without_executing(capsys, monkeypatch):
    def boom(*args, **kwargs):
        raise AssertionError('dry-run 不应执行任何命令')

    monkeypatch.setattr(oc.subprocess, 'run', boom)
    monkeypatch.setattr(oc, 'load_periodic_state', lambda: {})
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


def test_record_step_recovery_backfills_period(tmp_path):
    """standalone 补跑成功：日志追加对账行（不改原 rc=1），同期成员齐则记周期成功。"""
    log = tmp_path / 'ops_chain_20261210.log'
    log.write_text(
        '2026-12-10T17:35:40 [end] 08 dividend rc=1 elapsed=70.5s\n'
        '2026-12-10T17:35:40 [end] 09 oos rc=0 elapsed=0.8s\n',
        encoding='utf-8')
    state = tmp_path / 'periodic_state.json'

    assert oc.record_step_recovery(date(2026, 12, 10), 'dividend', rc=0,
                                   reason='standalone 补跑', work_dir='work/x',
                                   log_path=log, state_path=state)

    text = log.read_text(encoding='utf-8')
    assert '[end] 08 dividend rc=1' in text  # 原始失败行保留
    assert ('[reconcile] dividend rc=0 原始失败→standalone 补跑成功'
            '（standalone 补跑）') in text
    assert 'work_dir=work/x' in text
    assert '[periodic] 记录成功：monthly=2026-12-10' in text
    assert oc.load_periodic_state(state)['monthly'] == '2026-12-10'


def test_record_step_recovery_noop_without_prior_failure(tmp_path):
    """当日日志该步骤无失败记录时不追加对账行，正常成功路径不产生噪音。"""
    log = tmp_path / 'ops_chain_20261210.log'
    log.write_text('2026-12-10T17:35:40 [end] 08 dividend rc=0 elapsed=70.5s\n',
                   encoding='utf-8')
    state = tmp_path / 'periodic_state.json'

    assert not oc.record_step_recovery(date(2026, 12, 10), 'dividend',
                                       log_path=log, state_path=state)
    assert '[reconcile]' not in log.read_text(encoding='utf-8')
    assert oc.load_periodic_state(state) == {}


def test_record_step_recovery_waits_for_period_members(tmp_path):
    """同期其它成员当日无 rc=0 时只追加对账行，不把整期标成功。"""
    log = tmp_path / 'ops_chain_20261210.log'
    log.write_text('2026-12-10T17:35:40 [end] 08 dividend rc=1 elapsed=70.5s\n',
                   encoding='utf-8')
    state = tmp_path / 'periodic_state.json'

    assert oc.record_step_recovery(date(2026, 12, 10), 'dividend',
                                   log_path=log, state_path=state)

    text = log.read_text(encoding='utf-8')
    assert '[reconcile] dividend rc=0' in text
    assert '[reconcile] monthly 暂不记成功：oos 当日无 rc=0 记录' in text
    assert oc.load_periodic_state(state) == {}
