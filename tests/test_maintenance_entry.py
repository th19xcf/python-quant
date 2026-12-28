"""数据维护统一入口（tools/maintenance_entry.py）的回归测试。

覆盖：
1. 路由：``--force`` 覆盖档位；未强制时按交易日历（此处 monkeypatch）判
   daily / maintenance；
2. 维护档清单：包含备份、账本、巡检、公司行为/名录、质量门禁；不含行情拉取、
   因子重算、信号与回测；
3. 休市日请求全量：打印原因并退出 0，不取锁、不执行；
4. 锁：活跃锁挡下返回 None 并写「已有实例在跑」；陈旧锁归档后接管；
5. 维护档失败语义：单步失败继续跑完并汇总，退出码 1；
6. 入口退出码：撞锁为 3；dry-run 不取锁、不执行。
"""

import json
import os
import sys
import types
from datetime import date, datetime, timedelta

import pytest

from tools import maintenance_entry as me


@pytest.fixture()
def isolated(tmp_path, monkeypatch):
    """把锁与日志重定向到 tmp，避免碰仓库真实文件。"""
    lock = tmp_path / 'maintenance_entry.lock'
    daily_lock = tmp_path / 'daily_update.lock'
    log = tmp_path / 'maintenance_entry.log'
    monkeypatch.setattr(me, 'LOCK_PATH', lock)
    monkeypatch.setattr(me, 'DAILY_LOCK_PATH', daily_lock)
    monkeypatch.setattr(me, 'LOG_PATH', log)
    return types.SimpleNamespace(lock=lock, daily_lock=daily_lock, log=log)


def test_force_overrides_calendar(monkeypatch):
    def boom(_day):
        raise AssertionError('强制模式下不应查日历')

    monkeypatch.setattr(me, '_market_status', boom)
    assert me.decide_mode(date(2026, 11, 28), 'daily') == 'daily'
    assert me.decide_mode(date(2026, 11, 27), 'maintenance') == 'maintenance'


def test_auto_routes_by_trading_day(monkeypatch):
    monkeypatch.setattr(me, '_market_status',
                        lambda day: (day == date(2026, 11, 27), '测试日历'))
    assert me.decide_mode(date(2026, 11, 27), None) == 'daily'
    assert me.decide_mode(date(2026, 11, 28), None) == 'maintenance'
    assert me.decide_mode(date(2026, 11, 29), None) == 'maintenance'


def test_maintenance_steps_include_required(monkeypatch):
    day = date(2026, 11, 28)
    monkeypatch.setattr(me, '_last_trading_day', lambda d: date(2026, 11, 27))
    steps = dict(me.maintenance_steps(day))
    labels = list(steps)
    # 账本门禁置末：失败仍让整轮退出码非 0（不降级），但不挡住只读巡检与 manifest 回写。
    assert labels == ['① backup', '① sync_work_backup', '② consistency_corporate',
                      '③ l3_lineage', '④ todo_ledger']

    joined = ' '.join(' '.join(cmd) for cmd in steps.values())
    assert 'tools/mirror_backup.py' in joined
    assert 'tools/sync_work_backup.py' in joined
    assert 'tools/todo_ledger.py gate' in joined
    assert 'tools/l3_lineage_check.py --check' in joined
    daily = steps['② consistency_corporate']
    assert '--end' in daily and daily[daily.index('--end') + 1] == '2026-11-27'
    only = daily[daily.index('--only') + 1].split(',')
    # manifest 必须在子集里：休市档不回写侧车，stats.end 会一直停在人工登记那天。
    assert only == ['code_table', 'dividend', 'factor_cover', 'manifest',
                    'freshness', 'backup_consistency', 'dataset_health',
                    'ledger_gate', 'todo_scan', 'calendar_coverage',
                    'exchange_holiday_probe', 'market_probe']


def test_calendar_coverage_wired_in_both_tiers():
    """两档都必须跑到交易日历覆盖检查：维护档走 --only 子集，交易日全量走 STEP_PLAN。"""
    from tools import daily_update as du

    step_keys = [key for key, _, _ in du.STEP_PLAN]
    # market_probe 同理：日历判休市时全量档被拒绝，探针只在维护档里才可能发现
    # 「日历落后但市场其实开市」，两档都必须跑到。
    for key in ('calendar_coverage', 'exchange_holiday_probe', 'market_probe'):
        assert key in me.MAINTENANCE_ONLY
        assert key in step_keys
    # 全量档由 maintenance_entry 的 DAILY_STEPS 调 daily_update 全量执行（不带 --only），
    # 因此 STEP_PLAN 内的 calendar_coverage / exchange_holiday_probe 必然被跑到。
    assert any('daily_update.py' in ' '.join(cmd) for _, cmd in me.DAILY_STEPS)
    assert all('--only' not in cmd for _, cmd in me.DAILY_STEPS)
    # 行业 PIT 月更走独立联网开关，必须由 DAILY_STEPS 显式透传；全局 --allow-remote 不代替它。
    assert any('--allow-remote-industry-pit' in cmd for _, cmd in me.DAILY_STEPS)
    # 16:50 入口不需要额外参数即默认跳过通达信盘后下载（需人工补数时才显式 --tdx-download）。
    assert all('--tdx-download' not in cmd for _, cmd in me.DAILY_STEPS)


def test_maintenance_steps_exclude_market_mutating():
    steps = dict(me.maintenance_steps(date(2026, 11, 28)))
    only = steps['② consistency_corporate']
    selected = only[only.index('--only') + 1].split(',')
    for forbidden in ('fill', 'build', 'fund_quote', 'factor', 'factor_panel',
                      'b_topn_picks', 'daily_signal'):
        assert forbidden not in selected


def test_non_trading_day_rejects_full_run(isolated, monkeypatch, capsys):
    monkeypatch.setattr(me, '_market_status', lambda day: (False, '周末休市'))
    rc = me.main(['--force', 'daily', '--date', '2026-11-28'])
    assert rc == 0
    out = capsys.readouterr().out
    assert '非交易日' in out and '退出 0' in out
    assert not isolated.lock.exists()
    assert '[skip] mode=daily' in isolated.log.read_text(encoding='utf-8')


def test_active_lock_blocks_and_logs(isolated, monkeypatch):
    isolated.lock.write_text(json.dumps({'pid': os.getppid(), 'started_at': me._now().isoformat()}),
                             encoding='utf-8')
    assert me.acquire_lock('maintenance', date(2026, 11, 28)) is None
    assert '已有实例在跑' in isolated.log.read_text(encoding='utf-8')


def test_daily_lock_blocks_maintenance(isolated):
    isolated.daily_lock.write_text(
        json.dumps({'pid': os.getppid(), 'started_at': me._now().isoformat()}), encoding='utf-8')
    assert me.acquire_lock('maintenance', date(2026, 11, 28)) is None
    assert '日更入口锁' in isolated.log.read_text(encoding='utf-8')


def test_stale_lock_is_archived_and_taken(isolated):
    isolated.lock.write_text(
        json.dumps({'pid': 999999, 'started_at': '2020-01-01T00:00:00'}), encoding='utf-8')
    path = me.acquire_lock('maintenance', date(2026, 11, 28))
    assert path == isolated.lock
    assert path.is_file()
    archived = list(isolated.lock.parent.glob('maintenance_entry.lock.stale.*'))
    assert len(archived) == 1


def _hours_ago(hours: float) -> str:
    return (datetime.now() - timedelta(hours=hours)).isoformat(timespec='seconds')


def test_over_age_alive_lock_blocks_with_warning_only(isolated):
    """存活但超龄：与日更同口径——视为活跃、只告警，不自动接管。"""
    started_at = _hours_ago(me.LOCK_MAX_AGE_HOURS + 1)
    isolated.lock.write_text(json.dumps({'pid': os.getppid(), 'started_at': started_at}),
                             encoding='utf-8')

    assert me.acquire_lock('maintenance', date(2026, 11, 28)) is None
    assert json.loads(isolated.lock.read_text(encoding='utf-8'))['pid'] == os.getppid()
    assert not list(isolated.lock.parent.glob('maintenance_entry.lock.stale.*'))
    log = isolated.log.read_text(encoding='utf-8')
    assert '已有实例在跑' in log and '仅告警' in log


def test_force_takeover_takes_over_age_alive_lock(isolated):
    """超龄且存活只告警；确需强夺必须显式 force_takeover（归档留痕后接管）。"""
    isolated.lock.write_text(
        json.dumps({'pid': os.getppid(), 'started_at': _hours_ago(me.LOCK_MAX_AGE_HOURS + 1)}),
        encoding='utf-8')

    path = me.acquire_lock('maintenance', date(2026, 11, 28), force_takeover=True)

    assert path == isolated.lock
    assert json.loads(path.read_text(encoding='utf-8'))['pid'] == os.getpid()
    assert list(isolated.lock.parent.glob('maintenance_entry.lock.stale.*'))
    assert '[force]' in isolated.log.read_text(encoding='utf-8')


def test_release_lock_keeps_lock_taken_over_from_another_process(isolated):
    """接管后原进程退出不删新锁：只删自己持有的锁。"""
    isolated.lock.write_text(
        json.dumps({'pid': os.getppid(), 'started_at': _hours_ago(1)}), encoding='utf-8')

    me.release_lock(isolated.lock)

    assert isolated.lock.is_file(), '非自己持有的锁必须保留'
    assert '跳过释放' in isolated.log.read_text(encoding='utf-8')


@pytest.mark.parametrize('alive, age_hours', [(True, 1.0), (True, 24.0), (False, 24.0)])
def test_lock_verdict_matches_daily_update(tmp_path, monkeypatch, isolated,
                                           alive, age_hours):
    """双向一致性：同一锁状态下日更与维护入口结论必须相同。

    存活（含超龄）→ 两边都不接管；进程已不存在 → 两边都归档接管。
    """
    from tools import daily_update as du  # noqa: PLC0415 - 仅本用例需要

    monkeypatch.setattr(du, '_pid_alive', lambda pid: alive)
    monkeypatch.setattr(me, '_pid_alive', lambda pid: alive)

    daily_lock = tmp_path / 'daily_update.lock'
    daily_log = tmp_path / 'daily_update.log'
    daily_lock.write_text(json.dumps({'pid': 4242, 'started_at': _hours_ago(age_hours)}),
                          encoding='utf-8')
    monkeypatch.setattr(du, 'LOCK_PATH', daily_lock)
    monkeypatch.setattr(du, 'DAILY_LOG', daily_log)

    daily_taken = True
    try:
        du._acquire_lock({'run_id': 'r-consistency', 'pid': os.getpid(),
                          'started_at': _hours_ago(0)}, target='2026-12-18')
    except SystemExit:
        daily_taken = False

    isolated.lock.write_text(json.dumps({'pid': 4242, 'started_at': _hours_ago(age_hours)}),
                             encoding='utf-8')
    # 本用例只比对「各自入口锁」的判定，日更锁另置空路径，避免与被测日更锁互相干扰
    monkeypatch.setattr(me, 'DAILY_LOCK_PATH', tmp_path / 'daily_of_maintenance.lock')
    maint_taken = me.acquire_lock('maintenance', date(2026, 11, 28)) is not None

    assert daily_taken == maint_taken, (
        f'alive={alive} age={age_hours}h 时两入口结论分叉：'
        f'daily={daily_taken} maintenance={maint_taken}')
    assert daily_taken is (not alive)


def test_maintenance_continues_after_failure():
    fail = [sys.executable, '-c', 'raise SystemExit(5)']
    ok = [sys.executable, '-c', 'raise SystemExit(0)']
    steps = (('bad', fail), ('good', ok))
    rc, failures = me.run_steps(steps, continue_on_error=True)
    assert rc == 1
    assert failures == ['bad（rc=5）']


def test_daily_stops_at_first_failure():
    fail = [sys.executable, '-c', 'raise SystemExit(4)']
    ok = [sys.executable, '-c', 'raise SystemExit(0)']
    rc, failures = me.run_steps((('bad', fail), ('good', ok)), continue_on_error=False)
    assert rc == 4
    assert failures == ['bad（rc=4）']


def test_main_exits_3_on_lock_conflict(isolated, monkeypatch):
    monkeypatch.setattr(me, '_market_status', lambda day: (True, '测试交易日'))
    isolated.lock.write_text(json.dumps({'pid': os.getppid(), 'started_at': me._now().isoformat()}),
                             encoding='utf-8')
    assert me.main(['--force', 'daily']) == me.EXIT_LOCK_BUSY


def test_main_dry_run_takes_no_lock(isolated, monkeypatch):
    monkeypatch.setattr(me, '_market_status', lambda day: (False, '周末休市'))
    assert me.main(['--date', '2026-11-28', '--dry-run']) == 0
    assert not isolated.lock.exists()
    assert not isolated.log.exists()
