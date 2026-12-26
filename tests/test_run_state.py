"""运行状态落盘与中断恢复用例（TODO-0080）。"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest

from src.utils.run_state import RunState, StateCorruptError


def test_steps_and_pending_survive_reload(tmp_path):
    path = tmp_path / 'state.json'
    state = RunState.load(path, subject='paper:paper_mid')
    state.mark_step('derive', detail={'orders': 2})
    state.set_pending([{'ts_code': '000001.SZ', 'side': 'buy', 'shares': 100}])

    reloaded = RunState.load(path, subject='paper:paper_mid')
    assert reloaded.is_done('derive') is True
    assert reloaded.step_status('match') == 'pending'
    assert reloaded.pending_rows()[0]['ts_code'] == '000001.SZ'


def test_mark_step_writes_immediately(tmp_path):
    path = tmp_path / 'state.json'
    RunState.load(path).mark_step('persist')
    payload = json.loads(path.read_text(encoding='utf-8'))
    assert payload['steps']['persist']['status'] == 'done'


def test_recover_reports_interrupted_and_stale_owner(tmp_path):
    path = tmp_path / 'state.json'
    state = RunState.load(path)
    state.mark_step('derive', 'done')
    state.mark_step('match', 'running')
    state.acquire_owner('paper_mid')

    view = state.recover(now=datetime.now(UTC) + timedelta(hours=1))
    assert view['completed_steps'] == ['derive']
    assert view['interrupted_steps'] == ['match']
    assert view['stale_owner'] is True
    assert view['lock_owner']['owner'] == 'paper_mid'


def test_fresh_owner_is_not_stale(tmp_path):
    state = RunState.load(tmp_path / 'state.json')
    state.acquire_owner('paper_mid')
    assert state.recover()['stale_owner'] is False


def test_pending_queue_restored_after_interruption(tmp_path):
    path = tmp_path / 'state.json'
    first = RunState.load(path)
    first.set_pending([{'ts_code': '600000.SH', 'side': 'sell', 'shares': 200}])
    # 模拟进程被杀：不调用任何收尾方法，重新加载即应拿到队列
    assert RunState.load(path).pending_rows()[0]['shares'] == 200


def test_corrupt_state_fails_closed(tmp_path):
    path = tmp_path / 'state.json'
    path.write_text('{not json', encoding='utf-8')
    with pytest.raises(StateCorruptError):
        RunState.load(path)


def test_schema_mismatch_fails_closed(tmp_path):
    path = tmp_path / 'state.json'
    path.write_text(json.dumps({'schema_version': 999}), encoding='utf-8')
    with pytest.raises(StateCorruptError):
        RunState.load(path)


def test_no_temp_files_left(tmp_path):
    path = tmp_path / 'state.json'
    state = RunState.load(path)
    state.acquire_owner('paper_mid')
    state.release_owner()
    assert not list(tmp_path.glob('*.tmp'))
