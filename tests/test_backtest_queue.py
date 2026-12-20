"""回测任务队列契约测试：顺序、并发上限、失败隔离、续跑、锁冲突、dry-run。

用假 runner（不落真实回测、不读 data/），只校验队列编排与状态机。
"""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path

import pytest

from src.backtest.queue.executor import execute_queue
from src.backtest.queue.lock import QueueLock
from src.backtest.queue.models import (
    LockHeldError,
    QueueError,
    TaskSpec,
    TaskStatus,
)
from src.backtest.queue.runners import deep_merge, materialize_spec
from src.backtest.queue.store import QueueStore, load_queue_file
from tools.backtest_queue import main as cli_main


class Recorder:
    """假 runner：记录调用顺序、并发峰值，可指定失败任务与耗时。"""

    def __init__(self, fail: set[str] | None = None, delay: float = 0.0) -> None:
        self.calls: list[str] = []
        self.fail = set(fail or ())
        self.delay = delay
        self._lock = threading.Lock()
        self.active = 0
        self.max_active = 0

    def __call__(self, task: TaskSpec, log_path: Path) -> int:
        with self._lock:
            self.calls.append(task.name)
            self.active += 1
            self.max_active = max(self.max_active, self.active)
        try:
            log_path.parent.mkdir(parents=True, exist_ok=True)
            log_path.write_text(f'{task.name}\n', encoding='utf-8')
            if self.delay:
                time.sleep(self.delay)
            return 1 if task.name in self.fail else 0
        finally:
            with self._lock:
                self.active -= 1


def _tasks(tmp_path: Path, names: list[str]) -> list[TaskSpec]:
    return [TaskSpec(name=name, spec=str(tmp_path / f'{name}.json'))
            for name in names]


def _store(tmp_path: Path) -> QueueStore:
    return QueueStore(tmp_path / 'q.json')


def _queue_file(tmp_path: Path, names: list[str]) -> Path:
    path = tmp_path / 'q.json'
    path.write_text(json.dumps({'tasks': [
        {'name': name, 'spec': f'{name}.json'} for name in names]}),
        encoding='utf-8')
    return path


def test_sequential_order_and_state_files(tmp_path: Path) -> None:
    tasks = _tasks(tmp_path, ['a', 'b', 'c'])
    store = _store(tmp_path)
    rec = Recorder()

    result = execute_queue(tasks, store=store, runner=rec, concurrency=1)

    assert rec.calls == ['a', 'b', 'c']
    assert result.succeeded == ['a', 'b', 'c']
    assert result.failed == []
    assert result.exit_code == 0
    state = store.read_state('b')
    assert state is not None
    assert state.status is TaskStatus.SUCCEEDED
    assert state.attempts == 1
    assert state.exit_code == 0
    assert state.log.endswith('task.log')
    assert store.log_path('b').is_file()


def test_concurrency_cap_respected(tmp_path: Path) -> None:
    tasks = _tasks(tmp_path, ['a', 'b', 'c', 'd'])
    rec = Recorder(delay=0.2)

    result = execute_queue(tasks, store=_store(tmp_path), runner=rec,
                           concurrency=2)

    assert rec.max_active == 2
    assert sorted(result.succeeded) == ['a', 'b', 'c', 'd']


def test_failure_is_isolated(tmp_path: Path) -> None:
    tasks = _tasks(tmp_path, ['a', 'b', 'c'])
    store = _store(tmp_path)
    rec = Recorder(fail={'b'})

    result = execute_queue(tasks, store=store, runner=rec, concurrency=1)

    assert rec.calls == ['a', 'b', 'c']
    assert result.succeeded == ['a', 'c']
    assert result.failed == ['b']
    assert result.exit_code == 1
    failed = store.read_state('b')
    assert failed is not None
    assert failed.status is TaskStatus.FAILED
    assert failed.exit_code == 1
    assert '退出码 1' in failed.message
    ok = store.read_state('a')
    assert ok is not None and ok.status is TaskStatus.SUCCEEDED


def test_resume_skips_succeeded_and_retries_failed(tmp_path: Path) -> None:
    tasks = _tasks(tmp_path, ['a', 'b', 'c'])
    store = _store(tmp_path)
    first = Recorder(fail={'b'})
    execute_queue(tasks, store=store, runner=first, concurrency=1)

    second = Recorder()
    result = execute_queue(tasks, store=store, runner=second,
                           concurrency=1, resume=True)

    assert second.calls == ['b']
    assert result.skipped == ['a', 'c']
    assert result.succeeded == ['b']
    state_a = store.read_state('a')
    assert state_a is not None and state_a.attempts == 1


def test_without_resume_reruns_succeeded(tmp_path: Path) -> None:
    tasks = _tasks(tmp_path, ['a', 'b'])
    store = _store(tmp_path)
    execute_queue(tasks, store=store, runner=Recorder(), concurrency=1)

    again = Recorder()
    execute_queue(tasks, store=store, runner=again, concurrency=1)

    assert again.calls == ['a', 'b']
    state_a = store.read_state('a')
    assert state_a is not None and state_a.attempts == 2


def test_interrupted_running_marked_failed_then_retried(tmp_path: Path) -> None:
    tasks = _tasks(tmp_path, ['a'])
    store = _store(tmp_path)
    state = store.new_state(tasks[0])
    state.status = TaskStatus.RUNNING
    state.attempts = 1
    state.pid = 0
    store.write_state(state)

    rec = Recorder()
    result = execute_queue(tasks, store=store, runner=rec,
                           concurrency=1, resume=True)

    assert result.interrupted == ['a']
    assert rec.calls == ['a']
    final = store.read_state('a')
    assert final is not None
    assert final.status is TaskStatus.SUCCEEDED
    assert final.attempts == 2


def test_cancelled_task_never_runs(tmp_path: Path) -> None:
    tasks = _tasks(tmp_path, ['a'])
    store = _store(tmp_path)
    state = store.new_state(tasks[0])
    state.status = TaskStatus.CANCELLED
    store.write_state(state)

    rec = Recorder()
    result = execute_queue(tasks, store=store, runner=rec, concurrency=1)

    assert rec.calls == []
    assert result.skipped == ['a']


def test_lock_conflict_and_cli_exit_code(tmp_path: Path) -> None:
    queue_file = _queue_file(tmp_path, ['a'])
    store = QueueStore(queue_file)
    rec = Recorder()
    with QueueLock(store.lock_path) as lock:
        with pytest.raises(LockHeldError):
            QueueLock(store.lock_path).acquire()
        assert cli_main(['--queue', str(queue_file)], runner=rec) == 2
    assert rec.calls == []
    assert lock.path.exists() is False


def test_stale_lock_taken_over(tmp_path: Path) -> None:
    queue_file = _queue_file(tmp_path, ['a'])
    store = QueueStore(queue_file)
    store.lock_path.parent.mkdir(parents=True, exist_ok=True)
    store.lock_path.write_text(json.dumps({'pid': 0, 'started_at': '2020-01-01T00:00:00'}),
                               encoding='utf-8')

    assert cli_main(['--queue', str(queue_file)], runner=Recorder()) == 0
    assert not store.lock_path.exists()
    assert list(store.state_dir.glob('queue.lock.stale.*'))


def test_dry_run_does_not_run_or_write(tmp_path: Path) -> None:
    queue_file = _queue_file(tmp_path, ['a', 'b'])
    store = QueueStore(queue_file)
    rec = Recorder()

    assert cli_main(['--queue', str(queue_file), '--dry-run'], runner=rec) == 0

    assert rec.calls == []
    assert not store.state_dir.exists()


def test_dry_run_ignores_existing_queue_lock(tmp_path: Path) -> None:
    queue_file = _queue_file(tmp_path, ['a'])
    store = QueueStore(queue_file)
    with QueueLock(store.lock_path):
        assert cli_main(['--queue', str(queue_file), '--dry-run'],
                        runner=Recorder()) == 0


def test_only_selects_tasks_and_rejects_unknown(tmp_path: Path) -> None:
    queue_file = _queue_file(tmp_path, ['a', 'b'])
    rec = Recorder()
    assert cli_main(['--queue', str(queue_file), '--only', 'b'], runner=rec) == 0
    assert rec.calls == ['b']

    bad = Recorder()
    assert cli_main(['--queue', str(queue_file), '--only', 'zzz'], runner=bad) == 2
    assert bad.calls == []


def test_partial_failure_exit_code_one(tmp_path: Path) -> None:
    queue_file = _queue_file(tmp_path, ['a', 'b'])
    rec = Recorder(fail={'a'})
    assert cli_main(['--queue', str(queue_file)], runner=rec) == 1


def test_config_errors_return_two(tmp_path: Path) -> None:
    queue_file = _queue_file(tmp_path, ['a'])
    assert cli_main(['--queue', str(queue_file), '--concurrency', '5'],
                    runner=Recorder()) == 2
    assert cli_main(['--queue', str(tmp_path / 'missing.json')],
                    runner=Recorder()) == 2


def test_load_queue_file_shapes_and_validation(tmp_path: Path) -> None:
    path = tmp_path / 'q.json'
    path.write_text(json.dumps([
        'plain.json',
        {'name': 'x', 'spec': 'sub/x.json', 'overrides': {'rebalance': 'monthly'}},
        {'spec': 'plain.json'},
    ]), encoding='utf-8')

    tasks = load_queue_file(path)

    assert [t.name for t in tasks] == ['plain', 'x', 'plain_2']
    assert tasks[1].spec == str((tmp_path / 'sub' / 'x.json').resolve())
    assert tasks[1].overrides == {'rebalance': 'monthly'}

    path.write_text(json.dumps({'tasks': [{'name': 'x'}]}), encoding='utf-8')
    with pytest.raises(QueueError):
        load_queue_file(path)

    path.write_text(json.dumps({'tasks': [{'spec': 'a.json', 'oops': 1}]}),
                    encoding='utf-8')
    with pytest.raises(QueueError):
        load_queue_file(path)

    path.write_text('', encoding='utf-8')
    with pytest.raises(QueueError):
        load_queue_file(path)


def test_yaml_queue_supported_or_clear_error(tmp_path: Path) -> None:
    path = tmp_path / 'q.yaml'
    path.write_text('- name: a\n  spec: a.json\n', encoding='utf-8')
    try:
        tasks = load_queue_file(path)
    except QueueError as exc:
        assert 'PyYAML' in str(exc)
    else:
        assert [t.name for t in tasks] == ['a']


def test_overrides_materialized_without_touching_source(tmp_path: Path) -> None:
    source = tmp_path / 'spec.json'
    source.write_text(json.dumps({
        'name': 'v3', 'factor': {'id': 'ep'}, 'rebalance': 'monthly',
    }), encoding='utf-8')
    task = TaskSpec(name='x', spec=str(source),
                    overrides={'rebalance': 'quarterly',
                               'factor': {'id': 'bp'}})

    merged_path = materialize_spec(task, tmp_path / 'task' / 'spec.merged.json')
    merged = json.loads(merged_path.read_text(encoding='utf-8'))

    assert merged == {'name': 'v3', 'factor': {'id': 'bp'},
                      'rebalance': 'quarterly'}
    assert json.loads(source.read_text(encoding='utf-8'))['rebalance'] == 'monthly'
    assert deep_merge({'a': 1}, {'a': 2}) == {'a': 2}


def test_runner_exception_becomes_failed(tmp_path: Path) -> None:
    tasks = _tasks(tmp_path, ['a'])
    store = _store(tmp_path)

    def boom(task: TaskSpec, log_path: Path) -> int:
        raise RuntimeError('boom')

    result = execute_queue(tasks, store=store, runner=boom, concurrency=1)
    assert result.failed == ['a']
    state = store.read_state('a')
    assert state is not None
    assert state.status is TaskStatus.FAILED
    assert 'RuntimeError: boom' in state.message
