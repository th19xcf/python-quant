"""post-commit 记账钩子：安装、一次提交一行、去重与失败保护（2026-12-05）。

覆盖四件事：真实提交后钩子追加一行 done；重复触发不重复写；与
``finalize_commit`` 的 ``append_finalize_row`` 并存也不产生第二行；记账失败只写
``logs/git_hook_ledger.log`` 且进程返回 0，不影响已完成的提交。
"""

from __future__ import annotations

import os
import shutil
import subprocess
import threading
from pathlib import Path

import pytest

from tools import finalize_commit as fc
from tools import install_git_hooks, task_ledger

REAL_GUARD = (
    Path(__file__).resolve().parents[1]
    / 'scripts' / 'git-hooks' / 'finalize_guard.sh'
)


def _git(repo, *args: str, env: dict[str, str] | None = None
         ) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ['git', '-C', str(repo), *args],
        capture_output=True, text=True, encoding='utf-8', errors='replace',
        check=False, env=env)


def _commit_result(repo, message: str = 'feat(tools): 钩子测试',
                   path: str = 'a.txt',
                   env: dict[str, str] | None = None
                   ) -> subprocess.CompletedProcess[str]:
    target = repo / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text('x\n', encoding='utf-8')
    _git(repo, 'add', path)
    return _git(repo, 'commit', '-q', '-m', message, env=env)


def _commit(repo, message: str = 'feat(tools): 钩子测试', path: str = 'a.txt',
            env: dict[str, str] | None = None) -> str:
    result = _commit_result(repo, message, path, env)
    assert result.returncode == 0, result.stderr
    return _git(repo, 'rev-parse', 'HEAD').stdout.strip()


def _install_guard(repo) -> None:
    """把入库守卫复制进临时仓库并安装 pre-commit，模拟真实安装结果。"""
    target = repo / 'scripts' / 'git-hooks' / 'finalize_guard.sh'
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(REAL_GUARD, target)
    state, _ = install_git_hooks.install_pre_commit(repo)
    assert state == 'installed'


@pytest.fixture()
def repo(tmp_path):
    repo = tmp_path / 'repo'
    repo.mkdir()
    _git(repo, 'init', '-q')
    _git(repo, 'config', 'user.email', 'hook-test@example.com')
    _git(repo, 'config', 'user.name', 'hook-test')
    return repo


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in ('QUANT_TASK_ID', 'QUANT_FINALIZE_COMMIT',
                 'QUANT_ALLOW_DIRECT_COMMIT', 'QUANT_DIRECT_COMMIT_REASON',
                 *task_ledger.SESSION_ENV):
        monkeypatch.delenv(name, raising=False)


def test_install_is_idempotent(repo):
    state, target = install_git_hooks.install(repo)
    assert state == 'installed'
    assert target.is_file()
    content = target.read_text(encoding='utf-8')
    assert install_git_hooks.MARKER in content
    assert 'exit 0' in content

    again, _ = install_git_hooks.install(repo)
    assert again == 'unchanged'


def test_post_commit_appends_one_row(repo):
    install_git_hooks.install(repo)
    head = _commit(repo)

    ledger = repo / 'logs' / 'task_ledger.csv'
    assert ledger.is_file()
    rows = task_ledger._read_rows(ledger)
    assert len(rows) == 1
    row = rows[0]
    assert row['phase'] == 'done'
    assert row['title'] == 'feat(tools): 钩子测试'
    assert row['session_id'] == f'commit_{head[:7]}'
    assert f'commit {head[:7]}' in row['note']
    assert 'module=tools' in row['note']
    assert row['tool_calls'] == 'unknown'
    assert row['budget_calls'] == 'unknown'
    assert 'budget=unmeasured' in row['note']


def test_repeated_hook_skips_existing_hash(repo):
    install_git_hooks.install(repo)
    head = _commit(repo)
    ledger = repo / 'logs' / 'task_ledger.csv'

    state = task_ledger.run_commit_hook(repo, ledger)

    assert state == 'duplicate'
    assert len(task_ledger._read_rows(ledger)) == 1
    assert head[:7] in task_ledger._read_rows(ledger)[0]['note']


def test_hook_and_finalize_do_not_duplicate(repo):
    head = _commit(repo)
    ledger = repo / 'logs' / 'task_ledger.csv'
    assert task_ledger.run_commit_hook(repo, ledger) == 'written'

    state = task_ledger.append_finalize_row(
        ledger, commit=head, task_id='钩子并存测试', tool_calls=3)

    assert state == 'duplicate'
    assert len(task_ledger._read_rows(ledger)) == 1


def test_ledger_failure_returns_zero_and_logs(repo):
    _commit(repo)
    ledger_dir = repo / 'logs' / 'task_ledger.csv'
    ledger_dir.mkdir(parents=True)  # 以目录充当账本路径，写入必然失败

    rc = task_ledger.main(['--ledger', str(ledger_dir), 'hook', '--repo', str(repo)])

    assert rc == 0
    log = repo / 'logs' / 'git_hook_ledger.log'
    assert log.is_file()
    assert 'hook_error' in log.read_text(encoding='utf-8')


def test_title_uses_first_line_of_multiline_message(repo):
    """本仓库提交信息标题与正文不留空行，标题必须只取首行。"""
    install_git_hooks.install(repo)
    _commit(repo, message='feat(tools): 首行标题\n正文第二行不应进标题')

    rows = task_ledger._read_rows(repo / 'logs' / 'task_ledger.csv')
    assert rows[0]['title'] == 'feat(tools): 首行标题'


def test_module_falls_back_to_changed_top_dirs(repo):
    head = _commit(repo, message='更新若干文档', path='src/app.py')
    module = task_ledger.commit_module(repo, head, '更新若干文档')
    assert module == 'src'


def test_task_id_fallback_env_dispatch_and_commit(monkeypatch):
    assert task_ledger.resolve_commit_task_id([], 'abcdef1234567') == 'commit_abcdef1'

    monkeypatch.setenv('QUANT_TASK_ID', '显式任务')
    assert task_ledger.resolve_commit_task_id([], 'abcdef1234567') == '显式任务'

    monkeypatch.delenv('QUANT_TASK_ID')
    monkeypatch.setenv('TRAE_CHAT_SESSION_ID', 'sess-1')
    rows = [{'phase': 'dispatch', 'session_id': 'sess-1', 'title': '派单任务'}]
    assert task_ledger.resolve_commit_task_id(rows, 'abcdef1234567') == '派单任务'


def _row(index: int) -> dict[str, str]:
    return {
        'dispatched_at': '2026-12-06T00:00:00',
        'session_id': f'sess-{index}',
        'title': f'task-{index}',
        'phase': 'done',
        'turns': '',
        'rounds': '1',
        'tool_calls': 'unknown',
        'duration_min': '',
        'note': f'commit {index:07d}',
        'budget_calls': 'unknown',
    }


def test_concurrent_append_keeps_every_row(tmp_path):
    """并发追加不丢行：写入在独占锁内，行数必须等于写入次数。

    线程内异常必须显式收集：只数行数时，"加锁前写锁文件"这类竞态会让线程
    抛 ``PermissionError`` 静默丢行，命中率随机器负载波动（单跑常漏）。
    """
    ledger = tmp_path / 'task_ledger.csv'
    errors: list[str] = []

    def append(index: int) -> None:
        try:
            task_ledger._append_rows(ledger, [_row(index)])
        except BaseException as exc:  # noqa: BLE001
            errors.append(f'{type(exc).__name__}: {exc}')

    threads = [threading.Thread(target=append, args=(i,)) for i in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert errors == []
    assert len(task_ledger._read_rows(ledger)) == 8


def test_lock_file_not_written_before_lock(tmp_path):
    """加锁前不得改写锁文件，确定性覆盖上面的丢行竞态。

    旧实现会对空锁文件预置 1 字节再拿锁；并发时该写入落在别处已持有的
    Windows 字节锁区间上，flush 抛 ``PermissionError`` 使本次记账行丢失。
    """
    lock = task_ledger._lock_path(tmp_path / 'task_ledger.csv')
    with task_ledger._file_lock(lock, timeout=5):
        assert lock.stat().st_size == 0
    assert lock.stat().st_size == 0


def test_file_lock_retries_transient_open_permission_error(tmp_path, monkeypatch):
    """锁文件 open 的瞬时 PermissionError 必须重试，不得让整行记账丢失。

    回归 051ae24 的不完整修复：该提交只去掉了"加锁前预置字节"，却把
    ``path.open('a+b')`` 留在重试循环之外。Windows 下并发 open 同一 .lock
    会抛瞬时 PermissionError（实测 15 次纯净复现约 3-4 次命中），异常直接
    冒出即丢一行。这里用 monkeypatch 稳定制造前两次 open 失败，验证第 3 次
    能拿到锁并正常写入，不依赖机器负载。
    """
    ledger = tmp_path / 'task_ledger.csv'
    lock = task_ledger._lock_path(ledger)
    real_open = Path.open
    state = {'attempts': 0}

    def flaky_open(self, *args, **kwargs):
        if self == lock:
            state['attempts'] += 1
            if state['attempts'] <= 2:
                raise PermissionError(13, 'Permission denied', str(self))
        return real_open(self, *args, **kwargs)

    monkeypatch.setattr(Path, 'open', flaky_open)

    written = task_ledger._append_rows(ledger, [_row(7)])

    assert written == 'written'
    assert state['attempts'] == 3
    assert len(task_ledger._read_rows(ledger)) == 1


def test_file_lock_open_timeout_raises(tmp_path, monkeypatch):
    """锁文件 open 持续 PermissionError 超过 timeout 必须抛 TimeoutError。

    保证重试不是无限等待：调用方（钩子）能捕获告警而不是静默挂死。
    """
    ledger = tmp_path / 'task_ledger.csv'
    lock = task_ledger._lock_path(ledger)

    def denied_open(self, *args, **kwargs):
        if self == lock:
            raise PermissionError(13, 'Permission denied', str(self))
        return Path.open(self, *args, **kwargs)

    monkeypatch.setattr(Path, 'open', denied_open)

    with pytest.raises(TimeoutError):
        with task_ledger._file_lock(lock, timeout=0.2):
            pass


def test_append_row_count_mismatch_raises(repo, monkeypatch):
    """写后行数增量不符必须抛错告警，不得静默通过（真实追加分支）。"""
    _commit(repo)
    ledger = repo / 'logs' / 'task_ledger.csv'
    task_ledger._append_rows(ledger, [_row(0)])  # 先建账本，后续走 open('a') 分支
    real = task_ledger._count_records
    monkeypatch.setattr(task_ledger, '_count_records', lambda path: real(path) + 5)

    with pytest.raises(RuntimeError, match='行数不符'):
        task_ledger.run_commit_hook(repo, ledger)


def test_hook_logs_row_count_mismatch(repo, monkeypatch):
    _commit(repo)
    ledger = repo / 'logs' / 'task_ledger.csv'
    task_ledger._append_rows(ledger, [_row(0)])
    monkeypatch.setattr(task_ledger, '_count_records', lambda path: 999)

    rc = task_ledger.main(['--ledger', str(ledger), 'hook', '--repo', str(repo)])

    assert rc == 0
    log = (repo / 'logs' / 'git_hook_ledger.log').read_text(encoding='utf-8')
    assert '行数不符' in log


def _env(**kwargs: str) -> dict[str, str]:
    return {**os.environ, **kwargs}


def test_pre_commit_blocks_direct_commit(repo):
    _install_guard(repo)
    result = _commit_result(repo, message='feat(tools): 直提')

    assert result.returncode != 0
    assert 'finalize_commit' in result.stderr
    assert 'QUANT_ALLOW_DIRECT_COMMIT' in result.stderr
    assert _git(repo, 'rev-parse', '--verify', 'HEAD').returncode != 0


def test_pre_commit_allows_finalize_marker(repo):
    _install_guard(repo)
    head = _commit(repo, message='feat(tools): 收尾',
                   env=_env(QUANT_FINALIZE_COMMIT='1'))

    assert head
    assert _git(repo, 'log', '-1', '--format=%s').stdout.strip() == 'feat(tools): 收尾'


def test_pre_commit_allows_explicit_direct_commit_and_logs(repo):
    _install_guard(repo)
    head = _commit(
        repo, message='chore(tools): 手工直提',
        env=_env(QUANT_ALLOW_DIRECT_COMMIT='1',
                 QUANT_DIRECT_COMMIT_REASON='修复收尾脚本'),
    )

    assert head
    log = (repo / 'logs' / 'git_hook_ledger.log').read_text(encoding='utf-8')
    assert 'direct_commit_allowed_by_env' in log
    assert '修复收尾脚本' in log


def test_post_commit_token_fallback_for_direct_commit(repo):
    token = repo / 'ledger' / 'token_log.csv'
    install_git_hooks.install(repo, token_ledger=token)
    head = _commit(repo, message='feat(data): 直接提交也落流水')

    assert token.is_file()
    assert not (repo / 'logs' / 'token_log.csv').exists()
    import csv

    with token.open(encoding='utf-8-sig', newline='') as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == 1
    row = rows[0]
    assert row['task_id'] == f'commit_{head[:7]}'
    assert row['source'] == 'manual'
    assert row['tool_calls'] == 'unmeasured'
    assert row['duration_min'] == 'unmeasured'
    assert 'direct_commit' in row['missing_reason']


def test_post_commit_skips_fallbacks_for_finalize_commit(repo):
    """finalize 提交由本进程用实测值写账本与流水，钩子不得先写 unknown 行。"""
    token = repo / 'ledger' / 'token_log.csv'
    install_git_hooks.install(repo, token_ledger=token)
    _commit(repo, message='feat(data): 收尾提交',
            env=_env(QUANT_FINALIZE_COMMIT='1'))

    assert not token.is_file()
    assert not (repo / 'logs' / 'task_ledger.csv').is_file()


def test_commit_paths_marks_its_own_commit(repo):
    """finalize_commit 发起的提交必须打标记，不能被自己的 pre-commit 守卫拦死。"""
    _git(repo, 'commit', '--allow-empty', '-q', '-m', 'chore: init')
    _install_guard(repo)
    target = repo / 'c.txt'
    target.write_text('y\n', encoding='utf-8')
    _git(repo, 'add', 'c.txt')

    head = fc.commit_paths(['c.txt'], 'feat(tools): 收尾自提交', root=repo)

    assert head
    assert _git(repo, 'log', '-1', '--format=%s').stdout.strip() == 'feat(tools): 收尾自提交'
