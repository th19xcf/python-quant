"""finalize_commit 备份同步「旧覆盖新」防护（2026-12-06 事故回归）。

事故：并行会话把主仓旧快照写入备份仓，覆盖了另一会话刚同步的新版本
（备份仓 193eec0d 把 6 个频率契约文件与 99-index 回退，c5c18673 才补回）。
本组用例锁定逐文件判定：目标旧才更新、目标新或双方不同一律跳过并告警。
"""
from __future__ import annotations

import os
import subprocess
from pathlib import Path

from tools import finalize_commit as fc


def _run(command: list[str], cwd: Path, env: dict[str, str] | None = None) -> None:
    subprocess.run(command, cwd=cwd, check=True, capture_output=True, text=True,
                   env=env)


def _init(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    _run(['git', 'init', '-q'], repo)
    _run(['git', 'config', 'user.email', 'test@example.com'], repo)
    _run(['git', 'config', 'user.name', 'test'], repo)
    _run(['git', 'config', 'commit.gpgsign', 'false'], repo)


def _commit(repo: Path, when: str, message: str = 'c') -> None:
    env = dict(os.environ)
    env['GIT_AUTHOR_DATE'] = when
    env['GIT_COMMITTER_DATE'] = when
    _run(['git', 'add', '-A'], repo, env)
    _run(['git', 'commit', '-q', '-m', message], repo, env)


def _write(repo: Path, rel: str, text: str) -> None:
    path = repo / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8')


def _pair(tmp_path: Path) -> tuple[Path, Path]:
    src = tmp_path / 'src'
    dst = tmp_path / 'dst'
    _init(src)
    _init(dst)
    return src, dst


def test_source_newer_copies(tmp_path: Path) -> None:
    """目标旧则更新：源仓较晚提交的新内容允许写入。"""
    src, dst = _pair(tmp_path)
    _write(src, 'a.txt', 'old\n')
    _write(dst, 'a.txt', 'old\n')
    _commit(src, '2026-12-06T09:00:00+0800')
    _commit(dst, '2026-12-06T09:00:00+0800')
    _write(src, 'a.txt', 'new\n')
    _commit(src, '2026-12-06T10:00:00+0800')

    decisions = fc.sync_backup(dst, [fc.Change('M', 'a.txt')], source_root=src)

    assert [item.action for item in decisions] == ['copy']
    assert (dst / 'a.txt').read_text(encoding='utf-8') == 'new\n'


def test_target_newer_skips_with_warning(tmp_path: Path) -> None:
    """目标新则跳过并告警：目标侧较晚提交，源侧旧内容不得覆盖。"""
    src, dst = _pair(tmp_path)
    _write(src, 'a.txt', 'base\n')
    _write(dst, 'a.txt', 'base\n')
    _commit(src, '2026-12-06T09:00:00+0800')
    _commit(dst, '2026-12-06T09:00:00+0800')
    _write(src, 'a.txt', 'stale\n')
    _commit(src, '2026-12-06T09:30:00+0800')
    _write(dst, 'a.txt', 'fresh\n')
    _commit(dst, '2026-12-06T10:00:00+0800')

    decisions = fc.sync_backup(dst, [fc.Change('M', 'a.txt')], source_root=src)

    assert [item.action for item in decisions] == ['conflict']
    assert '目标侧较新' in decisions[0].reason
    assert (dst / 'a.txt').read_text(encoding='utf-8') == 'fresh\n'


def test_both_changed_skips_with_warning(tmp_path: Path) -> None:
    """双方不同则跳过并告警：源仓在途修改不外溢到备份仓。"""
    src, dst = _pair(tmp_path)
    _write(src, 'a.txt', 'base\n')
    _write(dst, 'a.txt', 'base\n')
    _commit(src, '2026-12-06T09:00:00+0800')
    _commit(dst, '2026-12-06T09:00:00+0800')
    _write(src, 'a.txt', 'worktree-edit\n')
    _write(dst, 'a.txt', 'synced-new\n')
    _commit(dst, '2026-12-06T10:00:00+0800')

    decisions = fc.sync_backup(dst, [fc.Change('M', 'a.txt')], source_root=src)

    assert [item.action for item in decisions] == ['conflict']
    assert '在途修改' in decisions[0].reason
    assert (dst / 'a.txt').read_text(encoding='utf-8') == 'synced-new\n'


def test_target_missing_copies(tmp_path: Path) -> None:
    """目标缺失则补齐。"""
    src, dst = _pair(tmp_path)
    _write(src, 'nested/b.txt', 'payload\n')
    _commit(src, '2026-12-06T09:00:00+0800')

    decisions = fc.sync_backup(dst, [fc.Change('A', 'nested/b.txt')], source_root=src)

    assert [item.action for item in decisions] == ['copy']
    assert (dst / 'nested/b.txt').read_text(encoding='utf-8') == 'payload\n'


def test_target_only_file_not_deleted(tmp_path: Path) -> None:
    """目标独有文件不被删除（沿用 --archive-extra 只列不删语义）。"""
    src, dst = _pair(tmp_path)
    _write(src, 'a.txt', 'a\n')
    _commit(src, '2026-12-06T09:00:00+0800')
    _write(dst, 'only-in-backup.txt', 'keep\n')
    _commit(dst, '2026-12-06T09:00:00+0800')

    fc.sync_backup(dst, [fc.Change('A', 'a.txt')], source_root=src)

    assert (dst / 'only-in-backup.txt').read_text(encoding='utf-8') == 'keep\n'
    assert not (src / 'only-in-backup.txt').exists()
