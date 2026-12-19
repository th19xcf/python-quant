"""finalize_commit 备份同步「旧覆盖新」防护（2026-12-06 事故回归）。

事故：并行会话把主仓旧快照写入备份仓，覆盖了另一会话刚同步的新版本
（备份仓 193eec0d 把 6 个频率契约文件与 99-index 回退，c5c18673 才补回）。
本组用例锁定逐文件判定：目标旧才更新、目标新或双方不同一律跳过并告警。
"""
from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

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


def _pair_with_work_ignored(tmp_path: Path) -> tuple[Path, Path]:
    """两仓同带 ``/work/`` 忽略规则的基线对。"""
    src, dst = _pair(tmp_path)
    for repo in (src, dst):
        _write(repo, '.gitignore', '/work/\n')
        _write(repo, 'a.txt', 'base\n')
    _commit(src, '2026-12-06T09:00:00+0800')
    _commit(dst, '2026-12-06T09:00:00+0800')
    return src, dst


def test_ignored_path_tracked_in_source_is_force_added(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """源仓 add -f 跟踪的忽略路径：备份仓未被跟踪时强制入仓并告警，不静默漏带。"""
    src, dst = _pair_with_work_ignored(tmp_path)
    _write(src, 'work/records.csv', 'x\n')
    _run(['git', 'add', '-f', '--', 'work/records.csv'], src)
    _commit(src, '2026-12-06T10:00:00+0800')

    fc.sync_backup(dst, [fc.Change('A', 'work/records.csv')], source_root=src)
    _short, state = fc.commit_backup(
        dst, ['work/records.csv'], 'abcdef123456', push=False, source_root=src
    )

    err = capsys.readouterr().err
    assert '备份强制入仓' in err
    assert 'work/records.csv' in err
    assert state == '已提交未推送（--no-push）'
    tracked = subprocess.run(
        ['git', 'ls-files', '--', 'work/records.csv'],
        cwd=dst, check=True, capture_output=True, text=True,
    ).stdout.strip()
    assert tracked == 'work/records.csv'


def test_ignored_path_untracked_in_source_is_warned_not_dropped(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """两仓都未跟踪的忽略文件：跳过但必须告警并列出清单，不再静默丢文件。"""
    src, dst = _pair_with_work_ignored(tmp_path)
    _write(src, 'work/tmp.md', 'y\n')
    _write(dst, 'work/tmp.md', 'y\n')

    _short, state = fc.commit_backup(
        dst, ['work/tmp.md'], 'abcdef123456', push=False, source_root=src
    )

    err = capsys.readouterr().err
    assert '备份跳过' in err
    assert 'work/tmp.md' in err
    assert state == '备份仓无新增变更，未推送'
    tracked = subprocess.run(
        ['git', 'ls-files', '--', 'work/tmp.md'],
        cwd=dst, check=True, capture_output=True, text=True,
    ).stdout.strip()
    assert tracked == ''


def test_index_gap_paths_still_committed_when_content_same(tmp_path: Path) -> None:
    """内容一致但备份仓未跟踪的追平项：仍要补进索引，否则永远只躺在磁盘上。"""
    src, dst = _pair_with_work_ignored(tmp_path)
    _write(src, 'work/records.csv', 'x\n')
    _run(['git', 'add', '-f', '--', 'work/records.csv'], src)
    _commit(src, '2026-12-06T10:00:00+0800')
    _write(dst, 'work/records.csv', 'x\n')

    sweep = fc.backup_dirty_changes(dst, source_root=src)

    assert [change.path for change in sweep] == ['work/records.csv']
    assert fc._index_gap_paths(dst, ['work/records.csv']) == {'work/records.csv'}


def _pair_with_pdf_ignored(tmp_path: Path) -> tuple[Path, Path]:
    """两仓都跟踪、且都被 ``/docs/pdf/`` 忽略的公告 PDF 基线对。"""
    src, dst = _pair(tmp_path)
    for repo in (src, dst):
        _write(repo, '.gitignore', '/docs/pdf/\n')
        _write(repo, 'docs/pdf/x.pdf', '%PDF-1.4 x\n')
        _write(repo, 'a.txt', 'base\n')
        _run(['git', 'add', '-A'], repo)
        _run(['git', 'add', '-f', '--', 'docs/pdf/x.pdf'], repo)
    _commit(src, '2026-12-06T09:00:00+0800')
    _commit(dst, '2026-12-06T09:00:00+0800')
    return src, dst


def test_untracked_in_source_ignored_path_skipped_not_fatal(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """源仓已取消跟踪且被忽略的路径：跳过并告警，同批正常文件仍同步入库。"""
    src, dst = _pair_with_pdf_ignored(tmp_path)
    _run(['git', 'rm', '--cached', '--', 'docs/pdf/x.pdf'], src)
    _commit(src, '2026-12-06T10:00:00+0800')
    _write(src, 'a.txt', 'new\n')
    _commit(src, '2026-12-06T10:30:00+0800')
    assert (src / 'docs/pdf/x.pdf').is_file()

    fc.sync_backup(dst, [fc.Change('M', 'a.txt')], source_root=src)
    _short, state = fc.commit_backup(
        dst, ['a.txt', 'docs/pdf/x.pdf'], 'abcdef123456', push=False, source_root=src
    )

    err = capsys.readouterr().err
    assert '备份跳过' in err
    assert 'docs/pdf/x.pdf' in err
    assert state == '已提交未推送（--no-push）'
    assert (dst / 'a.txt').read_text(encoding='utf-8') == 'new\n'
    published = subprocess.run(
        ['git', 'show', 'HEAD:a.txt'], cwd=dst, check=True,
        capture_output=True, text=True,
    ).stdout
    assert published == 'new\n'
    assert (dst / 'docs/pdf/x.pdf').read_text(encoding='utf-8') == '%PDF-1.4 x\n'


def test_ignored_path_with_changed_content_still_committed(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """被忽略但源仓仍跟踪、内容有改动：强制入仓，不得误判成跳过。"""
    src, dst = _pair_with_work_ignored(tmp_path)
    _write(src, 'work/records.csv', 'v1\n')
    _run(['git', 'add', '-f', '--', 'work/records.csv'], src)
    _commit(src, '2026-12-06T10:00:00+0800')
    _write(src, 'work/records.csv', 'v2\n')
    _commit(src, '2026-12-06T10:30:00+0800')
    _write(dst, 'work/records.csv', 'v2\n')

    _short, state = fc.commit_backup(
        dst, ['work/records.csv'], 'abcdef123456', push=False, source_root=src
    )

    err = capsys.readouterr().err
    assert '备份强制入仓' in err
    assert '备份跳过' not in err
    assert state == '已提交未推送（--no-push）'
    published = subprocess.run(
        ['git', 'show', 'HEAD:work/records.csv'], cwd=dst, check=True,
        capture_output=True, text=True,
    ).stdout
    assert published == 'v2\n'
