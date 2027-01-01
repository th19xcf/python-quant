"""finalize_commit 一条命令收尾：一行摘要、--no-push、幂等与失败退出码（2026-12-06）。

约束：成功只打一行摘要；备份仓推送可降级为只提交；重复执行不产生空提交、
不重复推送；失败必须非零退出并给出原因。
"""
from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

import pytest

from tools import finalize_commit as fc


def _run(args: list[str], cwd: Path) -> str:
    result = subprocess.run(
        ['git', *args], cwd=cwd, capture_output=True, text=True, check=True,
        encoding='utf-8', errors='replace',
    )
    return result.stdout.strip()


def _backup_repo(tmp_path: Path) -> tuple[Path, Path]:
    """建一个带本地 bare origin 的备份仓，返回 (origin, work)。"""
    origin = tmp_path / 'origin.git'
    subprocess.run(['git', 'init', '--bare', '-q', str(origin)], check=True,
                   capture_output=True, text=True)
    work = tmp_path / 'backup'
    subprocess.run(['git', 'clone', '-q', str(origin), str(work)], check=True,
                   capture_output=True, text=True)
    for key, value in (
        ('user.email', 'test@example.com'),
        ('user.name', 'test'),
        ('commit.gpgsign', 'false'),
    ):
        _run(['config', key, value], work)
    (work / 'a.txt').write_text('v1\n', encoding='utf-8')
    _run(['add', '-A'], work)
    _run(['commit', '-q', '-m', 'base'], work)
    _run(['push', '-q', 'origin', 'HEAD'], work)
    return origin, work


def test_commit_backup_pushes_and_rerun_does_not_repeat(tmp_path: Path) -> None:
    """正常路径：提交 + 推送；无改动重跑只报未提交，不重复推送。"""
    origin, work = _backup_repo(tmp_path)
    (work / 'a.txt').write_text('v2\n', encoding='utf-8')

    short, state = fc.commit_backup(work, ['a.txt'], 'abcdef123456')

    assert '已推送' in state
    assert _run(['rev-parse', 'HEAD'], work) == _run(['rev-parse', 'HEAD'], origin)
    first_head = _run(['rev-parse', 'HEAD'], work)

    short2, state2 = fc.commit_backup(work, ['a.txt'], 'abcdef123456')

    assert short2 == short
    assert '未推送' in state2 or '未提交' in state2
    assert _run(['rev-parse', 'HEAD'], origin) == first_head


def test_commit_backup_no_push_leaves_origin_behind(tmp_path: Path) -> None:
    """--no-push 降级：备份仓本地提交，origin 不动，绝不 force push。"""
    origin, work = _backup_repo(tmp_path)
    before = _run(['rev-parse', 'HEAD'], origin)
    (work / 'a.txt').write_text('v3\n', encoding='utf-8')

    _short, state = fc.commit_backup(work, ['a.txt'], 'abcdef123456', push=False)

    assert '未推送' in state
    assert _run(['rev-parse', 'HEAD'], origin) == before
    assert _run(['rev-parse', 'HEAD'], work) != before


def _args(**kwargs) -> argparse.Namespace:
    base = {
        'oneline': True, 'no_push': False, 'title': '', 'task_id': '',
        'tool_calls': None, 'duration_min': None, 'budget_calls': None,
    }
    base.update(kwargs)
    return argparse.Namespace(**base)


def test_oneline_prints_single_summary_and_warns_conflict(monkeypatch, capsys) -> None:
    """--oneline 成功只输出一行摘要；冲突跳过与备份仓 git 未收口仍走 stderr 告警，
    且 git 未收口必须让收尾非零退出（不能只告警后返回 0）。"""
    changes = [fc.Change('M', 'a.txt')]
    decisions = [
        fc.SyncDecision('a.txt', 'copy', '目标缺失，补齐'),
        fc.SyncDecision('b.txt', 'conflict', '目标侧较新（10 > 5），跳过交人工对账'),
    ]
    monkeypatch.setattr(fc, 'commit_paths', lambda *a, **k: 'f' * 40)
    monkeypatch.setattr(fc, 'verify_commit', lambda *a, **k: changes)
    monkeypatch.setattr(fc, 'backup_dirty_changes', lambda *a, **k: [])
    monkeypatch.setattr(fc, 'sync_backup', lambda *a, **k: decisions)
    monkeypatch.setattr(fc, 'commit_backup',
                        lambda *a, **k: ('b' * 7, '已推送 origin/main'))
    check_kwargs: dict = {}

    def _fake_check(*_a, **kwargs):
        check_kwargs.update(kwargs)
        return {
            'checked': 2, 'missing_count': 0, 'behind_count': 0, 'extra_count': 0,
            'git_clean': False, 'git_dirty_count': 1, 'git_ahead': 1,
            'git_summary': '工作区不干净（?? tools/x.py）',
        }

    monkeypatch.setattr(fc, 'run_consistency_check', _fake_check)
    monkeypatch.setattr(fc, 'write_sync_log',
                        lambda *a, **k: fc.ROOT / 'work' / 'logs' / 'fake.json')
    monkeypatch.setattr(fc, 'record_ledger', lambda *a, **k: True)
    monkeypatch.setattr(fc, 'record_token_log',
                        lambda *a, **k: {'state': 'written', 'missing': []})

    code = fc.finalize_apply(_args(), Path('backup'), ['a.txt'], 'chore(x): y',
                             changes, changes)

    captured = capsys.readouterr()
    assert code == 4
    assert len(captured.out.strip().splitlines()) == 1
    assert '备份' in captured.out and '对账' in captured.out
    assert '冲突跳过1' in captured.out
    assert '备份仓git脏1' in captured.out
    assert '目标侧较新' in captured.err
    assert '备份仓 git 未收口' in captured.err
    assert check_kwargs.get('require_clean_git') is True
    assert check_kwargs.get('source_paths') == ['a.txt']


def test_finalize_apply_passes_when_git_clean(monkeypatch, capsys) -> None:
    """备份仓 git 已收口：收尾返回 0，一行摘要不出现未收口标记。"""
    changes = [fc.Change('M', 'a.txt')]
    monkeypatch.setattr(fc, 'commit_paths', lambda *a, **k: 'f' * 40)
    monkeypatch.setattr(fc, 'verify_commit', lambda *a, **k: changes)
    monkeypatch.setattr(fc, 'backup_dirty_changes', lambda *a, **k: [])
    monkeypatch.setattr(fc, 'sync_backup', lambda *a, **k: [])
    monkeypatch.setattr(fc, 'commit_backup', lambda *a, **k: ('b' * 7, '已推送 origin/main'))
    monkeypatch.setattr(fc, 'run_consistency_check', lambda *_a, **_k: {
        'checked': 2, 'missing_count': 0, 'behind_count': 0, 'extra_count': 0,
        'git_clean': True, 'blocking': False,
    })
    monkeypatch.setattr(fc, 'write_sync_log',
                        lambda *a, **k: fc.ROOT / 'work' / 'logs' / 'fake.json')
    monkeypatch.setattr(fc, 'record_ledger', lambda *a, **k: True)
    monkeypatch.setattr(fc, 'record_token_log',
                        lambda *a, **k: {'state': 'written', 'missing': []})

    code = fc.finalize_apply(_args(), Path('backup'), ['a.txt'], 'chore(x): y',
                             changes, changes)

    assert code == 0
    assert '备份仓git脏' not in capsys.readouterr().out


def test_rerun_without_changes_exits_zero_without_commit(monkeypatch, capsys) -> None:
    """幂等：无改动且 HEAD 已是该提交时跳过，不调用提交链。"""
    monkeypatch.setattr(fc, 'list_changes', lambda: [])
    monkeypatch.setattr(fc, 'head_message', lambda: 'chore(x): y')
    called: list[str] = []
    monkeypatch.setattr(fc, 'commit_paths', lambda *a, **k: called.append('commit'))

    code = fc.main(['--paths', 'a.txt', '--message', 'chore(x): y', '--apply'])

    assert code == 0
    assert called == []
    assert '幂等' in capsys.readouterr().out


def test_unmatched_paths_fail_nonzero(monkeypatch, capsys) -> None:
    """路径没命中改动且不是重复执行时，非零退出并说明原因。"""
    monkeypatch.setattr(fc, 'list_changes', lambda: [fc.Change('M', 'a.txt')])
    monkeypatch.setattr(fc, 'head_message', lambda: 'other')

    code = fc.main(['--paths', 'b.txt', '--message', 'chore(x): y', '--apply'])

    assert code == 1
    assert '没有命中任何改动' in capsys.readouterr().err


def test_main_exposes_oneline_and_no_push_flags() -> None:
    """CLI 暴露降级与一行摘要开关（main 解析失败会抛 SystemExit）。"""
    with pytest.raises(SystemExit) as exc:
        fc.main(['--help'])
    assert exc.value.code == 0
    text = subprocess.run(
        [sys.executable, str(fc.ROOT / 'tools' / 'finalize_commit.py'), '--help'],
        capture_output=True, text=True, encoding='utf-8', errors='replace',
        check=False,
    ).stdout
    assert '--oneline' in text
    assert '--no-push' in text
    assert '--allow-unstaged' in text


def test_work_layout_gate_warns_without_blocking(monkeypatch, capsys) -> None:
    """work/ 顶层白名单内静默、白名单外只提示；开关置空/置值分别对应两态。"""
    monkeypatch.delenv(fc.WORK_LAYOUT_GATE_ENV, raising=False)
    allowed = [
        fc.Change('M', 'work/README.md'),
        fc.Change('?', 'work/handoff_2026-12-31.md'),
        fc.Change('A', 'work/records/factor全量重建归因_2026-12-30.md'),
        fc.Change('M', 'work/oos_forward/records.csv'),
        fc.Change('M', 'tools/finalize_commit.py'),
    ]
    assert fc.warn_work_layout(allowed) == []
    assert capsys.readouterr().err == ''

    mixed = [*allowed, fc.Change('M', 'work/日更耗时分析_2026-12-30.md'),
             fc.Change('D', 'work/旧件.csv')]
    assert fc.warn_work_layout(mixed) == ['work/日更耗时分析_2026-12-30.md']
    err = capsys.readouterr().err
    assert 'work/ 顶层落位提示' in err and '不阻断' in err
    assert 'work/日更耗时分析_2026-12-30.md' in err
    assert '  work/README.md' not in err

    monkeypatch.setenv(fc.WORK_LAYOUT_GATE_ENV, '1')
    assert fc.warn_work_layout(mixed) == []
    assert capsys.readouterr().err == ''


def _init_repo(tmp_path: Path) -> Path:
    """建一个带初始提交的临时仓库，用于验证暂存护栏。"""
    repo = tmp_path / 'repo'
    repo.mkdir()
    for args in (['init', '-q'], ['config', 'user.email', 't@example.com'],
                 ['config', 'user.name', 't'], ['config', 'commit.gpgsign', 'false']):
        _run(args, repo)
    (repo / 'base.txt').write_text('base\n', encoding='utf-8')
    _run(['add', '-A'], repo)
    _run(['commit', '-q', '-m', 'base'], repo)
    return repo


def test_commit_paths_rejects_undeclared_staged_file(tmp_path: Path) -> None:
    """暂存区混入未声明文件时应拒绝提交，HEAD 不变。"""
    repo = _init_repo(tmp_path)
    (repo / 'a.txt').write_text('a\n', encoding='utf-8')
    (repo / 'b.txt').write_text('b\n', encoding='utf-8')
    _run(['add', 'a.txt', 'b.txt'], repo)
    before = _run(['rev-parse', 'HEAD'], repo)

    with pytest.raises(fc.FinalizeError) as exc:
        fc.commit_paths(['a.txt'], 'chore(x): 只提 a', root=repo)

    assert 'b.txt' in str(exc.value)
    assert '声明清单外' in str(exc.value)
    assert _run(['rev-parse', 'HEAD'], repo) == before


def test_rename_in_same_commit_matches_old_and_new_path(tmp_path: Path) -> None:
    """同一提交内改名：按原路径声明不再误报「尚未暂存」，按新路径同样命中两端。"""
    repo = _init_repo(tmp_path)
    (repo / 'records').mkdir()
    (repo / 'old.md').write_text('payload\n', encoding='utf-8')
    _run(['add', 'old.md'], repo)
    _run(['commit', '-q', '-m', 'old'], repo)
    _run(['mv', 'old.md', 'records/new.md'], repo)

    changes = [fc.Change('D', 'old.md'), fc.Change('A', 'records/new.md')]
    for declared in ('old.md', 'records/new.md'):
        chosen = fc.select_changes(changes, [declared], repo)
        assert sorted(change.path for change in chosen) == ['old.md', 'records/new.md']
    assert fc.expand_rename_paths(['old.md'], repo) == ['old.md', 'records/new.md']

    head = fc.commit_paths(['old.md'], 'chore(x): 改名', root=repo)

    assert _run(['show', f'{head}:records/new.md'], repo) == 'payload'
    assert _run(['ls-tree', '-r', '--name-only', 'HEAD'], repo) == 'base.txt\nrecords/new.md'
    assert _run(['status', '--porcelain'], repo) == ''


def test_commit_paths_requires_declared_paths_staged(tmp_path: Path) -> None:
    """声明路径没 git add 时中止，不再自动整文件暂存。"""
    repo = _init_repo(tmp_path)
    (repo / 'a.txt').write_text('a\n', encoding='utf-8')

    with pytest.raises(fc.FinalizeError) as exc:
        fc.commit_paths(['a.txt'], 'chore(x): 未暂存', root=repo)

    assert '尚未暂存' in str(exc.value)
    assert _run(['diff', '--cached', '--name-only'], repo) == ''


def test_commit_paths_rejects_unstaged_after_stage(tmp_path: Path) -> None:
    """暂存后又被改动（可能含他单在途 hunk）默认中止；放行时只提交暂存内容。"""
    repo = _init_repo(tmp_path)
    (repo / 'a.txt').write_text('staged\n', encoding='utf-8')
    _run(['add', 'a.txt'], repo)
    (repo / 'a.txt').write_text('worktree-later\n', encoding='utf-8')

    with pytest.raises(fc.FinalizeError) as exc:
        fc.commit_paths(['a.txt'], 'chore(x): 拒绝', root=repo)
    assert '又被改动' in str(exc.value)

    head = fc.commit_paths(['a.txt'], 'chore(x): 仅暂存', root=repo, allow_unstaged=True)
    assert _run(['show', f'{head}:a.txt'], repo) == 'staged'
    assert (repo / 'a.txt').read_text(encoding='utf-8') == 'worktree-later\n'


def test_commit_paths_commits_only_staged_hunks(tmp_path: Path) -> None:
    """同一文件只暂存一个 hunk 时，提交只带该 hunk，另一处留在工作区。"""
    repo = _init_repo(tmp_path)
    target = repo / 'f.txt'
    target.write_text('L1\nL2\nL3\n', encoding='utf-8')
    _run(['add', 'f.txt'], repo)
    _run(['commit', '-q', '-m', 'f'], repo)
    staged = tmp_path / 'staged.txt'
    staged.write_text('L1\nL2x\nL3\n', encoding='utf-8')
    blob = _run(['hash-object', '-w', str(staged)], repo)
    _run(['update-index', '--cacheinfo', f'100644,{blob},f.txt'], repo)
    target.write_text('L1\nL2x\nL3x\n', encoding='utf-8')

    head = fc.commit_paths(['f.txt'], 'chore(x): 仅暂存 L2', root=repo, allow_unstaged=True)

    assert _run(['show', f'{head}:f.txt'], repo) == 'L1\nL2x\nL3'
    assert target.read_text(encoding='utf-8') == 'L1\nL2x\nL3x\n'
    assert _run(['diff', '--name-only'], repo) == 'f.txt'
