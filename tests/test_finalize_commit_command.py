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
    """--oneline 成功只输出一行摘要；冲突跳过仍走 stderr 告警。"""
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
    monkeypatch.setattr(fc, 'run_consistency_check', lambda: {
        'checked': 2, 'missing_count': 0, 'behind_count': 0, 'extra_count': 0,
    })
    monkeypatch.setattr(fc, 'write_sync_log',
                        lambda *a, **k: fc.ROOT / 'work' / 'logs' / 'fake.json')
    monkeypatch.setattr(fc, 'record_ledger', lambda *a, **k: True)

    code = fc.finalize_apply(_args(), Path('backup'), ['a.txt'], 'chore(x): y',
                             changes, changes)

    captured = capsys.readouterr()
    assert code == 0
    assert len(captured.out.strip().splitlines()) == 1
    assert '备份' in captured.out and '对账' in captured.out
    assert '冲突跳过1' in captured.out
    assert '目标侧较新' in captured.err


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
