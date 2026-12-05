"""ledger_daily_check 的门禁行为：缺口 ≠ 0 必须非零退出。"""

from __future__ import annotations

from pathlib import Path

from tools import ledger_daily_check as check

DAY = '2026-12-05'


def _ledger(path: Path, done: int) -> None:
    lines = ['dispatched_at,session_id,title,phase']
    lines += [f'{DAY}T10:00:0{i},t{i},T{i},done' for i in range(done)]
    path.write_text('\n'.join(lines) + '\n', encoding='utf-8')


def _daily(path: Path, done: int, anomaly: str = '') -> None:
    path.write_text('date,done_rows,anomaly\n'
                    f'{DAY},{done},{anomaly}\n', encoding='utf-8')


def _run(tmp_path: Path, extra: list[str]) -> int:
    return check.main([
        '--date', DAY, '--ledger', str(tmp_path / 'task_ledger.csv'),
        '--daily', str(tmp_path / 'ledger_daily.csv'), '--root', str(tmp_path),
        *extra,
    ])


def test_aligned_day_passes(tmp_path, monkeypatch):
    _ledger(tmp_path / 'task_ledger.csv', 2)
    _daily(tmp_path / 'ledger_daily.csv', 2)
    monkeypatch.setattr(check, 'git_commits', lambda day, root: 2)
    assert _run(tmp_path, []) == 0


def test_commit_gap_fails_by_default(tmp_path, monkeypatch):
    _ledger(tmp_path / 'task_ledger.csv', 2)
    _daily(tmp_path / 'ledger_daily.csv', 2)
    monkeypatch.setattr(check, 'git_commits', lambda day, root: 3)
    assert _run(tmp_path, []) == 1


def test_acknowledged_gap_passes_without_gate(tmp_path, monkeypatch):
    _ledger(tmp_path / 'task_ledger.csv', 2)
    _daily(tmp_path / 'ledger_daily.csv', 2, 'commit_gap')
    monkeypatch.setattr(check, 'git_commits', lambda day, root: 3)
    assert _run(tmp_path, []) == 0


def test_gate_rejects_acknowledged_gap(tmp_path, monkeypatch):
    _ledger(tmp_path / 'task_ledger.csv', 2)
    _daily(tmp_path / 'ledger_daily.csv', 2, 'commit_gap')
    monkeypatch.setattr(check, 'git_commits', lambda day, root: 3)
    assert _run(tmp_path, ['--gate']) == 1


def test_gate_aligned_day_passes(tmp_path, monkeypatch):
    _ledger(tmp_path / 'task_ledger.csv', 2)
    _daily(tmp_path / 'ledger_daily.csv', 2)
    monkeypatch.setattr(check, 'git_commits', lambda day, root: 2)
    monkeypatch.setattr(check, 'git_commit_entries', lambda day, root: [
        {'hash': 'aaaaaaa', 'subject': 'one'},
        {'hash': 'bbbbbbb', 'subject': 'two'},
    ])
    assert _run(tmp_path, ['--gate']) == 0


def test_gate_lists_missing_commits(tmp_path, monkeypatch, capsys):
    # 台账只记了 aaa，git 有 aaa/bbb：缺口 1 笔，且必须点名 bbb。
    (tmp_path / 'task_ledger.csv').write_text(
        'dispatched_at,session_id,title,phase,note\n'
        f'{DAY}T10:00:00,t1,T1,done,commit aaaaaaa\n', encoding='utf-8')
    _daily(tmp_path / 'ledger_daily.csv', 1)
    monkeypatch.setattr(check, 'git_commits', lambda day, root: 2)
    monkeypatch.setattr(check, 'git_commit_entries', lambda day, root: [
        {'hash': 'aaaaaaa', 'subject': 'recorded'},
        {'hash': 'bbbbbbb', 'subject': 'missing one'},
    ])
    assert _run(tmp_path, ['--gate']) == 1
    out = capsys.readouterr().out
    assert '合计缺 1 笔' in out
    assert 'bbbbbbb' in out and 'missing one' in out
    assert 'aaaaaaa' not in out.split('缺失提交', 1)[1]


def test_gate_fails_closed_when_git_unavailable(tmp_path, monkeypatch):
    _ledger(tmp_path / 'task_ledger.csv', 2)
    _daily(tmp_path / 'ledger_daily.csv', 2)
    monkeypatch.setattr(check, 'git_commits', lambda day, root: None)
    assert _run(tmp_path, ['--gate']) == 2
