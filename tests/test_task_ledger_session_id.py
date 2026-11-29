"""task_ledger.py 的 --session-id 环境变量回退测试。"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tools.task_ledger import main, resolve_session_id


def test_prefers_trae_chat_session_id(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv('TRAE_CHAT_SESSION_ID', 'trae-id')
    monkeypatch.setenv('ICUBE_CODEMAIN_SESSION', 'icube-id')
    assert resolve_session_id(None) == 'trae-id'


def test_falls_back_to_icube(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv('TRAE_CHAT_SESSION_ID', raising=False)
    monkeypatch.setenv('ICUBE_CODEMAIN_SESSION', 'icube-id')
    assert resolve_session_id(None) == 'icube-id'


def test_explicit_argument_wins(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv('TRAE_CHAT_SESSION_ID', 'trae-id')
    assert resolve_session_id('explicit') == 'explicit'


def test_missing_everywhere_raises_actionable_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv('TRAE_CHAT_SESSION_ID', raising=False)
    monkeypatch.delenv('ICUBE_CODEMAIN_SESSION', raising=False)
    with pytest.raises(SystemExit) as excinfo:
        resolve_session_id(None)
    message = str(excinfo.value)
    assert '--session-id' in message
    assert 'TRAE_CHAT_SESSION_ID' in message


def test_cli_uses_env_when_flag_absent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv('TRAE_CHAT_SESSION_ID', 'cli-env-id')
    ledger = tmp_path / 'task_ledger.csv'
    code = main([
        '--ledger', str(ledger), 'add', '--title', '回退测试任务',
        '--phase', 'dispatch', '--budget-calls', '5', '--apply',
    ])
    assert code == 0
    assert 'cli-env-id' in ledger.read_text(encoding='utf-8-sig')
