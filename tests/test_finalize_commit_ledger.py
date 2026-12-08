"""finalize_commit 记账标题与失败可见性（2026-11-26 回归）。

以前缺省把提交短哈希当 title 传给 task_ledger，被「title 不得为哈希」校验拒绝后
只打一行 warning、进程仍返回 0，导致「提交即记账」静默失效（commit 0263a78）。
"""
from __future__ import annotations

import argparse
import re

import pytest

from tools import finalize_commit as fc

_HASH_LIKE = re.compile(r'^[0-9a-f]{7,40}$')


def _args(**kwargs) -> argparse.Namespace:
    base = {'title': '', 'task_id': '', 'tool_calls': None, 'duration_min': None}
    base.update(kwargs)
    return argparse.Namespace(**base)


@pytest.fixture()
def captured(monkeypatch):
    calls: list[dict] = []

    def fake_append(ledger, *, commit, task_id=None, tool_calls=None,
                    duration_min=None, **kwargs):
        calls.append({'commit': commit, 'task_id': task_id,
                      'tool_calls': tool_calls})
        return 'appended'

    monkeypatch.setattr(fc, 'append_finalize_row', fake_append)
    return calls


def test_missing_task_id_falls_back_to_traceable_commit_id(captured, monkeypatch, capsys):
    """拿不到任务标识时不再用提交标题，回落 commit_<短哈希> 并提示。"""
    monkeypatch.delenv('QUANT_TASK_ID', raising=False)
    monkeypatch.delenv('TRAE_CHAT_SESSION_ID', raising=False)
    monkeypatch.delenv('ICUBE_CODEMAIN_SESSION', raising=False)
    message = 'chore(rules): 新增 R18 新路径失败分支必验\n正文行不参与标题'

    ok = fc.record_ledger('0263a78abcdef0123456789', _args(), message)

    assert ok is True
    title = captured[0]['task_id']
    assert title == 'commit_0263a78'
    assert not _HASH_LIKE.match(title)
    assert '回落到可追溯标识' in capsys.readouterr().err


def test_inherits_dispatch_task_id_and_budget(tmp_path, monkeypatch):
    """同一批次无显式 task_id 时，按会话 id 继承派单行标题与预算。"""
    from tools import task_ledger

    ledger = tmp_path / 'task_ledger.csv'
    task_ledger.main([
        '--ledger', str(ledger), 'add', '--session-id', 'sess-1',
        '--title', '批量子提交', '--phase', 'dispatch',
        '--budget-calls', '30', '--apply',
    ])
    monkeypatch.setattr(fc, 'DEFAULT_LEDGER', ledger)
    monkeypatch.setenv('TRAE_CHAT_SESSION_ID', 'sess-1')
    monkeypatch.setenv('QUANT_TASK_ID', '')

    ok = fc.record_ledger('beef1234abcdef', _args(), 'chore(x): y')

    assert ok is True
    rows = task_ledger._read_rows(ledger)
    done = rows[-1]
    assert done['phase'] == 'done'
    assert done['session_id'] == '批量子提交'
    assert done['title'] == '批量子提交'
    assert done['budget_calls'] == '30'


def test_explicit_title_is_used_verbatim(captured):
    ok = fc.record_ledger('0263a78abcdef0123456789',
                          _args(title='规则更新R18与派单模板约束'),
                          'chore(rules): 新增 R18')

    assert ok is True
    assert captured[0]['task_id'] == '规则更新R18与派单模板约束'


def test_task_id_beats_message_subject(captured, monkeypatch):
    monkeypatch.setenv('QUANT_TASK_ID', '')
    ok = fc.record_ledger('0263a78abcdef0123456789',
                          _args(task_id='finalize记账修复'), 'chore(x): y')

    assert ok is True
    assert captured[0]['task_id'] == 'finalize记账修复'


def test_ledger_failure_returns_false_and_prints(captured, monkeypatch, capsys):
    def boom(*args, **kwargs):
        raise RuntimeError('拒绝写入：title 疑似 commit 哈希')

    monkeypatch.setattr(fc, 'append_finalize_row', boom)

    ok = fc.record_ledger('0263a78abcdef0123456789', _args(), 'chore(x): y')

    assert ok is False
    err = capsys.readouterr().err
    assert '记账失败' in err


def test_overspend_marks_anomaly(monkeypatch):
    seen: dict = {}

    def fake_append(ledger, **kwargs):
        seen.update(kwargs)
        return 'written'

    monkeypatch.setattr(fc, 'append_finalize_row', fake_append)
    ok = fc.record_ledger('0263a78abcdef0123456789',
                          _args(title='超支单', tool_calls=13, budget_calls=10),
                          'chore(x): y')

    assert ok is True
    assert seen['anomaly'] == 'overspend(calls=13,budget=10)'


def test_within_budget_writes_no_anomaly(monkeypatch):
    seen: dict = {}

    def fake_append(ledger, **kwargs):
        seen.update(kwargs)
        return 'written'

    monkeypatch.setattr(fc, 'append_finalize_row', fake_append)
    ok = fc.record_ledger('0263a78abcdef0123456789',
                          _args(title='正常单', tool_calls=11, budget_calls=10),
                          'chore(x): y')

    assert ok is True
    assert seen['anomaly'] == ''


def _token_rows(path):
    from tools.token_cost_report import read_rows
    tasks, error = read_rows(path)
    assert error == ''
    return tasks


def test_token_log_marks_unmeasured_without_blocking(tmp_path, monkeypatch):
    """收尾取不到 calls / 耗时 / 模型时写 unmeasured + 缺因，不估算也不阻断。"""
    token_log = tmp_path / 'token_log.csv'
    monkeypatch.setattr(fc, 'TOKEN_LOG', token_log)
    monkeypatch.setattr(fc, 'current_model', lambda *a, **k: ('unknown', None))
    monkeypatch.delenv('QUANT_TOOL_CALLS', raising=False)

    result = fc.record_token_log('abcdef1234567', _args(title='流水单'),
                                 'fix(data): 修涨跌停')

    assert result is not None
    task = _token_rows(token_log)[0]
    assert task.task_id == '流水单'
    assert task.task_class == 'data'
    assert task.source == 'finalize'
    assert task.calls is None
    assert task.duration is None
    assert task.model == 'unmeasured'
    assert task.total_tokens is None
    assert task.missing_reason.count('unmeasured') == 0
    assert 'tool_calls:未取到' in task.missing_reason
    assert 'tokens:本机无逐会话 token 计量' in task.missing_reason
    assert task.overrun_flag is False


def test_token_log_records_measured_values(tmp_path, monkeypatch):
    token_log = tmp_path / 'token_log.csv'
    monkeypatch.setattr(fc, 'TOKEN_LOG', token_log)
    monkeypatch.setattr(fc, 'current_model', lambda *a, **k: ('DeepSeek-V4.1-Flash', None))

    args = _args(title='实测单', tool_calls=13, duration_min=7,
                 task_class='engineering', input_tokens=100, output_tokens=40)
    result = fc.record_token_log('abcdef1234567', args, 'feat: 加功能')

    assert result is not None
    task = _token_rows(token_log)[0]
    assert task.calls == 13
    assert task.duration == 7
    assert task.model == 'DeepSeek-V4.1-Flash'
    assert task.input_tokens == 100
    assert task.output_tokens == 40
    assert task.total_tokens == 140
    assert task.task_class == 'engineering'
