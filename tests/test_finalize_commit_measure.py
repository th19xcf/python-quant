"""finalize_commit 自测 calls 与耗时（2026-12-08）。

覆盖三类：能自测到就写实测值；测不到写 unmeasured + 原因且不失败；任务标识统一
``commit_<短哈希>``。全部用临时账本 / 空事件缓存 / 临时流水，不写真实数据。
"""
from __future__ import annotations

import argparse
import csv
import json
from datetime import datetime, timedelta

import pytest

from tools import finalize_commit as fc
from tools.task_ledger import FIELDS as TASK_LEDGER_FIELDS


def _args(**kwargs) -> argparse.Namespace:
    base = {'title': '', 'task_id': '', 'tool_calls': None, 'duration_min': None}
    base.update(kwargs)
    return argparse.Namespace(**base)


def _write_ledger(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=TASK_LEDGER_FIELDS)
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field, '') for field in TASK_LEDGER_FIELDS})


def _row(when, session_id='sess-1', title='任务A', phase='dispatch'):
    return {'dispatched_at': when, 'session_id': session_id, 'title': title,
            'phase': phase, 'rounds': '1', 'tool_calls': '', 'duration_min': '',
            'note': '', 'budget_calls': '20'}


def _write_events(root, events, name='task.jsonl'):
    root.mkdir(parents=True, exist_ok=True)
    path = root / name
    path.write_text('\n'.join(json.dumps(item) for item in events) + '\n',
                    encoding='utf-8')
    return path


@pytest.fixture(autouse=True)
def _clear_env(monkeypatch):
    for name in ('QUANT_TOOL_CALLS', 'QUANT_TASK_ID', 'TRAE_CHAT_SESSION_ID',
                 'ICUBE_CODEMAIN_SESSION'):
        monkeypatch.delenv(name, raising=False)


def test_duration_measured_from_session_first_row(tmp_path, monkeypatch):
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [_row('2026-12-08T10:00:00')])
    monkeypatch.setattr(fc, 'DEFAULT_LEDGER', ledger)
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', tmp_path / 'empty_cache')
    monkeypatch.setenv('TRAE_CHAT_SESSION_ID', 'sess-1')

    result = fc.measure_metrics(_args(), rows=fc._read_rows(ledger),
                                now=datetime(2026, 12, 8, 10, 40, 0))

    assert result['duration'] == 40.0
    assert 'sess-1' in result['duration_source']


def test_duration_falls_back_to_dispatch_title(tmp_path, monkeypatch):
    """会话 id 对不上时，按派单标题找时间戳（派单与执行常在不同会话）。"""
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [_row('2026-12-08T09:30:00', session_id='dispatcher',
                                title='批量补数')])
    monkeypatch.setattr(fc, 'DEFAULT_LEDGER', ledger)
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', tmp_path / 'empty_cache')
    monkeypatch.setenv('TRAE_CHAT_SESSION_ID', 'worker')

    result = fc.measure_metrics(_args(task_id='批量补数'),
                                rows=fc._read_rows(ledger),
                                now=datetime(2026, 12, 8, 10, 0, 0))

    assert result['duration'] == 30.0
    assert '批量补数' in result['duration_source']


def test_duration_unmeasured_with_reason(tmp_path, monkeypatch):
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [])
    monkeypatch.setattr(fc, 'DEFAULT_LEDGER', ledger)
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', tmp_path / 'empty_cache')
    monkeypatch.setenv('TRAE_CHAT_SESSION_ID', 'sess-1')

    result = fc.measure_metrics(_args(), rows=fc._read_rows(ledger))

    assert result['duration'] is None
    assert result['duration_reason'].startswith('duration_min:未取到')
    assert 'sess-1' in result['duration_reason']


def test_calls_from_cache_counts_tool_events(tmp_path, monkeypatch):
    cache = tmp_path / 'hub_cache'
    _write_events(cache, [
        {'type': 'model_config', 'data': '{"model_name": "m"}'},
        {'type': 'tool_call', 'data': {'name': 'Read'}},
        {'type': 'tool_call', 'data': {'name': 'Shell'}},
        {'type': 'tool_call', 'data': {'name': 'Edit'}},
        {'type': 'message', 'data': 'ok'},
    ])
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', cache)
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [])

    result = fc.measure_metrics(_args(), rows=fc._read_rows(ledger),
                                now=datetime.now())

    assert result['calls'] == 3
    assert 'tool_call' in result['calls_source']


def test_calls_from_cache_uses_result_when_no_call_event(tmp_path, monkeypatch):
    cache = tmp_path / 'hub_cache'
    _write_events(cache, [{'type': 'tool_result'}, {'type': 'tool_result'}])
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', cache)
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [])

    result = fc.measure_metrics(_args(), rows=fc._read_rows(ledger),
                                now=datetime.now())

    assert result['calls'] == 2
    assert 'tool_result' in result['calls_source']


def test_calls_prefer_explicit_then_env(tmp_path, monkeypatch):
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', tmp_path / 'empty_cache')
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [])
    monkeypatch.setenv('QUANT_TOOL_CALLS', '9')

    env_result = fc.measure_metrics(_args(), rows=fc._read_rows(ledger))
    arg_result = fc.measure_metrics(_args(tool_calls=4), rows=fc._read_rows(ledger))

    assert env_result['calls'] == 9
    assert arg_result['calls'] == 4


def test_calls_unmeasured_with_reason(tmp_path, monkeypatch):
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', tmp_path / 'empty_cache')
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [])

    result = fc.measure_metrics(_args(), rows=fc._read_rows(ledger))

    assert result['calls'] is None
    assert result['calls_reason'].startswith('tool_calls:未取到')
    assert '事件缓存' in result['calls_reason']


def test_cache_root_from_env_override(tmp_path, monkeypatch):
    """QUANT_SESSION_USAGE_ROOT 可指向稳定目录，不再依赖临时 / hub 缓存位置。"""
    cache = tmp_path / 'stable_usage'
    _write_events(cache, [{'type': 'tool_call'}, {'type': 'tool_call'}])
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', None)
    monkeypatch.setenv('QUANT_SESSION_USAGE_ROOT', str(cache))
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [])

    result = fc.measure_metrics(_args(), rows=fc._read_rows(ledger),
                                now=datetime.now())

    assert result['calls'] == 2
    assert result['cache_file'] == str(next(cache.rglob('*.jsonl')))


def test_stable_root_used_when_hub_cache_empty(tmp_path, monkeypatch):
    """原位置没有 jsonl 时自动退到 work/cache/session_usage 稳定目录。"""
    from tools import task_timing_record as timing

    empty_hub = tmp_path / 'hub_cache'
    empty_hub.mkdir()
    stable = tmp_path / 'stable_usage'
    _write_events(stable, [{'type': 'tool_call'}])
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', None)
    monkeypatch.setenv('TRAE_HUB_EVENT_CACHE', str(empty_hub))
    monkeypatch.delenv('QUANT_SESSION_USAGE_ROOT', raising=False)
    monkeypatch.setattr(timing, 'STABLE_CACHE_ROOT', stable)
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [])

    result = fc.measure_metrics(_args(), rows=fc._read_rows(ledger),
                                now=datetime.now())

    assert result['calls'] == 1
    assert 'stable_usage' in result['cache_file']


def test_duration_falls_back_to_cache_creation_time(tmp_path, monkeypatch):
    """账本没有本单时间戳时，耗时退回会话缓存文件创建时间（实测区间，非估算）。"""
    cache = tmp_path / 'hub_cache'
    _write_events(cache, [{'type': 'tool_call'}])
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', cache)
    monkeypatch.setattr(fc, '_cache_created_at',
                        lambda path: datetime(2026, 12, 11, 10, 0, 0))
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [])
    monkeypatch.setenv('TRAE_CHAT_SESSION_ID', 'sess-unknown')

    result = fc.measure_metrics(_args(), rows=fc._read_rows(ledger),
                                now=datetime(2026, 12, 11, 10, 25, 0))

    assert result['duration'] == 25.0
    assert '创建时间' in result['duration_source']


def test_unrecognized_event_cache_is_unmeasured_not_zero(tmp_path, monkeypatch):
    """有缓存但无 tool 事件时按未取到处理，绝不当成 0 次调用。"""
    cache = tmp_path / 'hub_cache'
    _write_events(cache, [{'type': 'message'}, {'type': 'model_config'}])
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', cache)
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [])

    result = fc.measure_metrics(_args(), rows=fc._read_rows(ledger),
                                now=datetime.now())

    assert result['calls'] is None
    assert '格式未识别' in result['calls_reason']


def test_corrupt_ledger_never_raises(tmp_path, monkeypatch):
    ledger = tmp_path / 'task_ledger.csv'
    ledger.write_text('完全不认识的表头,foo\n1,2\n', encoding='utf-8')
    monkeypatch.setattr(fc, 'DEFAULT_LEDGER', ledger)
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', tmp_path / 'empty_cache')

    assert fc._ledger_rows_safe() == []
    result = fc.measure_metrics(_args())

    assert result['calls'] is None
    assert result['duration'] is None


def test_record_token_log_auto_measures_and_normalizes_task_id(tmp_path, monkeypatch):
    """端到端：账本给耗时、事件缓存给调用数，落行 task_id 为 commit_<短哈希>。"""
    ledger = tmp_path / 'task_ledger.csv'
    started = (datetime.now() - timedelta(minutes=40)).replace(microsecond=0)
    _write_ledger(ledger, [_row(started.isoformat())])
    cache = tmp_path / 'hub_cache'
    _write_events(cache, [{'type': 'tool_call'}, {'type': 'tool_call'},
                          {'type': 'tool_call'}, {'type': 'tool_call'}])
    token_log = tmp_path / 'token_log.csv'
    monkeypatch.setattr(fc, 'DEFAULT_LEDGER', ledger)
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', cache)
    monkeypatch.setattr(fc, 'TOKEN_LOG', token_log)
    monkeypatch.setattr(fc, 'TOKEN_PENDING', tmp_path / 'token_pending.jsonl')
    monkeypatch.setattr(fc, 'current_model', lambda *a, **k: ('unknown', None))
    monkeypatch.setenv('TRAE_CHAT_SESSION_ID', 'sess-1')

    result = fc.record_token_log('abcdef1234567', _args(), 'feat(data): 加数据',
                                 quiet=True)

    assert result is not None
    row = next(csv.DictReader(token_log.open(encoding='utf-8-sig', newline='')))
    assert row[fc.token_log.COLUMNS['task_id']] == 'commit_abcdef1'
    assert row[fc.token_log.COLUMNS['calls']] == '4'
    assert abs(float(row[fc.token_log.COLUMNS['duration']]) - 40.0) <= 1.0
    assert 'unmeasured' not in row[fc.token_log.COLUMNS['missing_reason']]


def test_record_token_log_unmeasured_does_not_fail(tmp_path, monkeypatch):
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [])
    token_log = tmp_path / 'token_log.csv'
    monkeypatch.setattr(fc, 'DEFAULT_LEDGER', ledger)
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', tmp_path / 'empty_cache')
    monkeypatch.setattr(fc, 'TOKEN_LOG', token_log)
    monkeypatch.setattr(fc, 'TOKEN_PENDING', tmp_path / 'token_pending.jsonl')
    monkeypatch.setattr(fc, 'current_model', lambda *a, **k: ('unknown', None))

    result = fc.record_token_log('abcdef1234567', _args(), 'fix(data): 修数', quiet=True)

    assert result is not None
    assert 'calls' in result['missing']
    assert 'duration' in result['missing']
    row = next(csv.DictReader(token_log.open(encoding='utf-8-sig', newline='')))
    assert row[fc.token_log.COLUMNS['task_id']] == 'commit_abcdef1'
    assert row[fc.token_log.COLUMNS['calls']] == 'unmeasured'
    assert row[fc.token_log.COLUMNS['duration']] == 'unmeasured'
    assert row[fc.token_log.COLUMNS['input_tokens']] == 'unmeasured'
    assert 'tokens:' in row[fc.token_log.COLUMNS['missing_reason']]


def test_tokens_summed_from_event_usage(tmp_path, monkeypatch):
    cache = tmp_path / 'hub_cache'
    _write_events(cache, [
        {'type': 'model_config', 'data': {'model_name': 'm'}},
        {'type': 'assistant',
         'usage': {'input_tokens': 1000, 'output_tokens': 200, 'total_tokens': 1200}},
        {'type': 'assistant', 'data': json.dumps({
            'usage': {'prompt_tokens': 500, 'completion_tokens': 100,
                      'total_tokens': 600}}),
        },
    ])
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', cache)
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [])

    result = fc.measure_metrics(_args(), rows=fc._read_rows(ledger), now=datetime.now())

    assert result['input_tokens'] == 1500
    assert result['output_tokens'] == 300
    assert result['total_tokens'] == 1800
    assert 'usage' in result['tokens_source']
    assert result['tokens_reason'] == ''


def test_tokens_derive_total_from_explicit_input_output(tmp_path, monkeypatch):
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', tmp_path / 'empty_cache')
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [])

    result = fc.measure_metrics(
        _args(input_tokens=100, output_tokens=40), rows=fc._read_rows(ledger))

    assert (result['input_tokens'], result['output_tokens'], result['total_tokens']) == (
        100, 40, 140)
    assert result['tokens_source'].startswith('参数')


def test_tokens_partial_usage_is_not_lowballed(tmp_path, monkeypatch):
    """部分事件缺 input/output 时不给该字段合计，明确写缺因而不是少算。"""
    cache = tmp_path / 'hub_cache'
    _write_events(cache, [
        {'type': 'assistant', 'usage': {'total_tokens': 100}},
        {'type': 'assistant', 'usage': {'total_tokens': 50}},
    ])
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', cache)
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [])

    result = fc.measure_metrics(_args(), rows=fc._read_rows(ledger), now=datetime.now())

    assert result['total_tokens'] == 150
    assert result['input_tokens'] is None and result['output_tokens'] is None
    assert '缺 input、output' in result['tokens_reason']


def test_record_token_log_writes_measured_tokens(tmp_path, monkeypatch):
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [])
    token_log = tmp_path / 'token_log.csv'
    monkeypatch.setattr(fc, 'DEFAULT_LEDGER', ledger)
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', tmp_path / 'empty_cache')
    monkeypatch.setattr(fc, 'TOKEN_LOG', token_log)
    monkeypatch.setattr(fc, 'TOKEN_PENDING', tmp_path / 'token_pending.jsonl')
    monkeypatch.setattr(fc, 'current_model', lambda *a, **k: ('m1', None))

    args = _args(tool_calls=7, duration_min=3, input_tokens=1234, output_tokens=56)
    result = fc.record_token_log('abcdef1234567', args, 'feat(data): 加数据', quiet=True)

    assert result is not None
    assert 'tokens' not in result['missing']
    row = next(csv.DictReader(token_log.open(encoding='utf-8-sig', newline='')))
    assert row[fc.token_log.COLUMNS['input_tokens']] == '1234'
    assert row[fc.token_log.COLUMNS['output_tokens']] == '56'
    assert row[fc.token_log.COLUMNS['total_tokens']] == '1290'
    assert 'tokens:' not in row[fc.token_log.COLUMNS['missing_reason']]
