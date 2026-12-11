"""单会话闸门与收口自动记账的用例。

阈值同时用字面量（60 / 100）断言：把 ``HARD_STOP_TOOL_CALLS`` 改成极大值时，
本文件必须变红，不允许写成恒真。
"""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

from tools.task_ledger import (
    ABSOLUTE_MAX_TOOL_CALLS,
    FIELDS,
    HARD_STOP_TOOL_CALLS,
    HEADER_VARIANTS,
    TURN_SWITCH_ROUNDS,
    _read_rows,
    append_finalize_row,
    main,
    session_gate,
)


def test_thresholds_are_60_and_100_and_15_rounds():
    assert HARD_STOP_TOOL_CALLS == 60
    assert ABSOLUTE_MAX_TOOL_CALLS == 100
    assert TURN_SWITCH_ROUNDS == 15


def test_gate_continues_below_hard_stop():
    assert session_gate(0) == 'continue'
    assert session_gate(59) == 'continue'


def test_gate_refuses_new_work_at_60():
    """达到 60 次即拒绝继续（写交接后回报），82 次实测样本必须落在停手区。"""
    assert session_gate(60) == 'handoff'
    assert session_gate(82) == 'handoff'
    assert session_gate(99) == 'handoff'


def test_gate_absolute_stop_at_100():
    assert session_gate(100) == 'stop'
    assert session_gate(106) == 'stop'


def _rows(path: Path) -> list[dict[str, str]]:
    with path.open(encoding='utf-8', newline='') as handle:
        return list(csv.DictReader(handle))


def test_append_finalize_row_creates_file_with_header(tmp_path):
    ledger = tmp_path / 'nested' / 'task_ledger.csv'
    state = append_finalize_row(
        ledger, commit='abcdef1234567890', task_id='sess-1', tool_calls=82,
        duration_min=31.5, budget_calls=30,
    )
    assert state == 'written'
    lines = ledger.read_text(encoding='utf-8').splitlines()
    assert lines[0] == ','.join(FIELDS)
    rows = _rows(ledger)
    assert len(rows) == 1
    row = rows[0]
    assert row['session_id'] == 'sess-1'
    assert row['title'] == 'sess-1'
    assert row['phase'] == 'done'
    assert row['rounds'] == 'unknown'
    assert row['tool_calls'] == '82'
    assert row['duration_min'] == '31.5'
    assert row['budget_calls'] == '30'
    assert 'commit abcdef1' in row['note']


def test_append_finalize_row_is_idempotent_per_commit(tmp_path):
    """同一提交重复收口只写一行；第二次返回 duplicate。"""
    ledger = tmp_path / 'task_ledger.csv'
    first = append_finalize_row(
        ledger, commit='deadbee1', task_id='sess-1', tool_calls=3, budget_calls=10)
    second = append_finalize_row(ledger, commit='deadbee1', task_id='sess-1', tool_calls=4)
    assert (first, second) == ('written', 'duplicate')
    assert len(_rows(ledger)) == 1


def test_append_finalize_row_marks_unmeasured_calls(tmp_path):
    """调用数与耗时取不到时写 unmeasured + 缺因；任务标识必须显式给，不再退化为哈希。"""
    ledger = tmp_path / 'task_ledger.csv'
    append_finalize_row(
        ledger, commit='cafe1234', task_id='任务X', tool_calls=None,
        duration_min=None, calls_reason='tool_calls:无会话缓存',
        duration_reason='duration_min:无账本时间戳', budget_calls=5)
    row = _rows(ledger)[0]
    assert row['tool_calls'] == 'unmeasured'
    assert row['duration_min'] == 'unmeasured'
    assert 'calls=unmeasured(tool_calls:无会话缓存)' in row['note']
    assert 'duration=unmeasured(duration_min:无账本时间戳)' in row['note']
    assert row['session_id'] == '任务X'
    assert row['title'] == '任务X'
    assert row['budget_calls'] == '5'


def test_add_derives_rounds_from_prior_rows(tmp_path):
    """未显式给 --rounds 时按该任务既有行数 +1 累积。"""
    ledger = tmp_path / 'task_ledger.csv'
    base = ['--ledger', str(ledger), 'add', '--session-id', 's1', '--title', 'T1',
            '--budget-calls', '20']
    assert main(base + ['--phase', 'dispatch', '--apply']) == 0
    assert main(base + ['--phase', 'done', '--tool-calls', '40',
                        '--duration-min', '12.5', '--apply']) == 0
    rows = _read_rows(ledger)
    assert [row['rounds'] for row in rows] == ['1', '2']
    assert rows[1]['tool_calls'] == '40'


def test_add_accepts_explicit_rounds(tmp_path):
    ledger = tmp_path / 'task_ledger.csv'
    main(['--ledger', str(ledger), 'add', '--session-id', 's1', '--title', 'T1',
          '--phase', 'done', '--rounds', '17', '--budget-calls', '20', '--apply'])
    assert _read_rows(ledger)[0]['rounds'] == '17'


def test_legacy_header_reads_and_upgrades_on_append(tmp_path):
    """旧 8 列账本可读；追加时表头升级为当前列，旧行内容不改、rounds 留空。

    计数口径回归：升级分支必须校验「本次新增 1 行」而不是「升级后共 2 行」。
    """
    ledger = tmp_path / 'task_ledger.csv'
    header = ','.join(HEADER_VARIANTS[-1])
    ledger.write_text(
        header + '\n2026-11-17T09:00:00,s1,T1,dispatch,3,20,5.0,\n', encoding='utf-8')

    rows = _read_rows(ledger)
    assert rows[0]['rounds'] == ''
    assert rows[0]['turns'] == '3'

    main(['--ledger', str(ledger), 'add', '--session-id', 's1', '--title', 'T1',
          '--phase', 'done', '--tool-calls', '30', '--budget-calls', '20', '--apply'])
    lines = ledger.read_text(encoding='utf-8').splitlines()
    assert lines[0] == ','.join(FIELDS)
    rows = _read_rows(ledger)
    # 新增数 = 1（只追加了一行 done），总数 = 2（旧行保留 + 新行）
    assert len(rows) - 1 == 1
    assert len(rows) == 2
    assert rows[0]['rounds'] == '' and rows[0]['turns'] == '3'
    assert rows[1]['rounds'] == '2'
    assert rows[1]['phase'] == 'done' and rows[1]['tool_calls'] == '30'


def test_current_header_append_is_unaffected(tmp_path):
    """表头已是最新时走真追加，新行 1 行、总数按既有行数累加，判定不受升级分支影响。"""
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [
        ['2026-11-17T09:00:00', 's1', 'T1', 'dispatch', '3', '1', '', '', '', '20'],
    ])
    main(['--ledger', str(ledger), 'add', '--session-id', 's1', '--title', 'T1',
          '--phase', 'done', '--tool-calls', '30', '--budget-calls', '20', '--apply'])
    rows = _read_rows(ledger)
    assert len(rows) == 2
    assert rows[1]['phase'] == 'done' and rows[1]['tool_calls'] == '30'


def _write_ledger(path: Path, rows: list[list[str]]) -> None:
    body = '\n'.join(','.join(row) for row in rows)
    path.write_text(','.join(FIELDS) + '\n' + body + '\n', encoding='utf-8')


def test_status_sorted_desc_with_all_fields(tmp_path, capsys):
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [
        ['2026-11-17T09:00:00', 'sA', '任务A', 'dispatch', '1', '2', '', '', ''],
        ['2026-11-17T09:00:00', 'sA', '任务A', 'done', '', '3', '80', '20.5',
         'commit abc1234'],
        ['2026-11-18T08:00:00', 'sB', '任务B', 'dispatch', '', '2', '10', '5', ''],
    ])
    assert main(['--ledger', str(ledger), 'status']) == 0
    out = capsys.readouterr().out.splitlines()
    assert len(out) == 2
    assert out[0] == '任务B | sB | rounds=2 | calls=10 | min=5 | commit=-'
    assert out[1] == '任务A | sA | rounds=3 | calls=80 | min=20.5 | commit=abc1234'


def test_status_marks_switch_at_15_rounds(tmp_path, capsys):
    ledger = tmp_path / 'task_ledger.csv'
    _write_ledger(ledger, [
        ['2026-11-18T08:00:00', 'sC', '任务C', 'dispatch', '', '15', '5', '3', ''],
        ['2026-11-18T08:00:00', 'sD', '任务D', 'dispatch', '', '14', '5', '3', ''],
    ])
    assert main(['--ledger', str(ledger), 'status']) == 0
    out = capsys.readouterr().out.splitlines()
    assert out[0].endswith('switch=yes')
    assert 'switch=yes' not in out[1]


def test_finalize_without_dispatch_warns_unknown_rounds(tmp_path, capsys):
    """找不到派单行时轮次写 unknown、stderr 告警，但不抛错、不阻断收口。"""
    ledger = tmp_path / 'task_ledger.csv'
    state = append_finalize_row(
        ledger, commit='bee1234abcd', task_id='无派单任务', tool_calls=7, budget_calls=10)
    assert state == 'written'
    assert _rows(ledger)[0]['rounds'] == 'unknown'
    assert 'unknown' in capsys.readouterr().err


def test_finalize_with_dispatch_counts_rounds(tmp_path):
    ledger = tmp_path / 'task_ledger.csv'
    main(['--ledger', str(ledger), 'add', '--session-id', 'T9', '--title', 'T9',
          '--phase', 'dispatch', '--budget-calls', '20', '--apply'])
    append_finalize_row(ledger, commit='feed1234567', task_id='T9', tool_calls=5)
    assert _rows(ledger)[-1]['rounds'] == '2'
    assert _rows(ledger)[-1]['budget_calls'] == '20'


def test_add_rejects_commit_hash_title(tmp_path):
    """title 传 commit 哈希即拒绝写入，且不产生账本文件。"""
    ledger = tmp_path / 'task_ledger.csv'
    code = main(['--ledger', str(ledger), 'add', '--session-id', 's1',
                 '--title', 'deadbee1', '--budget-calls', '20', '--apply'])
    assert code == 2
    assert not ledger.exists()


def test_add_rejects_missing_budget(tmp_path):
    """派单预算为空即拒绝写入（收口缺预算改为标 unknown，不在此列）。"""
    ledger = tmp_path / 'task_ledger.csv'
    code = main(['--ledger', str(ledger), 'add', '--session-id', 's1',
                 '--title', '核对备份仓', '--apply'])
    assert code == 2
    assert not ledger.exists()


def test_add_done_without_budget_marks_unmeasured(tmp_path, capsys):
    """缺派单行时 done 仍写入，budget_calls 写 unknown 且 note 标 budget=unmeasured。"""
    ledger = tmp_path / 'task_ledger.csv'
    code = main(['--ledger', str(ledger), 'add', '--session-id', 's1',
                 '--title', '无派单收口', '--phase', 'done',
                 '--tool-calls', '12', '--apply'])
    assert code == 0
    row = _read_rows(ledger)[0]
    assert row['phase'] == 'done'
    assert row['budget_calls'] == 'unknown'
    assert 'budget=unmeasured' in row['note']
    assert '未计量' in capsys.readouterr().err


def test_finalize_missing_budget_still_writes_done(tmp_path, capsys):
    """收口缺预算不再拒写：done 行落盘，budget_calls=unknown、note 标未计量。"""
    ledger = tmp_path / 'task_ledger.csv'
    state = append_finalize_row(
        ledger, commit='abc1234def', task_id='任务Y', tool_calls=3)
    assert state == 'written'
    row = _rows(ledger)[0]
    assert row['budget_calls'] == 'unknown'
    assert 'budget=unmeasured' in row['note']
    assert '未计量' in capsys.readouterr().err


def test_finalize_inherits_budget_by_title_across_session_ids(tmp_path):
    """派单行 session_id 与收口标识不同但 title 相同时，仍沿用该预算。"""
    ledger = tmp_path / 'task_ledger.csv'
    main(['--ledger', str(ledger), 'add', '--session-id', 's1', '--title', '任务Z',
          '--phase', 'dispatch', '--budget-calls', '40', '--apply'])
    append_finalize_row(ledger, commit='c0ffee12', task_id='任务Z', tool_calls=8)
    row = _rows(ledger)[-1]
    assert row['budget_calls'] == '40'
    assert 'budget=unmeasured' not in row['note']


def test_finalize_without_task_id_uses_traceable_commit_id(tmp_path, capsys):
    """未给任务标识时回落 commit_<短哈希>，不再用裸哈希或提交标题。"""
    ledger = tmp_path / 'task_ledger.csv'
    state = append_finalize_row(
        ledger, commit='abc1234def', tool_calls=3, budget_calls=10)
    assert state == 'written'
    row = _rows(ledger)[0]
    assert row['session_id'] == 'commit_abc1234'
    assert row['title'] == 'commit_abc1234'
    assert '回落到可追溯标识' in capsys.readouterr().err


def test_finalize_rejects_explicit_hash_title(tmp_path):
    """显式把任务标识传成提交哈希时仍拒绝写入，不产生账本文件。"""
    ledger = tmp_path / 'task_ledger.csv'
    with pytest.raises(RuntimeError):
        append_finalize_row(
            ledger, commit='abc1234def', task_id='abc1234', tool_calls=3,
            budget_calls=10)
    assert not ledger.exists()
