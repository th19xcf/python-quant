"""任务闭环台账：编号唯一、关闭需证据、gate 以待派 = 0 为门禁。"""

import csv
from pathlib import Path

import pytest

import tools.todo_ledger as ledger


def _read(path: Path) -> list[dict[str, str]]:
    with path.open(encoding='utf-8', newline='') as handle:
        return list(csv.DictReader(handle))


def test_add_assigns_unique_incrementing_id(tmp_path: Path):
    path = tmp_path / 'todo_ledger.csv'
    base = ['--file', str(path), '--apply']
    assert ledger.main(['add', '--source', 'a.md', '--title', '甲', *base]) == 0
    assert ledger.main(['add', '--source', 'b.md', '--title', '乙', *base]) == 0
    rows = _read(path)
    assert [row['id'] for row in rows] == ['TODO-0001', 'TODO-0002']
    assert rows[0]['status'] == '待派'


def test_gate_blocks_on_pending_and_passes_when_none(tmp_path: Path):
    path = tmp_path / 'todo_ledger.csv'
    path.write_text(
        'id,found_date,source,title,severity,status,owner_session,'
        'close_evidence,updated_at,note\n'
        'TODO-0001,2026-11-30,s.md,待办,高,待派,,,2026-11-30,\n',
        encoding='utf-8',
    )
    assert ledger.main(['gate', '--file', str(path)]) == 1
    assert ledger.main(['update', '--id', 'TODO-0001', '--status', '已关闭',
                        '--evidence', 'abc1234 已补齐', '--file', str(path),
                        '--apply']) == 0
    assert ledger.main(['gate', '--file', str(path)]) == 0


def test_close_without_evidence_is_rejected(tmp_path: Path):
    path = tmp_path / 'todo_ledger.csv'
    base = ['--file', str(path)]
    assert ledger.main(['add', '--source', 's.md', '--title', '甲',
                        '--apply', *base]) == 0
    assert ledger.main(['update', '--id', 'TODO-0001', '--status', '已关闭',
                        '--apply', *base]) == 2
    assert _read(path)[0]['status'] == '待派'


def test_update_unknown_id_is_rejected(tmp_path: Path):
    path = tmp_path / 'todo_ledger.csv'
    assert ledger.main(['update', '--id', 'TODO-9999', '--status', '在跑',
                        '--file', str(path), '--apply']) == 2
