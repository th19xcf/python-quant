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
    md = tmp_path / '待办台账.md'
    md.write_text('', encoding='utf-8')
    path.write_text(
        'id,found_date,source,title,severity,status,owner_session,'
        'close_evidence,updated_at,note\n'
        'TODO-0001,2026-11-30,s.md,待办,高,待派,,,2026-11-30,\n',
        encoding='utf-8',
    )
    assert ledger.main(['gate', '--file', str(path), '--md', str(md)]) == 1
    assert ledger.main(['update', '--id', 'TODO-0001', '--status', '已关闭',
                        '--evidence', 'abc1234 已补齐', '--file', str(path),
                        '--apply']) == 0
    assert ledger.main(['gate', '--file', str(path), '--md', str(md)]) == 0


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


def test_gate_rejects_duplicate_ids(tmp_path: Path, capsys):
    path = tmp_path / 'todo_ledger.csv'
    md = tmp_path / '待办台账.md'
    md.write_text('', encoding='utf-8')
    path.write_text(
        'id,found_date,source,title,severity,status,owner_session,'
        'close_evidence,updated_at,note\n'
        'TODO-0001,2026-11-30,s.md,甲,高,已关闭,,e1,2026-11-30,\n'
        'TODO-0001,2026-11-30,s.md,乙,中,已关闭,,e2,2026-11-30,\n',
        encoding='utf-8',
    )
    assert ledger.main(['gate', '--file', str(path), '--md', str(md)]) == 2
    assert '重复' in capsys.readouterr().err


def test_gate_reports_md_items_missing_from_csv(tmp_path: Path, capsys):
    path = tmp_path / 'todo_ledger.csv'
    md = tmp_path / '待办台账.md'
    path.write_text(
        'id,found_date,source,title,severity,status,owner_session,'
        'close_evidence,updated_at,note\n'
        'TODO-0033,2026-12-07,s.md,技术债,高,待派,,,2026-12-07,\n',
        encoding='utf-8',
    )
    md.write_text(
        '| 编号 | 类别 | 问题 | 来源 | 影响面 | 状态 | 动作 | 规模估计 | 首次记录日期 | 最后复核日期 | 档位 |\n'
        '|---|---|---|---|---|---|---|---|---|---|---|\n'
        '| TD-A-04 | A | 缺段 | s.md:1 | x | 待补 | 补 | 1 | 2026-12-06 | 2026-12-06 | — |\n'
        '| TD-B-21 | B | 技术债 | s.md:1 | x | 待处理 | 修 | 1 | 2026-12-07 | 2026-12-07 | 档 1 |\n',
        encoding='utf-8',
    )
    assert ledger.main(['gate', '--file', str(path), '--md', str(md)]) == 1
    out = capsys.readouterr().out
    bucket_line = next(line for line in out.splitlines() if line.startswith('[待派]'))
    assert 'TD-A-04' in bucket_line   # md 未收口且未登记 → 必须报出
    assert 'TD-B-21' not in bucket_line  # 与 TODO-0033 同一笔债，不重复计数
    assert '待派=2' in out             # TODO-0033 + TD-A-04


def test_gate_treats_md_hung_as_non_blocking(tmp_path: Path):
    """md「挂起」= 等外部，不计入待派门禁；「待证」仍计入。"""
    path = tmp_path / 'todo_ledger.csv'
    md = tmp_path / '待办台账.md'
    path.write_text(
        'id,found_date,source,title,severity,status,owner_session,'
        'close_evidence,updated_at,note\n',
        encoding='utf-8',
    )
    md.write_text(
        '| TD-A-05 | A | 缺证据 | s.md:1 | x | 挂起 | 等外部 | 4 条 | 2026-12-06 | 2026-12-11 | — |\n'
        '| TD-A-17 | A | 缺参考价 | s.md:1 | x | 待证 | 等外部 | 2 行 | 2026-12-06 | 2026-12-11 | — |\n',
        encoding='utf-8',
    )
    assert ledger.main(['gate', '--file', str(path), '--md', str(md)]) == 1
    md.write_text(
        '| TD-A-05 | A | 缺证据 | s.md:1 | x | 挂起 | 等外部 | 4 条 | 2026-12-06 | 2026-12-11 | — |\n',
        encoding='utf-8',
    )
    assert ledger.main(['gate', '--file', str(path), '--md', str(md)]) == 0
