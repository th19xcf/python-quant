"""跨文档待办增量扫描（tools/todo_scan.py）的回归测试。

覆盖：
1. 基线后无增量；
2. 新增文档行只报一次，命中疑似 A 关键词时返回 1；
3. 台账状态变化单独报；
4. 来源行消失报「已消失」；
5. 代码 TODO 标记进入扫描面；
6. 文档整体搬迁（纯路径变化）不报新增，搬迁后内容新增仍报，旧版快照一次性重建基线。
"""

import json
from pathlib import Path

from tools import todo_scan as ts

LEDGER_HEADER = """# 待办台账

| 编号 | 类别 | 问题 | 来源 | 影响面 | 状态 | 动作 | 规模估计 | 首次记录日期 | 最后复核日期 |
|---|---|---|---|---|---|---|---|---|---|
"""


def _write_ledger(root: Path, rows: list[str]) -> Path:
    ledger = root / 'docs' / '待办台账.md'
    ledger.parent.mkdir(parents=True, exist_ok=True)
    ledger.write_text(LEDGER_HEADER + '\n'.join(rows) + '\n', encoding='utf-8')
    return ledger


def _row(status: str = '待处理') -> str:
    return (f'| TD-A-01 | A | 样例问题 | docs/a.md:2 | 测试 | {status} | '
            '补数 | 1 行 | 2026-12-06 | 2026-12-06 |')


def _run(root: Path, ledger: Path, state: Path, **kwargs):
    kwargs.setdefault('write_baseline', False)
    kwargs.setdefault('dry_run', False)
    kwargs.setdefault('as_json', True)
    return ts.run(root, ledger, state, **kwargs)


def _payload(capsys) -> dict:
    return json.loads(capsys.readouterr().out)


def _seed(root: Path, capsys) -> tuple[Path, Path]:
    doc = root / 'docs' / 'a.md'
    doc.parent.mkdir(parents=True, exist_ok=True)
    doc.write_text('# 测试\n待处理：补一个缺口\n普通说明\n', encoding='utf-8')
    ledger = _write_ledger(root, [_row()])
    state = root / 'logs' / 'state.json'
    assert _run(root, ledger, state, write_baseline=True) == 0
    capsys.readouterr()  # 丢掉基线输出，后续只解析增量
    return ledger, state


def test_baseline_then_no_increment(tmp_path, capsys):
    ledger, state = _seed(tmp_path, capsys)
    assert _run(tmp_path, ledger, state) == 0
    payload = _payload(capsys)
    assert payload['counts'] == {
        'new': 0, 'new_raw_lines': 0, 'new_suspected_a': 0, 'status_changed': 0,
        'disappeared': 0, 'evidence_lines': 0, 'closed_lines': 0,
    }


def test_new_doc_line_and_suspected_a(tmp_path, capsys):
    ledger, state = _seed(tmp_path, capsys)
    doc = tmp_path / 'docs' / 'a.md'
    with doc.open('a', encoding='utf-8') as handle:
        handle.write('TODO：新增缺口一条\n')

    assert _run(tmp_path, ledger, state) == 1
    payload = _payload(capsys)
    assert payload['counts']['new'] == 1
    assert payload['counts']['new_suspected_a'] == 1
    assert payload['new'][0]['path'] == 'docs/a.md'

    # 同一增量只报一次
    assert _run(tmp_path, ledger, state) == 0
    assert _payload(capsys)['counts']['new'] == 0


def test_status_change_reported(tmp_path, capsys):
    ledger, state = _seed(tmp_path, capsys)
    _write_ledger(tmp_path, [_row('进行中')])
    _run(tmp_path, ledger, state)
    payload = _payload(capsys)
    assert payload['counts']['status_changed'] == 1
    assert payload['status_changed'][0] == {
        'id': 'TD-A-01', 'old': '待处理', 'new': '进行中',
    }


def test_disappeared_when_source_removed(tmp_path, capsys):
    ledger, state = _seed(tmp_path, capsys)
    (tmp_path / 'docs' / 'a.md').unlink()
    _run(tmp_path, ledger, state)
    payload = _payload(capsys)
    assert payload['counts']['disappeared'] == 1
    assert payload['disappeared'][0]['id'] == 'TD-A-01'


def test_code_todo_scanned(tmp_path, capsys):
    ledger, state = _seed(tmp_path, capsys)
    code = tmp_path / 'tools' / 'x.py'
    code.parent.mkdir(parents=True, exist_ok=True)
    code.write_text('# TODO: 补契约\nprint(1)\n', encoding='utf-8')

    assert _run(tmp_path, ledger, state) == 0
    payload = _payload(capsys)
    assert payload['counts']['new'] == 1
    assert payload['new'][0]['kind'] == 'todo'


def test_ledger_anchors_with_chinese_path(tmp_path):
    doc = tmp_path / 'docs' / '中文文档.md'
    doc.parent.mkdir(parents=True, exist_ok=True)
    doc.write_text('# 标题\n待核：样例\n', encoding='utf-8')
    ledger = _write_ledger(
        tmp_path,
        ['| TD-B-01 | B | 中文路径 | docs/中文文档.md:2 | 测试 | 待核 | '
         '补文档 | 1 行 | 2026-12-06 | 2026-12-06 |'],
    )
    rows = ts.parse_ledger(tmp_path, ledger)
    assert len(rows) == 1 and rows[0]['present'] is True


def test_pure_move_reports_no_new(tmp_path, capsys):
    """同一份文档整体换目录（docs/a.md → docs/evidence/a.md）不算新增。"""
    ledger, state = _seed(tmp_path, capsys)
    old = tmp_path / 'docs' / 'a.md'
    moved = tmp_path / 'docs' / 'evidence' / 'a.md'
    moved.parent.mkdir(parents=True, exist_ok=True)
    moved.write_text(old.read_text(encoding='utf-8'), encoding='utf-8')
    old.unlink()

    assert _run(tmp_path, ledger, state) == 0
    payload = _payload(capsys)
    assert payload['counts']['new'] == 0
    assert payload['counts']['new_suspected_a'] == 0


def test_content_added_after_move_still_reported(tmp_path, capsys):
    """搬家不报，但搬家后新增的待办行仍要照常报出。"""
    ledger, state = _seed(tmp_path, capsys)
    old = tmp_path / 'docs' / 'a.md'
    moved = tmp_path / 'docs' / 'evidence' / 'a.md'
    moved.parent.mkdir(parents=True, exist_ok=True)
    moved.write_text(old.read_text(encoding='utf-8'), encoding='utf-8')
    old.unlink()
    _run(tmp_path, ledger, state)
    assert _payload(capsys)['counts']['new'] == 0

    with moved.open('a', encoding='utf-8') as handle:
        handle.write('TODO：搬家后新增缺口\n')

    assert _run(tmp_path, ledger, state) == 0
    counts = _payload(capsys)['counts']
    assert counts['new'] == 0
    # 证据目录单独计数：搬家后新增仍报，但不进「待办」主数字。
    assert counts['evidence_lines'] == 1


def test_legacy_state_version_rebaselined_once(tmp_path, capsys):
    """旧快照（指纹含路径）升级口径时只重建基线，不把已有候选判成新增。"""
    ledger, state = _seed(tmp_path, capsys)
    payload = json.loads(state.read_text(encoding='utf-8'))
    payload['version'] = 1
    payload['known'] = ['deadbeef00']
    state.write_text(json.dumps(payload), encoding='utf-8')

    assert _run(tmp_path, ledger, state) == 0
    migrated = _payload(capsys)
    assert migrated['migrated'] is True
    assert migrated['counts']['new'] == 0
    assert json.loads(state.read_text(encoding='utf-8'))['version'] == ts.STATE_VERSION

    with (tmp_path / 'docs' / 'a.md').open('a', encoding='utf-8') as handle:
        handle.write('TODO：迁移后新增缺口\n')
    assert _run(tmp_path, ledger, state) == 1
    assert _payload(capsys)['counts']['new'] == 1


def test_evidence_dir_counted_separately(tmp_path, capsys):
    """docs/evidence/** 是结论与记录类归档：单独计数，不进待办主数字。"""
    ledger, state = _seed(tmp_path, capsys)
    doc = tmp_path / 'docs' / 'evidence' / 'r.md'
    doc.parent.mkdir(parents=True, exist_ok=True)
    doc.write_text('结论：仍待补一段缺口\n', encoding='utf-8')

    assert _run(tmp_path, ledger, state) == 0
    counts = _payload(capsys)['counts']
    assert counts['new'] == 0 and counts['new_raw_lines'] == 0
    assert counts['evidence_lines'] == 1


def test_adjacent_table_rows_aggregate_to_one(tmp_path, capsys):
    """同一表格连续三行命中同一根因：主数字 1，原始行数 3。"""
    ledger, state = _seed(tmp_path, capsys)
    doc = tmp_path / 'docs' / 'b.md'
    doc.write_text('# 表\n\n| 项 | 状态 |\n|---|---|\n'
                   '| 待补 1 | 缺口 |\n| 待补 2 | 缺口 |\n| 待补 3 | 缺口 |\n',
                   encoding='utf-8')

    assert _run(tmp_path, ledger, state) == 1
    counts = _payload(capsys)['counts']
    assert counts['new'] == 1 and counts['new_raw_lines'] == 3


def test_same_id_across_files_aggregate_to_one(tmp_path, capsys):
    """不同文件里的同一编号（TODO-0042）是同一根因：主数字 1，原始行数 2。"""
    ledger, state = _seed(tmp_path, capsys)
    for name in ('c.md', 'd.md'):
        (tmp_path / 'docs' / name).write_text('TODO-0042 缺口待补\n', encoding='utf-8')

    assert _run(tmp_path, ledger, state) == 1
    counts = _payload(capsys)['counts']
    assert counts['new'] == 1 and counts['new_raw_lines'] == 2


def test_closed_ledger_ids_excluded(tmp_path, capsys):
    """CSV 台账已关闭编号对应的新增行按已销账剔除，不计入新增。"""
    ledger, state = _seed(tmp_path, capsys)
    csv_path = tmp_path / 'docs' / 'ops' / 'todo_ledger.csv'
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    csv_path.write_text(
        'id,found_date,source,title,severity,status,owner_session,close_evidence,'
        'updated_at,note\n'
        'TODO-0042,2026-12-01,docs/c.md,样例,中,已关闭,s,处置完毕,2026-12-02,\n',
        encoding='utf-8')
    (tmp_path / 'docs' / 'c.md').write_text('TODO-0042 缺口已处置\n', encoding='utf-8')

    assert _run(tmp_path, ledger, state) == 0
    counts = _payload(capsys)['counts']
    assert counts['new'] == 0 and counts['closed_lines'] == 1
