from __future__ import annotations

import csv
from pathlib import Path

from tools import token_log_append as dedup

HEADER = ('date,task_id,topic,task_class,source,model,tool_calls,duration_min,'
          'input_tokens,output_tokens,total_tokens,overrun,attribution,'
          'missing_reason,project,legacy_kind\n')


def _row(task_id: str, source: str, calls: str, duration: str,
         attribution: str = '-', overrun: str = '否',
         topic: str = '同一单') -> dict[str, str]:
    return {
        'date': '2026-12-13', 'task_id': task_id, 'topic': topic,
        'task_class': 'engineering', 'source': source, 'model': 'unmeasured',
        'tool_calls': calls, 'duration_min': duration,
        'input_tokens': 'unmeasured', 'output_tokens': 'unmeasured',
        'total_tokens': 'unmeasured', 'overrun': overrun,
        'attribution': attribution, 'missing_reason': 'm',
        'project': '量化', 'legacy_kind': '',
    }


def test_merge_rule_prefers_measured_max_duration_consistent_attribution():
    """合并规则：实测调用优先、耗时取大、归因取一致值、超支任一是即「是」。"""
    merged, note = dedup.merge_group([
        _row('manual_a', 'manual', 'unmeasured', 'unmeasured'),
        _row('commit_b', 'finalize', '57', '9', attribution='重复摸底'),
    ])
    assert merged['tool_calls'] == '57'
    assert merged['duration_min'] == '9'
    assert merged['attribution'] == '重复摸底'
    assert note['kept_task_id'] == 'commit_b'

    merged2, _ = dedup.merge_group([
        _row('manual_c', 'manual', '31', '47'),
        _row('commit_d', 'finalize', '33', '50', overrun='是'),
    ])
    assert merged2['tool_calls'] == '33'
    assert merged2['duration_min'] == '50'
    assert merged2['attribution'] == '-'
    assert merged2['overrun'] == '是'
    assert merged2['task_id'] == 'commit_d'

    rows, notes = dedup.merge_duplicates([
        _row('a', 'manual', '10', '1'),
        _row('b', 'finalize', '12', '2'),
        _row('c', 'finalize', '20', '3', topic='另一单'),
    ])
    assert len(rows) == 2 and len(notes) == 1
    assert rows[0]['topic'] == '同一单' and rows[0]['task_id'] == 'b'
    assert rows[1]['task_id'] == 'c'


def test_apply_archives_original_and_writes_merged(tmp_path):
    """--apply 必须先归档原文件（内容逐字节一致），再写回合并后的主流水。"""
    path = tmp_path / 'token_log.csv'
    original = HEADER + (
        '2026-12-13,commit_b,重复单,engineering,finalize,unmeasured,33,50,'
        'unmeasured,unmeasured,unmeasured,否,-,m,量化,\n'
        '2026-12-13,manual_a,重复单,engineering,manual,unmeasured,31,47,'
        'unmeasured,unmeasured,unmeasured,否,-,m,量化,\n'
        '2026-12-13,commit_c,正常单,engineering,finalize,unmeasured,20,10,'
        'unmeasured,unmeasured,unmeasured,否,-,m,量化,\n')
    path.write_text(original, encoding='utf-8')
    archive = tmp_path / 'archive' / 'token_log_archive_2026-12-13.csv'

    assert dedup.main(['--dedup-duplicates', '--file', str(path),
                       '--archive', str(archive), '--apply']) == 0
    assert archive.read_text(encoding='utf-8') == original
    with path.open(encoding='utf-8', newline='') as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == 2
    assert rows[0]['topic'] == '重复单' and rows[0]['tool_calls'] == '33'
    assert rows[1]['topic'] == '正常单'
    assert dedup.main(['--dedup-duplicates', '--file', str(path),
                       '--archive', str(archive), '--apply']) == 0
