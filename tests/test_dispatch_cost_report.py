"""dispatch_cost_report：周报适配新 token 流水（分类×模型、缺失率、脚本判定）。"""

from __future__ import annotations

import csv
import json
from pathlib import Path

from tools import dispatch_cost_report as weekly
from tools.token_cost_report import FIELDS


def _token_log(path: Path, rows: list[dict[str, str]]) -> None:
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS, lineterminator='\n')
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field, '') for field in FIELDS})


def _row(**kwargs) -> dict[str, str]:
    base = dict.fromkeys(FIELDS, '')
    base.update({
        'date': '2026-12-08', 'task_id': 'T', 'topic': 'T',
        'task_class': 'engineering', 'source': 'finalize', 'model': 'm1',
        'tool_calls': '10', 'duration_min': '5', 'input_tokens': 'unmeasured',
        'output_tokens': 'unmeasured', 'total_tokens': 'unmeasured',
        'overrun': '否', 'attribution': '-', 'project': '量化',
    })
    base.update(kwargs)
    return base


def test_weekly_report_includes_token_section(tmp_path: Path, capsys):
    ledger = tmp_path / 'task_ledger.csv'
    ledger.write_text(
        'dispatched_at,session_id,title,phase,turns,rounds,tool_calls,'
        'duration_min,note,budget_calls\n'
        '2026-12-08T09:00:00,s1,周报单,dispatch,,1,40,20,-,30\n'
        '2026-12-08T10:00:00,s1,周报单,done,,1,40,20,-,30\n',
        encoding='utf-8')
    token_log = tmp_path / 'token_log.csv'
    _token_log(token_log, [
        _row(date='2026-12-08', task_id='A', tool_calls='10', duration_min='5'),
        _row(date='2026-12-08', task_id='B', tool_calls='unmeasured',
             duration_min='unmeasured', total_tokens='unmeasured'),
    ])

    code = weekly.main([
        '--ledger', str(ledger), '--work-root', str(tmp_path / 'work'),
        '--token-log', str(token_log), '--days', '30',
    ])

    assert code == 0
    out = capsys.readouterr().out
    assert '## token 流水（task_class × model）' in out
    assert 'engineering' in out and 'm1' in out
    assert '缺失 1 单' in out
    assert 'token 未计量 2 单' in out


def test_weekly_json_carries_token_summary(tmp_path: Path, capsys):
    ledger = tmp_path / 'task_ledger.csv'
    ledger.write_text(
        'dispatched_at,session_id,title,phase,turns,rounds,tool_calls,'
        'duration_min,note,budget_calls\n'
        '2026-12-08T09:00:00,s1,周报单,done,,1,10,5,-,10\n',
        encoding='utf-8')
    token_log = tmp_path / 'token_log.csv'
    _token_log(token_log, [_row(task_id='A')])

    assert weekly.main([
        '--ledger', str(ledger), '--work-root', str(tmp_path / 'work'),
        '--token-log', str(token_log), '--days', '30', '--json',
    ]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload['token']['rows'] == 1
    assert payload['token']['task_classes'] == {'engineering': 1}
