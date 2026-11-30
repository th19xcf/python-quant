"""task_timing_record.py：模型名提取与台账写回测试。"""
from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tools.task_timing_record import current_model, extract_model_name, record_model

HEADER = [
    'date', 'task_id', 'duration_sec', 'tool_calls', 'budget_calls',
    'phase_top1', 'phase_top1_sec', 'over_threshold', 'note', 'round_seq', 'model_name',
]


def _event(kind: str, data: object) -> str:
    return json.dumps({'task_id': 'demo', 'seq': 1, 'type': kind, 'data': data}, ensure_ascii=False)


def _write_cache(root: Path, lines: list[str], name: str = 'task.jsonl') -> Path:
    folder = root / 'uuid-1'
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    path.write_text('\n'.join(lines) + '\n', encoding='utf-8')
    return path


def _write_ledger(path: Path, model_name: str = '') -> None:
    rows = [dict.fromkeys(HEADER, ''), dict.fromkeys(HEADER, '')]
    rows[0].update(date='2026-11-29', task_id='other', note='x')
    rows[1].update(date='2026-11-30', task_id='demo', note='y')
    rows[1]['model_name'] = model_name
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=HEADER, lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)


def test_extract_takes_last_model_config(tmp_path: Path) -> None:
    path = _write_cache(tmp_path, [
        _event('model_config', json.dumps({'model_name': 'old-model'})),
        _event('timing_events', json.dumps({'model_name': 'ignored-model'})),
        _event('model_config', {'model_name': 'new-model', 'config_name': 'new'}),
    ])
    assert extract_model_name(path) == 'new-model'


def test_missing_cache_returns_unknown(tmp_path: Path) -> None:
    assert current_model(tmp_path / 'not-exists') == ('unknown', None)


def test_empty_model_name_returns_unknown(tmp_path: Path) -> None:
    path = _write_cache(tmp_path, [_event('model_config', {'model_name': '   '})])
    assert extract_model_name(path) == 'unknown'


def test_record_model_updates_matching_row(tmp_path: Path) -> None:
    ledger = tmp_path / 'task_timing.csv'
    _write_ledger(ledger)
    result = record_model('demo', day='2026-11-30', model_name='m1', file=ledger)
    assert result['status'] == 'updated'
    rows = list(csv.DictReader(ledger.open(encoding='utf-8', newline='')))
    assert rows[1]['model_name'] == 'm1'
    assert rows[0]['model_name'] == ''


def test_record_model_missing_row_is_not_found(tmp_path: Path) -> None:
    ledger = tmp_path / 'task_timing.csv'
    _write_ledger(ledger)
    result = record_model('absent', model_name='m1', file=ledger)
    assert result['status'] == 'not_found'


def test_record_model_without_cache_writes_unknown(tmp_path: Path) -> None:
    ledger = tmp_path / 'task_timing.csv'
    _write_ledger(ledger)
    result = record_model(
        'demo', file=ledger, cache_root=tmp_path / 'no-cache',
    )
    assert result['model'] == 'unknown'
    rows = list(csv.DictReader(ledger.open(encoding='utf-8', newline='')))
    assert rows[1]['model_name'] == 'unknown'
