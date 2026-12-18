"""收尾 token 流水写入唯一账本的表头与落点校验。

覆盖三条：写入落到唯一账本而非 ``logs/token_log.csv`` 草稿；账本表头与写入结构
不一致即 fail-closed 报错并指到路径；正常追加后行数 +1 且既有行不变。
全部用临时账本与空事件缓存，不读写真实数据。
"""
from __future__ import annotations

import argparse
import csv
from pathlib import Path

import pytest

from tools import finalize_commit as fc


def _args() -> argparse.Namespace:
    return argparse.Namespace(title='', task_id='', tool_calls=None, duration_min=None)


def _write_log(path: Path, rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=fc.token_log.FIELDS, lineterminator='\n')
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field, '') for field in fc.token_log.FIELDS})


def _row(task_id: str = 'old-1') -> dict[str, str]:
    return {
        'date': '2026-12-01', 'task_id': task_id, 'topic': '既有行',
        'task_class': 'verification', 'source': 'manual', 'model': 'unmeasured',
        'tool_calls': '5', 'duration_min': '1.5', 'input_tokens': 'unmeasured',
        'output_tokens': 'unmeasured', 'total_tokens': 'unmeasured', 'overrun': '否',
        'attribution': '-', 'missing_reason': '', 'project': '量化', 'legacy_kind': '',
    }


def _isolate(monkeypatch, tmp_path: Path, ledger: Path) -> None:
    monkeypatch.setattr(fc, 'TOKEN_LOG', ledger)
    monkeypatch.setattr(fc, 'TOKEN_PENDING', tmp_path / 'token_pending.jsonl')
    monkeypatch.setattr(fc, 'DEFAULT_LEDGER', tmp_path / 'task_ledger.csv')
    monkeypatch.setattr(fc, 'SESSION_CACHE_ROOT', tmp_path / 'empty_cache')
    monkeypatch.setattr(fc, 'current_model', lambda *a, **k: ('unknown', None))


def test_writes_to_unique_ledger_not_draft(tmp_path, monkeypatch):
    """写入落到唯一账本；本仓 logs/token_log.csv 草稿不再被生产路径写入。"""
    assert fc.TOKEN_LOG == fc.TOKEN_GATE_LOG
    ledger = tmp_path / 'ledger' / 'token_log.csv'
    _write_log(ledger, [_row()])
    _isolate(monkeypatch, tmp_path, ledger)

    result = fc.record_token_log('abcdef1234567', _args(), 'feat(data): 加数据',
                                 quiet=True)

    assert result is not None
    assert not (tmp_path / 'logs' / 'token_log.csv').exists()
    with ledger.open(encoding='utf-8-sig', newline='') as handle:
        rows = list(csv.DictReader(handle))
    assert [row['task_id'] for row in rows] == ['old-1', 'commit_abcdef1']


def test_header_mismatch_fails_closed(tmp_path, monkeypatch):
    """账本表头与写入结构不一致 → 报错并带路径，不静默跳过。"""
    ledger = tmp_path / 'ledger' / 'token_log.csv'
    ledger.parent.mkdir(parents=True, exist_ok=True)
    ledger.write_text('日期,会话主题,类型,工具调用数,耗时分钟,是否超支,归因类别\n',
                      encoding='utf-8')
    _isolate(monkeypatch, tmp_path, ledger)

    with pytest.raises(fc.FinalizeError) as excinfo:
        fc.record_token_log('abcdef1234567', _args(), 'feat(data): 加数据', quiet=True)

    text = str(excinfo.value)
    assert '表头' in text
    assert str(ledger) in text


def test_append_keeps_existing_rows(tmp_path, monkeypatch):
    """正常追加只加一行，既有行与表头不变。"""
    ledger = tmp_path / 'ledger' / 'token_log.csv'
    _write_log(ledger, [_row('old-1'), _row('old-2')])
    before = ledger.read_text(encoding='utf-8-sig').splitlines()
    _isolate(monkeypatch, tmp_path, ledger)

    fc.record_token_log('abcdef1234567', _args(), 'fix(data): 修数', quiet=True)

    after = ledger.read_text(encoding='utf-8-sig').splitlines()
    assert len(after) == len(before) + 1
    assert after[0] == before[0]
    assert after[1:3] == before[1:3]
