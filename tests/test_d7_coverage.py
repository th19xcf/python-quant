"""D7 历史一致性覆盖矩阵回归测试。

锁定：49 张契约表逐表有结论（覆盖或不适用 + 理由），且覆盖计数与登记一致。
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.data.dataset_contracts import CONTRACTS  # noqa: E402
from tools.d7_history_check import CHECKS, validate_registry  # noqa: E402

REGISTRY = ROOT / 'config' / 'd7_coverage.json'


def _payload() -> dict:
    return json.loads(REGISTRY.read_text(encoding='utf-8'))


def test_coverage_registry_is_complete():
    errors, counts = validate_registry(_payload())
    assert errors == [], errors
    assert counts['baseline'] == 8
    assert counts['added'] == 15
    assert counts['not_applicable'] == 26
    assert sum(counts.values()) == len(CONTRACTS) == 49


def test_every_table_has_exactly_one_entry():
    payload = _payload()
    tables = [entry['table'] for entry in payload['entries']]
    assert len(tables) == len(set(tables)) == 49
    assert set(tables) == {c.key for c in CONTRACTS}


def test_not_applicable_entries_have_reason():
    for entry in _payload()['entries']:
        if entry['status'] == 'not_applicable':
            assert entry['reason'].strip(), entry['table']


def test_checks_reference_implemented_groups():
    for entry in _payload()['entries']:
        if entry.get('check'):
            assert entry['check'] in CHECKS, entry['table']
