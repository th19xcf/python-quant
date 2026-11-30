"""DP-32 口径变更登记表回归测试。

锁定：登记表结构、47 张契约表引用、DP 判据引用、ST 放宽生效日与代码常量一致。
"""

from __future__ import annotations

import datetime as dt
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.core.market_rules import ExecutionRules  # noqa: E402
from src.data.dataset_contracts import CONTRACTS  # noqa: E402
from tools.methodology_change_check import ST_CHANGE_ID, check  # noqa: E402

REGISTRY = ROOT / 'config' / 'methodology_change_registry.json'


def test_registry_passes_self_check():
    errors, warnings, payload = check()
    assert errors == [], errors
    assert warnings == [], warnings
    assert payload['schema_version'] == 1
    assert len(payload['changes']) >= 1


def test_change_ids_unique_and_effective_dates_parse():
    payload = json.loads(REGISTRY.read_text(encoding='utf-8'))
    ids = [c['change_id'] for c in payload['changes']]
    assert len(ids) == len(set(ids))
    for change in payload['changes']:
        dt.date.fromisoformat(change['effective_date'])
        dt.date.fromisoformat(change['registered_at'])
        assert change['status'] in {'applied', 'monitoring', 'verified_no_change', 'superseded'}


def test_affected_tables_are_contract_keys():
    payload = json.loads(REGISTRY.read_text(encoding='utf-8'))
    keys = {c.key for c in CONTRACTS}
    for change in payload['changes']:
        assert set(change['affected_tables']) <= keys, change['change_id']


def test_st_relax_effective_date_matches_code():
    payload = json.loads(REGISTRY.read_text(encoding='utf-8'))
    change = next(c for c in payload['changes'] if c['change_id'] == ST_CHANGE_ID)
    assert change['effective_date'] == ExecutionRules.ST_MAIN_RELAX_DATE.isoformat()
