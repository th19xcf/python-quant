"""四条信号的状态一致性：族表、S7 台账、已接受清单与 evidence 互相对齐。

只读校验，不改任何文件；三处历史口径冲突（EP 标未执行、turnover 称链路阻塞、
EP 统计通过未入账）以本测试锁死为「已执行 + 按状态机落账」。
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from tools import l3_contract as contract
from tools import l3_formula_registry as registry
from tools import l3_ledger as ledger

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / 'docs' / 'evidence'
FAMILIES = ROOT / 'config' / 'l3_families.json'
ACCEPTED = ROOT / 'config' / 'accepted_signals.json'

TURNOVER = {'family': 'l3-formal-cs-turnover20-v1', 'lineage': '495d58a5c8ab',
            'spec_hash': '495d58a5c8abeb49137ddde870669c19d2bd3d41f4716983c390f735b2ccc9ed',
            'dsr': 0.276438424473}
EP = {'family': 'l3-formal-cs-ep-v1', 'lineage': '4eee68f6a610',
      'spec_hash': '4eee68f6a61016ba13b373ab77e32a47fceb205a2236c2178a3cd315fa8f99b0',
      'dsr': 0.878045973215}


def _events() -> list[dict]:
    return json.loads(FAMILIES.read_text(encoding='utf-8'))['events']


def _verdicts(family: str) -> list[dict]:
    return [event for event in _events()
            if event['event'] == 'verdict' and event['family_id'] == family]


def _verdict_fields(lineage: str) -> dict:
    path = EVIDENCE / f'{lineage}_2026-12-11' / 'verdict.md'
    fields, _ = contract.load_verdict_document(path)
    return fields


def test_turnover_20_stays_eliminated_and_registered():
    verdicts = _verdicts(TURNOVER['family'])
    assert verdicts and verdicts[-1]['verdict'] == 'eliminate'
    assert verdicts[-1]['spec_hash'] == TURNOVER['spec_hash']
    fields = _verdict_fields(TURNOVER['lineage'])
    assert fields['state'] == 'ELIMINATED'
    assert fields['spec_hash'] == TURNOVER['spec_hash']
    assert float(fields['DSR']) == pytest.approx(TURNOVER['dsr'], abs=1e-9)
    trial, data_end = ledger.lookup(ledger.LEDGER_PATH, TURNOVER['lineage'])
    assert trial['state'] == 'ELIMINATED'
    assert trial['judge_seq'] == 1 and trial['rerun_index'] == 1
    assert data_end == '2026-12-11'


def test_ep_is_statistically_passed_and_pending_review():
    verdicts = _verdicts(EP['family'])
    assert verdicts and verdicts[-1]['verdict'] == 'pass'
    assert verdicts[-1]['spec_hash'] == EP['spec_hash']
    fields = _verdict_fields(EP['lineage'])
    # 冻结 evidence 记录的是统计结论；复核迁移只进 S7 台账，不回写 evidence。
    assert fields['state'] == 'STATISTICAL_PASS'
    assert float(fields['DSR']) == pytest.approx(EP['dsr'], abs=1e-9)
    trial, data_end = ledger.lookup(ledger.LEDGER_PATH, EP['lineage'])
    assert trial['state'] == 'PENDING_REVIEW'
    assert trial['judge_seq'] == 1 and trial['rerun_index'] == 1
    last = trial['state_change'][-1]
    assert last['from'] == 'STATISTICAL_PASS' and last['to'] == 'PENDING_REVIEW'
    assert last['reason'] == 'review_submitted'
    assert data_end == '2026-12-11'


def test_accepted_list_stays_empty_until_human_review_passes():
    accepted = json.loads(ACCEPTED.read_text(encoding='utf-8'))
    assert accepted['signals'] == []
    assert accepted['high_watermark'] == 0


def test_engineering_signals_are_not_economic_and_have_real_digests():
    table = registry.entries()
    assert table[('buy_hold', 1)]['status'] == 'engineering_benchmark'
    assert table[('momentum_20', 1)]['status'] == 'engineering_benchmark'
    assert table[('turnover_20', 1)]['status'] == 'economic'
    assert table[('ep', 1)]['status'] == 'economic'
    for key in (('buy_hold', 1), ('momentum_20', 1)):
        entry = table[key]
        assert registry.formula_digest(entry['canonical']) == entry['formula_digest']
        assert set(entry['formula_digest']) != {'a', 'b'}


def test_placeholder_evidence_stays_untouched():
    """历史冻结件按「只增不重写」保持原占位摘要，不回填。"""
    for lineage, placeholder in (('a8b43d5da8fd_2026-12-04', 'a'),
                                 ('be41b07b35a5_2026-12-04', 'b')):
        payload = json.loads((EVIDENCE / lineage / 'preregistration.json')
                             .read_text(encoding='utf-8'))
        digest = payload['spec']['signal_definition']['transform_params']['formula_digest']
        assert digest == placeholder * 64


def test_engineering_contract_doc_exists():
    doc = ROOT / 'docs' / 'L3工程验证信号与公式登记_2026-12-15.md'
    text = doc.read_text(encoding='utf-8')
    assert 'engineering_benchmark' in text
    assert '不冒充经济信号' in text or '不是经济信号' in text
