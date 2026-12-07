"""L3 影子隔离守卫（tools/l3_shadow_guard.py）的回归测试。"""

import json

import pytest

from tools import l3_lineage_check as l3
from tools import l3_shadow_guard as guard


def test_shadow_write_to_evidence_is_rejected(tmp_path, monkeypatch):
    monkeypatch.setattr(guard, 'EVIDENCE_DIR', tmp_path / 'docs' / 'evidence')
    target = tmp_path / 'docs' / 'evidence' / 'shadow_case' / 'result.json'
    with pytest.raises(guard.ShadowIsolationError):
        guard.guard_no_evidence_write(target, {'shadow_only': True})
    with pytest.raises(guard.ShadowIsolationError):
        guard.guard_no_evidence_write(
            target, {'event': 'preregister', 'family_id': 'shadow:fam'})


def test_non_shadow_write_to_evidence_passes_guard(tmp_path, monkeypatch):
    monkeypatch.setattr(guard, 'EVIDENCE_DIR', tmp_path / 'docs' / 'evidence')
    target = tmp_path / 'docs' / 'evidence' / 'formal' / 'result.json'
    guard.guard_no_evidence_write(target, {'family_id': 'fam'})


def test_mark_shadow_adds_flag_and_prefix():
    marked = guard.mark_shadow({
        'family_id': 'fam1',
        'events': [{'event': 'preregister', 'family_id': 'fam1'}],
    })
    assert marked['shadow_only'] is True
    assert marked['family_id'] == 'shadow:fam1'
    assert marked['events'][0]['family_id'] == 'shadow:fam1'
    assert guard.shadow_family_id('shadow:fam1') == 'shadow:fam1'


def test_ensure_shadow_layout_creates_family_copy(tmp_path):
    root = tmp_path / 'shadow'
    guard.ensure_shadow_layout(root)
    for name in ('fixtures', 'runs', 'reports'):
        assert (root / name).is_dir()
    payload = json.loads((root / 'families.json').read_text(encoding='utf-8'))
    assert payload['shadow_only'] is True
    assert payload['family_prefix'] == 'shadow:'


def test_write_shadow_json_marks_artifact(tmp_path):
    root = tmp_path / 'shadow'
    target = guard.write_shadow_json(
        'runs/case/evidence.json',
        {'family_id': 'fam1', 'verdict': 'pass'}, root=root)
    assert target == (root / 'runs' / 'case' / 'evidence.json').resolve()
    payload = json.loads(target.read_text(encoding='utf-8'))
    assert payload['shadow_only'] is True
    assert payload['family_id'] == 'shadow:fam1'


def test_write_shadow_json_rejects_escape(tmp_path):
    root = tmp_path / 'shadow'
    with pytest.raises(guard.ShadowIsolationError):
        guard.write_shadow_json('../outside.json', {'a': 1}, root=root)


def test_write_shadow_signal_deduplicates_by_key(tmp_path):
    root = tmp_path / 'shadow'
    signal = {'security_code': '510300', 'trade_date': '2026-12-05',
              'signal_version': 'v1', 'weight': 1.0}
    first = guard.write_shadow_json('signals/fam.json', signal, root=root)
    second = guard.write_shadow_json('signals/fam.json', signal, root=root)
    assert first == second
    payload = json.loads(first.read_text(encoding='utf-8'))
    assert payload['shadow_only'] is True
    assert len(payload['signals']) == 1

    guard.write_shadow_json(
        'signals/fam.json', {**signal, 'signal_version': 'v2'}, root=root)
    payload = json.loads(first.read_text(encoding='utf-8'))
    assert len(payload['signals']) == 2


def test_write_shadow_signal_tolerates_legacy_record_without_key(tmp_path):
    root = tmp_path / 'shadow'
    target = root / 'signals' / 'fam.json'
    target.parent.mkdir(parents=True)
    legacy = {'security_code': '510300', 'trade_date': '2026-12-04',
              'signal_version': 'v1', 'weight': 0.5}
    target.write_text(json.dumps({'shadow_only': True, 'signals': [legacy]}),
                      encoding='utf-8')

    path = guard.write_shadow_json(
        'signals/fam.json', {**legacy, 'trade_date': '2026-12-05'}, root=root)

    payload = json.loads(path.read_text(encoding='utf-8'))
    assert len(payload['signals']) == 2


def test_write_shadow_signal_distinct_signals_do_not_collide(tmp_path):
    root = tmp_path / 'shadow'
    base = {'security_code': '510300', 'trade_date': '2026-12-05',
            'signal_version': 'v1'}
    for signal in (base,
                   {**base, 'security_code': '510050'},
                   {**base, 'trade_date': '2026-12-04'},
                   {**base, 'signal_version': 'v2'}):
        path = guard.write_shadow_json('signals/fam.json', signal, root=root)

    payload = json.loads(path.read_text(encoding='utf-8'))
    assert len(payload['signals']) == 4


def test_write_shadow_signal_keeps_conflicting_legacy_rows(tmp_path):
    root = tmp_path / 'shadow'
    target = root / 'signals' / 'fam.json'
    target.parent.mkdir(parents=True)
    legacy = {'security_code': '510300', 'trade_date': '2026-12-05',
              'signal_version': 'v1'}
    target.write_text(
        json.dumps({'shadow_only': True, 'signals': [legacy, dict(legacy)]}),
        encoding='utf-8')

    path = guard.write_shadow_json(
        'signals/fam.json', {**legacy, 'signal_version': 'v2'}, root=root)

    payload = json.loads(path.read_text(encoding='utf-8'))
    assert len(payload['signals']) == 3


def test_append_event_blocks_shadow_in_evidence(tmp_path, monkeypatch):
    monkeypatch.setattr(guard, 'EVIDENCE_DIR', tmp_path / 'docs' / 'evidence')
    target = tmp_path / 'docs' / 'evidence' / 'families.json'
    with pytest.raises(guard.ShadowIsolationError):
        l3._append_event(target, {
            'event': 'preregister',
            'family_id': 'shadow:fam1',
            'lineage_id': 'a' * 12,
            'n_seq': 1,
            'spec_hash': 'a' * 64,
            'batch_key': 'batch-1',
            'at': '2026-12-05',
        })
