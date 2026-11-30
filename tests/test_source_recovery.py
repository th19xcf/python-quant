"""源端恢复闭环的防抖测试：首次命中不撤 / 连续两周期撤 / 同周不累加 / 空值不误撤。"""

import json
from datetime import date

from src.data.quality import source_recovery as sr
from src.data.quality.dataset_cadence import STALE_REVOKED_REL, is_stale

CODE = '159528.SZ'


def _store(tmp_path, *, codes=None):
    root = tmp_path / 'store'
    registry = root / 'meta' / 'registry'
    registry.mkdir(parents=True)
    payload = codes if codes is not None else {
        CODE: {'local_end': '2026-11-18', 'data_type': 'fund', 'reason': 'fund_no_trade'},
    }
    (registry / 'unserved_sources.json').write_text(
        json.dumps(payload, ensure_ascii=False), encoding='utf-8')
    return root


def _hit(_code, _data_type, _local_end):
    return sr.ProbeResult('hit', '2026-11-28', '源端末根 2026-11-28')


def _empty(_code, _data_type, _local_end):
    return sr.ProbeResult('empty', None, 'EMPTY')


def _stale_empty(_key, _since):
    return sr.ProbeResult('empty', None, 'EMPTY')


def _registry(root):
    return json.loads((root / sr.UNSERVED_REL).read_text(encoding='utf-8'))


def test_first_hit_does_not_revoke(tmp_path):
    root = _store(tmp_path)
    outcomes, state = sr.scan(root, unserved_probe=_hit, stale_probe=_stale_empty,
                              now=date(2026, 11, 24))
    assert next(o for o in outcomes if o['key'] == f'unserved:{CODE}')['streak'] == 1
    actions = sr.apply_revocations(root, state, now=date(2026, 11, 24))
    assert actions == []
    assert CODE in _registry(root)
    assert not (root / sr.LOG_REL).is_file()


def test_two_consecutive_weeks_revoke(tmp_path):
    root = _store(tmp_path)
    _, state = sr.scan(root, unserved_probe=_hit, stale_probe=_stale_empty,
                       now=date(2026, 11, 24))
    _, state = sr.scan(root, unserved_probe=_hit, stale_probe=_stale_empty,
                       now=date(2026, 12, 1))
    assert state[f'unserved:{CODE}']['streak'] == 2
    actions = sr.apply_revocations(root, state, now=date(2026, 12, 1))
    assert [a['action'] for a in actions] == ['revoke_unserved']
    assert CODE not in _registry(root)
    assert f'unserved:{CODE}' not in sr.load_state(root)
    event = json.loads((root / sr.LOG_REL).read_text(encoding='utf-8').splitlines()[-1])
    assert event['hit_weeks'] == ['2026-W48', '2026-W49']
    assert event['source_end'] == '2026-11-28'


def test_same_week_repeat_does_not_add(tmp_path):
    root = _store(tmp_path)
    _, state = sr.scan(root, unserved_probe=_hit, stale_probe=_stale_empty,
                       now=date(2026, 11, 24))
    _, state = sr.scan(root, unserved_probe=_hit, stale_probe=_stale_empty,
                       now=date(2026, 11, 26), force=True)
    assert state[f'unserved:{CODE}']['streak'] == 1
    assert state[f'unserved:{CODE}']['hit_weeks'] == ['2026-W48']


def test_empty_source_does_not_revoke(tmp_path):
    root = _store(tmp_path)
    _, state = sr.scan(root, unserved_probe=_empty, stale_probe=_stale_empty,
                       now=date(2026, 11, 24))
    _, state = sr.scan(root, unserved_probe=_empty, stale_probe=_stale_empty,
                       now=date(2026, 12, 1))
    assert state[f'unserved:{CODE}']['streak'] == 0
    actions = sr.apply_revocations(root, state, now=date(2026, 12, 1))
    assert actions == []
    assert CODE in _registry(root)


def test_stale_revoked_marker_disables_is_stale(tmp_path):
    root = _store(tmp_path)
    _, state = sr.scan(
        root, unserved_probe=_empty,
        stale_probe=lambda _key, _since: sr.ProbeResult('hit', '2026-11-28', '回补'),
        now=date(2026, 11, 24))
    _, state = sr.scan(
        root, unserved_probe=_empty,
        stale_probe=lambda _key, _since: sr.ProbeResult('hit', '2026-11-28', '回补'),
        now=date(2026, 12, 1))
    actions = sr.apply_revocations(root, state, now=date(2026, 12, 1), rebuild=False)
    assert any(a['action'] == 'revoke_stale' for a in actions)
    assert (root / STALE_REVOKED_REL).is_file()
    assert is_stale('cn_credit_yield_curve', root) is False
    assert is_stale('cn_credit_yield_curve') is True
