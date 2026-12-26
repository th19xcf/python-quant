"""人工审批闸用例（TODO-0083）：默认拒绝、绑定载荷、单次可用、无开关跳过。"""

from __future__ import annotations

import inspect
from datetime import UTC, datetime, timedelta

import pytest

from src.utils import approval_gate as ag

ACTION = 'live_start'


def _store(tmp_path):
    return tmp_path / 'approvals'


def _audit(tmp_path):
    return tmp_path / 'approval_audit.jsonl'


def test_unapproved_action_is_denied_and_audited(tmp_path):
    with pytest.raises(ag.ApprovalRequired):
        ag.require_approval(ACTION, {'mode': 'live'}, store_dir=_store(tmp_path),
                            audit_path=_audit(tmp_path))
    lines = _audit(tmp_path).read_text(encoding='utf-8').splitlines()
    assert 'denied' in lines[0]


def test_request_then_approve_then_require(tmp_path):
    store = _store(tmp_path)
    request = ag.request_approval(ACTION, {'mode': 'live'}, store_dir=store,
                                  requester='ops')
    ag.approve(request, approver='alice', reason='L3 已过线')
    approval = ag.require_approval(ACTION, {'mode': 'live'}, store_dir=store,
                                   audit_path=_audit(tmp_path))
    assert approval.approver == 'alice'


def test_payload_mismatch_is_denied(tmp_path):
    store = _store(tmp_path)
    request = ag.request_approval(ACTION, {'mode': 'live'}, store_dir=store)
    ag.approve(request, approver='alice', reason='ok')
    with pytest.raises(ag.ApprovalRequired):
        ag.require_approval(ACTION, {'mode': 'live', 'capital': 1e9},
                            store_dir=store, audit_path=_audit(tmp_path))


def test_approval_is_single_use(tmp_path):
    store = _store(tmp_path)
    request = ag.request_approval(ACTION, 'payload', store_dir=store)
    ag.approve(request, approver='alice', reason='ok')
    approval = ag.check_approval(ACTION, 'payload', store_dir=store)
    assert approval is not None
    ag.consume(approval, store_dir=store)
    with pytest.raises(ag.ApprovalRequired):
        ag.require_approval(ACTION, 'payload', store_dir=store,
                            audit_path=_audit(tmp_path))


def test_expired_approval_is_denied(tmp_path):
    store = _store(tmp_path)
    request = ag.request_approval(ACTION, 'payload', store_dir=store)
    ag.approve(request, approver='alice', reason='ok', ttl_hours=1)
    later = datetime.now(UTC) + timedelta(hours=2)
    assert ag.check_approval(ACTION, 'payload', store_dir=store, now=later) is None


def test_approve_requires_approver_and_reason(tmp_path):
    store = _store(tmp_path)
    request = ag.request_approval(ACTION, 'payload', store_dir=store)
    with pytest.raises(ag.ApprovalRequired, match='审批人'):
        ag.approve(request, approver='  ', reason='ok')
    with pytest.raises(ag.ApprovalRequired, match='理由'):
        ag.approve(request, approver='alice', reason='')


def test_cli_approve_requires_matching_confirm(tmp_path):
    store = _store(tmp_path)
    request = ag.request_approval(ACTION, 'payload', store_dir=store)
    code = ag.main(['approve', '--request', str(request), '--approver', 'alice',
                    '--reason', 'ok', '--confirm', 'wrong-action'])
    assert code == 2


def test_no_env_switch_to_bypass():
    source = inspect.getsource(ag)
    assert 'os.environ' not in source
    assert 'getenv' not in source
