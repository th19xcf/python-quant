"""人工审批闸：高风险动作未审批一律拒绝并留痕（TODO-0083）。

来由
----
外部审查（2026-12-26）附录 D-5：``--live`` 只做前置校验，没有人工审批节点。
本模块补一个单次、绑定载荷的审批记录，默认拒绝。

判定口径
--------
1. 审批记录 = ``action`` + ``payload_sha256`` + ``approver`` + ``reason`` +
   有效期；四要素全对才放行，任一不符即拒。
2. 记录用一次即标记 ``consumed``，不可复用；过期同样拒绝。
3. 没有任何环境变量或命令行开关可以一键跳过；审批只能由人在审批文件里显式
   写入 ``approver`` 与 ``reason``（CLI 需 ``--confirm ACTION`` 原样复述动作名）。
4. 未审批的调用抛 :class:`ApprovalRequired`，并写 ``logs/approval_audit.jsonl``。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Mapping

_REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_STORE = _REPO_ROOT / 'live' / 'approvals'
DEFAULT_AUDIT_PATH = _REPO_ROOT / 'logs' / 'approval_audit.jsonl'
DEFAULT_TTL_HOURS = 24


class ApprovalRequired(RuntimeError):
    """高风险动作未获有效人工审批。"""


@dataclass
class Approval:
    action: str
    payload_sha256: str
    status: str = 'pending'
    requester: str = 'unknown'
    request_reason: str = ''
    approver: str = ''
    approve_reason: str = ''
    created_at: str = ''
    approved_at: str = ''
    expires_at: str = ''
    consumed_at: str = ''
    path: str = ''

    def to_payload(self) -> dict[str, Any]:
        return asdict(self)


def _now() -> datetime:
    return datetime.now(UTC)


def payload_digest(payload: Any) -> str:
    """载荷指纹：稳定序列化后取 sha256；字符串按原文取。"""
    if isinstance(payload, (bytes, bytearray)):
        return hashlib.sha256(bytes(payload)).hexdigest()
    text = payload if isinstance(payload, str) else json.dumps(
        payload, ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.sha256(text.encode('utf-8')).hexdigest()


def _store(store_dir: str | Path | None) -> Path:
    return Path(store_dir) if store_dir else DEFAULT_STORE


def _record_path(action: str, digest: str, store_dir: Path) -> Path:
    slug = ''.join(ch if ch.isalnum() or ch in '-_' else '_' for ch in action)
    return store_dir / f'{slug}_{digest[:16]}.json'


def _audit(action: str, reason: str, *,
           audit_path: str | Path | None = None) -> None:
    path = Path(audit_path) if audit_path else DEFAULT_AUDIT_PATH
    record = {'at': _now().isoformat(timespec='seconds'), 'action': action,
              'reason': str(reason)}
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('a', encoding='utf-8', newline='\n') as handle:
            handle.write(json.dumps(record, ensure_ascii=False) + '\n')
            handle.flush()
            os.fsync(handle.fileno())
    except OSError:
        pass


def request_approval(action: str, payload: Any, *,
                     store_dir: str | Path | None = None,
                     requester: str = 'unknown',
                     reason: str = '') -> Path:
    """写一条 pending 审批请求，返回请求文件路径。"""
    store = _store(store_dir)
    store.mkdir(parents=True, exist_ok=True)
    digest = payload_digest(payload)
    record = Approval(action=action, payload_sha256=digest, status='pending',
                      requester=requester, request_reason=reason,
                      created_at=_now().isoformat(timespec='seconds'))
    path = _record_path(action, digest, store)
    record.path = str(path)
    path.write_text(json.dumps(record.to_payload(), ensure_ascii=False, indent=2)
                    + '\n', encoding='utf-8')
    _audit(action, 'requested', audit_path=store.parent / 'logs' / 'approval_audit.jsonl'
           if store_dir else None)
    return path


def approve(request_path: str | Path, *, approver: str, reason: str,
            ttl_hours: int = DEFAULT_TTL_HOURS) -> Approval:
    """人工批准：必须给出审批人与理由，缺一即拒。"""
    if not str(approver).strip():
        raise ApprovalRequired('审批人不能为空')
    if not str(reason).strip():
        raise ApprovalRequired('审批理由不能为空')
    path = Path(request_path)
    payload = json.loads(path.read_text(encoding='utf-8'))
    record = Approval(**payload)
    if record.status != 'pending':
        raise ApprovalRequired(f'审批记录状态不可批准：{record.status}')
    now = _now()
    record.status = 'approved'
    record.approver = str(approver).strip()
    record.approve_reason = str(reason).strip()
    record.approved_at = now.isoformat(timespec='seconds')
    record.expires_at = (now + timedelta(hours=ttl_hours)).isoformat(timespec='seconds')
    record.path = str(path)
    path.write_text(json.dumps(record.to_payload(), ensure_ascii=False, indent=2)
                    + '\n', encoding='utf-8')
    return record


def check_approval(action: str, payload: Any, *,
                   store_dir: str | Path | None = None,
                   now: datetime | None = None) -> Approval | None:
    """查有效审批；无效返回 ``None``（由 ``require_approval`` 决定拒绝）。"""
    store = _store(store_dir)
    path = _record_path(action, payload_digest(payload), store)
    if not path.is_file():
        return None
    try:
        record = Approval(**json.loads(path.read_text(encoding='utf-8')))
    except (OSError, ValueError, TypeError):
        return None
    moment = now or _now()
    if record.status != 'approved' or record.consumed_at:
        return None
    if not record.approver.strip() or not record.approve_reason.strip():
        return None
    if not record.expires_at:
        return None
    try:
        expires = datetime.fromisoformat(record.expires_at)
    except ValueError:
        return None
    if expires.tzinfo is None:
        expires = expires.replace(tzinfo=UTC)
    if expires <= moment:
        return None
    return record


def consume(approval: Approval, *,
            store_dir: str | Path | None = None) -> Approval:
    """标记已使用；同一记录不能二次使用。"""
    store = _store(store_dir)
    path = Path(approval.path) if approval.path else _record_path(
        approval.action, approval.payload_sha256, store)
    payload = json.loads(path.read_text(encoding='utf-8'))
    record = Approval(**payload)
    if record.consumed_at:
        raise ApprovalRequired(f'审批记录已使用：{path}')
    record.consumed_at = _now().isoformat(timespec='seconds')
    record.path = str(path)
    path.write_text(json.dumps(record.to_payload(), ensure_ascii=False, indent=2)
                    + '\n', encoding='utf-8')
    return record


def require_approval(action: str, payload: Any, *,
                     store_dir: str | Path | None = None,
                     audit_path: str | Path | None = None) -> Approval:
    """未获有效审批即抛 :class:`ApprovalRequired`，并留痕。"""
    approval = check_approval(action, payload, store_dir=store_dir)
    if approval is None:
        _audit(action, 'denied: 无有效审批记录', audit_path=audit_path)
        raise ApprovalRequired(
            f'{action} 需要人工审批：先 request 再由人 approve（载荷指纹 '
            f'{payload_digest(payload)[:16]}）')
    _audit(action, f'granted by {approval.approver}', audit_path=audit_path)
    return approval


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='高风险动作人工审批闸')
    sub = parser.add_subparsers(dest='cmd', required=True)

    req = sub.add_parser('request', help='登记审批请求')
    req.add_argument('--action', required=True)
    req.add_argument('--payload', required=True, help='载荷字符串（与调用方一致）')
    req.add_argument('--requester', default='unknown')
    req.add_argument('--reason', default='')
    req.add_argument('--store', default=None)

    app = sub.add_parser('approve', help='人工批准（需原样复述动作名）')
    app.add_argument('--request', required=True)
    app.add_argument('--approver', required=True)
    app.add_argument('--reason', required=True)
    app.add_argument('--confirm', required=True, help='原样输入动作名以确认人工批准')
    app.add_argument('--ttl-hours', type=int, default=DEFAULT_TTL_HOURS)

    chk = sub.add_parser('check', help='查询是否已有有效审批')
    chk.add_argument('--action', required=True)
    chk.add_argument('--payload', required=True)
    chk.add_argument('--store', default=None)

    args = parser.parse_args(argv)
    if args.cmd == 'request':
        path = request_approval(args.action, args.payload, store_dir=args.store,
                                requester=args.requester, reason=args.reason)
        print(f'[request] {path}')
        return 0
    if args.cmd == 'approve':
        payload = json.loads(Path(args.request).read_text(encoding='utf-8'))
        if args.confirm.strip() != payload.get('action'):
            print('[error] --confirm 必须与动作名完全一致（人工确认闸）')
            return 2
        record = approve(args.request, approver=args.approver, reason=args.reason,
                         ttl_hours=args.ttl_hours)
        print(f'[approved] {record.action} by {record.approver} '
              f'until {record.expires_at}')
        return 0
    approval = check_approval(args.action, args.payload, store_dir=args.store)
    print('[ok] 已有有效审批' if approval else '[denied] 无有效审批')
    return 0 if approval else 1


if __name__ == '__main__':
    sys.exit(main())
