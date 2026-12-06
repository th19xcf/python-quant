#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/dataset_health_check.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""L3 单信号检验标准的可执行判定模型（只供回归测试使用，不读写任何数据）。

口径来源：docs/回测验收阶梯_L3_单信号检验标准.md
- §2.9 族表：九字段哈希、快照、更正算法、epoch 归属、n_trials、族事件、拒绝码优先级；
- §0.3 判决记账：judge_seq / rerun_index / state_change / 重判 / 重跑 / 重开；
- §3.1-§3.3 统计阈值固定写在 ``classify()``，不通过参数调整。

本模块只放判定逻辑；案例输入与 117 项期望值在
``tests/fixtures/l3_judge_replay/cases.json``，由
``tests/test_l3_judge_replay.py`` 驱动比对。
"""

from __future__ import annotations

import hashlib
import json
import re

HASH_FIELDS = (
    "record_type", "record_id", "family_id", "spec_hash",
    "root_lineage_id", "lineage_id", "effective_at", "status",
    "correction_target",
)
HEX = re.compile(r"^(?:[0-9a-f]{12}|[0-9a-f]{16})$")
H64 = re.compile(r"^[0-9a-f]{64}$")

#: 九个判决状态（与 ``tools/l3_contract.py:STATES`` 的判决部分一致）。
JUDGE_STATES = (
    "PASS", "STATISTICAL_PASS", "PENDING_REVIEW", "REVIEW_REJECTED",
    "INVALIDATED", "ELIMINATED", "SUSPENDED", "DATA_INSUFFICIENT",
    "RETURNED",
)
#: 不产生统计结论、不写族表判决事件的状态。
NONSTATISTICAL_STATES = ("RETURNED", "DATA_INSUFFICIENT")
#: 首判允许落到的状态：不得越过统计直接进入复核或通过。
FIRST_OUTCOMES = ("STATISTICAL_PASS", "ELIMINATED", "SUSPENDED",
                  "DATA_INSUFFICIENT", "RETURNED")
#: 已产生判决后的合法迁移；RETURNED/DATA_INSUFFICIENT 的恢复走 ``retry()``。
ALLOWED_TRANSITIONS = frozenset({
    ("STATISTICAL_PASS", "PASS"),
    ("STATISTICAL_PASS", "PENDING_REVIEW"),
    ("STATISTICAL_PASS", "REVIEW_REJECTED"),
    ("STATISTICAL_PASS", "INVALIDATED"),
    ("PENDING_REVIEW", "PASS"),
    ("PENDING_REVIEW", "REVIEW_REJECTED"),
    ("PENDING_REVIEW", "INVALIDATED"),
    ("PASS", "INVALIDATED"),
    ("SUSPENDED", "STATISTICAL_PASS"),
    ("SUSPENDED", "ELIMINATED"),
    ("INVALIDATED", "STATISTICAL_PASS"),
    ("INVALIDATED", "ELIMINATED"),
    ("INVALIDATED", "SUSPENDED"),
})


def canonical(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def digest(obj) -> str:
    return hashlib.sha256(canonical(obj).encode("utf-8")).hexdigest()


class Reject(Exception):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def mk(rt, rid, fam, epoch, eff, spec="", root="", lin="", status="",
       target="", **audit):
    r = {
        "record_type": rt, "record_id": rid, "family_id": fam,
        "spec_hash": spec, "root_lineage_id": root, "lineage_id": lin,
        "effective_at": eff, "status": status, "correction_target": target,
        "family_epoch": epoch,
    }
    r.update(audit)
    return r


def nine(r):
    return {k: r[k] for k in HASH_FIELDS}


def snapshot_hash(records):
    ordered = sorted((nine(r) for r in records),
                     key=lambda x: (x["effective_at"], x["record_id"]))
    return digest(ordered)


def membership(records):
    return sorted(
        ({"record_id": r["record_id"], "family_epoch": r["family_epoch"]}
         for r in records),
        key=lambda x: x["record_id"],
    )


def count_view(records, epoch):
    """§2.9 计数：先按周期筛选，再应用更正，最后按类型计数。"""
    in_epoch = [r for r in records if r["family_epoch"] == epoch]
    other = [r for r in records if r["family_epoch"] != epoch]

    status = {r["record_id"]: r["status"] for r in in_epoch
              if r["record_type"] in ("trial", "reopen")}
    corrections = sorted(
        (r for r in in_epoch if r["record_type"] == "correction"),
        key=lambda r: (r["effective_at"], r["record_id"]),
    )
    for c in corrections:
        tgt = c["correction_target"]
        if tgt in status:
            status[tgt] = c["status"]

    valid, excluded = [], []
    hashes, reopen, void_n, fam_n = set(), 0, 0, 0
    for r in sorted(in_epoch, key=lambda x: x["record_id"]):
        rt = r["record_type"]
        if rt in ("trial", "reopen"):
            if status.get(r["record_id"]) == "ACTIVE":
                valid.append(r["record_id"])
                if rt == "trial":
                    hashes.add(r["spec_hash"])
                else:
                    reopen += 1
            else:
                excluded.append({"record_id": r["record_id"],
                                 "reason_code": "VOID_RECORD"})
                void_n += 1
        elif rt == "correction":
            excluded.append({"record_id": r["record_id"],
                             "reason_code": "CORRECTION_EVENT"})
        elif rt == "FAMILY_EVENT":
            excluded.append({"record_id": r["record_id"],
                             "reason_code": "FAMILY_EVENT"})
            fam_n += 1
    for r in sorted(other, key=lambda x: x["record_id"]):
        excluded.append({"record_id": r["record_id"],
                         "reason_code": "OTHER_EPOCH"})

    breakdown = {
        "active_trial_hashes": len(hashes),
        "reopen_events": reopen,
        "void_records": void_n,
        "family_events": fam_n,
        "corrections": len(corrections),
    }
    return {
        "epoch_valid_record_ids": valid,
        "epoch_excluded_records": excluded,
        "n_trials_breakdown": breakdown,
        "n_trials": breakdown["active_trial_hashes"] + breakdown["reopen_events"],
    }


class FamilyTable:
    def __init__(self, family_id, epoch="epoch-1", records=None):
        self.family_id = family_id
        self.epoch = epoch
        self.frozen = False
        self.records = list(records or [])
        self.by_id = {r["record_id"]: r for r in self.records}
        self.approvals = set()
        self.snapshots = []
        self.last_snapshot_at = None
        self.epoch_has_pass = set()

    # ---------- 快照 ----------
    def snapshot(self, at):
        if self.last_snapshot_at and at < self.last_snapshot_at:
            raise Reject("SNAPSHOT_TIME_BACKWARD")
        included = [r for r in self.records if r["effective_at"] <= at]
        snap = {
            "family_snapshot_at": at,
            "family_snapshot_hash": snapshot_hash(included),
            "family_snapshot_head":
                included[-1]["record_id"] if included else "genesis",
            "epoch_membership": membership(included),
            "epoch_membership_hash": digest(membership(included)),
        }
        snap.update(count_view(included, self.epoch))
        self.snapshots.append(snap)
        self.last_snapshot_at = at
        return snap

    # ---------- 校验与追加 ----------
    def add(self, r):
        rt = r["record_type"]
        # 0. 批准幂等优先于所有其他拒绝码（§2.9 U4）
        if (rt == "FAMILY_EVENT" and r.get("event_type") == "UNFREEZE"
                and r.get("approval_id") and r["approval_id"] in self.approvals):
            raise Reject("APPROVAL_ID_REUSED")
        # 1. 旧 epoch 写入
        if r["family_epoch"] != self.epoch:
            raise Reject("FAMILY_EPOCH_SEALED")
        # 2. 快照截止
        if self.last_snapshot_at and r["effective_at"] <= self.last_snapshot_at:
            raise Reject("EFFECTIVE_AT_NOT_AFTER_SEALED_SNAPSHOT")
        # 3. 冻结状态
        if rt != "FAMILY_EVENT" and self.frozen:
            raise Reject("FAMILY_FROZEN")
        # 4. 族事件顺序与批准
        if rt == "FAMILY_EVENT":
            self._validate_family_event(r)
        else:
            self._validate_regular(r)

        # 5. 写入并生效
        self.records.append(r)
        self.by_id[r["record_id"]] = r
        if rt == "FAMILY_EVENT":
            if r["event_type"] == "FREEZE":
                self.frozen = True
            else:
                self.approvals.add(r["approval_id"])
                old = self.epoch
                n = int(old.split("-")[1]) + 1
                self.epoch = f"epoch-{n}"
                self.frozen = False
        return r

    def _validate_family_event(self, r):
        et = r.get("event_type")
        if et == "FREEZE":
            if r["status"] != "FROZEN" or self.frozen:
                raise Reject("FAMILY_EVENT_SEQUENCE_INVALID")
        elif et == "UNFREEZE":
            if r["status"] != "ACTIVE":
                raise Reject("FAMILY_EVENT_SEQUENCE_INVALID")
            if not (r.get("approval_id") and r.get("approval_digest")
                    and r.get("approved_at")):
                raise Reject("UNFREEZE_NOT_APPROVED")
            if not self.frozen:
                raise Reject("FAMILY_EVENT_SEQUENCE_INVALID")
        else:
            raise Reject("FAMILY_EVENT_SEQUENCE_INVALID")
        for k in ("spec_hash", "root_lineage_id", "lineage_id",
                  "correction_target"):
            if r[k] != "":
                raise Reject("FAMILY_EVENT_SEQUENCE_INVALID")

    def _validate_regular(self, r):
        rt = r["record_type"]
        if rt in ("trial", "reopen"):
            if not H64.match(r["spec_hash"]):
                raise Reject("RECORD_FIELD_INVALID")
            if not HEX.match(r["root_lineage_id"]) or not HEX.match(r["lineage_id"]):
                raise Reject("RECORD_FIELD_INVALID")
            if r["status"] not in ("ACTIVE", "VOID"):
                raise Reject("RECORD_FIELD_INVALID")
            if r["correction_target"] != "":
                raise Reject("RECORD_FIELD_INVALID")
        elif rt == "correction":
            tgt = self.by_id.get(r["correction_target"])
            if (tgt is None or tgt["record_type"] not in ("trial", "reopen")
                    or tgt["family_epoch"] != r["family_epoch"]):
                raise Reject("CORRECTION_TARGET_INVALID")
            if (r["spec_hash"] != tgt["spec_hash"]
                    or r["root_lineage_id"] != tgt["root_lineage_id"]
                    or r["lineage_id"] != tgt["lineage_id"]):
                raise Reject("CORRECTION_TARGET_INVALID")
            if r["status"] not in ("ACTIVE", "VOID"):
                raise Reject("RECORD_FIELD_INVALID")
        else:
            raise Reject("RECORD_TYPE_INVALID")

    def note_pass(self):
        self.epoch_has_pass.add(self.epoch)

    def auto_freeze_if_needed(self, at, record_id):
        """§2.9.4：第 50 个受理且本 epoch 无 PASS 时自动写唯一 FREEZE 事件。"""
        if self.frozen or self.epoch in self.epoch_has_pass:
            return None
        if count_view(self.records, self.epoch)["n_trials"] < 50:
            return None
        return self.add(mk("FAMILY_EVENT", record_id, self.family_id,
                           self.epoch, at, status="FROZEN",
                           event_type="FREEZE"))


# ---------------- 判决状态机 ----------------

def classify(dsr, p, rejudged=False, reopen_first=False,
             data_insufficient=False):
    """§3.1-§3.3 固定阈值；dsr=None 表示淘汰第 7 条不可估计。

    ``p=None`` 表示经验 p 未产出（零分布样本不足或不可估计），不得用常数
    补齐；此时不能判显著，按不显著处理，与 ``p>0.05`` 的判定结果一致。

    ``data_insufficient=True`` 时优先返回 ``DATA_INSUFFICIENT``：标准 §0.2
    规定数据不足优先于硬否决与显著性，此状态不产生统计结论。
    """
    if data_insufficient:
        return "DATA_INSUFFICIENT"
    if dsr is None:
        return "ELIMINATED"
    if dsr >= 0.85 and p is not None and p <= 0.05:
        return "STATISTICAL_PASS"
    if reopen_first:
        return "ELIMINATED"          # 重开首判只能 PASS 或 ELIMINATED
    if rejudged:
        return "ELIMINATED"          # 淘汰第 9 条
    if dsr >= 0.80:
        return "SUSPENDED"
    return "ELIMINATED"              # 淘汰第 8 条


class LineageJudge:
    def __init__(self, root, spec_hash, lineage_id, start_seq=0,
                 parent_lineage_id=None, kind="trial"):
        self.root = root
        self.spec_hash = spec_hash
        self.lineage_id = lineage_id
        self.seq = start_seq
        self.rerun = 0
        self.rejudge_used = False
        self.state = None
        self.changes = []
        self.parent_lineage_id = parent_lineage_id
        self.kind = kind

    def _move(self, to, reason, at):
        self.changes.append({"from": self.state, "to": to,
                             "reason": reason, "at": at})
        self.state = to

    def first(self, outcome, at, spec_hash=None, lineage_id=None, reopen=False):
        if outcome not in FIRST_OUTCOMES:
            raise Reject("FIRST_OUTCOME_INVALID")
        if reopen and outcome == "SUSPENDED":
            raise Reject("REOPEN_FIRST_CANNOT_SUSPEND")
        if outcome in NONSTATISTICAL_STATES:
            # 标准 §0.3：退回预注册 / 数据不足不占判决序号。
            pass
        elif reopen:
            # 标准 §0.3：重开首判占 root 内下一个序号；前两条已用完时即为 3。
            if self.seq >= 3:
                raise Reject("ROOT_LINEAGE_EXHAUSTED")
            self.seq += 1
        else:
            if self.seq >= 3:
                raise Reject("ROOT_LINEAGE_EXHAUSTED")
            self.seq += 1
        self.rerun = 1
        if spec_hash is not None:
            self.spec_hash = spec_hash
        if lineage_id is not None:
            self.lineage_id = lineage_id
        self.changes.append({"from": "NONE", "to": outcome,
                             "reason": "first", "at": at})
        self.state = outcome
        return self

    def move(self, to, reason, at):
        if (self.state == "PASS" and to == "INVALIDATED"
                and reason not in {"CODE_ERROR", "DATA_ERROR",
                                   "SPEC_MISMATCH", "LOOKAHEAD_RISK"}):
            raise Reject("PASS_INVALIDATION_REASON_INVALID")
        if (self.state, to) not in ALLOWED_TRANSITIONS:
            raise Reject(f"TRANSITION_INVALID:{self.state}->{to}")
        self._move(to, reason, at)
        return self

    def retry(self, outcome, at):
        """退回/数据不足后补件重判：未占序号，产生统计结论时才加一。"""
        if self.state not in NONSTATISTICAL_STATES:
            raise Reject("RETRY_ONLY_FROM_NONSTATISTICAL")
        if outcome not in FIRST_OUTCOMES:
            raise Reject("RETRY_OUTCOME_INVALID")
        if outcome not in NONSTATISTICAL_STATES:
            if self.seq >= 3:
                raise Reject("ROOT_LINEAGE_EXHAUSTED")
            self.seq += 1
        self.rerun += 1
        self._move(outcome, f"retry_after_{self.state.lower()}", at)
        return self

    def reopen_child(self, lineage_id, spec_hash=None):
        """淘汰后同根血脉重开：子血脉父指针回指，首判占第 3 序号。"""
        if self.state != "ELIMINATED":
            raise Reject("REOPEN_ONLY_FROM_ELIMINATED")
        if self.seq >= 3:
            raise Reject("ROOT_LINEAGE_EXHAUSTED")
        if lineage_id == self.lineage_id:
            raise Reject("REOPEN_LINEAGE_ID_REUSED")
        return LineageJudge(
            self.root, spec_hash if spec_hash is not None else self.spec_hash,
            lineage_id, start_seq=self.seq,
            parent_lineage_id=self.lineage_id, kind="reopen")

    def rejudge(self, outcome, at):
        if self.state != "SUSPENDED":
            raise Reject("REJUDGE_ONLY_FROM_SUSPENDED")
        if self.rejudge_used:
            raise Reject("REJUDGE_ALREADY_USED")
        if self.rerun >= 3:
            raise Reject("RERUN_EXHAUSTED")
        self.rerun += 1
        self.rejudge_used = True
        self._move(outcome, "rejudge", at)
        return self

    def rerun_after_invalidated(self, outcome, at):
        if self.state != "INVALIDATED":
            raise Reject("RERUN_ONLY_FROM_INVALIDATED")
        if self.rerun >= 3:
            raise Reject("RERUN_EXHAUSTED")
        self.rerun += 1
        self._move(outcome, "rerun", at)
        return self

    def view(self, snap=None):
        return {
            "root_lineage_id": self.root,
            "lineage_id": self.lineage_id,
            "parent_lineage_id": self.parent_lineage_id,
            "kind": self.kind,
            "spec_hash": self.spec_hash,
            "judge_seq": self.seq,
            "rerun_index": self.rerun,
            "state": self.state,
            "state_change": [(c["from"], c["to"]) for c in self.changes],
            "n_trials": None if snap is None else snap["n_trials"],
            "family_snapshot_hash": None if snap is None else snap["family_snapshot_hash"],
        }
