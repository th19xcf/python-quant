#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/dataset_health_check.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""L3 lineage 机械校验与族表登记。

首行 schema（新，18 字段，见 ``tools/l3_contract.py``）::

    root_lineage_id=... lineage_id=... parent_lineage_id=...
    family_id=... family_epoch=... family_snapshot_hash=...
    family_snapshot_at=... family_snapshot_head=... judge_seq=...
    rerun_index=... state=... verdict=... DSR=...|NA n_trials=...
    data_end=... unfreeze=... spec_hash=... judged_at=...

旧 10 字段 schema（兼容读取）::

    lineage_id=<12或16hex> parent_lineage_id=<12或16hex|none> family_id=<token>
    judge_seq=<1|2|3> verdict=<pass|eliminate|suspend> DSR=<0..1> n_trials=<>=1>
    data_end=<YYYY-MM-DD> unfreeze=<none|extend_K30_judge2|extend_data>
    v3=<compared|no_control>

第二行固定为 evidence JSON::

    evidence: {"K":int,"T_eff":int,"h":int,"K_seg":[int,int,int],"B":int,
               "batch_key":str,"p_empirical":float,"M_batch":int,
               "v3_n":int,"veto":"none|V1|V2|V3|uncomputable",
               "diag_missing":int,"nw_lag":int}

口径：
- ``T_eff`` 是参与 DSR 的有效样本长度，单位与 ``h`` 相同；``K = floor(T_eff / h)``
  为不重叠窗口数，DSR 每个窗口一个观测。``K_seg`` 是三段各自的窗口数，和为 ``K``。
- ``pass`` 要求 ``K>=30``、三段 ``K_seg>=30``、``B>=500``、``p<=0.05``、
  ``DSR>=0.85``、``veto=none``、``diag_missing=0``。``accepted_signals.json`` 为空时
  V3 记「无对照信号」（首行 ``v3=no_control``、``v3_n=0``）并放行；清单非空时必须
  ``v3=compared`` 且 ``v3_n`` 等于清单条数。
- **引导期**：清单从空变为非空后，引导期 pass（``v3=no_control``）允许一次
  ``judge_seq=2`` 重判，必须重新比对现有清单（``v3=compared``），不得沿用无对照结论。
- 清单 append-only：``signals`` 每条带连续 ``seq``，``high_watermark`` 等于条数，
  并与族表 ``accepted`` 事件逐条对齐；清空或缩短即报错。
- ``--preregister`` 校验标准 §6.1 的十四定义键（含 ``signal_definition`` 四子字段与
  ``benchmark_definition`` 五子字段）、nominal/零分布/出口规则/batch_key，重算 canonical
  hash，并把预注册事件追加写入族表；族表 append-only，不允许人工改写历史事件。
- 同一 ``spec_hash`` 的新预注册直接以退出码 2 拒绝；唯一放行条件是预注册 JSON 同时声明
  ``upstream_elimination_rule=7``、``uncomputable_reason`` 为三种不可估计原因之一、
  ``fix_scope=harness_only``（淘汰第 7 条重开）。
- ``--import-preregistration`` 用于补登记已执行管线产出的 ``preregistration.json``：只校验
  顶层字段、14 键与 canonical hash（与管线 P0 同一口径），补记 ``preregister`` 事件并写入
  ``source`` 溯源路径；新定义仍走 ``--preregister`` 的完整子字段校验。
- 族内试验序号 ``n_seq`` 以 ``family_id`` 为单位从 1 起计，跨族不合并；首判
  ``n_trials`` 等于该族已登记的试验序号，重判（judge_seq=2）计入 N，比首判大 1。
- ``--verdict`` 可重复，多条判决一次性校验并写入，用于批量补登记已执行管线。

扫描范围：默认 ``docs/evidence/**/verdict.md``；历史非 schema 文件见 ``LEGACY_VERDICTS``
显式白名单，其余首行不合 schema 或读不到一律报错。

``unfilled_orders`` 两种形态都接受：内联数组（历史形态，行为不变），或 evidence
只留 ``unfilled_orders_ref`` / ``unfilled_orders_count`` /
``unfilled_orders_sha256`` 三键并要求同目录明细文件存在、条数与 sha256 一致；
两者同时缺失或同时存在按契约错误处理。

调用时机：写预注册前 ``--preregister``；追加 verdict 前 ``--verdict --judge-seq`` 与 ``--check``；
每日兜底由 ``tools/ops_daily_chain.py`` 的 ``l3_lineage`` 步骤执行 ``--check``。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from tools import l3_contract as contract  # noqa: E402
from tools.l3_shadow_guard import (  # noqa: E402
    ShadowIsolationError,
    guard_no_evidence_write,
)

DEFAULT_DIR = ROOT / 'docs' / 'evidence'
DEFAULT_FAMILIES = ROOT / 'config' / 'l3_families.json'
DEFAULT_ACCEPTED = ROOT / 'config' / 'accepted_signals.json'
LEGACY_VERDICTS = tuple(
    (ROOT / 'docs' / 'evidence' / relative).resolve()
    for relative in (
        'L3_单信号检验_20261130/verdict.md',
        'engine_repro_20261130/verdict.md',
        'l2_benchmark_20261130/verdict.md',
        'PB60分位_2026-11-30/verdict.md',
    )
)
MAX_PER_ROOT = 3
SCHEMA_PREFIX = 'lineage_id='
EVIDENCE_PREFIX = 'evidence:'
_HEX = r'(?:[0-9a-f]{12}|[0-9a-f]{16})'
_FIELD_VALUE = r'[A-Za-z0-9_.:-]+'
_PATTERN = re.compile(
    rf'^lineage_id=(?P<lineage>{_HEX})'
    rf'\s+parent_lineage_id=(?P<parent>{_HEX}|none)'
    rf'\s+family_id=(?P<family>{_FIELD_VALUE})'
    rf'\s+judge_seq=(?P<seq>[123])'
    rf'\s+verdict=(?P<verdict>pass|eliminate|suspend)'
    rf'\s+DSR=(?P<dsr>[0-9]+(?:\.[0-9]+)?)'
    rf'\s+n_trials=(?P<n_trials>[0-9]+)'
    rf'\s+data_end=(?P<data_end>\d{{4}}-\d{{2}}-\d{{2}})'
    rf'\s+unfreeze=(?P<unfreeze>none|extend_K30_judge2|extend_data)'
    rf'\s+v3=(?P<v3>compared|no_control)\s*$'
)
EVIDENCE_KEYS = set(contract.EVIDENCE_KEYS_LEGACY)
VETOES = {'none', 'V1', 'V2', 'V3', 'uncomputable'}
V3_STATES = {'compared', 'no_control'}
FAMILY_EVENTS = {'preregister', 'verdict', 'accepted'}
NEW_DATA_UNFREEZES = {'extend_K30_judge2', 'extend_data'}
NW_LAG_RULE = contract.NW_LAG_RULE
SEGMENT_SPLITS = contract.SEGMENT_SPLITS
EXIT_RULES = contract.EXIT_RULES
SPEC_REQUIRED = contract.SPEC_REQUIRED
SIGNAL_REQUIRED = contract.SIGNAL_REQUIRED
TRANSFORM_REQUIRED = contract.TRANSFORM_REQUIRED
FORMULA_CANON_VERSION = contract.FORMULA_CANON_VERSION
FORMULA_DIGEST_ALGORITHM = contract.FORMULA_DIGEST_ALGORITHM
BENCHMARK_REQUIRED = contract.BENCHMARK_REQUIRED
BENCHMARK_FIXED = contract.BENCHMARK_FIXED
UNCOMPUTABLE_REASONS = contract.UNCOMPUTABLE_REASONS
TOP_LEVEL_REQUIRED = contract.TOP_LEVEL_REQUIRED
HASH_EXCLUDED = contract.HASH_EXCLUDED


@dataclass(frozen=True)
class Verdict:
    path: Path | None
    lineage_id: str
    parent_lineage_id: str
    family_id: str
    judge_seq: int
    verdict: str
    dsr: float | None
    n_trials: int
    data_end: str
    unfreeze: str
    v3: str
    evidence: dict
    state: str | None = None
    spec_hash: str | None = None
    rerun_index: int = 1


def _parse_evidence(line: str, path: Path) -> dict:  # noqa: C901
    if not line.startswith(EVIDENCE_PREFIX):
        raise ValueError(f'{path}: 第二行必须是 evidence JSON')
    try:
        payload = json.loads(line[len(EVIDENCE_PREFIX):].strip())
    except json.JSONDecodeError as exc:
        raise ValueError(f'{path}: evidence JSON 非法：{exc}') from exc
    if not isinstance(payload, dict) or not EVIDENCE_KEYS <= set(payload) \
            or set(payload) - EVIDENCE_KEYS - {'sample_limited'}:
        raise ValueError(f'{path}: evidence 字段必须恰为 {sorted(EVIDENCE_KEYS)}'
                         f'（可选 sample_limited）')
    for key in ('K', 'T_eff', 'h', 'B', 'M_batch', 'v3_n', 'diag_missing',
                'nw_lag'):
        if not isinstance(payload[key], int) or isinstance(payload[key], bool):
            raise TypeError(f'{path}: evidence.{key} 必须是整数')
    segments = payload['K_seg']
    if (not isinstance(segments, list) or len(segments) != 3
            or any(not isinstance(item, int) or isinstance(item, bool)
                   or item < 0 for item in segments)):
        raise ValueError(f'{path}: evidence.K_seg 必须是三个非负整数')
    if not isinstance(payload['batch_key'], str) or not payload['batch_key']:
        raise ValueError(f'{path}: evidence.batch_key 必须是非空字符串')
    limited = bool(payload.get('sample_limited', False))
    if payload['p_empirical'] == contract.NA:
        if not limited:
            raise ValueError(
                f'{path}: evidence.p_empirical=NA 时 sample_limited 必须为 true')
    else:
        if not isinstance(payload['p_empirical'], (int, float)):
            raise TypeError(f'{path}: evidence.p_empirical 必须是数值或 NA')
        if not 0.0 <= float(payload['p_empirical']) <= 1.0:
            raise ValueError(f'{path}: evidence.p_empirical 必须在 [0,1]')
    if payload['veto'] not in VETOES:
        raise ValueError(f'{path}: evidence.veto 非法')
    if payload['h'] < 1 or payload['T_eff'] < 0 or payload['K'] < 0:
        raise ValueError(f'{path}: evidence.h/T_eff/K 非法')
    if payload['B'] < 500 and not limited:
        raise ValueError(f'{path}: evidence.B 小于 500 时必须 sample_limited=true'
                         '（进入信号清单前须人工复核）')
    if payload['M_batch'] < 1:
        raise ValueError(f'{path}: evidence.M_batch 必须 >=1')
    if payload['v3_n'] < 0:
        raise ValueError(f'{path}: evidence.v3_n 必须 >=0')
    if payload['K'] != payload['T_eff'] // payload['h']:
        raise ValueError(f'{path}: K 必须等于 floor(T_eff/h)')
    if sum(segments) != payload['K']:
        raise ValueError(f'{path}: K_seg 之和必须等于 K')
    return payload


def _parse_contract_verdict(path: Path | None, first: str, second: str) -> Verdict:
    """解析 18 字段 schema，并把 evidence 映射为既有 Verdict 结构。

    ``unfilled_orders`` 外置形态（三键 + 同目录明细文件）在此按 verdict.md
    所在目录读取明细，核 ``unfilled_orders_count`` 与
    ``unfilled_orders_sha256``；内联形态行为不变。
    """
    fields = contract.parse_verdict_line(first)
    payload = contract.parse_evidence_line(second)
    base_dir = path.parent if path is not None else None
    try:
        contract.validate_evidence(payload, fields, base_dir=base_dir)
    except contract.ContractError as exc:
        raise contract.ContractError(f'{path or "<text>"}: {exc}') from exc
    compat = {}
    for key in EVIDENCE_KEYS:
        if key not in payload:
            raise contract.ContractError(
                f'{path or "<text>"}: 18 字段 evidence 缺兼容键 {key}')
        compat[key] = payload[key]
    compat['sample_limited'] = bool(payload.get('sample_limited', False))
    _parse_evidence('evidence: ' + json.dumps(compat, ensure_ascii=False),
                    path or Path('<text>'))
    dsr = None if fields['DSR'] == contract.NA else float(fields['DSR'])
    v3 = payload.get('v3')
    if v3 is None:
        accepted = payload.get('accepted_list_hash')
        v3 = 'no_control' if accepted in (None, '', 'none') else 'compared'
    return Verdict(
        path=path,
        lineage_id=fields['lineage_id'],
        parent_lineage_id=fields['parent_lineage_id'],
        family_id=fields['family_id'],
        judge_seq=fields['judge_seq'],
        verdict=fields['verdict'],
        dsr=dsr,
        n_trials=fields['n_trials'],
        data_end=fields['data_end'],
        unfreeze=fields['unfreeze'],
        v3=v3,
        evidence=payload,
        state=fields['state'],
        spec_hash=fields['spec_hash'],
        rerun_index=fields['rerun_index'],
    )


def parse_verdict(path: Path) -> Verdict | None:
    """解析 verdict 首行与 evidence 行；历史白名单返回 None。"""
    if path.resolve() in LEGACY_VERDICTS:
        return None
    try:
        with path.open(encoding='utf-8') as handle:
            first = handle.readline().strip().lstrip('\ufeff')
            second = handle.readline().strip()
    except OSError as exc:
        raise ValueError(f'{path}: 读取失败：{exc}') from exc
    return parse_verdict_text(first, second, path)


def parse_verdict_text(first: str, second: str,
                       path: Path | None = None) -> Verdict:
    """按 L3 verdict 唯一 schema 解析首行与 evidence 行（文本入口）。"""
    label = path or '<text>'
    if first.startswith(contract.VERDICT_PREFIX):
        return _parse_contract_verdict(path, first, second)
    if not first.startswith(SCHEMA_PREFIX):
        raise ValueError(f'{label}: 首行不是 lineage schema：{first!r}')
    match = _PATTERN.match(first)
    if match is None:
        raise ValueError(f'{label}: 首行 schema 不合法：{first!r}')
    dsr = float(match['dsr'])
    if not 0.0 <= dsr <= 1.0:
        raise ValueError(f'{label}: DSR 必须在 [0,1]')
    n_trials = int(match['n_trials'])
    if n_trials < 1:
        raise ValueError(f'{label}: n_trials 必须 >=1')
    try:
        date.fromisoformat(match['data_end'])
    except ValueError as exc:
        raise ValueError(f'{label}: data_end 不是合法日期') from exc
    return Verdict(
        path=path,
        lineage_id=match['lineage'],
        parent_lineage_id=match['parent'],
        family_id=match['family'],
        judge_seq=int(match['seq']),
        verdict=match['verdict'],
        dsr=dsr,
        n_trials=n_trials,
        data_end=match['data_end'],
        unfreeze=match['unfreeze'],
        v3=match['v3'],
        evidence=_parse_evidence(second, path or Path('<text>')),
    )


def _iter_paths(root: Path) -> list[Path]:
    return sorted(root.rglob('verdict.md'))


def load_verdicts(root: Path = DEFAULT_DIR) -> tuple[list[Verdict], list[str]]:
    records: list[Verdict] = []
    errors: list[str] = []
    for path in _iter_paths(root):
        try:
            record = parse_verdict(path)
        except ValueError as exc:
            errors.append(str(exc))
            continue
        if record is not None:
            records.append(record)
    return records, errors


def load_families(path: Path = DEFAULT_FAMILIES) -> list[dict]:  # noqa: C901
    payload = json.loads(path.read_text(encoding='utf-8'))
    events = payload.get('events')
    if not isinstance(events, list):
        raise TypeError(f'{path}: events 必须是数组')
    base = {'event', 'lineage_id', 'at'}
    trial_fields = {'family_id', 'n_seq', 'spec_hash', 'batch_key'}
    for row in events:
        if not isinstance(row, dict) or not base.issubset(row):
            raise ValueError(f'{path}: 族表事件缺字段 {sorted(base)}')
        if row['event'] not in FAMILY_EVENTS:
            raise ValueError(f'{path}: 族表 event 非法：{row["event"]}')
        if not isinstance(row['at'], str) or not row['at']:
            raise ValueError(f'{path}: 族表 at 必须非空')
        if row['event'] in ('preregister', 'verdict'):
            if not trial_fields.issubset(row):
                raise ValueError(f'{path}: 族表事件缺字段 {sorted(trial_fields)}')
            if not isinstance(row['n_seq'], int) or row['n_seq'] < 1:
                raise ValueError(f'{path}: 族表 n_seq 必须 >=1')
            if not isinstance(row['batch_key'], str) or not row['batch_key']:
                raise ValueError(f'{path}: 族表 batch_key 必须非空')
        if row['event'] == 'verdict':
            if row.get('judge_seq') not in (1, 2, 3):
                raise ValueError(f'{path}: verdict 事件 judge_seq 非法')
            if row.get('verdict') not in ('pass', 'eliminate', 'suspend'):
                raise ValueError(f'{path}: verdict 事件 verdict 非法')
            if not isinstance(row.get('n_trials'), int) or row['n_trials'] < 1:
                raise ValueError(f'{path}: verdict 事件 n_trials 必须 >=1')
            expected_state = contract.VERDICT_STATE[row['verdict']]
            state = row.get('state')
            if state is None:
                # 历史事件没有 state 字段：按唯一映射在读取时规范化（不写回文件）
                row['state'] = expected_state
            elif state != expected_state:
                raise ValueError(
                    f'{path}: verdict={row["verdict"]} 的 state 必须是 '
                    f'{expected_state}，实际 {state!r}；verdict=pass 不等于已接受 PASS')
        if row['event'] == 'accepted':
            if not isinstance(row.get('seq'), int) or row['seq'] < 1:
                raise ValueError(f'{path}: accepted 事件 seq 必须 >=1')
    return events


def load_accepted(path: Path = DEFAULT_ACCEPTED) -> tuple[list[dict], list[str]]:
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError) as exc:
        return [], [f'{path}: 已接受信号清单不可读：{exc}']
    signals = payload.get('signals')
    if not isinstance(signals, list):
        return [], [f'{path}: signals 必须是数组']
    watermark = payload.get('high_watermark', 0)
    if not isinstance(watermark, int) or isinstance(watermark, bool) or watermark < 0:
        return [], [f'{path}: high_watermark 必须是非负整数']
    if len(signals) != watermark:
        return [], [f'{path}: signals 条数 {len(signals)} != high_watermark '
                    f'{watermark}，清单被清空或缩短']
    required = {'seq', 'lineage_id', 'name', 'signal_definition',
                'holdings_series_path', 'ic_series_path', 'accepted_date'}
    errors = []
    seqs = []
    for index, item in enumerate(signals):
        if not isinstance(item, dict) or not required.issubset(item):
            errors.append(f'{path}: signals[{index}] 缺字段 {sorted(required)}')
            continue
        seqs.append(item['seq'])
    if errors:
        return signals, errors
    if sorted(seqs) != list(range(1, watermark + 1)):
        errors.append(f'{path}: signals.seq 必须是连续 1..{watermark}，实际 {sorted(seqs)}')
    return signals, errors


def _lineage_items(lineage_id: str, records: list[Verdict]) -> list[Verdict]:
    return [record for record in records if record.lineage_id == lineage_id]


def _prereg_events(lineage_id: str, events: list[dict]) -> list[dict]:
    return [row for row in events
            if row['event'] == 'preregister' and row['lineage_id'] == lineage_id]


def _verdict_events(lineage_id: str, events: list[dict],
                    judge_seq: int | None = None) -> list[dict]:
    rows = [row for row in events
            if row['event'] == 'verdict' and row['lineage_id'] == lineage_id]
    if judge_seq is not None:
        rows = [row for row in rows if row['judge_seq'] == judge_seq]
    return rows


def _max_n_seq(events: list[dict], family_id: str | None = None) -> int:
    """族内试验序号：按 ``family_id`` 分别计数，跨族不合并（标准 §2.9）。"""
    return max((row['n_seq'] for row in events
                if 'n_seq' in row
                and (family_id is None or row.get('family_id') == family_id)),
               default=0)


def _short_segment(evidence: dict) -> bool:
    return any(item < 30 for item in evidence['K_seg'])


def _nonstatistical(record: Verdict) -> bool:
    """退回预注册与数据不足不产生统计结论，也不占判决序号。"""
    return (record.verdict == 'none'
            or record.state in contract.NONSTATISTICAL_STATES)


def _manual_reviewed(evidence: dict) -> bool:
    """B<500 的受限证据是否已完成人工复核；旧 schema 无该键视为未复核。"""
    passed = ('未复核', None, '')
    return (evidence.get('manual_review') not in passed
            or evidence.get('review_status') not in passed)


def _validate_pass(record: Verdict, accepted_signals: list[dict],
                   errors: list[str]) -> None:
    if record.dsr is None:
        errors.append(f'{record.lineage_id}: pass 不得 DSR=NA')
        return
    evidence = record.evidence
    p_value = evidence['p_empirical']
    if p_value == contract.NA:
        errors.append(f'{record.lineage_id}: pass 不得 p=NA（p 未产出）')
        return
    if (record.dsr < contract.PASS_DSR or p_value > contract.P_EMPIRICAL_MAX
            or evidence['veto'] != 'none' or evidence['diag_missing'] != 0):
        errors.append(
            f'{record.lineage_id}: pass 不满足 DSR>={contract.PASS_DSR} / '
            f'p<={contract.P_EMPIRICAL_MAX} / veto=none / diag_missing=0')
    if evidence['K'] < contract.K_MIN:
        errors.append(f'{record.lineage_id}: pass 要求 K>={contract.K_MIN}，'
                      f'实际 K={evidence["K"]}')
    if _short_segment(evidence):
        errors.append(f'{record.lineage_id}: pass 要求三段 K_seg 均 '
                      f'>={contract.K_SEG_MIN}，实际 {evidence["K_seg"]}')


def pass_criteria_errors(record: Verdict) -> list[str]:
    """RD-11 pass 判据（DSR/p/K/K_seg + veto/diag）逐项错误，供统一门禁复用。"""
    errors: list[str] = []
    if record.verdict == 'pass':
        _validate_pass(record, [], errors)
    return errors


def _validate_eliminate(record: Verdict, errors: list[str]) -> None:
    if record.dsr is None:
        return
    evidence = record.evidence
    executable = evidence['K'] >= contract.K_MIN and not _short_segment(evidence)
    if not executable or evidence['veto'] != 'none':
        return
    if evidence['p_empirical'] == contract.NA:
        return  # p 未产出不构成「与 p<=0.05 矛盾」
    if (record.dsr >= contract.PASS_DSR
            and evidence['p_empirical'] <= contract.P_EMPIRICAL_MAX):
        errors.append(f'{record.lineage_id}: eliminate 与 DSR/p 证据矛盾')
    elif record.judge_seq == 1 and (
            contract.ELIMINATE_DSR <= record.dsr):
        errors.append(f'{record.lineage_id}: judge_seq=1 在该区间应挂起而非淘汰')


def _validate_suspend(record: Verdict, errors: list[str]) -> None:
    evidence = record.evidence
    if record.unfreeze == 'none':
        errors.append(f'{record.lineage_id}: suspend 必须写非 none 的 unfreeze')
    if record.judge_seq == 2:
        errors.append(f'{record.lineage_id}: judge_seq=2 不得再判 suspend')
    short = evidence['K'] < contract.K_MIN or _short_segment(evidence)
    if short and record.unfreeze != 'extend_K30_judge2':
        errors.append(f'{record.lineage_id}: K/K_seg<30 的挂起必须 extend_K30_judge2')
    if not short and record.unfreeze == 'extend_K30_judge2':
        errors.append(f'{record.lineage_id}: extend_K30_judge2 但 K>=30 且 K_seg>=30')
    if not short and evidence['veto'] == 'none' and (
            record.dsr is not None and record.dsr < contract.ELIMINATE_DSR):
        errors.append(
            f'{record.lineage_id}: DSR<{contract.ELIMINATE_DSR} 应淘汰而非挂起')


def _validate_ledger(record: Verdict, events: list[dict],
                     errors: list[str]) -> None:
    preregs = _prereg_events(record.lineage_id, events)
    if not preregs:
        errors.append(
            f'{record.lineage_id}: family {record.family_id} 未在族表登记'
            f'（{DEFAULT_FAMILIES.name} 缺 preregister 事件）；补登记：'
            '已执行管线用 python tools/l3_lineage_check.py '
            f'--import-preregistration docs/evidence/{record.lineage_id}_'
            f'{record.data_end}/preregistration.json，新定义用 --preregister，'
            f'再执行 --verdict <verdict.md> --judge-seq {record.judge_seq} 追加判决事件')
        return
    prereg = preregs[0]
    if prereg['family_id'] != record.family_id:
        errors.append(f'{record.lineage_id}: 族表 family 与 verdict 不一致')
    if record.spec_hash is not None and record.spec_hash != prereg['spec_hash']:
        errors.append(f'{record.lineage_id}: verdict spec_hash 与族表预注册不一致')
    if record.evidence['batch_key'] != prereg['batch_key']:
        errors.append(f'{record.lineage_id}: evidence.batch_key 与族表不一致')
    batch_key = prereg['batch_key']
    batch_count = sum(1 for row in events
                      if row['event'] == 'preregister'
                      and row['batch_key'] == batch_key)
    if record.evidence['M_batch'] != batch_count:
        errors.append(f'{record.lineage_id}: M_batch={record.evidence["M_batch"]} '
                      f'!= batch {batch_key} 的预注册数 {batch_count}')
    if _nonstatistical(record):
        return
    verdict_rows = _verdict_events(record.lineage_id, events, record.judge_seq)
    if not verdict_rows:
        errors.append(f'{record.lineage_id}: 族表缺 judge_seq={record.judge_seq} 判决事件')
    else:
        # 同一 judge_seq 的重跑只递增 rerun_index（标准 §0.3 第 4/6 条），
        # 族表可能留下多条同序号事件；优先取 rerun_index 一致的那条，缺该键按 1 计。
        matched = [row for row in verdict_rows
                   if int(row.get('rerun_index', 1)) == record.rerun_index]
        expected = (matched[-1] if matched else verdict_rows[-1])['n_trials']
        if record.n_trials != expected:
            errors.append(f'{record.lineage_id}: n_trials={record.n_trials} '
                          f'!= 族表判决事件 {expected}')


def _root_lineage(record: Verdict, by_lineage: dict[str, Verdict],
                  seen: set[str] | None = None) -> str:
    """沿 parent_lineage_id 回溯到 parent=none 的根血脉。"""
    seen = set() if seen is None else seen
    if record.lineage_id in seen:
        return record.lineage_id
    seen.add(record.lineage_id)
    parent = record.parent_lineage_id
    if parent == 'none':
        return record.lineage_id
    parent_record = by_lineage.get(parent)
    if parent_record is None:
        return parent
    return _root_lineage(parent_record, by_lineage, seen)


def validate(records: list[Verdict], errors: list[str] | None = None,  # noqa: C901
             events: list[dict] | None = None,
             accepted_signals: list[dict] | None = None,
             accepted_errors: list[str] | None = None) -> list[str]:
    errors = list(errors or [])
    events = events or []
    accepted_signals = accepted_signals or []
    errors.extend(accepted_errors or [])
    grouped: dict[str, list[Verdict]] = defaultdict(list)
    for record in records:
        grouped[record.lineage_id].append(record)

    all_lineages = set(grouped)
    n_accepted = len(accepted_signals)
    revalidated = {lineage_id for lineage_id, items in grouped.items()
                   if len([item for item in items
                           if not _nonstatistical(item)]) == 2}
    for record in records:
        if record.parent_lineage_id != 'none':
            if record.parent_lineage_id == record.lineage_id:
                errors.append(f'{record.lineage_id}: parent 不得自指')
            elif record.parent_lineage_id not in all_lineages:
                errors.append(f'{record.lineage_id}: parent '
                              f'{record.parent_lineage_id} 不存在')
        if _nonstatistical(record):
            continue
        v3_n = record.evidence['v3_n']
        if record.v3 == 'no_control':
            if v3_n != 0:
                errors.append(f'{record.lineage_id}: v3=no_control 但 v3_n={v3_n}')
            if record.judge_seq == 2:
                errors.append(f'{record.lineage_id}: judge_seq=2 必须重算 V3'
                              '（v3=compared）')
            elif accepted_signals and record.lineage_id not in revalidated:
                errors.append(f'{record.lineage_id}: 引导期 pass 在清单非空后'
                              '必须 judge_seq=2 重算 V3')
        else:
            if not accepted_signals:
                errors.append(f'{record.lineage_id}: 清单为空不得 v3=compared')
            elif v3_n < 1 or v3_n > n_accepted:
                errors.append(f'{record.lineage_id}: v3_n={v3_n} 超出清单条数 '
                              f'{n_accepted}')
            if record.judge_seq == 2 and v3_n != n_accepted:
                errors.append(f'{record.lineage_id}: judge_seq=2 必须对现有清单'
                              f'重算 V3（v3_n={v3_n}，现有 {n_accepted}）')
        if record.verdict == 'pass':
            _validate_pass(record, accepted_signals, errors)
        elif record.verdict == 'eliminate':
            _validate_eliminate(record, errors)
        elif record.verdict == 'suspend':
            _validate_suspend(record, errors)
        elif record.judge_seq == 1 and record.unfreeze != 'none':
            errors.append(f'{record.lineage_id}: judge_seq=1 的 pass/eliminate '
                          'unfreeze 必须 none')

    if not accepted_errors:
        accepted_events = sorted(
            (row for row in events if row['event'] == 'accepted'),
            key=lambda row: row['seq'])
        if len(accepted_events) != len(accepted_signals):
            errors.append(f'清单条数 {len(accepted_signals)} != 族表 accepted 事件 '
                          f'{len(accepted_events)}，禁止清空或缩短')
        else:
            for event, signal in zip(accepted_events, accepted_signals,
                                     strict=False):
                if (event['seq'] != signal['seq']
                        or event['lineage_id'] != signal['lineage_id']):
                    errors.append('已接受清单与族表 accepted 事件不一致'
                                  f'（seq {event["seq"]}）')
                    break

    for lineage_id, items in grouped.items():
        statistical = [item for item in items if not _nonstatistical(item)]
        if len(statistical) == 2 and {item.judge_seq for item in statistical} == {1, 2}:
            _validate_pair(lineage_id, statistical, errors, accepted_signals)

    by_lineage: dict[str, Verdict] = {}
    for record in records:
        by_lineage.setdefault(record.lineage_id, record)
    root_groups: dict[str, list[Verdict]] = defaultdict(list)
    for record in records:
        if _nonstatistical(record):
            continue
        root_groups[_root_lineage(record, by_lineage)].append(record)
    for root, items in root_groups.items():
        if len(items) > MAX_PER_ROOT:
            errors.append(f'{root}: root verdict {len(items)} 条，'
                          f'超过上限 {MAX_PER_ROOT}')
        seqs = [item.judge_seq for item in items]
        if len(set(seqs)) != len(seqs):
            errors.append(f'{root}: judge_seq 重复 {sorted(seqs)}')
        distinct = sorted(set(seqs))
        if distinct != list(range(1, distinct[-1] + 1)):
            errors.append(f'{root}: judge_seq 必须从 1 连续递增，实际 {distinct}')

    for record in records:
        _validate_ledger(record, events, errors)
    return errors


def _validate_pair(lineage_id: str, items: list[Verdict],
                   errors: list[str], accepted_signals: list[dict]) -> None:
    first = next(item for item in items if item.judge_seq == 1)
    second = next(item for item in items if item.judge_seq == 2)
    normal = first.verdict == 'suspend'
    bootstrap = (first.verdict == 'pass' and first.v3 == 'no_control'
                 and bool(accepted_signals))
    if not (normal or bootstrap):
        errors.append(f'{lineage_id}: judge_seq=2 只能接在 suspend 或引导期 pass'
                      '（v3=no_control）之后')
    if bootstrap and second.v3 != 'compared':
        errors.append(f'{lineage_id}: 引导期 pass 重判必须 v3=compared')
    if first.unfreeze != second.unfreeze:
        errors.append(f'{lineage_id}: judge_seq=2 的 unfreeze 与 judge_seq=1 不一致')
    if first.parent_lineage_id != second.parent_lineage_id:
        errors.append(f'{lineage_id}: judge_seq=2 与 judge_seq=1 的 parent 不一致')
    if not normal:
        return
    if second.unfreeze == 'extend_K30_judge2':
        if (second.evidence['K'] < 30 or second.evidence['K'] <= first.evidence['K']
                or min(second.evidence['K_seg']) < 30):
            errors.append(f'{lineage_id}: extend_K30_judge2 要求 K>=30、'
                          '各 K_seg>=30 且 K 严格增加')
    elif second.unfreeze == 'extend_data':
        extended = (second.data_end > first.data_end
                    or second.evidence['K'] > first.evidence['K']
                    or min(second.evidence['K_seg']) > min(first.evidence['K_seg']))
        if not extended:
            errors.append(f'{lineage_id}: extend_data 要求 data_end/K/K_seg 严格增加')


_canonical = contract.canonical_value
canonical_spec_hash = contract.canonical_spec_hash


def _validate_spec(spec: dict, batch_key: str) -> list[str]:  # noqa: C901
    errors = []
    if not isinstance(spec, dict):
        return ['spec 必须是对象']
    missing = sorted(SPEC_REQUIRED - set(spec))
    if missing:
        errors.append(f'spec 缺 14 个定义键：{missing}')
    extra = sorted(HASH_EXCLUDED & set(spec))
    if extra:
        errors.append(f'spec 不得包含 hash 排除字段：{extra}')
    hold = spec.get('hold_period_h')
    if not isinstance(hold, int) or isinstance(hold, bool) or hold < 1:
        errors.append('spec.hold_period_h 必须是 >=1 的整数')
    for key in ('ic_definition', 'stock_universe'):
        if not isinstance(spec.get(key), (dict, str)) or not spec.get(key):
            errors.append(f'spec.{key} 必须是非空对象或字符串')
    errors.extend(_validate_signal_definition(spec.get('signal_definition')))
    direction = spec.get('direction')
    if not isinstance(direction, str) or not direction.strip():
        errors.append('spec.direction 必须是非空字符串')
    v_rule = spec.get('v_rule')
    if not isinstance(v_rule, str) or not v_rule.strip():
        errors.append('spec.v_rule 必须是非空字符串')
    round_trip = spec.get('etf_round_trip_bp')
    if (not isinstance(round_trip, (int, float)) or isinstance(round_trip, bool)
            or round_trip <= 0):
        errors.append('spec.etf_round_trip_bp 必须是 >0 的数值')
    if spec.get('nw_lag_rule') != NW_LAG_RULE:
        errors.append(f'spec.nw_lag_rule 必须是 {NW_LAG_RULE}')
    if spec.get('n_groups') != 10:
        errors.append('spec.n_groups 必须是 10')
    if spec.get('segment_splits') != SEGMENT_SPLITS:
        errors.append('spec.segment_splits 必须是三段固定切分')
    nominal = spec.get('nominal_portfolio')
    errors.extend(_validate_nominal(nominal))
    nominal_name = nominal.get('name') if isinstance(nominal, dict) else None
    errors.extend(_validate_benchmark_definition(
        spec.get('benchmark_definition'), nominal_name))
    errors.extend(_validate_null(spec.get('null_distribution'), batch_key))
    rules = spec.get('exit_rules')
    if not isinstance(rules, dict):
        errors.append('spec.exit_rules 必须是对象')
    else:
        for key, value in EXIT_RULES.items():
            if rules.get(key) != value:
                errors.append(f'spec.exit_rules.{key} 必须是 {value}')
    return errors


def _validate_signal_definition(signal) -> list[str]:  # noqa: C901
    if not isinstance(signal, dict):
        return ['spec.signal_definition 必须是对象']
    errors = []
    missing = sorted(SIGNAL_REQUIRED - set(signal))
    if missing:
        errors.append(f'spec.signal_definition 缺子字段：{missing}')
    fields = signal.get('input_fields')
    if (not isinstance(fields, list) or not fields
            or any(not isinstance(item, str) or not item for item in fields)):
        errors.append('spec.signal_definition.input_fields 必须是非空字段代码列表')
    else:
        if fields != sorted(fields):
            errors.append('spec.signal_definition.input_fields 必须按字典序排序')
        if any(re.search(r'[*?\[\]]', item) for item in fields):
            errors.append('spec.signal_definition.input_fields 不得含通配符')
    lookback = signal.get('lookback')
    if not isinstance(lookback, int) or isinstance(lookback, bool) or lookback < 1:
        errors.append('spec.signal_definition.lookback 必须是 >=1 的整数')
    lag = signal.get('lag')
    if not isinstance(lag, int) or isinstance(lag, bool) or lag < 0:
        errors.append('spec.signal_definition.lag 必须是 >=0 的整数')
    units = [signal[key] for key in ('lookback_unit', 'lag_unit')
             if key in signal]
    if units:
        if any(unit not in ('trade_day', 'bar') for unit in units):
            errors.append('spec.signal_definition 单位必须是 trade_day 或 bar')
        elif len(set(units)) > 1:
            errors.append('spec.signal_definition 回看期与滞后单位不得混用')
    transform = signal.get('transform_params')
    if not isinstance(transform, dict):
        errors.append('spec.signal_definition.transform_params 必须是对象')
        return errors
    transform_missing = sorted(TRANSFORM_REQUIRED - set(transform))
    if transform_missing:
        errors.append(
            f'spec.signal_definition.transform_params 缺字段：{transform_missing}')
    has_pair = ('formula_id' in transform and 'formula_version' in transform)
    digest = transform.get('formula_digest')
    if not has_pair and not (isinstance(digest, str) and digest):
        errors.append('spec.signal_definition.transform_params 必须写 '
                      'formula_id+formula_version 或 formula_digest')
    if transform.get('formula_canonicalizer_version') != FORMULA_CANON_VERSION:
        errors.append('spec.signal_definition.transform_params.'
                      f'formula_canonicalizer_version 必须是 {FORMULA_CANON_VERSION}')
    if transform.get('formula_digest_algorithm') != FORMULA_DIGEST_ALGORITHM:
        errors.append('spec.signal_definition.transform_params.'
                      f'formula_digest_algorithm 必须是 {FORMULA_DIGEST_ALGORITHM}')
    registry = transform.get('formula_registry_version')
    if not isinstance(registry, str) or not registry:
        errors.append('spec.signal_definition.transform_params.'
                      'formula_registry_version 必须非空')
    return errors


def _validate_benchmark_definition(benchmark, nominal_name) -> list[str]:
    if not isinstance(benchmark, dict):
        return ['spec.benchmark_definition 必须是对象']
    errors = []
    missing = sorted(BENCHMARK_REQUIRED - set(benchmark))
    if missing:
        errors.append(f'spec.benchmark_definition 缺子字段：{missing}')
    fixed = BENCHMARK_FIXED.get(nominal_name)
    if fixed is None:
        return errors
    for key, value in fixed.items():
        if benchmark.get(key) != value:
            errors.append(f'spec.benchmark_definition.{key} 必须是 {value}')
    if nominal_name in ('cs_top_decile_long', 'cs_topn_long', 'exclusion'):
        rebalance = benchmark.get('benchmark_rebalance')
        if not isinstance(rebalance, str) or not rebalance:
            errors.append('spec.benchmark_definition.benchmark_rebalance 必须非空')
    return errors


def _validate_nominal(nominal) -> list[str]:
    if not isinstance(nominal, dict):
        return ['spec.nominal_portfolio 必须是对象']
    errors = []
    name = nominal.get('name')
    if name not in ('cs_top_decile_long', 'ts_long_flat',
                    'ts_etf_overlay_multiplier', 'cs_topn_long', 'exclusion'):
        errors.append('spec.nominal_portfolio.name 非法')
    if name == 'exclusion':
        errors.extend(_validate_exclusion(nominal))
    if name == 'cs_topn_long':
        top_n = nominal.get('top_n')
        if not isinstance(top_n, int) or isinstance(top_n, bool) or top_n < 1:
            errors.append('cs_topn_long 必须写死 top_n（>=1 的整数）')
        scheme = nominal.get('weight_scheme')
        if not isinstance(scheme, str) or not scheme.strip():
            errors.append('cs_topn_long 必须写死 weight_scheme')
    if name == 'ts_long_flat':
        if not isinstance(nominal.get('etf_code'), str) or not nominal['etf_code']:
            errors.append('ts_long_flat 必须写死 etf_code')
        bp = nominal.get('etf_round_trip_bp')
        if not isinstance(bp, (int, float)) or isinstance(bp, bool) or bp <= 0:
            errors.append('ts_long_flat 必须写死 etf_round_trip_bp')
    if name == 'ts_etf_overlay_multiplier':
        if not isinstance(nominal.get('etf_code'), str) or not nominal['etf_code']:
            errors.append('ts_etf_overlay_multiplier 必须写死 etf_code')
        bp = nominal.get('etf_round_trip_bp')
        if not isinstance(bp, (int, float)) or isinstance(bp, bool) or bp <= 0:
            errors.append(
                'ts_etf_overlay_multiplier 必须写死 etf_round_trip_bp')
        if nominal.get('multiplier') != 'level_position(level)':
            errors.append('ts_etf_overlay_multiplier.multiplier 必须是 '
                          'level_position(level)')
        if nominal.get('cash_residual') is not True:
            errors.append(
                'ts_etf_overlay_multiplier.cash_residual 必须是 true')
    return errors


def _validate_exclusion(nominal: dict) -> list[str]:
    """同源剔除构造：全底池等权为底，按信号剔最差 ``exclude_pct`` 后等权持有。"""
    errors = []
    pct = nominal.get('exclude_pct')
    if (not isinstance(pct, (int, float)) or isinstance(pct, bool)
            or not 0 < pct < 1):
        errors.append('exclusion 必须写死 exclude_pct（0<p<1 的数值）')
    scheme = nominal.get('weight_scheme')
    if not isinstance(scheme, str) or not scheme.strip():
        errors.append('exclusion 必须写死 weight_scheme')
    field = nominal.get('rank_field')
    if not isinstance(field, str) or not field.strip():
        errors.append('exclusion 必须写死 rank_field（剔除所依信号分值字段）')
    return errors


def _validate_null(null, batch_key: str) -> list[str]:
    if not isinstance(null, dict):
        return ['spec.null_distribution 必须是对象']
    errors = []
    if null.get('method') not in ('block_bootstrap', 'circular_shift'):
        errors.append('spec.null_distribution.method 非法')
    size = null.get('B')
    if not isinstance(size, int) or isinstance(size, bool) or size < 500:
        errors.append('spec.null_distribution.B 必须是 >=500 的整数')
    block = null.get('block_len')
    if not isinstance(block, int) or isinstance(block, bool) or block < 1:
        errors.append('spec.null_distribution.block_len 必须是 >=1 的整数')
    if null.get('batch_key') != batch_key:
        errors.append('spec.null_distribution.batch_key 必须等于顶层 batch_key')
    return errors


def _normalize_full_hash(value: str) -> str:
    if not re.fullmatch(r'[0-9a-fA-F]{64}', value):
        raise ValueError('spec_hash 必须是 64 位十六进制')
    return value.lower()


def _lineage_conflict(lineage_id: str, existing: set[str]) -> bool:
    return any(lineage_id.startswith(item) or item.startswith(lineage_id)
               for item in existing)


def preregister_status(lineage_id: str, records: list[Verdict],
                       events: list[dict]) -> tuple[bool, str]:
    existing = {record.lineage_id for record in records}
    existing |= {row['lineage_id'] for row in events}
    if lineage_id in existing or _lineage_conflict(lineage_id, existing):
        return False, f'lineage {lineage_id} 已存在或前缀碰撞，禁止新建预注册'
    return True, '新 lineage'


def _reopen_bypass(payload: dict) -> bool:
    """淘汰第 7 条重开的唯一放行条件（标准 §6.1 末段）。"""
    return (
        payload.get('upstream_elimination_rule') == 7
        and payload.get('uncomputable_reason') in UNCOMPUTABLE_REASONS
        and payload.get('fix_scope') == 'harness_only'
    )


def _has_spec_hash(events: list[dict], spec_hash: str) -> bool:
    return any(str(row.get('spec_hash', '')).lower() == spec_hash
               for row in events)


def _reopen_lineage_id(spec_hash: str, events: list[dict],
                       length: int) -> str:
    """由根血脉（spec_hash 前 12 位）与重开序号派生新 lineage_id。"""
    root = spec_hash[:12]
    index = 1 + sum(
        1 for row in events
        if row.get('event') == 'preregister'
        and str(row.get('spec_hash', '')).lower() == spec_hash)
    seed = f'{root}|reopen|{index}'
    return hashlib.sha256(seed.encode('utf-8')).hexdigest()[:length]


def verdict_status(lineage_id: str, judge_seq: int, unfreeze: str, v3: str,
                   records: list[Verdict], events: list[dict],
                   accepted_signals: list[dict], evidence: dict,
                   data_end: str) -> tuple[bool, str, int]:
    preregs = _prereg_events(lineage_id, events)
    if not preregs:
        return False, f'lineage {lineage_id} 未预注册', 0
    if judge_seq in (1, 3):
        if _verdict_events(lineage_id, events):
            return False, f'lineage {lineage_id} 已存在判决事件', 0
        label = '新 lineage 首判' if judge_seq == 1 else '重开/新定义首判'
        return True, label, preregs[0]['n_seq']
    items = _lineage_items(lineage_id, records)
    if not items:
        return False, f'lineage {lineage_id} 不存在，不能用 judge_seq=2', 0
    first = [item for item in items if item.judge_seq == 1]
    used = any(item.judge_seq == 2 for item in items)
    if used:
        return False, f'lineage {lineage_id} 重判配额已用尽', 0
    if len(first) != 1:
        return False, f'lineage {lineage_id} 缺 judge_seq=1', 0
    first_record = first[0]
    normal = first_record.verdict == 'suspend'
    bootstrap = (first_record.verdict == 'pass'
                 and first_record.v3 == 'no_control'
                 and bool(accepted_signals))
    if not normal and not bootstrap:
        return False, f'lineage {lineage_id} 不是挂起或引导期 pass，不能重判', 0
    if first_record.unfreeze != unfreeze:
        return False, f'lineage {lineage_id} 的 unfreeze 与 judge_seq=1 不一致', 0
    if bootstrap:
        if v3 != 'compared':
            return False, '引导期 pass 重判必须对现有清单重算 V3（v3=compared）', 0
    elif unfreeze == 'extend_K30_judge2':
        if (evidence['K'] < 30 or evidence['K'] <= first_record.evidence['K']
                or min(evidence['K_seg']) < 30):
            return False, 'extend_K30_judge2 要求 K>=30、各 K_seg>=30 且 K 严格增加', 0
    elif (data_end <= first_record.data_end
          and evidence['K'] <= first_record.evidence['K']
          and min(evidence['K_seg']) <= min(first_record.evidence['K_seg'])):
        return False, 'extend_data 要求 data_end/K/K_seg 严格增加', 0
    expected = _max_n_seq(events, preregs[0]['family_id']) + 1
    return True, f'lineage {lineage_id} 可重判（配额未用尽）', expected


def _append_events(path: Path, new_events: list[dict]) -> None:
    """一次写入多条事件，避免批量补登记出现中间态。"""
    for event in new_events:
        guard_no_evidence_write(path, event)
    payload = json.loads(path.read_text(encoding='utf-8'))
    payload.setdefault('events', []).extend(new_events)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + '\n',
                    encoding='utf-8')


def _append_event(path: Path, event: dict) -> None:
    _append_events(path, [event])


def _base_event(record: Verdict, event: str, n_seq: int, batch_key: str,
                spec_hash: str) -> dict:
    return {
        'event': event,
        'family_id': record.family_id,
        'lineage_id': record.lineage_id,
        'n_seq': n_seq,
        'spec_hash': spec_hash,
        'batch_key': batch_key,
        'at': date.today().isoformat(),
    }


def _verdict_event(record: Verdict, n_trials: int, batch_key: str,
                   spec_hash: str) -> dict:
    """判决事件：``state`` 由 ``contract.VERDICT_STATE`` 唯一映射给出。

    ``verdict=pass`` 只表示统计结论通过，落的 state 是 ``STATISTICAL_PASS``，
    不是已接受的 ``PASS``；写入已接受清单仍只由复核后的 ``accepted`` 事件触发。

    输出层并列写入 ``statistical_pass`` / ``economic_positive`` /
    ``verdict_label``：统计显著与经济有效分开记账，净超额缺失时
    ``economic_positive=None``（不可判），不得用 False 顶替。
    """
    event = _base_event(record, 'verdict', n_trials, batch_key, spec_hash)
    state = contract.VERDICT_STATE[record.verdict]
    event.update({'judge_seq': record.judge_seq,
                  'verdict': record.verdict,
                  'state': state,
                  'n_trials': n_trials})
    event.update(contract.judgement_flags(state,
                                          _summary_net_excess(record)))
    return event


def _summary_net_excess(record: Verdict) -> float | None:
    """从 verdict 同目录 ``verdict_summary_*.json`` 取逐期复利净超额年化值。

    只认已登记的净超额块；目录内没有或字段缺失时返回 ``None``（不可判），
    不用其它口径折算或常数顶替。
    """
    if record.path is None:
        return None
    for path in sorted(Path(record.path).parent.glob('verdict_summary_*.json')):
        try:
            payload = json.loads(path.read_text(encoding='utf-8-sig'))
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(payload, dict):
            continue
        for key in ('cost_16_5bp', 'top_decile_16_5bp'):
            block = payload.get(key)
            if isinstance(block, dict):
                value = block.get('annualized_net_excess')
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    return float(value)
    return None


def main(argv: list[str] | None = None) -> int:  # noqa: C901
    parser = argparse.ArgumentParser(
        prog='python tools/l3_lineage_check.py',
        description='L3 lineage 机械校验与族表登记')
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--check', action='store_true', help='扫描并校验（默认）')
    group.add_argument('--preregister', type=Path, help='待写入预注册 JSON')
    group.add_argument('--import-preregistration', type=Path,
                       help='补登记已执行管线的 preregistration.json')
    group.add_argument('--spec-hash', help='64 位 spec_hash 快速查询')
    group.add_argument('--verdict', type=Path, action='append',
                       help='待写入 verdict 文件（可重复，批量补登记）')
    group.add_argument('--accept-signal', type=Path,
                       help='把首个/新增已接受信号写入清单与族表')
    parser.add_argument('--judge-seq', type=int, choices=(1, 2, 3))
    parser.add_argument('--lineage-len', type=int, choices=(12, 16), default=12)
    parser.add_argument('--dir', type=Path, default=None,
                        help='仅测试夹具：覆盖扫描根')
    parser.add_argument('--families', type=Path, default=DEFAULT_FAMILIES)
    parser.add_argument('--accepted', type=Path, default=DEFAULT_ACCEPTED)
    args = parser.parse_args(argv)

    scan_root = args.dir or DEFAULT_DIR
    records, errors = load_verdicts(scan_root)
    try:
        events = load_families(args.families)
    except (OSError, ValueError, TypeError) as exc:
        print(f'[l3-lineage] 族表错误：{exc}')
        return 1
    accepted_signals, accepted_errors = load_accepted(args.accepted)

    try:
        if args.verdict is not None:
            return _run_verdict(args, records, errors, events,
                                accepted_signals, accepted_errors)
        if args.accept_signal is not None:
            return _run_accept(args, records, errors, events,
                               accepted_signals, accepted_errors)
        if args.preregister is not None:
            return _run_preregister(args, records, errors, events,
                                    accepted_errors)
        if args.import_preregistration is not None:
            return _run_import_preregister(args, records, errors, events,
                                           accepted_errors)
        if args.spec_hash is not None:
            return _run_spec_hash(args, records, errors, events, accepted_errors)
    except ShadowIsolationError as exc:
        print(f'[l3-lineage] {exc}')
        return 2

    errors = validate(records, errors, events, accepted_signals, accepted_errors)
    for message in errors:
        print(f'[l3-lineage] ERROR {message}')
    if errors:
        return 1
    lineages = {record.lineage_id for record in records}
    pending = [row for row in events
               if row['event'] == 'preregister'
               and not _verdict_events(row['lineage_id'], events, 1)]
    print(f'[l3-lineage] OK：{len(records)} 条 verdict，{len(lineages)} 个 lineage，'
          f'{len(events)} 条族表事件（未出首判 {len(pending)}）')
    return 0


def _run_verdict(args, records: list[Verdict], errors: list[str],
                 events: list[dict], accepted_signals: list[dict],
                 accepted_errors: list[str]) -> int:
    if args.judge_seq is None:
        print('[l3-lineage] 使用 --verdict 时必须给 --judge-seq 1 或 2')
        return 1
    candidates: list[Verdict] = []
    for path in args.verdict:
        try:
            candidate = parse_verdict(path)
        except contract.ContractError as exc:
            print(f'[l3-lineage] {exc}')
            return 2
        except (OSError, ValueError) as exc:
            print(f'[l3-lineage] {exc}')
            return 1
        if candidate is None or candidate.judge_seq != args.judge_seq:
            print(f'[l3-lineage] --judge-seq 与文件首行不一致：{path}')
            return 1
        if candidate.verdict == 'none':
            print('[l3-lineage] 非统计结论（退回/数据不足）不写族表判决事件，'
                  '由 S7 状态机接管')
            return 2
        candidates.append(candidate)
    paths = {candidate.path.resolve() for candidate in candidates
             if candidate.path is not None}
    existing = [r for r in records
                if r.path is None or r.path.resolve() not in paths]
    pendings: list[dict] = []
    allowed_all = True
    for candidate in candidates:
        allowed, reason, expected = verdict_status(
            candidate.lineage_id, candidate.judge_seq, candidate.unfreeze,
            candidate.v3, existing, events + pendings, accepted_signals,
            candidate.evidence, candidate.data_end)
        if allowed and candidate.n_trials != expected:
            allowed = False
            reason = f'n_trials={candidate.n_trials} 应为 {expected}（重判计入 N）'
        preregs = _prereg_events(candidate.lineage_id, events)
        allowed_all = allowed_all and allowed
        print(f'[l3-lineage] verdict lineage={candidate.lineage_id} '
              f'judge_seq={candidate.judge_seq} '
              f'{"允许" if allowed else "拒绝"}：{reason}')
        if not (allowed and preregs):
            continue
        pending = _verdict_event(candidate, expected,
                                 preregs[0]['batch_key'], preregs[0]['spec_hash'])
        pendings.append(pending)
    validation_errors = validate(
        existing + candidates, errors, events + pendings,
        accepted_signals, accepted_errors)
    for message in validation_errors:
        print(f'[l3-lineage] ERROR {message}')
    if not allowed_all:
        return 2
    if validation_errors:
        return 1
    _append_events(args.families, pendings)
    for pending in pendings:
        print(f'[l3-lineage] 已登记判决事件 n_seq={pending["n_seq"]}')
    return 0


def _run_accept(args, records: list[Verdict], errors: list[str],
                events: list[dict], accepted_signals: list[dict],
                accepted_errors: list[str]) -> int:
    if accepted_errors:
        for message in accepted_errors:
            print(f'[l3-lineage] ERROR {message}')
        return 1
    try:
        signal = json.loads(args.accept_signal.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError) as exc:
        print(f'[l3-lineage] 已接受信号读取失败：{exc}')
        return 1
    required = {'lineage_id', 'name', 'signal_definition',
                'holdings_series_path', 'ic_series_path', 'accepted_date'}
    if not isinstance(signal, dict) or not required.issubset(signal):
        print(f'[l3-lineage] 已接受信号缺字段：{sorted(required)}')
        return 1
    lineage_id = signal['lineage_id']
    preregs = _prereg_events(lineage_id, events)
    if not preregs:
        print(f'[l3-lineage] lineage {lineage_id} 未在族表预注册，不能接受')
        return 1
    record = next((item for item in records
                   if item.lineage_id == lineage_id and item.judge_seq == 1), None)
    if (record is not None and int(record.evidence.get('B') or 0) < 500
            and not _manual_reviewed(record.evidence)):
        print(f'[l3-lineage] lineage {lineage_id} 零分布 B<500（样本受限），'
              '进入信号清单前必须完成人工复核')
        return 2
    if any(item['lineage_id'] == lineage_id for item in accepted_signals):
        print(f'[l3-lineage] lineage {lineage_id} 已在清单，清单只增不减')
        return 2
    seq = len(accepted_signals) + 1
    signal = {**signal, 'seq': seq}
    payload = json.loads(args.accepted.read_text(encoding='utf-8'))
    payload.setdefault('signals', []).append(signal)
    payload['high_watermark'] = seq
    args.accepted.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + '\n',
        encoding='utf-8')
    event = {
        'event': 'accepted',
        'family_id': preregs[0]['family_id'],
        'lineage_id': lineage_id,
        'seq': seq,
        'at': date.today().isoformat(),
    }
    _append_event(args.families, event)
    print(f'[l3-lineage] 已接受信号 lineage={lineage_id} seq={seq}')
    return 0


def _run_preregister(args, records: list[Verdict], errors: list[str],
                     events: list[dict], accepted_errors: list[str]) -> int:
    try:
        payload = json.loads(args.preregister.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError) as exc:
        print(f'[l3-lineage] 预注册读取失败：{exc}')
        return 1
    missing = sorted(TOP_LEVEL_REQUIRED - set(payload))
    if missing:
        print(f'[l3-lineage] 预注册缺字段：{missing}')
        return 1
    family_id = payload['family_id']
    spec = payload['spec']
    batch_key = payload['batch_key']
    spec_errors = _validate_spec(spec, batch_key)
    if spec_errors:
        for message in spec_errors:
            print(f'[l3-lineage] ERROR {message}')
        return 1
    try:
        declared = _normalize_full_hash(payload['spec_hash'])
        computed = canonical_spec_hash(spec)
    except (ValueError, TypeError) as exc:
        print(f'[l3-lineage] 预注册校验失败：{exc}')
        return 1
    if declared != computed:
        print(f'[l3-lineage] spec_hash 重算不一致：声明 {declared}，重算 {computed}')
        return 1
    duplicate = _has_spec_hash(events, computed)
    if duplicate and not _reopen_bypass(payload):
        print(f'[l3-lineage] spec_hash 重复，退出码 2 拒绝：{computed}'
              '（仅淘汰第 7 条重开可放行）')
        return 2
    lineage_id = (_reopen_lineage_id(computed, events, args.lineage_len)
                  if duplicate else computed[:args.lineage_len])
    allowed, reason = preregister_status(lineage_id, records, events)
    for message in errors:
        print(f'[l3-lineage] ERROR {message}')
    for message in accepted_errors:
        print(f'[l3-lineage] ERROR {message}')
    print(f'[l3-lineage] preregister family={family_id} lineage={lineage_id} '
          f'{"允许" if allowed else "拒绝"}：{reason}')
    if not allowed:
        return 2
    if errors:
        return 1
    n_seq = _max_n_seq(events, family_id) + 1
    event = {
        'event': 'preregister',
        'family_id': family_id,
        'lineage_id': lineage_id,
        'n_seq': n_seq,
        'spec_hash': computed,
        'batch_key': batch_key,
        'at': date.today().isoformat(),
    }
    _append_event(args.families, event)
    print(f'[l3-lineage] 已登记预注册 n_seq={n_seq}')
    return 0


def _run_import_preregister(args, records: list[Verdict], errors: list[str],
                            events: list[dict],
                            accepted_errors: list[str]) -> int:
    """补登记已执行管线的预注册：校验 14 键与 canonical hash 后追加事件。"""
    source = args.import_preregistration
    try:
        payload = json.loads(source.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError) as exc:
        print(f'[l3-lineage] 预注册读取失败：{exc}')
        return 1
    try:
        payload = contract.validate_preregistration(payload)
    except contract.ContractError as exc:
        print(f'[l3-lineage] {exc}')
        return 1
    family_id = payload['family_id']
    batch_key = payload['batch_key']
    spec_hash = payload['spec_hash']
    if not isinstance(batch_key, str) or not batch_key.strip():
        print('[l3-lineage] 预注册 batch_key 必须非空')
        return 1
    if _has_spec_hash(events, spec_hash):
        print(f'[l3-lineage] spec_hash 已登记，退出码 2 拒绝：{spec_hash}')
        return 2
    lineage_id = spec_hash[:args.lineage_len]
    occupied = ({row['lineage_id'] for row in events}
                | {record.lineage_id for record in records})
    occupied.discard(lineage_id)
    if _lineage_conflict(lineage_id, occupied):
        print(f'[l3-lineage] lineage {lineage_id} 与既有血脉前缀碰撞，拒绝')
        return 2
    for message in errors:
        print(f'[l3-lineage] ERROR {message}')
    for message in accepted_errors:
        print(f'[l3-lineage] ERROR {message}')
    if errors:
        return 1
    n_seq = _max_n_seq(events, family_id) + 1
    event = {
        'event': 'preregister',
        'family_id': family_id,
        'lineage_id': lineage_id,
        'n_seq': n_seq,
        'spec_hash': spec_hash,
        'batch_key': batch_key,
        'at': date.today().isoformat(),
        'source': source.as_posix(),
    }
    _append_event(args.families, event)
    print(f'[l3-lineage] 已补登记预注册 family={family_id} '
          f'lineage={lineage_id} n_seq={n_seq}')
    return 0


def _run_spec_hash(args, records: list[Verdict], errors: list[str],
                   events: list[dict], accepted_errors: list[str]) -> int:
    try:
        spec_hash = _normalize_full_hash(args.spec_hash)
    except ValueError as exc:
        print(f'[l3-lineage] {exc}')
        return 1
    lineage_id = spec_hash[:args.lineage_len]
    allowed, reason = preregister_status(lineage_id, records, events)
    for message in errors:
        print(f'[l3-lineage] ERROR {message}')
    for message in accepted_errors:
        print(f'[l3-lineage] ERROR {message}')
    print(f'[l3-lineage] spec_hash lineage={lineage_id} '
          f'{"允许" if allowed else "拒绝"}：{reason}')
    if not allowed:
        return 2
    return 1 if errors else 0


if __name__ == '__main__':
    sys.exit(main())
