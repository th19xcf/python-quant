#!/usr/bin/env python3
"""L3 lineage 机械校验（只读）。

首行 schema::

    lineage_id=<12或16hex> parent_lineage_id=<12或16hex|none> family_id=<token>
    judge_seq=<1|2> verdict=<pass|eliminate|suspend> DSR=<0..1> n_trials=<>=1>
    data_end=<YYYY-MM-DD> unfreeze=<none|extend_K30_judge2|extend_data>

第二行固定为 evidence JSON::

    evidence: {"K":int,"T_eff":int,"p_empirical":float,"M_batch":int,
               "veto":"none|V1|V2|V3|uncomputable","diag_missing":int,"nw_lag":int}

规则：
- 同一 ``lineage_id`` 的 verdict 上限 2 条，``judge_seq`` 仅 1/2 且不得重复；
- ``judge_seq=2`` 必须跟在 ``judge_seq=1 suspend`` 之后，``unfreeze`` 与 1 相等，
  且 evidence 的 ``data_end`` 严格更大或 ``K`` 严格增加；
- ``--preregister`` 要求 canonical hash 重算一致，对任何已存在 lineage 一律拒绝；
- 重判配额只由 ``--verdict --judge-seq 2`` 放行，且要求当前为挂起、配额未用尽；
- 族表 ``config/l3_families.json`` 校验 ``n_trials``；``n_trials`` 必须等于该 family 的试验条数。

调用时机：写预注册前 ``--preregister``；追加 verdict 前 ``--verdict --judge-seq`` 与 ``--check``；
每日兜底由 ``tools/ops_daily_chain.py`` 的 ``l3_lineage`` 步骤执行 ``--check``。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import sys
from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DIR = ROOT / 'docs' / 'evidence'
DEFAULT_FAMILIES = ROOT / 'config' / 'l3_families.json'
DEFAULT_ACCEPTED = ROOT / 'config' / 'accepted_signals.json'
HISTORICAL_WHITELIST = (ROOT / 'docs' / 'evidence' /
                        'L3_单信号检验_20261130' / 'verdict.md').resolve()
MAX_PER_LINEAGE = 2
SCHEMA_PREFIX = 'lineage_id='
EVIDENCE_PREFIX = 'evidence:'
_HEX = r'(?:[0-9a-f]{12}|[0-9a-f]{16})'
_FIELD_VALUE = r'[A-Za-z0-9_.:-]+'
_PATTERN = re.compile(
    rf'^lineage_id=(?P<lineage>{_HEX})'
    rf'\s+parent_lineage_id=(?P<parent>{_HEX}|none)'
    rf'\s+family_id=(?P<family>{_FIELD_VALUE})'
    rf'\s+judge_seq=(?P<seq>[12])'
    rf'\s+verdict=(?P<verdict>pass|eliminate|suspend)'
    rf'\s+DSR=(?P<dsr>[0-9]+(?:\.[0-9]+)?)'
    rf'\s+n_trials=(?P<n_trials>[0-9]+)'
    rf'\s+data_end=(?P<data_end>\d{{4}}-\d{{2}}-\d{{2}})'
    rf'\s+unfreeze=(?P<unfreeze>none|extend_K30_judge2|extend_data)\s*$'
)
EVIDENCE_KEYS = {'K', 'T_eff', 'p_empirical', 'M_batch', 'veto',
                 'diag_missing', 'nw_lag'}
VETOES = {'none', 'V1', 'V2', 'V3', 'uncomputable'}
TRIAL_STATUSES = {'preregistered', 'running', 'passed', 'eliminated',
                  'suspended', 'failed', 'abandoned'}


@dataclass(frozen=True)
class Verdict:
    path: Path | None
    lineage_id: str
    parent_lineage_id: str
    family_id: str
    judge_seq: int
    verdict: str
    dsr: float
    n_trials: int
    data_end: str
    unfreeze: str
    evidence: dict


def _parse_evidence(line: str, path: Path) -> dict:
    if not line.startswith(EVIDENCE_PREFIX):
        raise ValueError(f'{path}: 第二行必须是 evidence JSON')
    try:
        payload = json.loads(line[len(EVIDENCE_PREFIX):].strip())
    except json.JSONDecodeError as exc:
        raise ValueError(f'{path}: evidence JSON 非法：{exc}') from exc
    if not isinstance(payload, dict) or set(payload) != EVIDENCE_KEYS:
        raise ValueError(f'{path}: evidence 字段必须恰为 {sorted(EVIDENCE_KEYS)}')
    for key in ('K', 'T_eff', 'M_batch', 'diag_missing', 'nw_lag'):
        if not isinstance(payload[key], int) or isinstance(payload[key], bool):
            raise TypeError(f'{path}: evidence.{key} 必须是整数')
    if not isinstance(payload['p_empirical'], (int, float)):
        raise TypeError(f'{path}: evidence.p_empirical 必须是数值')
    if payload['veto'] not in VETOES:
        raise ValueError(f'{path}: evidence.veto 非法')
    if not 0.0 <= float(payload['p_empirical']) <= 1.0:
        raise ValueError(f'{path}: evidence.p_empirical 必须在 [0,1]')
    if payload['K'] < 0 or payload['T_eff'] < 0 or payload['M_batch'] < 1:
        raise ValueError(f'{path}: evidence 计数非法')
    return payload


def parse_verdict(path: Path, *, strict: bool = True) -> Verdict | None:
    """解析 verdict 首行与 evidence 行；历史白名单返回 None。"""
    if path.resolve() == HISTORICAL_WHITELIST and strict:
        return None
    try:
        with path.open(encoding='utf-8') as handle:
            first = handle.readline().strip().lstrip('\ufeff')
            second = handle.readline().strip()
    except OSError as exc:
        if strict:
            raise ValueError(f'{path}: 读取失败：{exc}') from exc
        return None
    if not first.startswith(SCHEMA_PREFIX):
        if strict:
            raise ValueError(f'{path}: 首行不是 lineage schema：{first!r}')
        return None
    match = _PATTERN.match(first)
    if match is None:
        raise ValueError(f'{path}: 首行 schema 不合法：{first!r}')
    dsr = float(match['dsr'])
    if not 0.0 <= dsr <= 1.0:
        raise ValueError(f'{path}: DSR 必须在 [0,1]')
    n_trials = int(match['n_trials'])
    if n_trials < 1:
        raise ValueError(f'{path}: n_trials 必须 >=1')
    try:
        date.fromisoformat(match['data_end'])
    except ValueError as exc:
        raise ValueError(f'{path}: data_end 不是合法日期') from exc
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
        evidence=_parse_evidence(second, path),
    )


def _iter_paths(root: Path, explicit: bool) -> list[Path]:
    if explicit:
        return sorted(root.rglob('verdict.md'))
    return sorted(root.glob('L3_*/verdict.md'))


def load_verdicts(root: Path = DEFAULT_DIR, *,
                  explicit: bool = False) -> tuple[list[Verdict], list[str]]:
    records: list[Verdict] = []
    errors: list[str] = []
    for path in _iter_paths(root, explicit):
        try:
            record = parse_verdict(path, strict=True)
        except ValueError as exc:
            errors.append(str(exc))
            continue
        if record is not None:
            records.append(record)
    return records, errors


def load_families(path: Path = DEFAULT_FAMILIES) -> list[dict]:
    payload = json.loads(path.read_text(encoding='utf-8'))
    trials = payload.get('trials')
    if not isinstance(trials, list):
        raise TypeError(f'{path}: trials 必须是数组')
    for row in trials:
        required = {'family_id', 'lineage_id', 'n_seq', 'spec_hash',
                    'prereg_at', 'status'}
        if not isinstance(row, dict) or not required.issubset(row):
            raise ValueError(f'{path}: 族表行缺字段 {sorted(required)}')
        if row['status'] not in TRIAL_STATUSES:
            raise ValueError(f'{path}: 族表 status 非法：{row["status"]}')
        if not isinstance(row['n_seq'], int) or row['n_seq'] < 1:
            raise ValueError(f'{path}: 族表 n_seq 必须 >=1')
    return trials


def validate_accepted(path: Path = DEFAULT_ACCEPTED) -> list[str]:
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError) as exc:
        return [f'{path}: 已接受信号清单不可读：{exc}']
    signals = payload.get('signals')
    if not isinstance(signals, list):
        return [f'{path}: signals 必须是数组']
    required = {'lineage_id', 'name', 'signal_definition',
                'holdings_series_path', 'ic_series_path', 'accepted_date'}
    errors = []
    for index, item in enumerate(signals):
        if not isinstance(item, dict) or not required.issubset(item):
            errors.append(f'{path}: signals[{index}] 缺字段 {sorted(required)}')
    return errors


def _lineage_items(lineage_id: str, records: list[Verdict]) -> list[Verdict]:
    return [record for record in records if record.lineage_id == lineage_id]


def validate(records: list[Verdict], errors: list[str] | None = None,  # noqa: C901
             families: list[dict] | None = None) -> list[str]:
    errors = list(errors or [])
    families = families or []
    grouped: dict[str, list[Verdict]] = defaultdict(list)
    for record in records:
        grouped[record.lineage_id].append(record)

    all_lineages = set(grouped)
    for record in records:
        if record.parent_lineage_id != 'none':
            if record.parent_lineage_id == record.lineage_id:
                errors.append(f'{record.lineage_id}: parent 不得自指')
            elif record.parent_lineage_id not in all_lineages:
                errors.append(f'{record.lineage_id}: parent {record.parent_lineage_id} 不存在')
        if record.verdict == 'pass':
            if (record.dsr < 0.85 or record.evidence['p_empirical'] > 0.05
                    or record.evidence['veto'] != 'none'
                    or record.evidence['diag_missing'] != 0):
                errors.append(f'{record.lineage_id}: pass 不满足 DSR>=0.85 或 p<=0.05 或 veto=diag=0')
        if record.verdict == 'eliminate' and record.evidence['veto'] == 'none' \
                and record.dsr >= 0.85 and record.evidence['p_empirical'] <= 0.05 \
                and record.judge_seq == 1:
            errors.append(f'{record.lineage_id}: eliminate 与 DSR/p 证据矛盾')
        if record.verdict == 'suspend':
            if record.unfreeze == 'none':
                errors.append(f'{record.lineage_id}: suspend 必须写非 none 的 unfreeze')
            if record.judge_seq == 2:
                errors.append(f'{record.lineage_id}: judge_seq=2 不得再判 suspend')
            if record.unfreeze == 'extend_K30_judge2' and record.evidence['K'] >= 30:
                errors.append(f'{record.lineage_id}: extend_K30_judge2 但 K>=30')
        elif record.judge_seq == 1 and record.unfreeze != 'none':
            errors.append(f'{record.lineage_id}: judge_seq=1 的 pass/eliminate unfreeze 必须 none')

    for lineage_id, items in grouped.items():
        if len(items) > MAX_PER_LINEAGE:
            errors.append(f'{lineage_id}: verdict {len(items)} 条，超过上限 {MAX_PER_LINEAGE}')
        seqs = [item.judge_seq for item in items]
        if len(set(seqs)) != len(seqs):
            errors.append(f'{lineage_id}: judge_seq 重复 {sorted(seqs)}')
        if 2 in seqs and 1 not in seqs:
            errors.append(f'{lineage_id}: 有 judge_seq=2 但缺 judge_seq=1')
        if len(items) == 2 and set(seqs) == {1, 2}:
            first = next(item for item in items if item.judge_seq == 1)
            second = next(item for item in items if item.judge_seq == 2)
            if first.verdict != 'suspend':
                errors.append(f'{lineage_id}: judge_seq=2 只能接在 judge_seq=1 suspend 之后')
            if first.unfreeze != second.unfreeze:
                errors.append(f'{lineage_id}: judge_seq=2 的 unfreeze 与 judge_seq=1 不一致')
            if first.parent_lineage_id != second.parent_lineage_id:
                errors.append(f'{lineage_id}: judge_seq=2 与 judge_seq=1 的 parent 不一致')
            if second.unfreeze == 'extend_K30_judge2':
                if second.evidence['K'] < 30 or second.evidence['K'] <= first.evidence['K']:
                    errors.append(f'{lineage_id}: extend_K30_judge2 要求 K>=30 且严格增加')
            elif second.unfreeze == 'extend_data':
                if (second.data_end <= first.data_end
                        and second.evidence['K'] <= first.evidence['K']):
                    errors.append(f'{lineage_id}: extend_data 要求 data_end 或 K 严格增加')

    for record in records:
        rows = [row for row in families if row['family_id'] == record.family_id]
        if not rows:
            errors.append(f'{record.lineage_id}: family {record.family_id} 不在族表')
        else:
            if record.n_trials != len(rows):
                errors.append(
                    f'{record.lineage_id}: n_trials={record.n_trials} '
                    f'!= family {record.family_id} 条数 {len(rows)}')
            if record.lineage_id not in {row['lineage_id'] for row in rows}:
                errors.append(f'{record.lineage_id}: 不在 family {record.family_id} 的族表')
    return errors


def _canonical(value):
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError('spec 含非有限浮点')
        return format(value, '.12g')
    if isinstance(value, dict):
        return {str(key): _canonical(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_canonical(item) for item in value]
    if isinstance(value, (str, int, bool)) or value is None:
        return value
    raise ValueError(f'spec 含不支持的类型：{type(value).__name__}')


def canonical_spec_hash(spec: dict) -> str:
    canonical = json.dumps(_canonical(spec), sort_keys=True,
                           separators=(',', ':'), ensure_ascii=False)
    return hashlib.sha256(canonical.encode('utf-8')).hexdigest()


def preregister_status(lineage_id: str, records: list[Verdict],
                       families: list[dict]) -> tuple[bool, str]:
    existing = {record.lineage_id for record in records}
    existing |= {row['lineage_id'] for row in families}
    if lineage_id in existing:
        return False, f'lineage {lineage_id} 已存在，禁止新建预注册'
    if any(item.startswith(lineage_id) for item in existing):
        return False, f'lineage {lineage_id} 与已有 16 位 lineage 前缀碰撞，请用 --lineage-len 16'
    return True, '新 lineage'


def verdict_status(lineage_id: str, judge_seq: int, unfreeze: str,
                   records: list[Verdict], evidence: dict,
                   data_end: str) -> tuple[bool, str]:
    items = _lineage_items(lineage_id, records)
    if judge_seq == 1:
        if items:
            return False, f'lineage {lineage_id} 已存在，judge_seq=1 不得重复写入'
        return True, '新 lineage 首判'
    if not items:
        return False, f'lineage {lineage_id} 不存在，不能用 judge_seq=2'
    first = [item for item in items if item.judge_seq == 1]
    used = any(item.judge_seq == 2 for item in items)
    if used:
        return False, f'lineage {lineage_id} 重判配额已用尽'
    if len(first) != 1 or first[0].verdict != 'suspend':
        return False, f'lineage {lineage_id} 当前不是挂起状态，不能重判'
    if first[0].unfreeze != unfreeze:
        return False, f'lineage {lineage_id} 的 unfreeze 与 judge_seq=1 不一致'
    if unfreeze == 'extend_K30_judge2':
        if evidence['K'] < 30 or evidence['K'] <= first[0].evidence['K']:
            return False, 'extend_K30_judge2 要求 K>=30 且严格增加'
    elif unfreeze == 'extend_data':
        if data_end <= first[0].data_end and evidence['K'] <= first[0].evidence['K']:
            return False, 'extend_data 要求 data_end 或 K 严格增加'
    return True, f'lineage {lineage_id} 挂起且重判配额未用尽'


def _normalize_full_hash(value: str) -> str:
    if not re.fullmatch(r'[0-9a-fA-F]{64}', value):
        raise ValueError('spec_hash 必须是 64 位十六进制')
    return value.lower()


def main(argv: list[str] | None = None) -> int:  # noqa: C901
    parser = argparse.ArgumentParser(
        prog='python tools/l3_lineage_check.py',
        description='L3 lineage 机械校验（只读）')
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--check', action='store_true', help='扫描并校验（默认）')
    group.add_argument('--preregister', type=Path, help='待写入预注册 JSON')
    group.add_argument('--spec-hash', help='64 位 spec_hash 快速查询')
    group.add_argument('--verdict', type=Path, help='待写入 verdict 文件')
    parser.add_argument('--judge-seq', type=int, choices=(1, 2))
    parser.add_argument('--lineage-len', type=int, choices=(12, 16), default=12)
    parser.add_argument('--dir', type=Path, default=None)
    parser.add_argument('--families', type=Path, default=DEFAULT_FAMILIES)
    parser.add_argument('--accepted', type=Path, default=DEFAULT_ACCEPTED)
    args = parser.parse_args(argv)

    scan_root = args.dir or DEFAULT_DIR
    records, errors = load_verdicts(scan_root, explicit=args.dir is not None)
    try:
        families = load_families(args.families)
    except (OSError, ValueError) as exc:
        print(f'[l3-lineage] 族表错误：{exc}')
        return 1
    accepted_errors = validate_accepted(args.accepted)
    errors = validate(records, accepted_errors, families)

    if args.verdict is not None:
        if args.judge_seq is None:
            print('[l3-lineage] 使用 --verdict 时必须给 --judge-seq 1 或 2')
            return 1
        try:
            candidate = parse_verdict(args.verdict, strict=True)
        except (OSError, ValueError) as exc:
            print(f'[l3-lineage] {exc}')
            return 1
        if candidate is None or candidate.judge_seq != args.judge_seq:
            print('[l3-lineage] --judge-seq 与文件首行不一致')
            return 1
        existing = [r for r in records if r.path != candidate.path]
        allowed, reason = verdict_status(
            candidate.lineage_id, candidate.judge_seq, candidate.unfreeze,
            existing, candidate.evidence, candidate.data_end)
        errors = validate(existing + [candidate], accepted_errors, families)
        for message in errors:
            print(f'[l3-lineage] ERROR {message}')
        print(f'[l3-lineage] verdict lineage={candidate.lineage_id} '
              f'judge_seq={candidate.judge_seq} '
              f'{"允许" if allowed else "拒绝"}：{reason}')
        if not allowed:
            return 2
        return 1 if errors else 0

    if args.preregister is not None:
        try:
            payload = json.loads(args.preregister.read_text(encoding='utf-8'))
            family_id = payload['family_id']
            spec = payload['spec']
            declared = _normalize_full_hash(payload['spec_hash'])
            computed = canonical_spec_hash(spec)
        except (OSError, KeyError, ValueError, json.JSONDecodeError) as exc:
            print(f'[l3-lineage] 预注册读取/校验失败：{exc}')
            return 1
        if declared != computed:
            print(f'[l3-lineage] spec_hash 重算不一致：声明 {declared}，重算 {computed}')
            return 1
        lineage_id = computed[:args.lineage_len]
        allowed, reason = preregister_status(lineage_id, records, families)
        rows = [row for row in families if row['family_id'] == family_id]
        for message in errors:
            print(f'[l3-lineage] ERROR {message}')
        print(f'[l3-lineage] preregister family={family_id} '
              f'lineage={lineage_id} 预期 n_seq={len(rows) + 1} '
              f'{"允许" if allowed else "拒绝"}：{reason}')
        if not allowed:
            return 2
        return 1 if errors else 0

    if args.spec_hash is not None:
        try:
            spec_hash = _normalize_full_hash(args.spec_hash)
        except ValueError as exc:
            print(f'[l3-lineage] {exc}')
            return 1
        lineage_id = spec_hash[:args.lineage_len]
        allowed, reason = preregister_status(lineage_id, records, families)
        for message in errors:
            print(f'[l3-lineage] ERROR {message}')
        print(f'[l3-lineage] spec_hash lineage={lineage_id} '
              f'{"允许" if allowed else "拒绝"}：{reason}')
        if not allowed:
            return 2
        return 1 if errors else 0

    for message in errors:
        print(f'[l3-lineage] ERROR {message}')
    if errors:
        return 1
    lineages = {record.lineage_id for record in records}
    pending = [row for row in families
               if row['status'] in ('preregistered', 'running')]
    print(f'[l3-lineage] OK：{len(records)} 条 verdict，{len(lineages)} 个 lineage，'
          f'{len(families)} 条族表记录（未出 verdict {len(pending)}）')
    return 0


if __name__ == '__main__':
    sys.exit(main())
