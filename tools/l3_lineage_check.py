#!/usr/bin/env python3
"""L3 lineage 机械校验（只读）。

校验 ``docs/evidence/**/verdict.md`` 首行的固定 schema：

``lineage_id=<12hex> parent_lineage_id=<12hex|none> judge_seq=<1|2> verdict=<pass|eliminate|suspend> DSR=<float> n_trials=<int>``

规则：
- 同一 ``lineage_id`` 的 verdict 上限 2 条，``judge_seq`` 只允许 1/2 且不得重复；
- 新建预注册的 ``spec_hash`` 前 12 位若撞任一已淘汰（或已通过）lineage，退出码 2 拒绝写入；
- 唯一放行是「挂起且重判配额未用尽」（仅有 ``judge_seq=1 suspend``、无 ``judge_seq=2``）。

调用时机：
- 写新预注册前：``--preregister <spec.json>`` 或 ``--spec-hash <hex>``；
- 追加 verdict 前：``--check``；
- 每日兜底：``tools/ops_daily_chain.py`` 的 ``l3_lineage`` 步骤（``--check``）。

用法::

    python tools/l3_lineage_check.py --check
    python tools/l3_lineage_check.py --preregister work/l3_spec.json
    python tools/l3_lineage_check.py --spec-hash <spec_hash>
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DIR = ROOT / 'docs' / 'evidence'
MAX_PER_LINEAGE = 2
SCHEMA_PREFIX = 'lineage_id='
_HEX12 = r'[0-9a-f]{12}'
_PATTERN = re.compile(
    rf'^lineage_id=(?P<lineage>{_HEX12})'
    rf'\s+parent_lineage_id=(?P<parent>{_HEX12}|none)'
    rf'\s+judge_seq=(?P<seq>[12])'
    rf'\s+verdict=(?P<verdict>pass|eliminate|suspend)'
    rf'\s+DSR=(?P<dsr>[0-9]+(?:\.[0-9]+)?)'
    rf'\s+n_trials=(?P<n_trials>[0-9]+)\s*$'
)


@dataclass(frozen=True)
class Verdict:
    path: Path
    lineage_id: str
    parent_lineage_id: str
    judge_seq: int
    verdict: str
    dsr: float
    n_trials: int


def parse_verdict(path: Path) -> Verdict | None:
    """解析 verdict 首行；非新 schema（历史档案）返回 None，格式错误抛 ValueError。"""
    try:
        with path.open(encoding='utf-8') as handle:
            first = handle.readline().strip().lstrip('\ufeff')
    except OSError:
        return None
    if not first.startswith(SCHEMA_PREFIX):
        return None
    match = _PATTERN.match(first)
    if match is None:
        raise ValueError(f'{path}: 首行 schema 不合法：{first!r}')
    return Verdict(
        path=path,
        lineage_id=match['lineage'],
        parent_lineage_id=match['parent'],
        judge_seq=int(match['seq']),
        verdict=match['verdict'],
        dsr=float(match['dsr']),
        n_trials=int(match['n_trials']),
    )


def load_verdicts(root: Path = DEFAULT_DIR) -> tuple[list[Verdict], list[str]]:
    """读取 root 下全部 verdict.md；返回 (记录, 解析错误)。"""
    records: list[Verdict] = []
    errors: list[str] = []
    for path in sorted(root.rglob('verdict.md')):
        try:
            record = parse_verdict(path)
        except ValueError as exc:
            errors.append(str(exc))
            continue
        if record is not None:
            records.append(record)
    return records, errors


def validate(records: list[Verdict], errors: list[str] | None = None) -> list[str]:
    """校验同一 lineage 的条数与 judge_seq；返回错误列表。"""
    errors = list(errors or [])
    grouped: dict[str, list[Verdict]] = defaultdict(list)
    for record in records:
        grouped[record.lineage_id].append(record)
    for lineage_id, items in grouped.items():
        if len(items) > MAX_PER_LINEAGE:
            errors.append(
                f'{lineage_id}: verdict {len(items)} 条，超过上限 {MAX_PER_LINEAGE}')
        seqs = [item.judge_seq for item in items]
        if len(set(seqs)) != len(seqs):
            errors.append(f'{lineage_id}: judge_seq 重复 {sorted(seqs)}')
        if 2 in seqs and 1 not in seqs:
            errors.append(f'{lineage_id}: 有 judge_seq=2 但缺 judge_seq=1')
    return errors


def preregister_status(lineage_id: str, records: list[Verdict]) -> tuple[bool, str]:
    """判断新预注册是否允许写入；返回 (是否允许, 原因)。"""
    items = [record for record in records if record.lineage_id == lineage_id]
    if not items:
        return True, '新 lineage'
    terminal = [item for item in items if item.verdict in ('pass', 'eliminate')]
    if terminal:
        return False, (
            f'lineage {lineage_id} 已有终局判决 {terminal[0].verdict}'
            f'（{terminal[0].path}）')
    used = any(item.judge_seq == 2 for item in items)
    if not used:
        return True, f'lineage {lineage_id} 挂起且重判配额未用尽'
    return False, f'lineage {lineage_id} 挂起但重判配额已用尽'


def _read_spec_hash(path: Path) -> str:
    payload = json.loads(path.read_text(encoding='utf-8'))
    value = payload.get('spec_hash')
    if not value and isinstance(payload.get('spec'), dict):
        value = payload['spec'].get('spec_hash')
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'{path}: 缺少 spec_hash')
    return value.strip()


def _normalize_hash(value: str) -> str:
    if not re.fullmatch(r'[0-9a-fA-F]{12,64}', value):
        raise ValueError(f'spec_hash 非法（需 12~64 位十六进制）：{value!r}')
    return value.lower()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog='python tools/l3_lineage_check.py',
        description='L3 lineage 机械校验（只读）',
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--check', action='store_true',
                       help='扫描 verdict 并校验（默认）')
    group.add_argument('--preregister', type=Path,
                       help='待写入的预注册 JSON（含 spec_hash）')
    group.add_argument('--spec-hash', help='直接给 spec_hash')
    parser.add_argument('--dir', type=Path, default=DEFAULT_DIR,
                        help=f'verdict.md 扫描根目录（默认 {DEFAULT_DIR}）')
    args = parser.parse_args(argv)

    records, errors = load_verdicts(args.dir)
    errors = validate(records, errors)

    if args.preregister is not None or args.spec_hash is not None:
        try:
            raw = args.spec_hash or _read_spec_hash(args.preregister)
            spec_hash = _normalize_hash(raw)
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            print(f'[l3-lineage] 读取 spec_hash 失败：{exc}')
            return 1
        lineage_id = spec_hash[:12]
        allowed, reason = preregister_status(lineage_id, records)
        for message in errors:
            print(f'[l3-lineage] ERROR {message}')
        print(f'[l3-lineage] preregister lineage={lineage_id} '
              f'{"允许" if allowed else "拒绝"}：{reason}')
        if not allowed:
            return 2
        return 1 if errors else 0

    for message in errors:
        print(f'[l3-lineage] ERROR {message}')
    if errors:
        return 1
    lineages = {record.lineage_id for record in records}
    print(f'[l3-lineage] OK：{len(records)} 条 verdict，{len(lineages)} 个 lineage')
    return 0


if __name__ == '__main__':
    sys.exit(main())
