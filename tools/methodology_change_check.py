#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/dataset_health_check.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""DP-32 口径变更登记自检。

判据（与 .trae/rules/data-governance-detail.md DP-32 对齐）：
- 每条登记必须有唯一 change_id、生效日、影响表、影响判据、摘要、证据与影响说明；
- 影响表必须是 49 张契约表中的键（或为空时给出 affected_scope）；
- 影响判据必须是 DP 表中已存在的条目；
- 本地证据路径必须存在；
- ST 放宽条目的生效日必须与 ExecutionRules.ST_MAIN_RELAX_DATE 一致。

用法：
    python tools/methodology_change_check.py --check
    python tools/methodology_change_check.py --check --strict
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
DEFAULT_REGISTRY = ROOT / 'config' / 'methodology_change_registry.json'
DEFAULT_RULES = ROOT / '.trae' / 'rules' / 'data-governance-detail.md'
EXTERNAL_REGISTRY = ROOT / 'config' / 'external_rule_registry.json'
ST_CHANGE_ID = 'MC-2026-07-06-ST-MAIN-LIMIT'
STATUSES = {'applied', 'monitoring', 'verified_no_change', 'superseded'}
_REQUIRED = ('change_id', 'category', 'title', 'effective_date', 'summary',
             'evidence_refs', 'registered_at', 'status', 'impact_note')
_CODE_LINE = re.compile(r':\d+(?:-\d+)?$')


def _load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding='utf-8'))


def _parse_date(value: object, field: str, errors: list[str]) -> dt.date | None:
    if not isinstance(value, str):
        errors.append(f'{field} 必须是 YYYY-MM-DD 字符串')
        return None
    try:
        return dt.date.fromisoformat(value)
    except ValueError:
        errors.append(f'{field} 不是合法日期：{value!r}')
        return None


def _local_path(ref: str) -> str:
    return ref.split('#', 1)[0]


def _check_local_ref(ref: str, label: str, errors: list[str]) -> None:
    if ref.startswith(('http://', 'https://')):
        return
    path = ROOT / _local_path(ref)
    if not path.exists():
        errors.append(f'{label} 本地证据不存在：{ref}')


def _read_dp_ids(rules_path: Path) -> set[str]:
    text = rules_path.read_text(encoding='utf-8')
    return set(re.findall(r'^\|\s*(DP-\d+)\s*\|', text, flags=re.MULTILINE))


def check(registry_path: Path = DEFAULT_REGISTRY,
          rules_path: Path = DEFAULT_RULES) -> tuple[list[str], list[str], dict]:
    errors: list[str] = []
    warnings: list[str] = []
    if not registry_path.is_file():
        return [f'登记表不存在：{registry_path}'], warnings, {}
    payload = _load_json(registry_path)
    if payload.get('schema_version') != 1:
        errors.append('schema_version 必须为 1')
    changes = payload.get('changes')
    if not isinstance(changes, list) or not changes:
        return ['changes 必须是非空列表'], warnings, payload

    from src.data.dataset_contracts import CONTRACTS  # noqa: PLC0415
    contract_keys = {c.key for c in CONTRACTS}
    dp_ids = _read_dp_ids(rules_path) if rules_path.is_file() else set()
    if not dp_ids:
        errors.append(f'无法从规则文件解析 DP 表：{rules_path}')

    seen: set[str] = set()
    today = dt.date.today()
    for index, change in enumerate(changes, 1):
        label = f'changes[{index}]'
        if not isinstance(change, dict):
            errors.append(f'{label} 不是对象')
            continue
        for key in _REQUIRED:
            value = change.get(key)
            if value is None or (isinstance(value, str) and not value.strip()):
                errors.append(f'{label}.{key} 必填')
        change_id = change.get('change_id')
        if isinstance(change_id, str):
            if not re.fullmatch(r'MC-\d{4}-\d{2}-\d{2}-[A-Z0-9-]+', change_id):
                errors.append(f'{label}.change_id 格式应为 MC-YYYY-MM-DD-描述：{change_id!r}')
            if change_id in seen:
                errors.append(f'change_id 重复：{change_id}')
            seen.add(change_id)
        effective = _parse_date(change.get('effective_date'), f'{label}.effective_date', errors)
        registered = _parse_date(change.get('registered_at'), f'{label}.registered_at', errors)
        if registered and registered > today:
            errors.append(f'{label}.registered_at 晚于今天：{registered}')
        if effective and effective.year < 1990:
            errors.append(f'{label}.effective_date 早于 1990：{effective}')
        if change.get('status') not in STATUSES:
            errors.append(f'{label}.status 非法：{change.get("status")!r}')

        tables = change.get('affected_tables')
        if not isinstance(tables, list):
            errors.append(f'{label}.affected_tables 必须是列表')
        else:
            if not tables and not change.get('affected_scope'):
                errors.append(f'{label} 无影响表时必须给 affected_scope')
            for table in tables:
                if table not in contract_keys:
                    errors.append(f'{label}.affected_tables 未登记契约键：{table}')

        criteria = change.get('affected_criteria')
        if not isinstance(criteria, list) or not criteria:
            errors.append(f'{label}.affected_criteria 必须是非空列表')
        else:
            for dp in criteria:
                if dp not in dp_ids:
                    errors.append(f'{label}.affected_criteria 不在 DP 表：{dp}')

        code = change.get('affected_code')
        if code is not None:
            if not isinstance(code, list):
                errors.append(f'{label}.affected_code 必须是列表')
            else:
                for ref in code:
                    if not isinstance(ref, str):
                        errors.append(f'{label}.affected_code 含非字符串：{ref!r}')
                        continue
                    path = _local_path(_CODE_LINE.sub('', ref))
                    if not (ROOT / path).exists():
                        errors.append(f'{label}.affected_code 文件不存在：{ref}')

        evidence = change.get('evidence_refs')
        if not isinstance(evidence, list) or not evidence:
            errors.append(f'{label}.evidence_refs 必须是非空列表')
        else:
            for ref in evidence:
                if isinstance(ref, str):
                    _check_local_ref(ref, f'{label}.evidence_refs', errors)
                else:
                    errors.append(f'{label}.evidence_refs 含非字符串：{ref!r}')

    if ST_CHANGE_ID in seen:
        from src.core.market_rules import ExecutionRules  # noqa: PLC0415
        change = next(c for c in changes if c.get('change_id') == ST_CHANGE_ID)
        expected = ExecutionRules.ST_MAIN_RELAX_DATE.isoformat()
        if change.get('effective_date') != expected:
            errors.append(
                f'{ST_CHANGE_ID} 生效日 {change.get("effective_date")} 与 '
                f'ExecutionRules.ST_MAIN_RELAX_DATE={expected} 不一致')

    if EXTERNAL_REGISTRY.is_file():
        external = {c.get('change_id'): c for c in _load_json(EXTERNAL_REGISTRY).get('changes', [])}
        for change in changes:
            for ref in change.get('evidence_refs') or []:
                if not isinstance(ref, str) or 'external_rule_registry.json#' not in ref:
                    continue
                ext_id = ref.split('#', 1)[1]
                ext = external.get(ext_id)
                if ext is None:
                    warnings.append(f'{change.get("change_id")} 引用的外部规则未登记：{ext_id}')
                elif ext.get('effective_date') != change.get('effective_date'):
                    errors.append(
                        f'{change.get("change_id")} 生效日与 {ext_id} 不一致：'
                        f'{change.get("effective_date")} vs {ext.get("effective_date")}')
    return errors, warnings, payload


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='DP-32 口径变更登记自检')
    parser.add_argument('--registry', type=Path, default=DEFAULT_REGISTRY)
    parser.add_argument('--rules', type=Path, default=DEFAULT_RULES)
    parser.add_argument('--check', action='store_true', help='执行自检（默认）')
    parser.add_argument('--strict', action='store_true', help='有错误时非零退出')
    args = parser.parse_args(argv)

    errors, warnings, payload = check(args.registry, args.rules)
    changes = payload.get('changes') or []
    by_status: dict[str, int] = {}
    for change in changes:
        by_status[change.get('status', '?')] = by_status.get(change.get('status', '?'), 0) + 1
    print(f'口径变更登记：{len(changes)} 条；状态 {by_status}')
    for change in changes:
        print(f"  {change.get('change_id')} | {change.get('effective_date')} | "
              f"{','.join(change.get('affected_tables') or []) or change.get('affected_scope', '-')} | "
              f"{change.get('status')}")
    for warning in warnings:
        print(f'WARN {warning}')
    for error in errors:
        print(f'ERROR {error}')
    if errors:
        print(f'自检失败：{len(errors)} 项')
        return 1 if args.strict else 0
    print('自检通过')
    return 0


if __name__ == '__main__':
    sys.exit(main())
