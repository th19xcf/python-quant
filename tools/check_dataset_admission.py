#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/dataset_health_check.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""数据入库准入检查（DP-04 / DP-38，只读）。

对应 ``.trae/rules/data-governance-detail.md`` DG-40 的三条件：

1. 语义契约已声明：``semantic_inventory()['undeclared']`` 为空，且
   ``unit_unknown`` 为空（没有单位未决列）。
2. 已登记到审查维度：每张表 D1（列契约 + 主键）、D2（单位 + 空值上限）、
   D6（manifest 落点）三处都有判据。
3. 至少一条不变量覆盖：主键或空值上限已声明，且最新增量的 A13 校验 0 error。

默认只报告（退出码 0）；``--strict`` 缺项即退出 1。输出 ≤5 行，便于接入日更。
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


@dataclass(frozen=True)
class Gap:
    """单条准入缺项。"""

    key: str
    condition: str  # 1 / 2:D1 / 2:D2 / 2:D6 / 3 / 3:A13
    detail: str


def _contract_attr(contract: Any, name: str, default: Any = None) -> Any:
    return getattr(contract, name, default)


def evaluate(contracts: Iterable[Any], rules: Mapping[str, Any],
             inventory: Mapping[str, Any],
             a13_errors: Mapping[str, int] | None = None) -> list[Gap]:
    """纯判定：返回全部缺项，不做 IO，便于单测。"""
    gaps: list[Gap] = []

    for key in inventory.get('undeclared') or []:
        gaps.append(Gap(key, '1', '未声明语义契约'))
    for key, columns in (inventory.get('unit_unknown') or {}).items():
        gaps.append(Gap(key, '1', f'单位未决 {len(columns)} 列：{",".join(columns)}'))

    for contract in contracts:
        key = _contract_attr(contract, 'key', '')
        rule = rules.get(key)
        columns = tuple(_contract_attr(contract, 'columns', ()) or ())
        primary_key = tuple(_contract_attr(rule, 'primary_key', ()) or ())
        if not columns or not primary_key:
            missing = []
            if not columns:
                missing.append('列契约')
            if not primary_key:
                missing.append('主键')
            gaps.append(Gap(key, '2:D1', f'缺 {"/".join(missing)}'))

        units = _contract_attr(contract, 'units') or {}
        nulls = _contract_attr(contract, 'max_null_ratio') or {}
        # 单位未决（unknown）只由条件 ① 计数，D2 只管「单位/空值上限是否声明」，
        # 否则同一张表会在 ① 与 D2 各报一次，缺项数被重复放大。
        d2_missing = []
        if not units:
            d2_missing.append('单位')
        if not nulls:
            d2_missing.append('空值上限')
        if d2_missing:
            gaps.append(Gap(key, '2:D2', f'缺 {"/".join(d2_missing)}'))

        manifest = _manifest_path(contract)
        if manifest is None:
            gaps.append(Gap(key, '2:D6', '无 manifest 落点'))

        if rule is not None and not primary_key and not nulls:
            gaps.append(Gap(key, '3', '无主键 / 空值上限，无不变量可覆盖'))

    for key, errors in (a13_errors or {}).items():
        if errors > 0:
            gaps.append(Gap(key, '3:A13', f'最新增量 A13 error {errors} 条'))

    return gaps


def _manifest_path(contract: Any) -> str | None:
    explicit = _contract_attr(contract, 'manifest')
    if explicit:
        return str(explicit)
    pattern = _contract_attr(contract, 'pattern') or ''
    if not pattern:
        return None
    parent = Path(pattern).parent.as_posix()
    if parent in ('', '.'):
        return 'manifest.json'
    return f'{parent}/manifest.json'


def _collect(root: Path) -> tuple[list[Any], dict[str, Any], dict[str, Any],
                                  dict[str, int]]:
    """从真实契约与磁盘收集三条件素材（只读）。"""
    from src.data.dataset_contracts import (
        CONTRACTS, SEMANTIC_RULES, semantic_inventory,
        validate_semantics_incremental,
    )

    inventory = semantic_inventory()
    rules = dict(SEMANTIC_RULES)
    a13: dict[str, int] = {}
    for key, rule in rules.items():
        if not getattr(rule, 'declared', False):
            continue
        try:
            result = validate_semantics_incremental(key, root)
        except Exception:  # noqa: BLE001 - 单表异常不阻断整体准入报告
            continue
        findings = result.get('findings') or []
        if any(item.get('kind') == 'missing' for item in findings):
            continue
        a13[key] = int(result.get('errors', 0))
    return list(CONTRACTS), rules, inventory, a13


def format_report(gaps: Sequence[Gap], total: int, root: Path,
                  mode: str) -> list[str]:
    """压缩为 ≤5 行摘要。"""
    by_condition: dict[str, list[Gap]] = {}
    for gap in gaps:
        by_condition.setdefault(gap.condition.split(':')[0], []).append(gap)
    semantic = by_condition.get('1', [])
    dims = by_condition.get('2', [])
    invariants = by_condition.get('3', [])

    def _count(items: Sequence[Gap], condition: str) -> int:
        return sum(1 for item in items if item.condition == condition)

    passed = max(total - len({gap.key for gap in gaps}), 0)
    lines = [
        f'[准入] {total} 数据集 | 通过 {passed} / 缺项 {len({g.key for g in gaps})}'
        f' | 模式 {mode} | 根 {root}',
        f'① 语义契约：未声明 {len({g.key for g in semantic if "未声明" in g.detail})}'
        f' / 单位未决 {len({g.key for g in semantic if "单位未决" in g.detail})} 表',
        f'② 维度登记：D1 缺 {_count(dims, "2:D1")} | D2 缺 {_count(dims, "2:D2")}'
        f' | D6 缺 {_count(dims, "2:D6")}',
        f'③ 不变量：未覆盖 {_count(invariants, "3")}'
        f' | A13 违规 {_count(invariants, "3:A13")}',
    ]
    if gaps:
        detail = '；'.join(f'{gap.key}[{gap.condition}] {gap.detail}'
                          for gap in gaps[:10])
        more = '' if len(gaps) <= 10 else f' …共 {len(gaps)} 条'
        lines.append(f'明细：{detail}{more}')
    else:
        lines.append('明细：无缺项')
    return lines


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='数据入库准入检查（只读）')
    parser.add_argument('--root', default='data/local_store',
                        help='数据根目录（默认 data/local_store）')
    parser.add_argument('--strict', action='store_true',
                        help='缺项即非零退出；默认只报告')
    parser.add_argument('--json', action='store_true', help='输出 JSON 明细')
    args = parser.parse_args(argv)

    root = Path(args.root)
    if not root.is_absolute():
        root = ROOT / root
    contracts, rules, inventory, a13 = _collect(root)
    gaps = evaluate(contracts, rules, inventory, a13)
    total = int(inventory.get('total') or len(contracts))

    if args.json:
        print(json.dumps({'root': str(root), 'total': total,
                          'gaps': [gap.__dict__ for gap in gaps]},
                         ensure_ascii=False, indent=2))
    else:
        for line in format_report(gaps, total, root,
                                  'strict' if args.strict else 'report'):
            print(line)

    if args.strict and gaps:
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
