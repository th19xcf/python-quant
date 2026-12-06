#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：内部辅助模块，无命令行入口，不新增功能（缺陷修复除外）。
# 归属：L3 治理工具，被 tools/l3_lineage_check.py 导入调用（见该文件头部）。
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""L3 影子运行隔离守卫。

口径（《L3 单信号检验 影子试运行方案》§0.4）：

- 影子运行只写 ``work/shadow/**``，禁止写入 ``docs/evidence/**``。
- 影子族表副本的 ``family_id`` 统一加 ``shadow:`` 前缀。
- 影子 JSON 产物统一带 ``shadow_only=true``。

写入前先校验来源标记：目标落在 ``docs/evidence/`` 且来源为影子时抛
``ShadowIsolationError``，由调用方转为非零退出码，不静默跳过。
"""

from __future__ import annotations

import copy
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SHADOW_ROOT = ROOT / 'work' / 'shadow'
PROD_FAMILIES = ROOT / 'config' / 'l3_families.json'
EVIDENCE_DIR = ROOT / 'docs' / 'evidence'
SHADOW_PREFIX = 'shadow:'
SHADOW_FLAG = 'shadow_only'
LAYOUT = ('fixtures', 'runs', 'reports')


class ShadowIsolationError(RuntimeError):
    """影子产物试图写入正式证据目录。"""


def _resolve(path) -> Path:
    return Path(path).resolve()


def is_evidence_path(path) -> bool:
    """判断路径是否位于 docs/evidence 之下。"""
    try:
        _resolve(path).relative_to(EVIDENCE_DIR.resolve())
    except ValueError:
        return False
    return True


def is_shadow_marked(payload) -> bool:
    """来源标记：shadow_only=true 或 family_id 带 shadow: 前缀。"""
    if not isinstance(payload, dict):
        return False
    if payload.get(SHADOW_FLAG) is True:
        return True
    family_id = payload.get('family_id')
    return isinstance(family_id, str) and family_id.startswith(SHADOW_PREFIX)


def shadow_family_id(family_id: str) -> str:
    """给族标识加 shadow: 前缀，已加过则不重复。"""
    return family_id if family_id.startswith(SHADOW_PREFIX) else (
        f'{SHADOW_PREFIX}{family_id}')


def mark_shadow(payload: dict) -> dict:
    """深拷贝并给顶层与族表事件的 family_id 加前缀、置 shadow_only=true。"""
    marked = copy.deepcopy(payload)
    marked[SHADOW_FLAG] = True
    if isinstance(marked.get('family_id'), str) and marked['family_id']:
        marked['family_id'] = shadow_family_id(marked['family_id'])
    events = marked.get('events')
    if isinstance(events, list):
        for row in events:
            if isinstance(row, dict) and isinstance(row.get('family_id'), str):
                row['family_id'] = shadow_family_id(row['family_id'])
    return marked


def guard_no_evidence_write(target, payload=None) -> None:
    """写入前守卫：影子来源写 docs/evidence 直接报错；非证据路径放行。"""
    if not is_evidence_path(target):
        return
    if payload is None or is_shadow_marked(payload):
        raise ShadowIsolationError(
            f'影子产物禁止写入 docs/evidence：{target}')


def ensure_shadow_layout(root=SHADOW_ROOT) -> Path:
    """建立 work/shadow 骨架，并在缺失时生成带 shadow: 前缀的族表副本。"""
    root = Path(root)
    for name in LAYOUT:
        (root / name).mkdir(parents=True, exist_ok=True)
    families = root / 'families.json'
    if not families.exists():
        payload = json.loads(PROD_FAMILIES.read_text(encoding='utf-8'))
        marked = mark_shadow(payload)
        marked['family_prefix'] = SHADOW_PREFIX
        families.write_text(
            json.dumps(marked, ensure_ascii=False, indent=2) + '\n',
            encoding='utf-8')
    return root


SIGNAL_FIELDS = frozenset({'security_code', 'trade_date', 'signal_version'})


def _is_signal_record(payload) -> bool:
    return isinstance(payload, dict) and SIGNAL_FIELDS <= set(payload)


def _resolve_shadow_target(relative_path, root) -> tuple[Path, Path]:
    root = ensure_shadow_layout(root)
    target = (root / relative_path).resolve()
    try:
        target.relative_to(root.resolve())
    except ValueError as exc:
        raise ShadowIsolationError(
            f'影子产物必须落在 {root} 内：{relative_path}') from exc
    if is_evidence_path(target):
        raise ShadowIsolationError(
            f'影子产物禁止写入 docs/evidence：{target}')
    return root, target


def write_shadow_signal(relative_path, signal, root=SHADOW_ROOT) -> Path:
    """写单条影子信号，按 ``shadow_idempotency_key`` 去重。

    目标文件是 ``{"shadow_only": true, "signals": [...]}`` 信号表；同一
    (证券代码, 交易日, 信号版本) 重复写入不产生第二条记录。
    """
    from tools.l3_contract import shadow_idempotency_key

    if not isinstance(signal, dict):
        raise ShadowIsolationError('影子信号必须是对象')
    missing = sorted(SIGNAL_FIELDS - set(signal))
    if missing:
        raise ShadowIsolationError(f'影子信号缺字段：{missing}')
    key = shadow_idempotency_key(
        signal['security_code'], signal['trade_date'], signal['signal_version'])

    _root, target = _resolve_shadow_target(relative_path, root)
    if target.exists():
        document = json.loads(target.read_text(encoding='utf-8'))
        if not isinstance(document, dict) or not isinstance(
                document.get('signals'), list):
            raise ShadowIsolationError(f'影子信号表结构非法：{target}')
    else:
        document = {'signals': []}
    existing = {
        shadow_idempotency_key(item['security_code'], item['trade_date'],
                               item['signal_version'])
        for item in document['signals']}
    if key not in existing:
        document['signals'].append(signal)
    document[SHADOW_FLAG] = True
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        json.dumps(document, ensure_ascii=False, indent=2) + '\n',
        encoding='utf-8')
    return target


def write_shadow_json(relative_path, payload, root=SHADOW_ROOT) -> Path:
    """把带影子标记的 JSON 写到 work/shadow 内，越界或指向证据目录即报错。

    载荷是影子信号（含 ``security_code`` / ``trade_date`` / ``signal_version``）
    时转交 :func:`write_shadow_signal`，按幂等键去重追加。
    """
    if _is_signal_record(payload):
        return write_shadow_signal(relative_path, payload, root=root)
    _root, target = _resolve_shadow_target(relative_path, root)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        json.dumps(mark_shadow(payload), ensure_ascii=False, indent=2) + '\n',
        encoding='utf-8')
    return target


__all__ = [
    'ShadowIsolationError',
    'ensure_shadow_layout',
    'guard_no_evidence_write',
    'is_evidence_path',
    'is_shadow_marked',
    'mark_shadow',
    'shadow_family_id',
    'write_shadow_json',
    'write_shadow_signal',
]
