#!/usr/bin/env python3
# [LEGACY] P2-1 登记：内部公式登记与摘要解析模块，无命令行入口。
"""L3 公式登记表：``formula_id``+``formula_version`` 与 ``formula_digest`` 两入口归一到同一摘要。

口径唯一来源《回测验收阶梯_L3_单信号检验标准》§6.1：

- 规范化表达式：去空白与注释、变量按 ``input_fields`` 字典序重命名（``x1...xn``）、
  常数保留十二位有效数字，取小写 sha256 64 位；
- 两种登记入口只描述「怎么登记」，解析结果必须是同一个不可变摘要；
  同一摘要参与 ``spec_hash``，故两入口得到的 ``spec_hash`` 必须相同；
- 版本升级不追溯历史哈希，旧判决继续引用原摘要与原版本号。

本模块只做「读登记表 + 规范化 + 解析」，不做因子计算（见 ``tools/l3_factor_panel.py``、
``tools/l3_ep_panel.py``），也不改判决与阈值。
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any, Mapping

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REGISTRY = ROOT / 'config' / 'l3_formula_registry.json'
FORMULA_CANON_VERSION = 'L3-FORMULA-CANON-v1'
FORMULA_DIGEST_ALGORITHM = 'sha256'
FORMULA_STATUSES = ('economic', 'engineering_benchmark')
HEX64 = re.compile(r'^[0-9a-f]{64}$')
#: 数值字面量：前面不能是标识符字符或小数点，避免把 ``x1`` 中的 1 当常数。
_NUMBER = re.compile(r'(?<![\w.])(?:\d+\.\d*|\.\d+|\d+)(?:[eE][+-]?\d+)?')


class FormulaRegistryError(ValueError):
    """登记表结构非法、公式未登记或两种入口摘要冲突。"""


def _format_constant(token: str) -> str:
    return format(float(token), '.12g')


def canonical_expression(text: str) -> str:
    """去空白与 ``#`` 注释、常数保留十二位有效数字。"""
    if not isinstance(text, str) or not text.strip():
        raise FormulaRegistryError('公式表达式必须是非空字符串')
    body = '\n'.join(line.split('#', 1)[0] for line in text.splitlines())
    body = ''.join(body.split())
    return _NUMBER.sub(lambda match: _format_constant(match.group(0)), body)


def formula_digest(text: str) -> str:
    """返回规范化表达式的 sha256 小写 64 位摘要。"""
    return hashlib.sha256(
        canonical_expression(text).encode('utf-8')).hexdigest()


def _require(entry: Mapping[str, Any], where: str) -> None:
    for key in ('formula_id', 'formula_version', 'status', 'panel',
                'input_fields', 'lookback', 'canonical', 'formula_digest'):
        if key not in entry:
            raise FormulaRegistryError(f'{where}: 缺字段 {key}')
    if not isinstance(entry['formula_id'], str) or not entry['formula_id']:
        raise FormulaRegistryError(f'{where}: formula_id 必须是非空字符串')
    if not isinstance(entry['formula_version'], int) or entry['formula_version'] < 1:
        raise FormulaRegistryError(f'{where}: formula_version 必须是 >=1 的整数')
    if entry['status'] not in FORMULA_STATUSES:
        raise FormulaRegistryError(f'{where}: status 必须是 {FORMULA_STATUSES} 之一')
    fields = entry['input_fields']
    if (not isinstance(fields, list) or not fields
            or fields != sorted(fields)
            or any(not isinstance(item, str) or not item for item in fields)):
        raise FormulaRegistryError(f'{where}: input_fields 必须是非空、按字典序排序的字段名')
    if (not isinstance(entry['lookback'], int)
            or isinstance(entry['lookback'], bool) or entry['lookback'] < 1):
        raise FormulaRegistryError(f'{where}: lookback 必须是 >=1 的整数')
    if not HEX64.match(str(entry['formula_digest'])):
        raise FormulaRegistryError(f'{where}: formula_digest 必须是 64 位十六进制')


def load_registry(path: Any = None) -> dict[str, Any]:
    """读取并自校验登记表（条目摘要必须等于按 canonical 重算的摘要）。"""
    target = Path(path) if path is not None else DEFAULT_REGISTRY
    try:
        payload = json.loads(target.read_text(encoding='utf-8-sig'))
    except OSError as exc:
        raise FormulaRegistryError(f'{target}: 读取失败：{exc}') from exc
    except json.JSONDecodeError as exc:
        raise FormulaRegistryError(f'{target}: JSON 不可解析：{exc}') from exc
    if payload.get('registry_version') != 'L3-FORMULA-REG-v1':
        raise FormulaRegistryError(f'{target}: registry_version 必须是 L3-FORMULA-REG-v1')
    if payload.get('canonicalizer_version') != FORMULA_CANON_VERSION:
        raise FormulaRegistryError(f'{target}: canonicalizer_version 必须是 {FORMULA_CANON_VERSION}')
    if payload.get('digest_algorithm') != FORMULA_DIGEST_ALGORITHM:
        raise FormulaRegistryError(f'{target}: digest_algorithm 必须是 {FORMULA_DIGEST_ALGORITHM}')
    formulas = payload.get('formulas')
    if not isinstance(formulas, list) or not formulas:
        raise FormulaRegistryError(f'{target}: formulas 必须是非空列表')
    seen: dict[tuple[str, int], dict[str, Any]] = {}
    for index, entry in enumerate(formulas):
        where = f'{target} formulas[{index}]'
        if not isinstance(entry, dict):
            raise FormulaRegistryError(f'{where}: 条目必须是对象')
        _require(entry, where)
        recomputed = formula_digest(entry['canonical'])
        if recomputed != entry['formula_digest']:
            raise FormulaRegistryError(
                f'{where}: formula_digest 与 canonical 重算值 {recomputed} 不一致')
        key = (entry['formula_id'], entry['formula_version'])
        if key in seen:
            raise FormulaRegistryError(f'{where}: 重复登记 {key}')
        seen[key] = entry
    return payload


def entries(registry: Mapping[str, Any] | None = None) -> dict[tuple[str, int], dict]:
    payload = registry if registry is not None else load_registry()
    return {(item['formula_id'], item['formula_version']): item
            for item in payload['formulas']}


def by_digest(registry: Mapping[str, Any] | None = None) -> dict[str, dict]:
    payload = registry if registry is not None else load_registry()
    return {item['formula_digest']: item for item in payload['formulas']}


def resolve(transform: Mapping[str, Any],
            registry: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """把 ``transform_params`` 解析成登记表条目；两入口冲突即抛错。

    - 只写 ``formula_id``+``formula_version``：按条目解析；
    - 只写 ``formula_digest``：按摘要反查，未登记即拒绝（防止占位摘要混入）；
    - 两者都写：摘要必须与条目一致，否则视为口径冲突。
    """
    if not isinstance(transform, Mapping):
        raise FormulaRegistryError('transform_params 必须是对象')
    payload = registry if registry is not None else load_registry()
    table = entries(payload)
    digest_map = by_digest(payload)
    pair = ('formula_id' in transform, 'formula_version' in transform)
    if any(pair) and not all(pair):
        raise FormulaRegistryError('formula_id 与 formula_version 必须同时登记')
    digest = transform.get('formula_digest')
    if digest is not None and not HEX64.match(str(digest)):
        raise FormulaRegistryError('formula_digest 必须是 64 位十六进制')
    if all(pair):
        for field, expected in (
                ('formula_canonicalizer_version', payload['canonicalizer_version']),
                ('formula_digest_algorithm', payload['digest_algorithm']),
                ('formula_registry_version', payload['registry_version'])):
            if transform.get(field) != expected:
                raise FormulaRegistryError(
                    f'{field} 必须是 {expected}，实际 {transform.get(field)!r}')
        entry_key = (str(transform['formula_id']), int(transform['formula_version']))
        entry = table.get(entry_key)
        if entry is None:
            raise FormulaRegistryError(f'未登记的公式入口：{entry_key}')
        if digest is not None and digest != entry['formula_digest']:
            raise FormulaRegistryError(
                f'formula_digest {digest} 与 {entry_key} 登记值 {entry["formula_digest"]} 冲突')
        return dict(entry)
    if digest is None:
        raise FormulaRegistryError('必须登记 formula_id+formula_version 或 formula_digest')
    entry = digest_map.get(str(digest))
    if entry is None:
        raise FormulaRegistryError(f'formula_digest 未登记：{digest}')
    return dict(entry)


def panel_for(transform: Mapping[str, Any],
              registry: Mapping[str, Any] | None = None) -> str | None:
    """返回该公式对应的面板类型；未登记返回 ``None``（由调用方按输入字段兜底）。"""
    try:
        return str(resolve(transform, registry)['panel'])
    except FormulaRegistryError:
        return None


__all__ = [
    'DEFAULT_REGISTRY',
    'FORMULA_CANON_VERSION',
    'FORMULA_DIGEST_ALGORITHM',
    'FORMULA_STATUSES',
    'FormulaRegistryError',
    'by_digest',
    'canonical_expression',
    'entries',
    'formula_digest',
    'load_registry',
    'panel_for',
    'resolve',
]
