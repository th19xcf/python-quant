#!/usr/bin/env python3

"""表级更新频率契约：体检/保鲜判定的唯一配置入口。

配置落点 ``config/dataset_freshness_contract.json``，每张表声明：

- ``frequency``：``daily`` / ``weekly`` / ``monthly`` / ``quarterly`` / ``event`` /
  ``ledger``（例外台账，不定期落表）；
- ``freshness_rule``：``lag_days``（按日期列或文件/清单时间算自然日滞后）、
  ``month_end``（按月快照，比「应到月末」）、``event_refresh``（真正的快照型表
  按文件刷新日判流程停摆，并补成员变化观测）、``content_ref``（重建型/派生型表
  按「内容末日 vs 参考源末日」判定，``lag = 参考末日 - 内容末日``）；
- ``freshness_source``：``max_date`` / ``file_mtime`` / ``manifest_generated_at`` /
  ``reference``（``content_ref`` 专用）；
- ``freshness_manifest``：仅 ``file_mtime`` 用；快照型表写入是「内容不变就不落盘」的
  幂等写，文件 mtime 会停在上一次内容变更日，而 manifest 每次构建都刷新
  ``built_at``/``generated_at``。声明本项后按 ``max(文件 mtime, manifest 构建时间)``
  判活，避免把「流程跑过但内容没变」误判成停摆；
- ``max_lag_days`` / ``warn_lag_days`` / ``grace_days``：允许滞后窗口与宽限；
- ``content_ref`` / ``content_column``：``content_ref`` 选内容末日来源，缺省取
  本表 ``date_column`` 最大值；``content_ref`` 形如 ``数据集.列``，用于取同批
  产物（如补充区间取补充覆盖的 ``coverage_end``）；``content_column`` 指定本表
  另一列作为内容末日；
- ``reference_ref``：``content_ref`` 的参考源，形如 ``数据集[.列]``（缺列取该
  数据集 ``date_column``），或 ``@month_end`` 表示「应到月末」。

判定逻辑统一读本模块，不再在各表代码里单独打补丁。未登记的表返回
:func:`require_entry` 的 ``labeled=False`` 兜底项：按最严格口径（日更、5 个
自然日）判定，调用方必须同时输出「未标注」显式告警，不得静默按日更处理。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from functools import lru_cache
from pathlib import Path
from typing import Any

CONFIG_PATH = Path(__file__).resolve().parents[3] / 'config' / 'dataset_freshness_contract.json'

FREQUENCIES = ('daily', 'weekly', 'monthly', 'quarterly', 'event', 'ledger')
RULES = ('lag_days', 'month_end', 'event_refresh', 'content_ref')
SOURCES = ('max_date', 'file_mtime', 'manifest_generated_at', 'reference')


@dataclass(frozen=True)
class TableFrequency:
    """单张表的频率与新鲜度判定参数。"""

    key: str
    frequency: str
    freshness_rule: str
    freshness_source: str
    max_lag_days: int | None
    warn_lag_days: int | None
    grace_days: int
    note: str = ''
    #: ``content_ref`` 的内容末日来源：``数据集.列``（缺省用本表日期列）
    content_ref: str | None = None
    #: ``content_ref`` 取本表另一列作内容末日（如 coverage_end）
    content_column: str | None = None
    #: ``content_ref`` 的参考源：``数据集[.列]`` 或 ``@month_end``
    reference_ref: str | None = None
    #: ``file_mtime`` 判活时并用的 manifest（相对 local_store 根），如
    #: ``meta/multi_asset/futures_manifest.json``；取 ``max(mtime, built_at)``
    freshness_manifest: str | None = None
    #: 复用 ``config/extended_contract_exemptions.json`` 的登记 key（如派生表
    #: ``index_weight_monthly`` 对应契约 ``index_membership``）；未声明则不查豁免
    exemption_key: str | None = None
    #: False 表示未在契约登记，参数取自 ``unlabeled_policy`` 最严格兜底
    labeled: bool = True


def _read(path: str | Path) -> dict[str, Any]:
    with Path(path).open(encoding='utf-8') as handle:
        payload = json.load(handle)
    if not isinstance(payload, dict):
        raise TypeError('频率契约根节点必须是对象')
    return payload


def _int_or_none(value: Any, field: str, key: str) -> int | None:
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f'{key}: {field} 必须是非负整数或 null，实际 {value!r}')
    return value


def _opt_str(value: Any, field: str, key: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'{key}: {field} 必须是非空字符串或 null，实际 {value!r}')
    return value.strip()


def _valid_ref(value: str) -> bool:
    """``数据集[.列]`` 形式：key 与列名只允许字母数字下划线。"""
    parts = value.split('.')
    return 1 <= len(parts) <= 2 and all(p and p.replace('_', '').isalnum() for p in parts)


def _build_entry(key: str, raw: dict[str, Any], frequencies: dict[str, Any]) -> TableFrequency:
    frequency = str(raw.get('frequency', ''))
    if frequency not in frequencies:
        raise ValueError(f'{key}: frequency 必须是 {FREQUENCIES} 之一，实际 {frequency!r}')
    defaults = frequencies[frequency]
    rule = str(raw.get('freshness_rule') or defaults.get('freshness_rule', ''))
    source = str(raw.get('freshness_source') or defaults.get('freshness_source', ''))
    if rule == 'content_ref':
        # content_ref 以参考源末日为基准，不再按文件/日期列单一来源判活
        source = 'reference'
    if rule not in RULES:
        raise ValueError(f'{key}: freshness_rule 必须是 {RULES} 之一，实际 {rule!r}')
    if source not in SOURCES:
        raise ValueError(f'{key}: freshness_source 必须是 {SOURCES} 之一，实际 {source!r}')
    if rule == 'month_end' and frequency != 'monthly':
        raise ValueError(f'{key}: month_end 只适用于 monthly，实际 {frequency!r}')
    if rule == 'event_refresh' and source != 'file_mtime':
        raise ValueError(f'{key}: event_refresh 必须配 freshness_source=file_mtime')
    content_ref = _opt_str(raw.get('content_ref'), 'content_ref', key)
    content_column = _opt_str(raw.get('content_column'), 'content_column', key)
    reference_ref = _opt_str(raw.get('reference_ref'), 'reference_ref', key)
    exemption_key = _opt_str(raw.get('exemption_key'), 'exemption_key', key)
    freshness_manifest = _opt_str(raw.get('freshness_manifest'), 'freshness_manifest', key)
    if freshness_manifest and source != 'file_mtime':
        raise ValueError(
            f'{key}: freshness_manifest 只配合 freshness_source=file_mtime 使用，'
            f'实际 source={source!r}')
    if rule == 'content_ref':
        if not reference_ref:
            raise ValueError(f'{key}: content_ref 必须声明 reference_ref（数据集[.列] 或 @month_end）')
        for field, value in (('content_ref', content_ref),
                             ('reference_ref', reference_ref)):
            if value and value != '@month_end' and not _valid_ref(value):
                raise ValueError(f'{key}: {field} 需形如 数据集[.列]，实际 {value!r}')
    elif any((content_ref, content_column, reference_ref)):
        raise ValueError(f'{key}: content_ref/content_column/reference_ref 仅适用于 freshness_rule=content_ref')
    return TableFrequency(
        key=key,
        frequency=frequency,
        freshness_rule=rule,
        freshness_source=source,
        max_lag_days=_int_or_none(raw.get('max_lag_days', defaults.get('max_lag_days')),
                                  'max_lag_days', key),
        warn_lag_days=_int_or_none(raw.get('warn_lag_days', defaults.get('warn_lag_days')),
                                   'warn_lag_days', key),
        grace_days=_int_or_none(raw.get('grace_days', defaults.get('grace_days', 0)),
                                'grace_days', key) or 0,
        note=str(raw.get('note') or defaults.get('note') or ''),
        content_ref=content_ref,
        content_column=content_column,
        reference_ref=reference_ref,
        exemption_key=exemption_key,
        freshness_manifest=freshness_manifest,
    )


@lru_cache(maxsize=1)
def load_contract(path: str | Path = CONFIG_PATH) -> tuple[TableFrequency, ...]:
    """解析并校验契约，返回按配置顺序排列的表级条目。"""
    payload = _read(path)
    frequencies = payload.get('frequencies')
    if not isinstance(frequencies, dict) or not frequencies:
        raise ValueError('频率契约缺少非空 frequencies')
    for name, spec in frequencies.items():
        if name not in FREQUENCIES:
            raise ValueError(f'未知频率类型: {name!r}')
        if not isinstance(spec, dict):
            raise TypeError(f'frequencies.{name} 必须是对象')
    tables = payload.get('tables')
    if not isinstance(tables, list) or not tables:
        raise ValueError('频率契约缺少非空 tables')
    entries: list[TableFrequency] = []
    seen: set[str] = set()
    for raw in tables:
        if not isinstance(raw, dict):
            raise TypeError('tables 条目必须是对象')
        key = str(raw.get('key', ''))
        if not key or key in seen:
            raise ValueError(f'表 key 缺失或重复: {key!r}')
        seen.add(key)
        entries.append(_build_entry(key, raw, frequencies))
    # 未标注兜底口径也走同一套校验，避免兜底值本身漂移
    unlabeled = payload.get('unlabeled_policy') or {}
    _build_entry('__unlabeled__', unlabeled, frequencies)
    return tuple(entries)


def unlabeled_policy(path: str | Path = CONFIG_PATH) -> TableFrequency:
    """未标注表的最严格兜底口径（每天、5 个自然日）。"""
    payload = _read(path)
    frequencies = payload.get('frequencies') or {}
    raw = payload.get('unlabeled_policy') or {}
    entry = _build_entry('__unlabeled__', raw, frequencies)
    return replace(entry, key='__unlabeled__', labeled=False)


def _index(path: str | Path = CONFIG_PATH) -> dict[str, TableFrequency]:
    return {entry.key: entry for entry in load_contract(path)}


def entry_for(key: str, path: str | Path = CONFIG_PATH) -> TableFrequency | None:
    """按表 key 取契约；未登记返回 None（调用方须处理未标注告警）。"""
    return _index(path).get(key)


def require_entry(key: str, path: str | Path = CONFIG_PATH) -> TableFrequency:
    """按表 key 取契约；未登记时返回 ``labeled=False`` 的最严格兜底项。"""
    found = entry_for(key, path)
    if found is not None:
        return found
    return replace(unlabeled_policy(path), key=key)


def contract_keys(path: str | Path = CONFIG_PATH) -> tuple[str, ...]:
    return tuple(_index(path))


def missing_keys(keys: list[str] | tuple[str, ...],
                 path: str | Path = CONFIG_PATH) -> list[str]:
    """返回未在契约登记的 key 列表（调用方用来自证覆盖完整）。"""
    known = _index(path)
    return [key for key in keys if key not in known]


__all__ = [
    'CONFIG_PATH', 'FREQUENCIES', 'RULES', 'SOURCES', 'TableFrequency',
    'contract_keys', 'entry_for', 'load_contract', 'missing_keys',
    'require_entry', 'unlabeled_policy',
]
