#!/usr/bin/env python3
"""按 ``task_class`` 的默认调用预算：唯一配置读取、下调档位计算与落盘。

配置在 ``config/token_class_budgets.json``::

    {"version": 1, "classes": {"data": {"budget": 45, "budget_exempt": false}}}

- ``token_cost_report.py --reminder`` 连续两次复核发现某类超支，就把该类 ``budget``
  下调一档：档位取 :data:`BUDGET_LADDER`，目标值 = 该类历史超支调用中位数的下一档
  （中位数已低于当前预算时，按当前预算再降一档）；
- ``budget_exempt=true`` 的类不动；
- ``task_ledger.py add --task-class`` 未显式给 ``--budget-calls`` 时读这里的默认值，
  写进台账 ``budget_calls``——派单是唯一消费路径，不另开一套记账。
"""

from __future__ import annotations

import json
from pathlib import Path
from statistics import median
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = ROOT / 'config' / 'token_class_budgets.json'

#: 预算档位（调用数）。下调只在档位表内取值，不做连续缩放。
BUDGET_LADDER = (5, 8, 10, 12, 15, 20, 25, 30, 35, 40, 45, 50, 60, 80, 100)
#: 配置文件缺失时的内置默认（取自 2026-12-17 存量 282 单各类调用 P50 向上取档）。
DEFAULT_CLASS_BUDGET = {
    'research': 40,
    'data': 45,
    'engineering': 35,
    'verification': 35,
    'rules': 20,
    'docs': 35,
    'ops': 35,
    'query': 10,
}
CONFIG_NOTE = ('按 task_class 的默认调用预算；连续 2 轮复核超支下调一档（档位 '
               'BUDGET_LADDER），budget_exempt=true 的类不动；'
               'task_ledger.py add --task-class 读取本文件')


def _default_entry(task_class: str) -> dict[str, Any]:
    return {'budget': DEFAULT_CLASS_BUDGET.get(task_class, 30),
            'budget_exempt': False}


def load(path: Path | str | None = None) -> dict[str, dict[str, Any]]:
    """读取配置；缺文件或坏 JSON 时回退内置默认（只读，不落盘）。"""
    config = Path(path) if path else DEFAULT_CONFIG
    defaults = {name: _default_entry(name) for name in DEFAULT_CLASS_BUDGET}
    try:
        payload = json.loads(config.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError):
        return defaults
    classes = payload.get('classes') if isinstance(payload, dict) else None
    if not isinstance(classes, dict):
        return defaults
    merged = defaults
    for name, raw in classes.items():
        if not isinstance(raw, dict):
            continue
        entry = dict(merged.get(name, _default_entry(name)))
        budget = raw.get('budget', entry['budget'])
        try:
            entry['budget'] = int(budget)
        except (TypeError, ValueError):
            pass
        entry['budget_exempt'] = bool(raw.get('budget_exempt', entry['budget_exempt']))
        merged[name] = entry
    return merged


def class_budget(task_class: str, path: Path | str | None = None) -> int | None:
    """派单取该类的当前默认预算；豁免类照常返回预算，由调用方决定是否使用。"""
    entry = load(path).get(task_class)
    if not entry:
        return None
    try:
        return int(entry['budget'])
    except (KeyError, TypeError, ValueError):
        return None


def next_lower_notch(value: float) -> int | None:
    """档位表里严格小于 ``value`` 的最大档；没有更低档时返回 ``None``。"""
    lower = [step for step in BUDGET_LADDER if step < value]
    return lower[-1] if lower else None


def plan_downgrade(task_class: str, overrun_calls: list[float],
                   current: int) -> dict[str, Any] | None:
    """算一次下调方案；无更低档或无可比较样本时返回 ``None``。"""
    values = [value for value in overrun_calls if value is not None]
    if not values:
        return None
    middle = median(values)
    target = next_lower_notch(middle)
    if target is None or target >= current:
        target = next_lower_notch(current)
    if target is None or target >= current:
        return None
    return {
        'task_class': task_class,
        'from': current,
        'to': target,
        'median_calls': middle,
        'samples': len(values),
        'basis': (f'{task_class} 历史超支调用中位数 {middle:g}（{len(values)} 单）'
                  f'的下一个档位 {target}；档位表 {BUDGET_LADDER}'),
    }


def persist(path: Path | str | None, task_class: str, budget: int) -> Path:
    """把某类新预算写回配置（其余类与未知字段原样保留）。"""
    config = Path(path) if path else DEFAULT_CONFIG
    payload: dict[str, Any] = {}
    if config.is_file():
        try:
            loaded = json.loads(config.read_text(encoding='utf-8'))
            if isinstance(loaded, dict):
                payload = loaded
        except (OSError, json.JSONDecodeError):
            payload = {}
    payload.setdefault('version', 1)
    payload.setdefault('note', CONFIG_NOTE)
    classes = payload.get('classes')
    if not isinstance(classes, dict):
        classes = {}
    entry = classes.get(task_class)
    entry = dict(entry) if isinstance(entry, dict) else {}
    entry['budget'] = int(budget)
    entry.setdefault('budget_exempt', False)
    classes[task_class] = entry
    payload['classes'] = classes
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + '\n',
                      encoding='utf-8')
    return config
