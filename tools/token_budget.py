#!/usr/bin/env python3
"""按 ``task_class`` 的默认调用预算与超支二分：唯一配置读取、下调档位计算与回放。

配置在 ``config/token_class_budgets.json``::

    {"version": 2, "submit_overhead": {"default": 6},
     "classes": {"data": {"budget": 20, "baseline": 20, "budget_exempt": false}}}

- ``budget``：派单默认预算（**不含**提交/备份/门禁往返）；
- ``baseline``：该类最小可行成本，派单覆盖低于它即判 structural（预算定低了），
  见 :func:`resolve_budget`；
- ``submit_overhead``：提交、备份、门禁往返的固定调用数，**不计入任务预算**，
  由 :func:`classify_overrun` 从实测调用数里扣掉后单列；
- ``token_cost_report.py --reminder`` 连续两次复核发现某类 **waste** 超支，就把该类
  ``budget`` 下调一档（不低于 ``baseline``），档位取 :data:`BUDGET_LADDER`；
- ``task_ledger.py add --task-class`` 未显式给 ``--budget-calls`` 时读这里的默认值，
  写进台账 ``budget_calls``——派单是唯一消费路径，不另开一套记账。

超支二分（:func:`classify_overrun`）：``calls - submit_overhead`` 超过预算才叫超支；
有浪费证据（人工归因命中四类或命中坑位编号）记 ``waste``；没有浪费证据时再看类经验
基线 ``structural.empirical_p75``（该类实测工作量的 P75）：不超过它记 ``within_band``
（基线定低的系统性偏差，只提示调整、不计超支）；超过它才记 ``structural``。
红灯只标 ``waste``。
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path
from statistics import median
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = ROOT / 'config' / 'token_class_budgets.json'
#: 今晚回放用的唯一账本与派单台账（只读统计，写入仍走 ``token_log_append.py``）。
DEFAULT_TOKEN_LOG = ROOT / 'logs' / 'token_log.csv'
DEFAULT_TASK_LEDGER = ROOT / 'logs' / 'task_ledger.csv'

#: 预算档位（调用数）。下调只在档位表内取值，不做连续缩放。
BUDGET_LADDER = (5, 8, 10, 12, 15, 20, 25, 30, 35, 40, 45, 50, 60, 80, 100)
#: 配置文件缺失时的内置默认（2026-12-17 起：按任务最小可行成本定的类基线）。
DEFAULT_CLASS_BASELINE = {
    'research': 25,
    'data': 20,
    'engineering': 25,
    'verification': 10,
    'rules': 12,
    'docs': 12,
    'ops': 15,
    'query': 10,
}
#: 兼容旧字段名：``budget`` 缺省时取类基线。
DEFAULT_CLASS_BUDGET = dict(DEFAULT_CLASS_BASELINE)
#: 改造前的类默认预算（仅回放对照用，不再作为派单默认）。
PRE_CHANGE_CLASS_BUDGET = {
    'research': 40,
    'data': 45,
    'engineering': 35,
    'verification': 35,
    'rules': 20,
    'docs': 35,
    'ops': 35,
    'query': 10,
}
#: 固定交接开销默认值（提交/备份/门禁往返）。
SUBMIT_OVERHEAD_DEFAULT = 6
#: 浪费性归因四类（与 ``token_cost_report.ATTRIBUTIONS`` 同源，此处为唯一出处）。
WASTE_ATTRIBUTIONS = ('重复摸底', '上下文重建', '回报灌水', '无效重试')
CONFIG_NOTE = ('分类调用预算：budget=派单默认预算（不含提交/备份/门禁往返），'
               'baseline=该类最小可行成本，派单覆盖低于 baseline 即判 structural；'
               '连续 2 轮复核出现 waste 超支才下调一档且不低于 baseline；'
               'budget_exempt=true 的类不动')


def _default_entry(task_class: str) -> dict[str, Any]:
    baseline = DEFAULT_CLASS_BASELINE.get(task_class, 30)
    return {'budget': baseline, 'baseline': baseline, 'budget_exempt': False}


def load(path: Path | str | None = None) -> dict[str, dict[str, Any]]:
    """读取配置；缺文件或坏 JSON 时回退内置默认（只读，不落盘）。"""
    config = Path(path) if path else DEFAULT_CONFIG
    defaults = {name: _default_entry(name) for name in DEFAULT_CLASS_BASELINE}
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
        for key in ('budget', 'baseline'):
            value = raw.get(key)
            if value is None:
                continue
            try:
                entry[key] = int(value)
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


def class_baseline(task_class: str, path: Path | str | None = None) -> int | None:
    """该类最小可行成本（预算下限）；配置缺失时回退内置基线。"""
    entry = load(path).get(task_class)
    if entry:
        for key in ('baseline', 'budget'):
            try:
                return int(entry[key])
            except (KeyError, TypeError, ValueError):
                continue
    return DEFAULT_CLASS_BASELINE.get(task_class)


def submit_overhead(path: Path | str | None = None) -> int:
    """提交/备份/门禁往返的固定调用数（不计入任务预算）。"""
    config = Path(path) if path else DEFAULT_CONFIG
    try:
        payload = json.loads(config.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError):
        return SUBMIT_OVERHEAD_DEFAULT
    block = payload.get('submit_overhead') if isinstance(payload, dict) else None
    if isinstance(block, dict):
        try:
            return int(block.get('default', SUBMIT_OVERHEAD_DEFAULT))
        except (TypeError, ValueError):
            return SUBMIT_OVERHEAD_DEFAULT
    return SUBMIT_OVERHEAD_DEFAULT


def overhead_breakdown(path: Path | str | None = None) -> dict[str, Any]:
    """固定交接开销的拆分（每单项调用数与可合并性）；配置缺失时给单项默认。"""
    config = Path(path) if path else DEFAULT_CONFIG
    try:
        payload = json.loads(config.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError):
        payload = {}
    block = payload.get('submit_overhead') if isinstance(payload, dict) else None
    if not isinstance(block, dict):
        block = {}
    items = block.get('breakdown') if isinstance(block.get('breakdown'), list) else []
    try:
        target = int(block.get('target', SUBMIT_OVERHEAD_DEFAULT))
    except (TypeError, ValueError):
        target = SUBMIT_OVERHEAD_DEFAULT
    return {'default': submit_overhead(config), 'target': target, 'items': items}


def empirical_baseline(task_class: str, path: Path | str | None = None,
                       class_samples: int | None = None) -> int | None:
    """该类实测工作量的 P75（结构性开销第二层）；样本不足或未配置时返回 ``None``。

    ``class_samples`` 为本类已度量单数，缺省回退配置里的全场样本数。
    """
    config = Path(path) if path else DEFAULT_CONFIG
    try:
        payload = json.loads(config.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError):
        return None
    block = payload.get('structural') if isinstance(payload, dict) else None
    if not isinstance(block, dict):
        return None
    values = block.get('empirical_p75')
    if not isinstance(values, dict):
        return None
    try:
        value = int(values[task_class])
    except (KeyError, TypeError, ValueError):
        return None
    try:
        min_samples = int(block.get('min_samples') or 0)
    except (TypeError, ValueError):
        min_samples = 0
    samples = class_samples if class_samples is not None else block.get('samples')
    try:
        samples = int(samples) if samples is not None else None
    except (TypeError, ValueError):
        samples = None
    if min_samples and (samples is None or samples < min_samples):
        return None
    return value


def resolve_budget(task_class: str, override: int | None = None, reason: str = '',

                   path: Path | str | None = None) -> dict[str, Any]:
    """派单预算解析：类默认 / 按单覆盖；低于基线必须给理由（否则抛错）。

    返回 ``{'task_class', 'budget', 'baseline', 'source', 'reason', 'structural'}``；
    ``structural=True`` 表示这次覆盖本身就低于最小可行成本，后续超支只算结构性。
    """
    baseline = class_baseline(task_class, path)
    default = class_budget(task_class, path)
    budget = default if override is None else int(override)
    if budget is None:
        raise ValueError(f'未知任务类 {task_class!r}：配置里没有该类预算')
    source = 'class' if override is None else 'override'
    structural = bool(override is not None and baseline is not None and budget < baseline)
    if structural and not str(reason or '').strip():
        raise ValueError(
            f'{task_class} 覆盖预算 {budget} 低于类基线 {baseline}，'
            '必须写明理由（派单台账 note 记 budget_reason:<说明>）')
    return {'task_class': task_class, 'budget': int(budget), 'baseline': baseline,
            'source': source, 'reason': str(reason or '').strip(),
            'structural': structural}


def classify_overrun(calls: float | None, budget: float | None, *,
                     task_class: str = '', baseline: int | None = None,
                     attribution: str = '-', overhead: int = 0,
                     pitfalls: list[str] | tuple[str, ...] = (),
                     structural_floor: int | None = None,
                     path: Path | str | None = None) -> dict[str, Any]:
    """超支二分：``waste``（有浪费证据）/ ``structural``（超出类经验基线的真袁支）。

    - 判定量是 ``calls - overhead``，``overhead`` 单列返回，不摊进任务预算；
    - 浪费证据：人工归因命中 :data:`WASTE_ATTRIBUTIONS`，或命中坑位编号；
    - 无浪费证据时：``structural_floor``（类经验基线 P75）不缺且工作量未超过它，
      记 ``kind='none'`` + ``within_band=True``（基线定低的系统性偏差，只提示调整）；
      超过它才记 ``structural``，``structural_reason='above_empirical_p75'``；
    - ``calls`` 或 ``budget`` 为 ``None`` 时 ``kind='none'`` 且 ``judgeable=False``。
    """
    base = baseline if baseline is not None else class_baseline(task_class, path)
    work = None if calls is None else max(float(calls) - float(overhead), 0.0)
    result: dict[str, Any] = {
        'calls': calls, 'overhead': overhead, 'work_calls': work,
        'budget': budget, 'baseline': base, 'task_class': task_class,
        'kind': 'none', 'judgeable': False, 'underfunded': False,
        'waste_signals': [], 'structural_reason': '',
        'structural_floor': structural_floor, 'within_band': False,
    }
    if work is None or budget is None:
        return result
    result['judgeable'] = True
    budget = float(budget)
    result['underfunded'] = base is not None and budget < base
    if work <= budget:
        return result
    signals = []
    if attribution in WASTE_ATTRIBUTIONS:
        signals.append(f'attribution={attribution}')
    signals.extend(f'pitfall={item}' for item in pitfalls)
    result['waste_signals'] = signals
    if signals:
        result['kind'] = 'waste'
        return result
    if structural_floor is not None and work <= float(structural_floor):
        result['within_band'] = True
        return result
    result['kind'] = 'structural'
    result['structural_reason'] = (
        'budget<baseline' if result['underfunded'] else 'above_empirical_p75')
    return result


def next_lower_notch(value: float) -> int | None:
    """档位表里严格小于 ``value`` 的最大档；没有更低档时返回 ``None``。"""
    lower = [step for step in BUDGET_LADDER if step < value]
    return lower[-1] if lower else None


def plan_downgrade(task_class: str, overrun_calls: list[float], current: int,
                   baseline: int | None = None) -> dict[str, Any] | None:
    """算一次下调方案；无更低档、无可比较样本或会跌破基线时返回 ``None``。"""
    values = [value for value in overrun_calls if value is not None]
    if not values:
        return None
    floor = baseline if baseline is not None else DEFAULT_CLASS_BASELINE.get(task_class, 0)
    middle = median(values)
    target = next_lower_notch(middle)
    if target is None or target >= current:
        target = next_lower_notch(current)
    if target is None or target >= current:
        return None
    if floor and target < floor:
        return None
    return {
        'task_class': task_class,
        'from': current,
        'to': target,
        'median_calls': middle,
        'samples': len(values),
        'baseline': floor,
        'basis': (f'{task_class} waste 超支调用中位数 {middle:g}（{len(values)} 单）'
                  f'的下一个档位 {target}，不低于类基线 {floor}；档位表 {BUDGET_LADDER}'),
    }


def persist(path: Path | str | None, task_class: str, budget: int) -> Path:
    """把某类新预算写回配置（其余类、基线、未知字段原样保留）。"""
    config = Path(path) if path else DEFAULT_CONFIG
    payload: dict[str, Any] = {}
    if config.is_file():
        try:
            loaded = json.loads(config.read_text(encoding='utf-8'))
            if isinstance(loaded, dict):
                payload = loaded
        except (OSError, json.JSONDecodeError):
            payload = {}
    payload.setdefault('version', 2)
    payload.setdefault('note', CONFIG_NOTE)
    classes = payload.get('classes')
    if not isinstance(classes, dict):
        classes = {}
    entry = classes.get(task_class)
    entry = dict(entry) if isinstance(entry, dict) else {}
    entry['budget'] = int(budget)
    entry.setdefault('baseline', int(budget))
    entry.setdefault('budget_exempt', False)
    classes[task_class] = entry
    payload['classes'] = classes
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + '\n',
                      encoding='utf-8')
    return config


def _number(value: Any) -> float | None:
    text = '' if value is None else str(value).strip()
    if text.lower() in {'', '-', 'unknown', 'unmeasured', 'none', 'null'}:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _ledger_budgets(path: Path) -> dict[str, float]:
    """从派单台账取 ``title → budget_calls``（同标题取最后一条可测值）。"""
    budgets: dict[str, float] = {}
    if not Path(path).is_file():
        return budgets
    with Path(path).open('r', encoding='utf-8-sig', newline='') as handle:
        for row in csv.DictReader(handle):
            title = (row.get('title') or '').strip()
            budget = _number(row.get('budget_calls'))
            if title and budget is not None:
                budgets[title] = budget
    return budgets


def replay(token_log: Path, task_ledger: Path, day: str, *,
           config: Path | str | None = None, out: Path | None = None,
           before_budget: float | None = None) -> dict[str, Any]:
    """用真实账本回放改造前后的超支判定，逐行明细落盘，只返回标量汇总。

    改造前：``calls > 派单预算``（台账取不到则用 ``before_budget``，再缺用改造前类
    默认预算）；改造后：``calls - submit_overhead > 预算``，并按
    :func:`classify_overrun` 二分。
    """
    budgets = _ledger_budgets(task_ledger)
    overhead = submit_overhead(config)
    rows: list[dict[str, Any]] = []
    with Path(token_log).open('r', encoding='utf-8-sig', newline='') as handle:
        for raw in csv.DictReader(handle):
            if (raw.get('date') or '').strip()[:10] != day:
                continue
            task_class = (raw.get('task_class') or '').strip()
            calls = _number(raw.get('tool_calls'))
            task_id = (raw.get('task_id') or '').strip()
            ledger_budget = budgets.get(task_id)
            if ledger_budget is not None:
                before = ledger_budget
            elif before_budget is not None:
                before = before_budget
            else:
                before = float(PRE_CHANGE_CLASS_BUDGET.get(task_class, 30))
            after_budget = ledger_budget if ledger_budget is not None else float(
                class_budget(task_class, config) or 0)
            verdict = classify_overrun(
                calls, after_budget or None, task_class=task_class,
                attribution=(raw.get('attribution') or '-').strip(),
                overhead=overhead, path=config)
            rows.append({
                'date': day, 'task_id': task_id, 'task_class': task_class,
                'calls': calls if calls is not None else 'unmeasured',
                'submit_overhead': overhead,
                'work_calls': verdict['work_calls'] if verdict['work_calls'] is not None
                else 'unmeasured',
                'budget_before': before, 'budget_source': (
                    'ledger' if ledger_budget is not None else 'class'),
                'overrun_before': ('是' if calls is not None and calls > before
                                   else '否'),
                'budget_after': after_budget,
                'baseline_after': verdict['baseline'],
                'kind_after': verdict['kind'],
                'waste_signals': ';'.join(verdict['waste_signals']),
            })
    measured = [row for row in rows if row['kind_after'] != 'none'
                or row['calls'] != 'unmeasured']
    summary = {
        'day': day, 'rows': len(rows),
        'measured': sum(1 for row in rows if row['calls'] != 'unmeasured'),
        'before_red': sum(1 for row in rows if row['overrun_before'] == '是'),
        'after_waste': sum(1 for row in rows if row['kind_after'] == 'waste'),
        'after_structural': sum(1 for row in rows if row['kind_after'] == 'structural'),
        'after_none': sum(1 for row in measured if row['kind_after'] == 'none'),
        'unjudgeable': sum(1 for row in rows if row['calls'] == 'unmeasured'),
        'submit_overhead': overhead,
    }
    if out is not None:
        out.parent.mkdir(parents=True, exist_ok=True)
        fields = list(rows[0].keys()) if rows else [
            'date', 'task_id', 'task_class', 'calls', 'submit_overhead', 'work_calls',
            'budget_before', 'budget_source', 'overrun_before', 'budget_after',
            'baseline_after', 'kind_after', 'waste_signals']
        with out.open('w', encoding='utf-8', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=fields, lineterminator='\n')
            writer.writeheader()
            writer.writerows(rows)
        summary['out'] = str(out)
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='分类预算解析与超支二分回放')
    parser.add_argument('--replay', action='store_true',
                        help='用真实账本回放改造前后的超支判定')
    parser.add_argument('--date', default='', help='回放日期 YYYY-MM-DD')
    parser.add_argument('--token-log', default=str(DEFAULT_TOKEN_LOG))
    parser.add_argument('--task-ledger', default=str(DEFAULT_TASK_LEDGER))
    parser.add_argument('--config', default=str(DEFAULT_CONFIG))
    parser.add_argument('--out', default='', help='回放逐行明细 CSV 落盘路径')
    parser.add_argument('--before-budget', type=float, default=None,
                        help='台账无派单预算时，改造前口径按该预算判（复现手填 8/10/12）')
    args = parser.parse_args(argv)
    if not args.replay:
        parser.print_help()
        return 0
    if not args.date:
        print('缺少 --date YYYY-MM-DD', file=sys.stderr)
        return 2
    out = Path(args.out) if args.out else (
        ROOT / 'work' / 'logs' / f'token_budget_replay_{args.date}.csv')
    summary = replay(Path(args.token_log), Path(args.task_ledger), args.date,
                     config=Path(args.config), out=out,
                     before_budget=args.before_budget)
    print(' '.join(f'{key}={value}' for key, value in summary.items()))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
