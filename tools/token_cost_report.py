#!/usr/bin/env python3
"""token 消耗复核报告（只读，标准库）。

读取 token 流水 CSV（字段：日期、会话主题、类型、工具调用数、耗时分钟、是否超支、归因类别、项目标识），
输出四项复核结论，供「每 5 单 / 每周（以先到为准）」的强制复核使用：

1. 按类型的单均调用数与单均耗时；
2. 超支项清单与四类归因分布（重复摸底 / 上下文重建 / 回报灌水 / 无效重试）；
3. 度量缺失行数与缺失率（缺 calls 或 time，属待办台账 A 类）；
4. 近两轮（默认每 5 单为一轮）均值对比，判定连降 / 反弹 / 混合；
5. 异常值（调用数或耗时显著偏离，稳健 Z 分数）。

超支判定：调用数或耗时超过**同类单均值（排除自身）的 1.5 倍**；同类只有 1 条记录时
没有同类基线，判为「样本不足」而不跨类型借用。超支项若归因不在四类内，判为
「未归类」，说明基线本身有问题，应先修基线。

用法::

    python tools/token_cost_report.py
    python tools/token_cost_report.py --log <token_log.csv> --json
    python tools/token_cost_report.py --reminder   # 定时任务入口，触发时只输出一行
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
# 默认只读本项目流水（与 logs/task_ledger.csv 同级，按 .gitignore 不入库）；
# 跨项目汇总必须显式传 --log 指向另一张表，不做隐式合并。
DEFAULT_LOG = ROOT / 'logs' / 'token_log.csv'
DEFAULT_STATE = ROOT / 'logs' / 'token_cost_reminder_state.json'

COLUMNS = {
    'date': '日期',
    'topic': '会话主题',
    'kind': '类型',
    'calls': '工具调用数',
    'duration': '耗时分钟',
    'overrun': '是否超支',
    'attribution': '归因类别',
    'project': '项目标识',
}
REQUIRED = ('date', 'topic', 'kind', 'calls', 'duration')
UNLABELED_PROJECT = '未标注'
ATTRIBUTIONS = ('重复摸底', '上下文重建', '回报灌水', '无效重试')
UNKNOWN_VALUES = {'', '-', 'unknown', 'none', 'null', 'unmeasured'}
OVERRUN_FACTOR = 1.5
REMINDER_DAYS = 7
Z_THRESHOLD = 3.5


@dataclass
class Task:
    """一条 token 流水记录。"""

    index: int
    date: str
    topic: str
    kind: str
    calls: float | None
    duration: float | None
    overrun_flag: bool
    attribution: str
    project: str


def _num(value: Any) -> float | None:
    text = str(value or '').strip()
    if text.lower() in UNKNOWN_VALUES:
        return None
    try:
        number = float(text)
    except ValueError:
        return None
    return number if number >= 0 else None


def _mean(values: list[float]) -> float | None:
    return sum(values) / len(values) if values else None


def _median(values: list[float]) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2


def _pstdev(values: list[float]) -> float:
    if len(values) < 2:
        return 0.0
    average = sum(values) / len(values)
    return (sum((value - average) ** 2 for value in values) / len(values)) ** 0.5


def _parse_date(text: str) -> date | None:
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def read_rows(path: Path) -> tuple[list[Task], str]:
    """读取流水；返回 (记录, 错误说明)。文件不存在或为空返回空记录与空说明。"""
    if not path.is_file():
        return [], f'数据文件不存在：{path}'
    try:
        with path.open('r', encoding='utf-8-sig', newline='') as handle:
            reader = csv.DictReader(handle)
            names = [str(name).strip() for name in (reader.fieldnames or [])]
            missing = [COLUMNS[key] for key in REQUIRED if COLUMNS[key] not in names]
            if missing:
                return [], f'缺少必需列：{"、".join(missing)}（实际列：{"、".join(names)}）'
            tasks: list[Task] = []
            for raw in reader:
                raw.pop(None, None)
                row = {str(k).strip(): str(v or '').strip()
                       for k, v in raw.items() if k is not None}
                if not any(row.values()):
                    continue
                tasks.append(Task(
                    index=len(tasks),
                    date=row.get(COLUMNS['date'], ''),
                    topic=row.get(COLUMNS['topic'], '') or '（未命名）',
                    kind=row.get(COLUMNS['kind'], '') or '未分类',
                    calls=_num(row.get(COLUMNS['calls'])),
                    duration=_num(row.get(COLUMNS['duration'])),
                    overrun_flag=row.get(COLUMNS['overrun'], '') == '是',
                    attribution=row.get(COLUMNS['attribution'], '') or '-',
                    project=row.get(COLUMNS['project'], '') or UNLABELED_PROJECT,
                ))
    except OSError as exc:
        return [], f'读取失败：{exc}'
    if not tasks:
        return [], f'数据文件无记录（仅表头或空文件）：{path}'
    return tasks, ''


def _baseline(task: Task, tasks: list[Task], field: str) -> tuple[float | None, str]:
    """同类单均值（排除自身）；同类无其它样本时返回 None，不跨类型借用基线。"""
    value = getattr(task, field)
    if value is None:
        return None, ''
    peers = [getattr(t, field) for t in tasks
             if t.index != task.index and t.kind == task.kind
             and getattr(t, field) is not None]
    if not peers:
        return None, '同类样本不足'
    baseline = _mean([float(v) for v in peers if v is not None])
    return baseline, '同类'


def compute_overruns(tasks: list[Task]) -> list[dict[str, Any]]:
    """按「同类均值 1.5 倍」逐条判定超支。"""
    results: list[dict[str, Any]] = []
    for task in tasks:
        triggers: list[str] = []
        ratio = 0.0
        sources: list[str] = []
        for field, label in (('calls', '调用'), ('duration', '耗时')):
            value = getattr(task, field)
            baseline, source = _baseline(task, tasks, field)
            if value is None or not baseline:
                continue
            current = value / baseline
            sources.append(f'{label}:{source}')
            ratio = max(ratio, current)
            if current > OVERRUN_FACTOR:
                triggers.append(f'{label}×{current:.2f}')
        rule_hit = bool(triggers)
        if not rule_hit and not task.overrun_flag:
            continue
        classified = task.attribution in ATTRIBUTIONS
        results.append({
            'index': task.index,
            'date': task.date,
            'topic': task.topic,
            'kind': task.kind,
            'calls': task.calls,
            'duration': task.duration,
            'rule_hit': rule_hit,
            'flags': triggers,
            'ratio': round(ratio, 2),
            'baseline_source': '；'.join(sources),
            'recorded': task.overrun_flag,
            'attribution': task.attribution,
            'classified': classified,
        })
    return results


def project_counts(tasks: list[Task]) -> dict[str, int]:
    """按项目标识计数，用于观察「量化项目单数与流水行数」的覆盖率。"""
    counts: dict[str, int] = {}
    for task in tasks:
        counts[task.project] = counts.get(task.project, 0) + 1
    return dict(sorted(counts.items(), key=lambda item: (-item[1], item[0])))


def per_type_stats(tasks: list[Task],
                   overruns: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """按类型汇总单数、单均调用、单均耗时与超支数。"""
    groups: dict[str, list[Task]] = {}
    for task in tasks:
        groups.setdefault(task.kind, []).append(task)
    overrun_count: dict[str, int] = {}
    for item in overruns:
        overrun_count[item['kind']] = overrun_count.get(item['kind'], 0) + 1
    stats: list[dict[str, Any]] = []
    for kind, items in sorted(groups.items()):
        calls = [t.calls for t in items if t.calls is not None]
        durations = [t.duration for t in items if t.duration is not None]
        stats.append({
            'kind': kind,
            'count': len(items),
            'avg_calls': round(_mean(calls) or 0.0, 2) if calls else None,
            'avg_duration': round(_mean(durations) or 0.0, 2) if durations else None,
            'max_calls': max(calls) if calls else None,
            'max_duration': max(durations) if durations else None,
            'overruns': overrun_count.get(kind, 0),
        })
    stats.sort(key=lambda item: (-item['count'], item['kind']))
    return stats


def round_comparison(tasks: list[Task], size: int) -> dict[str, Any]:
    """按每 size 单一轮切分，对比最近两个**完整**轮的调用与耗时均值。"""
    ordered = sorted(tasks, key=lambda t: (t.date[:10], t.index))
    rounds: list[list[Task]] = [ordered[i:i + size] for i in range(0, len(ordered), size)]
    rounds = [chunk for chunk in rounds if chunk]
    summary: list[dict[str, Any]] = []
    for number, chunk in enumerate(rounds, start=1):
        calls = [t.calls for t in chunk if t.calls is not None]
        durations = [t.duration for t in chunk if t.duration is not None]
        summary.append({
            'round': number,
            'count': len(chunk),
            'avg_calls': round(_mean(calls) or 0.0, 2) if calls else None,
            'avg_duration': round(_mean(durations) or 0.0, 2) if durations else None,
        })
    result: dict[str, Any] = {'round_size': size, 'rounds': summary, 'verdict': '样本不足'}
    complete = [item for item in summary if item['count'] >= size]
    if len(complete) < 2:
        result['note'] = f'完整轮不足 2 轮（每轮需 {size} 单），无法判定连降 / 反弹'
        return result
    previous, latest = complete[-2], complete[-1]
    result['previous'] = previous
    result['latest'] = latest
    if (previous['avg_calls'] is None or latest['avg_calls'] is None
            or previous['avg_duration'] is None or latest['avg_duration'] is None):
        result['note'] = '最近两轮存在缺失值，无法判定'
        return result
    calls_change = (latest['avg_calls'] - previous['avg_calls']) / previous['avg_calls'] * 100 \
        if previous['avg_calls'] else None
    duration_change = (latest['avg_duration'] - previous['avg_duration']) / previous['avg_duration'] * 100 \
        if previous['avg_duration'] else None
    result['calls_change_pct'] = round(calls_change, 1) if calls_change is not None else None
    result['duration_change_pct'] = round(duration_change, 1) if duration_change is not None else None
    if calls_change is None or duration_change is None:
        result['verdict'] = '混合'
        result['note'] = '上一轮均值为 0，无法算变化率'
    elif calls_change < 0 and duration_change < 0:
        result['verdict'] = '连降'
    elif calls_change > 0 and duration_change > 0:
        result['verdict'] = '反弹'
    else:
        result['verdict'] = '混合'
    return result


def find_anomalies(tasks: list[Task], z_threshold: float) -> list[dict[str, Any]]:
    """稳健 Z 分数（中位数 + MAD，阈值默认 3.5）；MAD 为 0 时退化为均值 + 2σ。
    只标偏高的异常值（成本复核只关心多花了），偏低不报。"""
    anomalies: list[dict[str, Any]] = []
    if len(tasks) < 4:
        return anomalies
    for field, label in (('calls', '调用'), ('duration', '耗时')):
        values = [getattr(t, field) for t in tasks if getattr(t, field) is not None]
        if len(values) < 4:
            continue
        numeric = [float(v) for v in values if v is not None]
        median = _median(numeric)
        if median is None:
            continue
        mad = _median([abs(v - median) for v in numeric]) or 0.0
        average = _mean(numeric) or 0.0
        std = _pstdev(numeric)
        for task in tasks:
            value = getattr(task, field)
            if value is None:
                continue
            if mad > 0:
                score = 0.6745 * (value - median) / mad
                hit = score > z_threshold
                baseline = median
            else:
                threshold = average + 2 * std
                score = (value - average) / std if std > 0 else 0.0
                hit = std > 0 and value > threshold
                baseline = threshold
            if hit:
                anomalies.append({
                    'date': task.date,
                    'topic': task.topic,
                    'kind': task.kind,
                    'field': label,
                    'value': value,
                    'baseline': round(float(baseline), 2),
                    'score': round(score, 2),
                })
    return anomalies


def build_report(tasks: list[Task], source: Path, round_size: int,
                 z_threshold: float = Z_THRESHOLD) -> dict[str, Any]:
    """组装结构化复核结果。"""
    overruns = compute_overruns(tasks)
    distribution = dict.fromkeys(ATTRIBUTIONS, 0)
    unclassified: list[dict[str, Any]] = []
    for item in overruns:
        if item['classified']:
            distribution[item['attribution']] += 1
        else:
            unclassified.append(item)
    unclassified = [item for item in unclassified if item['rule_hit']]
    rounds = round_comparison(tasks, round_size)
    anomalies = find_anomalies(tasks, z_threshold)
    rule_overruns = [item for item in overruns if item['rule_hit']]
    mismatch = [item for item in overruns if item['rule_hit'] != item['recorded']]
    missing_calls = sum(1 for task in tasks if task.calls is None)
    missing_duration = sum(1 for task in tasks if task.duration is None)
    missing_rows = sum(1 for task in tasks
                       if task.calls is None or task.duration is None)
    missing_rate = round(missing_rows / len(tasks), 3) if tasks else 0.0
    verdict = '正常'
    if rule_overruns or anomalies or unclassified or mismatch or missing_rows:
        verdict = '需复核'
    return {
        'source': str(source),
        'rows': len(tasks),
        'projects': project_counts(tasks),
        'per_type': per_type_stats(tasks, rule_overruns),
        'overruns': overruns,
        'overrun_total': len(rule_overruns),
        'attribution': distribution,
        'unclassified': unclassified,
        'mismatch': mismatch,
        'missing_calls': missing_calls,
        'missing_duration': missing_duration,
        'missing_rows': missing_rows,
        'missing_rate': missing_rate,
        'rounds': rounds,
        'anomalies': anomalies,
        'verdict': verdict,
    }


def _one_line(report: dict[str, Any]) -> str:
    rounds = report['rounds']
    if rounds['verdict'] in {'连降', '反弹', '混合'}:
        round_text = (f"近两轮{rounds['verdict']}"
                      f"（调用{rounds.get('calls_change_pct', '?')}%，"
                      f"耗时{rounds.get('duration_change_pct', '?')}%）")
    else:
        round_text = f"近两轮{rounds['verdict']}"
    unclassified = len(report['unclassified'])
    projects = ' '.join(f'{name}:{count}' for name, count in report['projects'].items())
    return (f"[token-cost] {date.today().isoformat()} 复核 | "
            f"{report['rows']} 单（{len(report['per_type'])} 类）| "
            f"项目 {projects or '无'} | "
            f"超支 {report['overrun_total']} 单（未归类 {unclassified}）| "
            f"缺失 {report['missing_rows']} 单（{report['missing_rate']:.1%}）| "
            f"{round_text} | 异常 {len(report['anomalies'])} 个 | "
            f"判定 {report['verdict']}")


def _fmt(value: Any, digits: int = 1) -> str:
    if value is None:
        return '?'
    if isinstance(value, float):
        return f'{value:.{digits}f}'
    return str(value)


def render_markdown(report: dict[str, Any]) -> str:
    """渲染可读报告。"""
    lines = [
        f"# token 消耗复核（数据源：{report['source']}）",
        '',
        f"- 记录 {report['rows']} 单 / {len(report['per_type'])} 类；"
        f"超支 {report['overrun_total']} 单；未归类 {len(report['unclassified'])} 单；"
        f"异常 {len(report['anomalies'])} 个；判定 **{report['verdict']}**",
        '- 项目分布：' + (
            ' / '.join(f'{name} {count} 单'
                       for name, count in report['projects'].items())
            or '无'),
        f"- 度量缺失：缺调用 {report['missing_calls']} 单 / 缺耗时 "
        f"{report['missing_duration']} 单 / 缺任一项 {report['missing_rows']} 单，"
        f"缺失率 {report['missing_rate']:.1%}",
        '- 超支判定：调用数或耗时 > 同类单均值（排除自身）×1.5；'
        '归因仅认四类：' + '、'.join(ATTRIBUTIONS),
        '',
        '## 按类型单均',
        '',
        '| 类型 | 单数 | 单均调用 | 单均耗时(min) | 最大调用 | 最大耗时 | 超支 |',
        '|---|---:|---:|---:|---:|---:|---:|',
    ]
    for stat in report['per_type']:
        lines.append(
            f"| {stat['kind']} | {stat['count']} | {_fmt(stat['avg_calls'], 2)} | "
            f"{_fmt(stat['avg_duration'], 2)} | {_fmt(stat['max_calls'], 0)} | "
            f"{_fmt(stat['max_duration'], 0)} | {stat['overruns']} |")
    lines += [
        '',
        '## 超支项',
        '',
        '| 日期 | 会话 | 类型 | 调用 | 耗时 | 规则命中 | 倍数 | 归因 | 归类 |',
        '|---|---|---|---:|---:|---|---:|---|---|',
    ]
    if not report['overruns']:
        lines.append('| 无 | - | - | - | - | - | - | - | - |')
    for item in report['overruns']:
        flag = item['rule_hit']
        lines.append(
            f"| {item['date']} | {item['topic']} | {item['kind']} | "
            f"{_fmt(item['calls'], 0)} | {_fmt(item['duration'], 1)} | "
            f"{'是' if flag else '否（记录标超支）'} | {item['ratio']:.2f} | "
            f"{item['attribution']} | {'已归类' if item['classified'] else '未归类'} |")
    lines += [
        '',
        '## 归因分布',
        '',
        '| 归因类别 | 数量 |',
        '|---|---:|',
    ]
    for name in ATTRIBUTIONS:
        lines.append(f"| {name} | {report['attribution'][name]} |")
    lines.append(f"| 未归类 | {len(report['unclassified'])} |")
    if report['unclassified']:
        lines.append('')
        lines.append('> 存在未归类超支：归不进四类说明基线本身有问题，应先修基线再复核。')
    if report['mismatch']:
        lines.append('')
        lines.append(f"> 记录与规则判定不一致 {len(report['mismatch'])} 条，需人工确认基线。")
    if report['missing_rows']:
        lines.append('')
        lines.append(f"> 度量缺失 {report['missing_rows']} 单：属待办台账 A 类（会恶化），"
                     '发现即登记，每 5 单复核时复检。')
    rounds = report['rounds']
    lines += [
        '',
        f"## 近两轮均值对比（每 {rounds['round_size']} 单一轮）",
        '',
        '| 轮次 | 单数 | 单均调用 | 单均耗时(min) |',
        '|---|---:|---:|---:|',
    ]
    for item in rounds['rounds']:
        lines.append(f"| 第 {item['round']} 轮 | {item['count']} | "
                     f"{_fmt(item['avg_calls'], 2)} | {_fmt(item['avg_duration'], 2)} |")
    lines.append('')
    if 'latest' in rounds:
        lines.append(
            f"- 判定 **{rounds['verdict']}**：调用环比 "
            f"{_fmt(rounds.get('calls_change_pct'))}%，耗时环比 "
            f"{_fmt(rounds.get('duration_change_pct'))}%")
    else:
        lines.append(f"- 判定 **{rounds['verdict']}**：{rounds.get('note', '')}")
    lines += [
        '',
        '## 异常值',
        '',
        '| 日期 | 会话 | 类型 | 维度 | 数值 | 基线 | 稳健Z |',
        '|---|---|---|---|---:|---:|---:|',
    ]
    if not report['anomalies']:
        lines.append('| 无 | - | - | - | - | - | - |')
    for item in report['anomalies']:
        lines.append(
            f"| {item['date']} | {item['topic']} | {item['kind']} | {item['field']} | "
            f"{_fmt(item['value'], 1)} | {_fmt(item['baseline'], 1)} | {item['score']:.2f} |")
    return '\n'.join(lines) + '\n'


def _read_state(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _write_state(path: Path, total: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {'last_run': date.today().isoformat(), 'last_row_count': total}
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + '\n',
                    encoding='utf-8')


def _reminder_due(state: dict[str, Any], total: int, round_size: int) -> tuple[bool, int]:
    """触发条件：无状态、新增 ≥ round_size 单、距上次 ≥7 天、流水被重写。"""
    if not state:
        return True, total
    last_count = state.get('last_row_count')
    last_total = int(last_count) if isinstance(last_count, int) else 0
    new_rows = total - last_total if total >= last_total else total
    last_day = _parse_date(str(state.get('last_run') or ''))
    days = (date.today() - last_day).days if last_day else REMINDER_DAYS
    return (new_rows >= round_size or days >= REMINDER_DAYS or total < last_total), new_rows


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='token 消耗复核报告（只读，标准库）')
    parser.add_argument('--log', default=str(DEFAULT_LOG), help='token 流水 CSV 路径')
    parser.add_argument('--round-size', type=int, default=5, help='每轮单数，缺省 5')
    parser.add_argument('--z-threshold', type=float, default=Z_THRESHOLD,
                        help='异常值稳健 Z 阈值，缺省 3.5')
    parser.add_argument('--json', action='store_true', help='输出 JSON 而不是 Markdown')
    parser.add_argument('--out', default='', help='写文件路径；缺省只打印到 stdout')
    parser.add_argument('--reminder', action='store_true',
                        help='定时任务入口：满足触发条件时只输出一行摘要')
    parser.add_argument('--force-reminder', action='store_true',
                        help='忽略触发条件，强制输出一行摘要')
    parser.add_argument('--state', default=str(DEFAULT_STATE),
                        help='提醒状态文件路径')
    args = parser.parse_args(argv)

    log_path = Path(args.log)
    tasks, error = read_rows(log_path)
    if error:
        if args.reminder or args.force_reminder:
            if args.force_reminder:
                print(f'[token-cost] 无数据：{error}；本次跳过')
            return 0
        print(f'无数据：{error}', file=sys.stderr)
        print(render_markdown({
            'source': str(log_path), 'rows': 0, 'projects': {}, 'per_type': [],
            'overruns': [], 'overrun_total': 0,
            'attribution': dict.fromkeys(ATTRIBUTIONS, 0),
            'unclassified': [], 'mismatch': [],
            'missing_calls': 0, 'missing_duration': 0,
            'missing_rows': 0, 'missing_rate': 0.0,
            'rounds': {'round_size': args.round_size, 'rounds': [],
                       'verdict': '样本不足', 'note': '无数据'},
            'anomalies': [], 'verdict': '无数据',
        }), end='')
        return 0

    report = build_report(tasks, log_path, args.round_size, args.z_threshold)

    if args.reminder or args.force_reminder:
        state_path = Path(args.state)
        state = _read_state(state_path)
        due, _ = _reminder_due(state, report['rows'], args.round_size)
        if args.force_reminder or due:
            print(_one_line(report))
            _write_state(state_path, report['rows'])
        return 0

    text = (json.dumps(report, ensure_ascii=False, indent=2) + '\n'
            if args.json else render_markdown(report))
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(text, encoding='utf-8')
        print(f'已写入：{out_path}')
    else:
        print(text, end='')
    return 0


if __name__ == '__main__':
    sys.exit(main())
