#!/usr/bin/env python3
"""token 消耗闭环周复核（只读 token_log，产出中文报告 + 机器可读 JSON）。

四步闭环（口径见 `.trae/rules/token-loop.md`）：

1. 度量：按日期 / 周聚合单均调用数与耗时、超支单数及占比、调用数 Top 10；
2. 归因：超支单必须落在「重复摸底 / 上下文重建 / 回报灌水 / 无效重试」四类之一，
   归不进去的单单独列出，并提示「基线可能有问题，应先修基线」；
3. 对比：与上一轮报告 JSON 比较单均调用数——连降两轮判「定稿」，反弹判
   「回滚上一处改动」，并尝试从 CSV 的规则类记录定位回滚目标；
4. 输出：`docs/evidence/<YYYYMMDD>/token闭环周报_<日期>.md` + 同名 `.json`（下轮对比用）。

数据源默认 `g:/data/资产中心/work/token_log.csv`（唯一账本，16 列英文表头
`date,task_id,topic,task_class,source,model,tool_calls,duration_min,input_tokens,output_tokens,total_tokens,overrun,attribution,missing_reason,project,legacy_kind`，
字段以账本实际表头为准、`tools/token_cost_report.py` 的 `COLUMNS` 为唯一真源），可用 `--log` 覆盖。
本仓 `logs/token_log.csv` 为历史草稿，只保留文件、不再作为数据源。
本脚本只读流水，不回写。

用法::

    python tools/token_weekly_review.py
    python tools/token_weekly_review.py --log <token_log.csv> --out-dir work
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_LOG = Path('g:/data/资产中心/work/token_log.csv')
DEFAULT_OUT_DIR = ROOT / 'docs' / 'evidence'
REPORT_PREFIX = 'token闭环周报'

ATTRIBUTIONS = ('重复摸底', '上下文重建', '回报灌水', '无效重试')
UNCLASSIFIED_HINT = '基线可能有问题，应先修基线'
SEPARATORS = re.compile(r'[+＋、,，/;；|]')

#: 中文表头 / 英文表头 → 内部字段。
HEADER_ALIASES = {
    '日期': 'date', 'date': 'date',
    '会话主题': 'topic', 'topic': 'topic', '主题': 'topic',
    '类型': 'kind', 'kind': 'kind', 'task_class': 'kind',
    '工具调用数': 'calls', 'tool_calls': 'calls', 'calls': 'calls', '调用数': 'calls',
    '耗时分钟': 'duration', 'duration_min': 'duration', 'duration': 'duration',
    '是否超支': 'overrun', 'overrun': 'overrun',
    '归因类别': 'attribution', 'attribution': 'attribution',
}
REQUIRED = ('date', 'topic', 'calls', 'duration')
NUMBER_PREFIX = re.compile(r'^\s*(-?\d+(?:\.\d+)?)')
WEEKDAY = ('周一', '周二', '周三', '周四', '周五', '周六', '周日')


@dataclass
class Row:
    date: str
    topic: str
    kind: str
    calls: float | None
    duration: float | None
    estimated: bool
    overrun: bool
    attribution: str

    @property
    def week(self) -> str:
        day = _parse_date(self.date)
        if day is None:
            return '未知周'
        iso = day.isocalendar()
        return f'{iso[0]}-W{iso[1]:02d}'

    @property
    def valid_attributions(self) -> list[str]:
        parts = [part.strip() for part in SEPARATORS.split(self.attribution or '')]
        return [part for part in parts if part in ATTRIBUTIONS]


def _text(value: Any) -> str:
    return '' if value is None else str(value).strip()


def _parse_date(text: str) -> date | None:
    try:
        return date.fromisoformat(_text(text)[:10])
    except ValueError:
        return None


def _parse_number(value: Any) -> tuple[float | None, bool]:
    """解析 ``90(est)`` / ``12.5`` / 空值；返回 (数值, 是否估算)。"""
    text = _text(value)
    if not text or text in {'-', 'unmeasured', 'unknown'}:
        return None, False
    match = NUMBER_PREFIX.match(text)
    if not match:
        return None, False
    number = float(match.group(1))
    return (number if number >= 0 else None), ('est' in text.lower() or '估' in text)


def _read_csv(path: Path) -> tuple[list[Row], str]:
    if not path.is_file():
        return [], f'数据文件不存在：{path}'
    try:
        with path.open('r', encoding='utf-8-sig', newline='') as handle:
            reader = csv.DictReader(handle)
            names = [_text(name) for name in (reader.fieldnames or []) if _text(name)]
            mapping = {name: HEADER_ALIASES[name] for name in names
                       if name in HEADER_ALIASES}
            missing = [field for field in REQUIRED if field not in mapping.values()]
            if missing:
                return [], (f'缺少必需列：{missing}'
                            f'（实际列：{"、".join(names)}）')
            rows: list[Row] = []
            for raw in reader:
                data = {mapping[name]: _text(value) for name, value in raw.items()
                        if name in mapping}
                if not any(data.values()):
                    continue
                calls, calls_est = _parse_number(data.get('calls'))
                duration, duration_est = _parse_number(data.get('duration'))
                attribution = data.get('attribution', '') or ''
                flag = data.get('overrun', '')
                overrun = flag in {'是', 'yes', 'True', 'true', '1'} or bool(
                    [part for part in SEPARATORS.split(attribution)
                     if part.strip() in ATTRIBUTIONS])
                rows.append(Row(
                    date=_text(data.get('date'))[:10],
                    topic=_text(data.get('topic')) or '（未命名）',
                    kind=_text(data.get('kind')) or '-',
                    calls=calls,
                    duration=duration,
                    estimated=calls_est or duration_est,
                    overrun=overrun,
                    attribution=attribution,
                ))
    except OSError as exc:
        return [], f'读取失败：{exc}'
    if not rows:
        return [], f'数据文件无记录：{path}'
    return rows, ''


def _mean(values: Iterable[float]) -> float | None:
    items = list(values)
    return round(sum(items) / len(items), 2) if items else None


def _overrun_stats(rows: list[Row]) -> dict[str, Any]:
    overruns = [row for row in rows if row.overrun]
    return {
        'overrun_count': len(overruns),
        'overrun_rate': round(len(overruns) / len(rows), 3) if rows else 0.0,
    }


def window_label(orders: int, days: int, size: int) -> str:
    """本轮窗口标签；标题与每节标题都必须带，避免与全历史混读。"""
    if days > 0 and orders > 0:
        return f'最近 {days} 日且不超过 {orders} 单（实际 {size} 单）'
    if days > 0:
        return f'最近 {days} 日（实际 {size} 单）'
    return f'最近 {orders} 单（实际 {size} 单）'


def select_window(rows: list[Row], orders: int, days: int = 0) -> list[Row]:
    """取本轮窗口：按日期排序后先按日历日截断，再取最近 orders 单。"""
    ordered = [row for _, row in sorted(enumerate(rows),
                                        key=lambda item: (item[1].date, item[0]))]
    if days > 0:
        dates = [_parse_date(row.date) for row in ordered]
        known = [day for day in dates if day is not None]
        if known:
            cutoff = max(known) - timedelta(days=days - 1)
            ordered = [row for row, day in zip(ordered, dates, strict=True)
                       if day is not None and day >= cutoff]
    if orders > 0:
        ordered = ordered[-orders:]
    return ordered


def aggregate(rows: list[Row]) -> dict[str, Any]:
    """按日 / 周聚合单均调用与耗时、超支数与占比，并给调用数 Top 10。"""
    by_day: dict[str, list[Row]] = {}
    by_week: dict[str, list[Row]] = {}
    for row in rows:
        by_day.setdefault(row.date, []).append(row)
        by_week.setdefault(row.week, []).append(row)

    def _bucket(groups: dict[str, list[Row]]) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for key in sorted(groups):
            items = groups[key]
            calls = [item.calls for item in items if item.calls is not None]
            durations = [item.duration for item in items if item.duration is not None]
            stats = _overrun_stats(items)
            result.append({
                'key': key,
                'count': len(items),
                'avg_calls': _mean(calls),
                'avg_duration': _mean(durations),
                **stats,
            })
        return result

    ranked: list[tuple[float, Row]] = []
    for row in rows:
        calls = row.calls
        if calls is None:
            continue
        ranked.append((calls, row))
    ranked.sort(key=lambda item: (-item[0], item[1].date, item[1].topic))
    ordered = [row for _, row in ranked]
    top10 = [{
        'date': row.date,
        'topic': row.topic,
        'kind': row.kind,
        'calls': row.calls,
        'duration': row.duration,
        'overrun': row.overrun,
        'attribution': row.attribution or '-',
        'estimated': row.estimated,
    } for row in ordered[:10]]

    all_calls = [row.calls for row in rows if row.calls is not None]
    all_durations = [row.duration for row in rows if row.duration is not None]
    overall = {
        'count': len(rows),
        'avg_calls': _mean(all_calls),
        'avg_duration': _mean(all_durations),
        **_overrun_stats(rows),
    }
    return {'overall': overall, 'by_day': _bucket(by_day),
            'by_week': _bucket(by_week), 'top10': top10}


def attribute(rows: list[Row]) -> dict[str, Any]:
    """超支单归因：四类计数 + 归不进去的单（附修基线提示）。"""
    counts = dict.fromkeys(ATTRIBUTIONS, 0)
    unclassified: list[dict[str, Any]] = []
    for row in rows:
        if not row.overrun:
            continue
        valid = row.valid_attributions
        if not valid:
            unclassified.append({
                'date': row.date,
                'topic': row.topic,
                'calls': row.calls,
                'duration': row.duration,
                'attribution': row.attribution or '-',
            })
            continue
        for name in dict.fromkeys(valid):
            counts[name] += 1
    return {
        'counts': counts,
        'overrun_rows': sum(1 for row in rows if row.overrun),
        'unclassified': unclassified,
        'hint': UNCLASSIFIED_HINT if unclassified else '',
    }


def rule_records(rows: list[Row]) -> list[dict[str, Any]]:
    """CSV 中的规则类记录（类型 / 主题含「规则」），用于反弹时定位回滚目标。"""
    hits = [row for row in rows
            if '规则' in row.kind or '规则' in row.topic or 'rule' in row.kind.lower()]
    hits.sort(key=lambda row: (row.date, row.topic))
    return [{'date': row.date, 'topic': row.topic, 'kind': row.kind}
            for row in hits[-5:]]


def previous_report(out_dir: Path, today: str) -> Path | None:
    """取 out_dir 下日期早于 today 的最近一份周报 JSON。"""
    candidates: list[tuple[str, Path]] = []
    for path in out_dir.glob(f'{REPORT_PREFIX}_*.json'):
        match = re.search(r'_(\d{4}-\d{2}-\d{2})\.json$', path.name)
        if match and match.group(1) < today:
            candidates.append((match.group(1), path))
    return max(candidates)[1] if candidates else None


def _previous_window_avg(previous: dict[str, Any]) -> float | None:
    """取上一轮报告的本轮窗口单均调用；旧报告无 windows 时回退到全历史。"""
    window = previous.get('windows', {}).get('current', {})
    avg = window.get('metrics', {}).get('overall', {}).get('avg_calls')
    if avg is not None:
        return avg
    return previous.get('metrics', {}).get('overall', {}).get('avg_calls')


def compare(current: float | None, previous: dict[str, Any] | None,
            rules: list[dict[str, Any]], scope: str) -> dict[str, Any]:
    """只用本轮窗口的单均调用比较：连降两轮判定稿，反弹判回滚。"""
    if previous is None:
        return {'verdict': '首轮', 'previous_date': None,
                'previous_avg_calls': None, 'calls_change_pct': None,
                'decline_streak': 0, 'rollback_target': None, 'window': scope,
                'note': '无上一轮报告，建立基线，不判定连降 / 反弹'}
    prev_avg = _previous_window_avg(previous)
    prev_streak = int(previous.get('comparison', {}).get('decline_streak') or 0)
    base = {'previous_date': previous.get('date'),
            'previous_avg_calls': prev_avg, 'window': scope}

    def _change() -> float | None:
        if current is None or not prev_avg:
            return None
        return round((current - prev_avg) / prev_avg * 100, 1)

    change = _change()
    if change is None:
        return {**base, 'verdict': '无法判定', 'calls_change_pct': None,
                'decline_streak': 0, 'rollback_target': None,
                'note': '上一轮或本轮单均调用缺失，无法判定'}
    if change < 0:
        streak = prev_streak + 1
        verdict = '定稿' if streak >= 2 else '下降（未定稿）'
        note = (f'单均调用连降 {streak} 轮，判定定稿，保持现行改动'
                if streak >= 2 else '单均调用下降 1 轮，需再降一轮才判定稿')
        return {**base, 'verdict': verdict, 'calls_change_pct': change,
                'decline_streak': streak, 'rollback_target': None, 'note': note}
    if change > 0:
        target = rules[-1] if rules else None
        note = ('单均调用反弹，回滚上一处改动'
                + (f"：{target['date']} {target['topic']}" if target
                   else '；CSV 中未定位到规则变更记录，需人工确认回滚目标'))
        return {**base, 'verdict': '回滚', 'calls_change_pct': change,
                'decline_streak': 0, 'rollback_target': target, 'note': note}
    return {**base, 'verdict': '持平', 'calls_change_pct': 0.0,
            'decline_streak': prev_streak, 'rollback_target': None,
            'note': '单均调用与上一轮持平，不判定'}


def build_report(rows: list[Row], source: Path, previous: dict[str, Any] | None,
                 rules: list[dict[str, Any]], today: str,
                 window_orders: int = 10, window_days: int = 0) -> dict[str, Any]:
    window_rows = select_window(rows, window_orders, window_days)
    label = window_label(window_orders, window_days, len(window_rows))
    history_label = f'全历史（累计 {len(rows)} 单）'
    current_metrics = aggregate(window_rows)
    current_attribution = attribute(window_rows)
    report: dict[str, Any] = {
        'date': today,
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'source': str(source),
        'window': {'orders': window_orders, 'days': window_days,
                   'size': len(window_rows), 'label': label},
        'windows': {
            'current': {'label': label, 'rows': len(window_rows),
                        'metrics': current_metrics,
                        'attribution': current_attribution},
            'history': {'label': history_label, 'rows': len(rows),
                        'metrics': aggregate(rows),
                        'attribution': attribute(rows)},
        },
        'metrics': aggregate(rows),
        'attribution': attribute(rows),
        'rule_records': rules,
    }
    window_rules = rule_records(window_rows)
    report['comparison'] = compare(
        current_metrics['overall']['avg_calls'], previous,
        window_rules or rules, label)
    return report


def _fmt(value: Any, digits: int = 1) -> str:
    if value is None:
        return '?'
    return f'{value:.{digits}f}' if isinstance(value, float) else str(value)


def _scope_metrics_lines(metrics: dict[str, Any], attribution: dict[str, Any],
                         scope: str) -> list[str]:
    overall = metrics['overall']
    lines = [
        f'- 单数：{overall["count"]}',
        f'- 单均调用：{_fmt(overall["avg_calls"], 2)} 次',
        f'- 单均耗时：{_fmt(overall["avg_duration"], 2)} 分钟',
        f'- 超支：{overall["overrun_count"]} 单，占比 {overall["overrun_rate"]:.1%}',
        '',
        f'#### 按周（{scope}）',
        '',
        '| 周 | 单数 | 单均调用 | 单均耗时(min) | 超支单数 | 超支占比 |',
        '|---|---:|---:|---:|---:|---:|',
    ]
    for item in metrics['by_week']:
        lines.append(
            f"| {item['key']} | {item['count']} | {_fmt(item['avg_calls'], 2)} | "
            f"{_fmt(item['avg_duration'], 2)} | {item['overrun_count']} | "
            f"{item['overrun_rate']:.1%} |")
    lines += [
        '',
        f'#### 按日（{scope}）',
        '',
        '| 日期 | 单数 | 单均调用 | 单均耗时(min) | 超支单数 | 超支占比 |',
        '|---|---:|---:|---:|---:|---:|',
    ]
    for item in metrics['by_day']:
        lines.append(
            f"| {item['key']} | {item['count']} | {_fmt(item['avg_calls'], 2)} | "
            f"{_fmt(item['avg_duration'], 2)} | {item['overrun_count']} | "
            f"{item['overrun_rate']:.1%} |")
    lines += [
        '',
        f'#### 调用数 Top 10（{scope}）',
        '',
        '| 日期 | 会话主题 | 类型 | 调用 | 耗时(min) | 超支 | 归因 |',
        '|---|---|---|---:|---:|---|---|',
    ]
    if not metrics['top10']:
        lines.append('| - | 无 | - | - | - | - | - |')
    for item in metrics['top10']:
        calls = _fmt(item['calls'], 0) + ('（估）' if item['estimated'] else '')
        lines.append(
            f"| {item['date']} | {item['topic']} | {item['kind']} | {calls} | "
            f"{_fmt(item['duration'], 1)} | {'是' if item['overrun'] else '否'} | "
            f"{item['attribution']} |")
    lines += [
        '',
        f'#### 归因分布（{scope}）',
        '',
        '| 归因类别 | 超支单数 |',
        '|---|---:|',
    ]
    for name in ATTRIBUTIONS:
        lines.append(f"| {name} | {attribution['counts'][name]} |")
    lines.append(f"| 无法归因 | {len(attribution['unclassified'])} |")
    if attribution['unclassified']:
        lines += [
            '',
            f"> {UNCLASSIFIED_HINT}（{len(attribution['unclassified'])} 单未落入四类）：",
            '',
            '| 日期 | 会话主题 | 调用 | 耗时(min) | 原归因 |',
            '|---|---|---:|---:|---|',
        ]
        for item in attribution['unclassified']:
            lines.append(
                f"| {item['date']} | {item['topic']} | {_fmt(item['calls'], 0)} | "
                f"{_fmt(item['duration'], 1)} | {item['attribution']} |")
    return lines


def render_markdown(report: dict[str, Any]) -> str:
    current = report['windows']['current']
    history = report['windows']['history']
    comparison = report['comparison']
    current_scope = f'本轮窗口：{current["label"]}'
    history_scope = f'全历史窗口：{history["label"]}'
    current_avg = current['metrics']['overall']['avg_calls']
    lines = [
        f"# token 消耗闭环周报（{report['date']}，双窗口）",
        '',
        f"- 数据源：`{report['source']}`",
        f"- 本轮窗口：{current['label']}",
        f"- 全历史窗口：{history['label']}",
        '- 判定窗口：**只用本轮窗口**；全历史窗口仅作累计参照，不参与连降 / 反弹判定',
        f"- 本轮判定：**{comparison['verdict']}**（{comparison['note']}）",
        '',
        f'## 一、本轮窗口（{current["label"]}）—— 度量与归因',
        '',
        *_scope_metrics_lines(current['metrics'], current['attribution'], current_scope),
        '',
        f'## 二、本轮判定（仅本轮窗口：{current["label"]}）',
        '',
        f"- 上一轮日期：{comparison['previous_date'] or '无'}",
        f"- 上一轮窗口单均调用：{_fmt(comparison['previous_avg_calls'], 2)}",
        f"- 本轮窗口单均调用：{_fmt(current_avg, 2)}"
        f"（变化 {_fmt(comparison['calls_change_pct'])}%）",
        f"- 连降轮数：{comparison['decline_streak']}",
        f"- 判定：**{comparison['verdict']}** —— {comparison['note']}",
    ]
    target = comparison['rollback_target']
    if target:
        lines.append(
            f"- 建议回滚目标：{target['date']} `{target['topic']}`（类型 {target['kind']}）")
    lines += [
        '',
        f'## 三、全历史窗口（{history["label"]}）—— 度量与归因',
        '',
        *_scope_metrics_lines(history['metrics'], history['attribution'], history_scope),
        '',
        '## 四、规则变更记录（全历史窗口，反弹时作回滚候选）',
        '',
    ]
    if report['rule_records']:
        for item in report['rule_records']:
            lines.append(f"- {item['date']} {item['topic']}（{item['kind']}）")
    else:
        lines.append('- CSV 中无规则类记录')
    return '\n'.join(lines) + '\n'


def _load_json(path: Path) -> dict[str, Any] | None:
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError):
        return None
    return payload if isinstance(payload, dict) else None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='token 消耗闭环周复核（只读，双窗口）')
    parser.add_argument('--log', default=str(DEFAULT_LOG), help='token 流水 CSV')
    parser.add_argument('--out-dir', default='',
                        help='报告输出目录（缺省 docs/evidence/<YYYYMMDD>/）')
    parser.add_argument('--date', default=date.today().isoformat(), help='报告日期')
    parser.add_argument('--previous', default='', help='上一轮报告 JSON；缺省自动发现')
    parser.add_argument('--window-orders', type=int, default=10,
                        help='本轮窗口：最近 N 单（默认 10）')
    parser.add_argument('--window-days', type=int, default=0,
                        help='本轮窗口：最近 N 个日历日，0 表示不按日期截断')
    args = parser.parse_args(argv)

    rows, error = _read_csv(Path(args.log))
    if error:
        print(f'无数据：{error}', file=sys.stderr)
        return 1
    out_dir = (Path(args.out_dir) if args.out_dir
               else DEFAULT_OUT_DIR / args.date.replace('-', ''))
    out_dir.mkdir(parents=True, exist_ok=True)
    previous_path = (Path(args.previous) if args.previous
                     else previous_report(out_dir, args.date))
    previous = _load_json(previous_path) if previous_path else None
    rules = rule_records(rows)
    report = build_report(rows, Path(args.log), previous, rules, args.date,
                          window_orders=args.window_orders,
                          window_days=args.window_days)

    md_path = out_dir / f'{REPORT_PREFIX}_{args.date}.md'
    json_path = out_dir / f'{REPORT_PREFIX}_{args.date}.json'
    md_path.write_text(render_markdown(report), encoding='utf-8')
    json_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(f"报告：{md_path}\nJSON：{json_path}\n"
          f"本轮窗口：{report['window']['label']}\n"
          f"判定：{report['comparison']['verdict']}")
    return 0


if __name__ == '__main__':
    sys.exit(main())
