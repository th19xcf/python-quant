#!/usr/bin/env python3
"""token 消耗复核报告（标准库，读取 + 可选回写）。

流水结构（列名即 CSV 表头，机器消费统一英文）::

    date, task_id, topic, task_class, source, model, tool_calls, duration_min,
    input_tokens, output_tokens, total_tokens, overrun, attribution,
    missing_reason, project, legacy_kind

- 主键：``date + task_id``；
- ``task_class``：收敛为 8 类（见 :data:`TASK_CLASSES`）；
- ``model``：会话模型名，取不到写 ``unmeasured``；
- ``input_tokens`` / ``output_tokens`` / ``total_tokens``：真实计量，取不到写
  ``unmeasured`` 并在 ``missing_reason`` 注明原因，不估算成 0；
- 旧表（中文 7/8 列）仍可读：读取时按 :data:`LEGACY_KIND_MAP` 映射到 8 类，
  并合成 ``legacy-<yyyymmdd>-<nn>`` 形式的 ``task_id``，不丢行、不丢字段。

输出六项复核结论：

1. 按 ``task_class × model`` 的单均基线与超支数；
2. 单日度量缺失率（缺 calls / 缺 duration / 缺任一）；
3. 超支项与四类归因分布；
4. 近两轮（默认每 5 单）均值对比；
5. 异常值（稳健 Z 分数）；
6. 项目 / 分类 / 模型分布。

代理口径：真实 token 本机取不到时，以 ``tool_calls`` 与 ``duration_min`` 为主度量，
按 ``task_class`` 分层（``model`` 有实测且同组 ≥2 单时细化为 ``task_class × model``），
基线取组内 P50 / P75；token 有实测值时才参与判定，缺失不影响 calls / 耗时的结论。

重复记账口径（2026-12-22 定版）：同日同主题的补记 / 重跑 / 镜像回写 / 收尾再刷各
追加一行，**一律保留、不合并、不删行**。分组键 ``date|normalize(topic)``（全半角、
空白、大小写与「补记 / 重跑 / 续」等后缀归一）只作派生列，可选 ``--groups-out``
导出旁挂映射；报表同时给组级与行级两套视图，组内调用与耗时求和并标注行数，
行级口径（覆盖率分母 = 原始行、基线、超支判定）不变，组级合计只作参考。

超支判定：调用数、耗时或输出 token 超过同组 P75（排除自身）的 1.5 倍；组内单数 <2
判「不足，不判定」，不跨组借用。``--writeback --apply`` 把脚本判定的 ``overrun`` 与
默认 ``attribution`` 回写 CSV，人工已填的四类归因不覆盖，超支判定不再依赖手填。

阈值红灯：单日度量缺失率 >20%（并冻结趋势判定）、流水行覆盖 <95%、未归类超支 ≥2、
单任务调用数 >72（触发复盘提示）。

``--reminder``（定时入口）除原阈值窗口外，只要出现**新增红灯**或**新增超支单**当次
就输出（红灯项、超支单数、涉及类型与日期），无新增时静默；同一 ``task_class`` 连续
2 轮复核超支即把该类默认预算下调一档（写回 ``config/token_class_budgets.json``，派单时
由 ``task_ledger.py add --task-class`` 读取写入台账 ``budget_calls``）；当日
``token_gate_skip`` 行保持未销账，缺责任人时次日复核自动在 ``docs/ops/todo_ledger.csv``
追加一条「待派」并输出「需派单」。

用法::

    python tools/token_cost_report.py
    python tools/token_cost_report.py --log <token_log.csv> --json
    python tools/token_cost_report.py --writeback --apply   # 回写超支判定
    python tools/token_cost_report.py --reminder            # 定时任务入口
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import sys
import unicodedata
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parents[1]
try:  # 以模块导入（tests）与以脚本运行（python tools/xxx.py）两种入口都要能读同源实现
    from tools import todo_ledger, token_budget
except ImportError:  # pragma: no cover - 脚本直跑时的 sys.path[0] 是 tools/
    import todo_ledger  # type: ignore[no-redef]
    import token_budget  # type: ignore[no-redef]
# 唯一账本 = 仓库内 logs/token_log.csv（沙箱可写，日更 flush 与 finalize 都写这里）；
# 不再向 G:\data\资产中心 镜像，所有读写都只针对仓库内这一张表。
DEFAULT_LOG = ROOT / 'logs' / 'token_log.csv'
DEFAULT_STATE = ROOT / 'logs' / 'token_cost_reminder_state.json'
DEFAULT_LEDGER = ROOT / 'logs' / 'task_ledger.csv'

COLUMNS = {
    'date': 'date',
    'task_id': 'task_id',
    'topic': 'topic',
    'task_class': 'task_class',
    'source': 'source',
    'model': 'model',
    'calls': 'tool_calls',
    'duration': 'duration_min',
    'input_tokens': 'input_tokens',
    'output_tokens': 'output_tokens',
    'total_tokens': 'total_tokens',
    'overrun': 'overrun',
    'attribution': 'attribution',
    'missing_reason': 'missing_reason',
    'project': 'project',
    'legacy_kind': 'legacy_kind',
}
FIELDS = list(COLUMNS.values())
REQUIRED = ('date', 'task_id', 'topic', 'task_class', 'calls', 'duration')
TOKEN_FIELDS = ('input_tokens', 'output_tokens', 'total_tokens')

# 旧表（中文表头）字段与必需列；迁移与兼容读取共用。
LEGACY_COLUMNS = {
    'date': '日期',
    'topic': '会话主题',
    'kind': '类型',
    'calls': '工具调用数',
    'duration': '耗时分钟',
    'overrun': '是否超支',
    'attribution': '归因类别',
    'project': '项目标识',
}
LEGACY_REQUIRED = ('date', 'topic', 'kind', 'calls', 'duration')

#: 8 类任务：研究回测 / 数据治理 / 工程实现 / 核查测试 / 规则治理 / 文档收口 / 运维日更 / 查询轻量。
TASK_CLASSES = (
    'research', 'data', 'engineering', 'verification', 'rules', 'docs', 'ops', 'query',
)
TASK_CLASS_LABELS = {
    'research': '研究回测',
    'data': '数据治理',
    'engineering': '工程实现',
    'verification': '核查测试',
    'rules': '规则治理',
    'docs': '文档收口',
    'ops': '运维日更',
    'query': '查询轻量',
}
#: 存量 23 种「类型」到 8 类的固定映射（映射表见 docs/ops/token流水分类映射_2026-12-08.md）。
LEGACY_KIND_MAP = {
    '核查': 'verification',
    '测试': 'verification',
    'test': 'verification',
    '量化': 'verification',
    '规则治理': 'rules',
    'rules': 'rules',
    '治理': 'rules',
    '查询': 'query',
    'feat': 'engineering',
    'fix': 'engineering',
    '修复': 'engineering',
    'code': 'engineering',
    '实现': 'engineering',
    'task': 'engineering',
    '执行': 'engineering',
    'data': 'data',
    '数据回补': 'data',
    '数据治理': 'data',
    '回测': 'research',
    'docs': 'docs',
    '收口': 'docs',
    '收尾': 'docs',
    'chore': 'ops',
}

UNLABELED_PROJECT = '未标注'
UNMEASURED = 'unmeasured'
ATTRIBUTIONS = token_budget.WASTE_ATTRIBUTIONS
UNKNOWN_VALUES = {'', '-', 'unknown', 'none', 'null', UNMEASURED}
OVERRUN_FACTOR = 1.5
REMINDER_DAYS = 7
Z_THRESHOLD = 3.5
#: 单任务调用数硬提示线：超过即提示复盘（不直接判超支）。
REVIEW_CALLS = 72
#: 单日度量缺失率红灯线，命中即冻结趋势判定。
DAILY_MISSING_RED = 0.20
#: 流水行覆盖红灯线（量化流水行 / 台账任务数）。
COVERAGE_RED = 0.95
#: 未归类超支红灯线。
UNCLASSIFIED_RED = 2
#: 组内样本不足时的统一标注，禁止给判定结论。
INSUFFICIENT_LABEL = '不足，不判定'
#: token 计量修复生效日：此前落库的行与 ``source=legacy`` 视为「历史不可补」，
#: 此后仍未采集到 token 的行单独计「新单未采集」，两者不混成一个缺失数。
METERING_SINCE = '2026-12-10'
#: 缺测判定滚动窗口天数：只有窗口内的新缺测才影响 verdict 与趋势判定。
RECENT_WINDOW_DAYS = 7
#: 历史不可补的缺测标记：含此标记的行不进窗口分母，只计入历史累计披露。
LEGACY_MISSING_REASON = 'legacy_unmeasured'
#: 「重复行保留、按组汇总」生效日（2026-12-22 定版）。同日同主题的补记 / 重跑 /
#: 镜像回写 / 收尾再刷各追加一行，物理合并会让行覆盖从 6 成掉到 3 成、缺口变大，
#: 因此只做分组标记与组内求和，不合并、不删行；行级口径（覆盖率分母、基线、
#: 超支判定）一律不变，组级合计只作参考。
GROUP_SINCE = '2026-12-22'
#: 分组键的可选落列名：CSV 若出现该列则优先采用其值，缺列即按派生规则现算，
#: 存量 16 列旧行不需回填（向后兼容点，见 `docs/ops/token流水分类映射_2026-12-08.md`）。
GROUP_KEY_COLUMN = 'group_key'
#: 主题归一化时剥掉的重复记账后缀（补记 / 重跑 / 镜像回写等）。
GROUP_TOPIC_SUFFIXES = ('补记', '补录', '重跑', '重刷', '复跑', '镜像回写', '续')
#: 主题归一化时从两端剥掉的标点。
GROUP_EDGE_PUNCT = ' -—_·:：,，;；/\\|()（）[]【】'
#: 缺因三档归属：``collectable`` 本机有源可采 / ``external`` 需服务端用量或外部导出 /
#: ``history`` 计量上线前落库不可补。元组顺序即匹配优先级（具体标记在前，
#: 通用「未取到」放最后），保证同一段文本只归到一档。
MISSING_REASON_CLASSES = (
    ('no_token_metering', 'history'),
    ('legacy_unmeasured', 'history'),
    ('tokens:本机无逐会话 token 计量', 'external'),
    ('model:无会话模型缓存', 'collectable'),
    ('未取到', 'external'),
)
MISSING_REASON_CLASS_LABELS = {
    'collectable': '能采未采',
    'external': '需外部提供',
    'history': '历史不可补',
}
MISSING_REASON_CLASS_ORDER = ('collectable', 'external', 'history')
#: 连续几次复核超支才把该类默认预算下调一档。
DOWNGRADE_STREAK = 2
#: 门禁逃生口留痕（``finalize_commit`` 写，tab 分隔：时间 / 主题 / 理由 / 责任人）。
DEFAULT_GATE_SKIP_LOG = ROOT / 'work' / 'logs' / 'token_gate_skip.log'
#: 「需派单」条目落点：与 ``todo_ledger`` 同一本台账，不另开清单。
DEFAULT_TODO_LEDGER = ROOT / 'docs' / 'ops' / 'todo_ledger.csv'
#: 各类默认预算配置：复核下调写回这里，派单由 ``task_ledger.py`` 读取。
DEFAULT_BUDGET_CONFIG = token_budget.DEFAULT_CONFIG


@dataclass
class Task:
    """一条 token 流水记录（缺失值统一为 ``None``）。"""

    index: int
    date: str
    task_id: str
    topic: str
    group_key: str
    task_class: str
    source: str
    model: str
    calls: float | None
    duration: float | None
    input_tokens: float | None
    output_tokens: float | None
    total_tokens: float | None
    overrun_flag: bool
    attribution: str
    missing_reason: str
    project: str
    legacy_kind: str


def _text(value: Any) -> str:
    return '' if value is None else str(value).strip()


def _num(value: Any) -> float | None:
    text = _text(value)
    if text.lower() in UNKNOWN_VALUES:
        return None
    try:
        number = float(text)
    except ValueError:
        return None
    return number if number >= 0 else None


def normalize_topic(topic: Any) -> str:
    """主题归一化：全半角、大小写、空白、标点与重复记账后缀一律吸收。

    只用于分组键，不改写行内 ``topic`` 原文；同一天里「同一单」被补记 / 重跑 /
    镜像回写时主题常有空格、全角括号或「（补记）」后缀差异，归一化后落同一组。
    """
    text = unicodedata.normalize('NFKC', _text(topic)).lower()
    text = re.sub(r'\s+', '', text.replace('\u3000', ' '))
    changed = True
    while changed and text:
        changed = False
        stripped = text.strip(GROUP_EDGE_PUNCT)
        if stripped != text:
            text = stripped
            changed = True
        for suffix in GROUP_TOPIC_SUFFIXES:
            if text.endswith(suffix):
                text = text[: -len(suffix)]
                changed = True
    return text


def make_group_key(day: Any, topic: Any) -> str:
    """稳定分组键：``YYYY-MM-DD|归一化主题``（同日同主题落同一组）。"""
    return f'{_text(day)[:10]}|{normalize_topic(topic)}'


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


def _percentile(values: list[float], quantile: float) -> float | None:
    """线性插值分位数（P50=0.5 / P75=0.75）；空表返回 ``None``。"""
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * quantile
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def _round_opt(value: float | None, digits: int) -> float | None:
    return round(value, digits) if value is not None else None


def _parse_date(text: str) -> date | None:
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def is_legacy_header(names: Iterable[str]) -> bool:
    """旧表判据：含「日期/会话主题/类型/工具调用数/耗时分钟」且没有 ``task_id``。"""
    values = {_text(name) for name in names}
    return (COLUMNS['task_id'] not in values
            and all(LEGACY_COLUMNS[key] in values for key in LEGACY_REQUIRED))


def _measure(text: str, field: str, reasons: list[str]) -> str:
    """数值原样保留；空值/unknown 统一为 ``unmeasured`` 并登记缺因。"""
    value = _text(text)
    if value.lower() in UNKNOWN_VALUES:
        reasons.append(f'{field}:历史行未记录')
        return UNMEASURED
    return value


def legacy_rows_to_new(rows: Iterable[dict[str, Any]]) -> list[dict[str, str]]:
    """存量旧行迁移为当前结构：不丢行、不丢字段，原「类型」留在 ``legacy_kind``。

    ``task_id`` 按日期内文件顺序合成 ``legacy-<yyyymmdd>-<nn>``，同一份文件多次
    迁移结果一致；``task_class`` 按 :data:`LEGACY_KIND_MAP` 映射，未登记类型落到
    ``ops`` 并在 ``missing_reason`` 里注明 ``task_class:未登记类型``。
    """
    counters: dict[str, int] = {}
    converted: list[dict[str, str]] = []
    for raw in rows:
        day = _text(raw.get(LEGACY_COLUMNS['date']))
        counters[day] = counters.get(day, 0) + 1
        kind = _text(raw.get(LEGACY_COLUMNS['kind']))
        reasons: list[str] = []
        task_class = LEGACY_KIND_MAP.get(kind, '')
        if not task_class:
            task_class = 'ops'
            reasons.append(f'task_class:未登记类型「{kind or "空"}」')
        calls = _measure(_text(raw.get(LEGACY_COLUMNS['calls'])), 'tool_calls', reasons)
        duration = _measure(
            _text(raw.get(LEGACY_COLUMNS['duration'])), 'duration_min', reasons)
        attribution = _text(raw.get(LEGACY_COLUMNS['attribution'])) or '-'
        if attribution not in ATTRIBUTIONS:
            attribution = '-'
        overrun = _text(raw.get(LEGACY_COLUMNS['overrun']))
        if overrun not in {'是', '否'}:
            overrun = '否'
        reasons.extend(['model:历史行未记录', 'tokens:历史行未记录'])
        converted.append({
            'date': day,
            'task_id': f'legacy-{day.replace("-", "")}-{counters[day]:02d}',
            'topic': _text(raw.get(LEGACY_COLUMNS['topic'])),
            'task_class': task_class,
            'source': 'legacy',
            'model': UNMEASURED,
            'tool_calls': calls,
            'duration_min': duration,
            'input_tokens': UNMEASURED,
            'output_tokens': UNMEASURED,
            'total_tokens': UNMEASURED,
            'overrun': overrun,
            'attribution': attribution,
            'missing_reason': ';'.join(reasons),
            'project': _text(raw.get(LEGACY_COLUMNS['project'])),
            'legacy_kind': kind,
        })
    return converted


def _task_from_row(index: int, row: dict[str, str]) -> Task:
    model = _text(row.get(COLUMNS['model'])) or UNMEASURED
    day = _text(row.get(COLUMNS['date']))
    topic = _text(row.get(COLUMNS['topic'])) or '（未命名）'
    return Task(
        index=index,
        date=day,
        task_id=_text(row.get(COLUMNS['task_id'])),
        topic=topic,
        group_key=_text(row.get(GROUP_KEY_COLUMN)) or make_group_key(day, topic),
        task_class=_text(row.get(COLUMNS['task_class'])) or 'ops',
        source=_text(row.get(COLUMNS['source'])) or '-',
        model=model,
        calls=_num(row.get(COLUMNS['calls'])),
        duration=_num(row.get(COLUMNS['duration'])),
        input_tokens=_num(row.get(COLUMNS['input_tokens'])),
        output_tokens=_num(row.get(COLUMNS['output_tokens'])),
        total_tokens=_num(row.get(COLUMNS['total_tokens'])),
        overrun_flag=_text(row.get(COLUMNS['overrun'])) == '是',
        attribution=_text(row.get(COLUMNS['attribution'])) or '-',
        missing_reason=_text(row.get(COLUMNS['missing_reason'])),
        project=_text(row.get(COLUMNS['project'])) or UNLABELED_PROJECT,
        legacy_kind=_text(row.get(COLUMNS['legacy_kind'])),
    )


def _read_csv(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open('r', encoding='utf-8-sig', newline='') as handle:
        reader = csv.DictReader(handle)
        names = [str(name).strip() for name in (reader.fieldnames or [])]
        names = [name for name in names if name]
        rows: list[dict[str, str]] = []
        for raw in reader:
            raw.pop(None, None)
            row = {str(key).strip(): _text(value)
                   for key, value in raw.items() if key is not None}
            if any(row.values()):
                rows.append(row)
    return names, rows


def read_rows(path: Path) -> tuple[list[Task], str]:
    """读取流水；旧表自动映射到新结构。返回 (记录, 错误说明)。"""
    if not path.is_file():
        return [], f'数据文件不存在：{path}'
    try:
        names, rows = _read_csv(path)
    except OSError as exc:
        return [], f'读取失败：{exc}'
    if is_legacy_header(names):
        rows = legacy_rows_to_new(rows)
    else:
        missing = [COLUMNS[key] for key in REQUIRED if COLUMNS[key] not in names]
        if missing:
            return [], (f'缺少必需列：{"、".join(missing)}'
                        f'（实际列：{"、".join(names)}）')
    tasks = [_task_from_row(index, row) for index, row in enumerate(rows)]
    if not tasks:
        return [], f'数据文件无记录（仅表头或空文件）：{path}'
    return tasks, ''


def group_summary(tasks: list[Task]) -> dict[str, Any]:
    """按「日期 + 归一化主题」分组：组内调用数与耗时求和、标注行数，不改写原始行。

    行级口径（覆盖率分母 / 基线 / 超支判定）保持原样；本函数只产出组级视图与
    重复记账标注，供事后判断「是否真有重复劳动」，不得替换行级主口径。
    """
    order: list[str] = []
    buckets: dict[str, list[Task]] = {}
    for task in tasks:
        if task.group_key not in buckets:
            buckets[task.group_key] = []
            order.append(task.group_key)
        buckets[task.group_key].append(task)
    items: list[dict[str, Any]] = []
    for key in order:
        rows = buckets[key]
        calls = [row.calls for row in rows if row.calls is not None]
        durations = [row.duration for row in rows if row.duration is not None]
        items.append({
            'key': key,
            'date': rows[0].date[:10],
            'topic': rows[0].topic,
            'rows': len(rows),
            'duplicate': len(rows) > 1,
            'calls_sum': round(sum(calls), 2) if calls else None,
            'duration_sum': round(sum(durations), 2) if durations else None,
            'calls_unmeasured_rows': len(rows) - len(calls),
            'members': [{'task_id': row.task_id, 'source': row.source,
                         'calls': row.calls, 'duration': row.duration}
                        for row in rows],
        })
    duplicates = [item for item in items if item['duplicate']]
    all_calls = [row.calls for row in tasks if row.calls is not None]
    all_durations = [row.duration for row in tasks if row.duration is not None]
    return {
        'since': GROUP_SINCE,
        'policy': 'duplicate_rows_kept',
        'key_rule': 'date|normalize(topic)（全半角 / 空白 / 大小写 / 补记后缀归一）',
        'rows': len(tasks),
        'groups': len(items),
        'duplicate_groups': len(duplicates),
        'duplicate_rows': len(tasks) - len(items),
        'single_row_groups': len(items) - len(duplicates),
        'calls_sum': round(sum(all_calls), 2) if all_calls else None,
        'duration_sum': round(sum(all_durations), 2) if all_durations else None,
        'items': items,
        'duplicates': duplicates,
    }


def _class_peers(task: Task, tasks: list[Task]) -> list[Task]:
    return [item for item in tasks
            if item.index != task.index and item.task_class == task.task_class]


def resolve_baseline(task: Task, tasks: list[Task]) -> dict[str, Any]:
    """按 ``task_class`` 分层；``model`` 有实测且同组 ≥2 单时细化为 ``task_class × model``。

    组内单数 <2 时 ``sufficient=False``：不跨组借用，也不给超支结论。
    """
    peers = _class_peers(task, tasks)
    if task.model != UNMEASURED:
        model_peers = [item for item in peers if item.model == task.model]
        if len(model_peers) + 1 >= 2:
            return {'key': f'{task.task_class}×{task.model}',
                    'task_class': task.task_class, 'model': task.model,
                    'peers': model_peers, 'sufficient': True}
    return {'key': task.task_class, 'task_class': task.task_class,
            'model': task.model, 'peers': peers,
            'sufficient': len(peers) + 1 >= 2}


def _p75(baseline: dict[str, Any], field: str) -> float | None:
    values = [float(getattr(item, field)) for item in baseline['peers']
              if getattr(item, field) is not None]
    return _percentile(values, 0.75)


def _ratio(task: Task, baseline: dict[str, Any], field: str) -> float | None:
    value = getattr(task, field)
    p75 = _p75(baseline, field)
    if value is None or p75 is None or p75 <= 0:
        return None
    return value / p75


def _default_attribution(result: dict[str, Any]) -> str:
    """按可测比值给出默认归因；人工已填四类时不调用本函数。"""
    calls = result['calls_ratio']
    duration = result['duration_ratio']
    output = result['output_ratio']
    if output is not None and output >= OVERRUN_FACTOR and (
            calls is None or calls < 2.0):
        return '回报灌水'
    if calls is not None and calls >= 2.0:
        return '无效重试'
    if calls is not None and calls >= OVERRUN_FACTOR:
        return '重复摸底'
    if duration is not None and duration >= OVERRUN_FACTOR:
        return '上下文重建'
    return '-'


def evaluate(tasks: list[Task]) -> list[dict[str, Any]]:
    """逐条计算 P75 代理超支、比值与有效归因（报告与回写共用）。"""
    results: list[dict[str, Any]] = []
    for task in tasks:
        baseline = resolve_baseline(task, tasks)
        calls_p75 = _p75(baseline, 'calls') if baseline['sufficient'] else None
        duration_p75 = _p75(baseline, 'duration') if baseline['sufficient'] else None
        # 样本够但整组都没有度量值时同样不给结论。
        judgeable = baseline['sufficient'] and (
            calls_p75 is not None or duration_p75 is not None)
        calls_ratio = _ratio(task, baseline, 'calls') if judgeable else None
        duration_ratio = _ratio(task, baseline, 'duration') if judgeable else None
        output_ratio = (_ratio(task, baseline, 'output_tokens')
                        if judgeable and task.output_tokens is not None else None)
        flags: list[str] = []
        for ratio, label in ((calls_ratio, '调用'), (duration_ratio, '耗时'),
                             (output_ratio, '输出token')):
            if ratio is not None and ratio > OVERRUN_FACTOR:
                flags.append(f'{label}×{ratio:.2f}')
        rule_hit = bool(flags)
        recorded_ok = task.attribution in ATTRIBUTIONS
        p75_parts = []
        if calls_p75 is not None:
            p75_parts.append(f'调用P75={calls_p75:g}')
        if duration_p75 is not None:
            p75_parts.append(f'耗时P75={duration_p75:g}')
        item: dict[str, Any] = {
            'index': task.index,
            'date': task.date,
            'task_id': task.task_id,
            'topic': task.topic,
            'task_class': task.task_class,
            'model': task.model,
            'calls': task.calls,
            'duration': task.duration,
            'total_tokens': task.total_tokens,
            'calls_p75': round(calls_p75, 2) if calls_p75 is not None else None,
            'duration_p75': round(duration_p75, 2) if duration_p75 is not None else None,
            'calls_ratio': round(calls_ratio, 2) if calls_ratio is not None else None,
            'duration_ratio': round(duration_ratio, 2) if duration_ratio is not None else None,
            'output_ratio': round(output_ratio, 2) if output_ratio is not None else None,
            'peers': len(baseline['peers']),
            'rule_hit': rule_hit,
            'rule_overrun': '是' if rule_hit else '否',
            'flags': flags,
            'ratio': round(max([value for value in (calls_ratio, duration_ratio,
                                                    output_ratio)
                                if value is not None], default=0.0), 2),
            'recorded': task.overrun_flag,
            'attribution_recorded': task.attribution,
            'baseline_key': baseline['key'],
            'insufficient': not judgeable,
            'review_hint': task.calls is not None and task.calls > REVIEW_CALLS,
            'baseline_source': (
                INSUFFICIENT_LABEL if not judgeable
                else f"{baseline['key']}（{len(baseline['peers'])} 条；"
                     f"{'，'.join(p75_parts) or '无度量值'}）"),
        }
        if not rule_hit:
            item['attribution'] = '-'
        elif recorded_ok:
            item['attribution'] = task.attribution
        else:
            item['attribution'] = _default_attribution(item)
        item['classified'] = item['attribution'] in ATTRIBUTIONS
        results.append(item)
    return results


def compute_overruns(tasks: list[Task]) -> list[dict[str, Any]]:
    """返回「规则命中或记录标超支」的条目。"""
    return [item for item in evaluate(tasks) if item['rule_hit'] or item['recorded']]


def project_counts(tasks: list[Task]) -> dict[str, int]:
    """按项目标识计数，用于观察「量化项目单数与流水行数」的覆盖率。"""
    counts: dict[str, int] = {}
    for task in tasks:
        counts[task.project] = counts.get(task.project, 0) + 1
    return dict(sorted(counts.items(), key=lambda item: (-item[1], item[0])))


def baseline_stats(tasks: list[Task],
                   evaluated: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """按实际分层（``task_class`` 或 ``task_class × model``）汇总 P50/P75 与超支数。"""
    groups: dict[str, dict[str, Any]] = {}
    for task in tasks:
        baseline = resolve_baseline(task, tasks)
        group = groups.setdefault(baseline['key'], {
            'task_class': task.task_class, 'models': set(), 'items': []})
        group['models'].add(task.model)
        group['items'].append(task)
    overrun_count: dict[str, int] = {}
    for item in evaluated:
        if item['rule_hit']:
            key = item['baseline_key']
            overrun_count[key] = overrun_count.get(key, 0) + 1
    stats: list[dict[str, Any]] = []
    for key, group in groups.items():
        items = group['items']
        calls = [item.calls for item in items if item.calls is not None]
        durations = [item.duration for item in items if item.duration is not None]
        tokens = [item.total_tokens for item in items if item.total_tokens is not None]
        models = sorted(group['models'])
        model = models[0] if len(models) == 1 else ('mixed' if models else UNMEASURED)
        stats.append({
            'group': key,
            'task_class': group['task_class'],
            'task_class_label': TASK_CLASS_LABELS.get(group['task_class'],
                                                      group['task_class']),
            'model': model,
            'count': len(items),
            'sufficient': len(items) >= 2 and bool(calls or durations or tokens),
            'calls_p50': _round_opt(_percentile(calls, 0.5), 2),
            'calls_p75': _round_opt(_percentile(calls, 0.75), 2),
            'duration_p50': _round_opt(_percentile(durations, 0.5), 2),
            'duration_p75': _round_opt(_percentile(durations, 0.75), 2),
            'avg_tokens': round(_mean(tokens) or 0.0, 1) if tokens else None,
            'max_calls': max(calls) if calls else None,
            'max_duration': max(durations) if durations else None,
            'overruns': overrun_count.get(key, 0),
        })
    stats.sort(key=lambda item: (-item['count'], item['task_class'], item['model']))
    return stats


def is_legacy_unmeasured(task: Task) -> bool:
    """该行缺测是否属历史不可补（``legacy_unmeasured``），不计入窗口判定。"""
    return LEGACY_MISSING_REASON in (task.missing_reason or '')


def classify_missing_reason(text: Any) -> str:
    """把一行 ``missing_reason`` 归到三档之一；空值或 ``-`` 返回空串。

    只判归属，不改账本；用于把自由文本缺因压成可计数的三档，避免按关键词
    grep 人工数数。
    """
    value = _text(text)
    if not value or value == '-':
        return ''
    for tag, label in MISSING_REASON_CLASSES:
        if tag in value:
            return label
    return 'external'


def missing_reason_classes(tasks: list[Task]) -> dict[str, int]:
    """按三档统计缺测行数（只数缺测行，已测行不计入）。"""
    counts = dict.fromkeys(MISSING_REASON_CLASS_ORDER, 0)
    for task in tasks:
        label = classify_missing_reason(task.missing_reason)
        if label:
            counts[label] += 1
    return counts


def recent_window(tasks: list[Task],
                  days: int = RECENT_WINDOW_DAYS) -> tuple[list[Task], str, str]:
    """按账本最大日期取滚动窗口（不用系统时钟，保证复跑结果一致）。"""
    dates = sorted(task.date[:10] for task in tasks if task.date)
    if not dates:
        return [], '', ''
    end = date.fromisoformat(dates[-1])
    start = date.fromordinal(end.toordinal() - (days - 1))
    start_text, end_text = start.isoformat(), end.isoformat()
    window = [task for task in tasks if start_text <= task.date[:10] <= end_text]
    return window, start_text, end_text


def daily_missing(tasks: list[Task], *, exclude_legacy: bool = False,
                  recent_start: str = '') -> list[dict[str, Any]]:
    """单日缺失率：缺 calls / 缺 duration / 缺任一，以及当天 token 未计量行数。

    ``exclude_legacy=True`` 时 ``legacy_unmeasured`` 行不进分母，单独记在
    ``excluded_legacy``；``recent_start`` 用于标出窗口内日期。``red`` 只是
    当日超线指示（展示用），趋势冻结按近 N 天窗口聚合缺失率判定。
    """
    groups: dict[str, list[Task]] = {}
    excluded_by_day: dict[str, int] = {}
    for task in tasks:
        if exclude_legacy and is_legacy_unmeasured(task):
            excluded_by_day[task.date] = excluded_by_day.get(task.date, 0) + 1
            continue
        groups.setdefault(task.date, []).append(task)
    rows: list[dict[str, Any]] = []
    for day in sorted(set(groups) | set(excluded_by_day)):
        items = groups.get(day, [])
        missing_calls = sum(1 for item in items if item.calls is None)
        missing_duration = sum(1 for item in items if item.duration is None)
        missing_rows = sum(1 for item in items
                           if item.calls is None or item.duration is None)
        missing_tokens = sum(1 for item in items if item.total_tokens is None)
        rate = missing_rows / len(items) if items else 0.0
        in_window = bool(recent_start) and day >= recent_start
        rows.append({
            'date': day,
            'rows': len(items),
            'missing_calls': missing_calls,
            'missing_duration': missing_duration,
            'missing_rows': missing_rows,
            'missing_tokens': missing_tokens,
            'missing_rate': round(rate, 3),
            'excluded_legacy': excluded_by_day.get(day, 0),
            'in_window': in_window,
            'red': in_window and bool(items) and rate > DAILY_MISSING_RED,
        })
    return rows


def row_coverage(tasks: list[Task], ledger_path: Path | None) -> dict[str, Any]:
    """流水行覆盖：量化流水行数 / 流水日期区间内台账去重任务数（session_id+title）。

    分母与分子都按**原始行**（主口径）；另给 ``rate_groups`` 按「日期 + 归一化主题」
    分组后的参考口径（``token_groups``），只作参考、不替换主口径。
    """
    result: dict[str, Any] = {'rate': None, 'token_rows': 0,
                              'ledger_tasks': None, 'note': '',
                              'rate_groups': None, 'token_groups': 0, 'note_groups': ''}
    if ledger_path is None:
        result['note'] = '未提供台账，行覆盖不判定'
        return result
    if not ledger_path.is_file():
        result['note'] = f'台账不存在：{ledger_path}'
        return result
    token_rows = sum(1 for task in tasks if task.project == '量化')
    token_groups = len({task.group_key for task in tasks if task.project == '量化'})
    dates = {task.date[:10] for task in tasks if task.date}
    keys: set[tuple[str, str]] = set()
    try:
        with ledger_path.open('r', encoding='utf-8-sig', newline='') as handle:
            for row in csv.DictReader(handle):
                day = _text(row.get('dispatched_at'))[:10]
                if day in dates:
                    keys.add((_text(row.get('session_id')), _text(row.get('title'))))
    except OSError as exc:
        result['note'] = f'台账读取失败：{exc}'
        return result
    if not keys:
        result['note'] = '台账在流水日期区间内无记录，行覆盖不判定'
        return result
    rate = round(token_rows / len(keys), 3)
    rate_groups = round(token_groups / len(keys), 3)
    result.update({
        'rate': rate,
        'token_rows': token_rows,
        'ledger_tasks': len(keys),
        'note': (f'量化流水 {token_rows} 行 / 台账 {len(keys)} 个任务'
                 f'（{min(dates)}~{max(dates)}）'),
        'rate_groups': rate_groups,
        'token_groups': token_groups,
        'note_groups': (f'按组合计 {token_groups} 组 / 台账 {len(keys)} 个任务'
                        '——参考口径，不替换行级覆盖'),
    })
    return result


def coverage_gaps(tasks: list[Task], ledger_path: Path,
                  start: str, end: str) -> dict[str, Any]:
    """按 ``session_id`` ↔ ``task_id``（辅以 ``topic`` ↔ 台账标题）列出未落流水的台账任务。

    窗口按台账 ``dispatched_at`` 日期过滤；同一 ``session_id + title`` 去重。返回逐条
    缺口（时间 / task_id / 标题），供每日对账直接点名。
    """
    token_keys: set[tuple[str, str]] = set()
    for task in tasks:
        day = task.date[:10]
        if task.task_id:
            token_keys.add((day, task.task_id))
        if task.topic:
            token_keys.add((day, task.topic))
    payload: dict[str, Any] = {'start': start, 'end': end, 'ledger_tasks': 0,
                               'covered': 0, 'missing': [], 'note': ''}
    if not ledger_path.is_file():
        payload['note'] = f'台账不存在：{ledger_path}'
        return payload
    seen: set[tuple[str, str, str]] = set()
    with ledger_path.open('r', encoding='utf-8-sig', newline='') as handle:
        for row in csv.DictReader(handle):
            when = _text(row.get('dispatched_at'))
            day = when[:10]
            if not day or day < start or day > end:
                continue
            session_id = _text(row.get('session_id'))
            title = _text(row.get('title'))
            if not session_id and not title:
                continue
            key = (day, session_id, title)
            if key in seen:
                continue
            seen.add(key)
            payload['ledger_tasks'] += 1
            if (day, session_id) in token_keys or (day, title) in token_keys:
                payload['covered'] += 1
                continue
            payload['missing'].append({
                'date': day,
                'time': when,
                'task_id': session_id or title,
                'title': title,
            })
    payload['missing'].sort(key=lambda item: (item['time'], item['task_id']))
    return payload


def _window_bounds(tasks: list[Task], since: str, until: str) -> tuple[str, str]:
    days = sorted({task.date[:10] for task in tasks if task.date})
    today = date.today().isoformat()
    start = since or (days[0] if days else today)
    end = until or (days[-1] if days else today)
    return start, end


def _print_coverage(payload: dict[str, Any]) -> None:
    if payload['note']:
        print(payload['note'], file=sys.stderr)
        return
    print(f"[token-coverage] {payload['start']}~{payload['end']} 台账任务 "
          f"{payload['ledger_tasks']} 个，已落流水 {payload['covered']} 个，"
          f"缺口 {len(payload['missing'])} 个")
    for item in payload['missing']:
        print(f"- {item['time']} | task_id={item['task_id']} | {item['title']}")


def _run_coverage_check(args: argparse.Namespace, tasks: list[Task],
                        ledger_path: Path | None) -> int:
    """``--check-token-coverage`` 分支：默认当日，可用 --since/--until 指定窗口。"""
    today = date.today().isoformat()
    start = args.since or today
    end = args.until or start
    if ledger_path is None:
        payload: dict[str, Any] = {'start': start, 'end': end, 'ledger_tasks': 0,
                                   'covered': 0, 'missing': [], 'note': '未提供台账'}
    else:
        payload = coverage_gaps(tasks, ledger_path, start, end)
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        _print_coverage(payload)
    return 0


def _emit_report(text: str, out: str) -> None:
    if not out:
        print(text, end='')
        return
    out_path = Path(out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(text, encoding='utf-8')
    print(f'已写入：{out_path}')


def _save_state(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + '\n',
                    encoding='utf-8')


def read_gate_skips(path: Path) -> list[dict[str, str]]:
    """读门禁逃生口留痕：``时间 \\t 主题 \\t 理由 [\\t 责任人]``；缺列的行跳过。"""
    if not path.is_file():
        return []
    rows: list[dict[str, str]] = []
    try:
        lines = path.read_text(encoding='utf-8', errors='replace').splitlines()
    except OSError:
        return []
    for line in lines:
        parts = line.split('\t')
        if len(parts) < 3 or not parts[0].strip():
            continue
        stamp = parts[0].strip()
        owner = parts[3].strip() if len(parts) > 3 else ''
        if owner.lower() in {'unassigned', 'unknown', '-', 'none'}:
            owner = ''
        rows.append({
            'key': f'{stamp[:10]}|{parts[1].strip()}',
            'date': stamp[:10],
            'topic': parts[1].strip(),
            'reason': parts[2].strip(),
            'owner': owner,
        })
    return rows


def _update_class_streak(previous: Any, overrun_classes: set[str]) -> dict[str, int]:
    """连续复核计数：本轮超支的类 +1，其余清零（只留 >0 的）。"""
    streak: dict[str, int] = {}
    if isinstance(previous, dict):
        for name, value in previous.items():
            try:
                streak[str(name)] = int(value)
            except (TypeError, ValueError):
                continue
    for name in TASK_CLASSES:
        streak[name] = streak.get(name, 0) + 1 if name in overrun_classes else 0
    return {name: value for name, value in sorted(streak.items()) if value > 0}


def _reminder_lines(report: dict[str, Any], red_flags: list[str],
                    new_red: list[str], new_overruns: list[dict[str, Any]],
                    open_skips: dict[str, dict[str, Any]],
                    applied: list[dict[str, Any]]) -> list[str]:
    """新增红灯 / 新增浪费超支 / 结构性问题 / 未销账逃生口 / 调档：逐项可见。"""
    today = date.today().isoformat()
    classes = '、'.join(sorted({item['task_class'] for item in new_overruns})) or '无'
    days = '、'.join(sorted({item['date'] for item in new_overruns})) or '无'
    structural = report.get('structural_overruns') or []
    band = report.get('band_overruns') or []
    lines = [
        f"[token-cost] {date.today().isoformat()} 复核 | {report['rows']} 单 | "
        f"新增红灯 {len(new_red)} 项 / 当前红灯 {len(red_flags)} 项 | "
        f"新增浪费超支 {len(new_overruns)} 单（类型 {classes}；日期 {days}）| "
        f"structural {len(structural)} 单、基线带内 {len(band)} 单（均不计红灯，基线待调整）| "
        f"固定交接开销 {report.get('submit_overhead', 0)} 次/单"
        f"（目标 {report.get('submit_overhead_target', 0)}）| "
        f"判定 {report['verdict']}",
    ]
    for text in new_red[:5]:
        lines.append(f'- 红灯：{text}')
    if len(new_red) > 5:
        lines.append(f'- 红灯：另 {len(new_red) - 5} 项见报告')
    for item in new_overruns[:5]:
        detail = '、'.join(item.get('flags') or []) or '人工标超支'
        lines.append(f"  · 超支 {item['date']} | {item['task_id']} | "
                     f"{item['task_class']} | {detail}")
    if len(new_overruns) > 5:
        lines.append(f'  · 浪费超支另 {len(new_overruns) - 5} 单见报告')
    for item in structural[:5]:
        lines.append(f"  · structural（不计红灯）{item['date']} | {item['task_id']} | "
                     f"{item['task_class']} | 工作量 {item['work_calls']:g} > 类经验 P75 "
                     f"{item['structural_floor']}（预算 {item['budget_calls_used']}）")
    if len(structural) > 5:
        lines.append(f'  · structural 另 {len(structural) - 5} 单见报告（基线需调整）')
    for item in list(open_skips.values())[:8]:
        owner = item.get('owner') or '无责任人'
        tag = f'，已升级 {item["todo_id"]}' if item.get('escalated') else ''
        need = '，需派单' if (not item.get('owner')
                            and item.get('date', '') < today) else ''
        lines.append(f"- 未销账逃生口：{item['date']} {item['topic'][:60]}"
                     f"（{owner}{need}{tag}）")
    if len(open_skips) > 8:
        lines.append(f'- 未销账逃生口：另 {len(open_skips) - 8} 条见待派台账')
    for item in applied:
        lines.append(f"- 调档：{item['task_class']} 连续 {DOWNGRADE_STREAK} 轮超支 → "
                     f"预算 {item['from']}→{item['to']}；依据：{item['basis']}")
    return lines


def _escalate_open_skips(open_skips: dict[str, dict[str, Any]], today: str,
                         todo_path: Path) -> list[str]:
    """无责任人且已过当日的逃生口 → 在待派台账追加一条「待派」，返回编号。"""
    escalated: list[str] = []
    for item in open_skips.values():
        if item.get('owner') or item.get('escalated') or item['date'] >= today:
            continue
        todo_id = todo_ledger.append_pending(
            todo_path,
            source=f"token_cost_report --reminder（{item['date']} 逃生口）",
            title=f"token 门禁逃生口未销账且无责任人：{item['topic'][:60]}",
            note='gate_skip 次日仍未补责任人，自动升级；需派单补 token 流水并补责任人字段')
        item['escalated'] = True
        item['todo_id'] = todo_id
        escalated.append(todo_id)
    return escalated


def _apply_budget_downgrades(overruns: list[dict[str, Any]],
                             streak: dict[str, int],
                             budgets: dict[str, dict[str, Any]],
                             config: Path) -> list[dict[str, Any]]:
    """同一类连续 ``DOWNGRADE_STREAK`` 轮 **waste** 超支 → 下调一档并写回配置。"""
    by_class: dict[str, list[float]] = {}
    for item in overruns:
        if item.get('overrun_kind') == 'waste' and item['work_calls'] is not None:
            by_class.setdefault(item['task_class'], []).append(float(item['work_calls']))
    applied: list[dict[str, Any]] = []
    for name, values in sorted(by_class.items()):
        entry = budgets.get(name) or {}
        if entry.get('budget_exempt') or streak.get(name, 0) < DOWNGRADE_STREAK:
            continue
        plan = token_budget.plan_downgrade(
            name, values, int(entry.get('budget', 30)),
            token_budget.class_baseline(name))
        if plan is None:
            continue
        token_budget.persist(config, name, plan['to'])
        applied.append(plan)
    return applied


def _run_reminder(args: argparse.Namespace, report: dict[str, Any]) -> int:
    """定时复核入口：新增红灯 / 新增超支即时输出，静默也推进连超计数与待派升级。"""
    state_path = Path(args.state)
    state = _read_state(state_path)
    due, _ = _reminder_due(state, report['rows'], args.round_size)
    today = date.today().isoformat()

    open_skips: dict[str, dict[str, Any]] = {}
    for key, item in (state.get('gate_skip_open') or {}).items():
        if isinstance(item, dict):
            open_skips[str(key)] = dict(item)
    skip_rows = read_gate_skips(Path(args.gate_skip_log))
    red_flags = list(report['red_flags'])
    for skip in skip_rows:
        entry = open_skips.get(skip['key'], {})
        entry.update({'date': skip['date'], 'topic': skip['topic'],
                      'owner': skip['owner'],
                      'escalated': bool(entry.get('escalated')),
                      'todo_id': entry.get('todo_id', '')})
        open_skips[skip['key']] = entry
    for item in open_skips.values():
        owner = item.get('owner') or '无责任人'
        red_flags.append(f"token 门禁逃生口未销账：{item['topic']}"
                         f"（{item['date']}，{owner}）")

    escalated = _escalate_open_skips(open_skips, today, Path(args.todo_ledger))
    for key in args.close_gate_skip or []:
        open_skips.pop(str(key).strip(), None)

    seen_red = {str(text) for text in (state.get('seen_red_flags') or [])}
    new_red = [text for text in red_flags if text not in seen_red]
    overruns = list(report['waste_overruns'])
    overrun_keys = [f"{item['date']}|{item['task_id']}" for item in overruns]
    seen_overruns = {str(key) for key in (state.get('seen_overruns') or [])}
    new_overruns = [item for item, key in zip(overruns, overrun_keys, strict=True)
                    if key not in seen_overruns]

    by_class = {item['task_class'] for item in overruns}
    streak = _update_class_streak(state.get('class_streak'), by_class)
    applied = _apply_budget_downgrades(
        overruns, streak, token_budget.load(Path(args.budget_config)),
        Path(args.budget_config))

    emitted = bool(args.force_reminder or due or new_red or new_overruns
                   or applied or open_skips or escalated)
    if emitted:
        print('\n'.join(_reminder_lines(report, red_flags, new_red, new_overruns,
                                        open_skips, applied)))
    payload: dict[str, Any] = {
        'seen_red_flags': sorted(set(red_flags)),
        'seen_overruns': sorted(set(overrun_keys)),
        'class_streak': streak,
        'gate_skip_open': open_skips,
    }
    if emitted:
        payload['last_run'] = today
        payload['last_row_count'] = report['rows']
    else:
        payload['last_run'] = state.get('last_run', today)
        payload['last_row_count'] = state.get('last_row_count', report['rows'])
    _save_state(state_path, payload)
    return 0


def _apply_window(tasks: list[Task], since: str,
                  until: str) -> tuple[list[Task], str, str]:
    """按 --since/--until 截取窗口；未给参数时保持全量，仍返回全历史边界。"""
    start, end = _window_bounds(tasks, since, until)
    if not (since or until):
        return tasks, start, end
    return [task for task in tasks if start <= task.date[:10] <= end], start, end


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
                    'task_id': task.task_id,
                    'topic': task.topic,
                    'task_class': task.task_class,
                    'field': label,
                    'value': value,
                    'baseline': round(float(baseline), 2),
                    'score': round(score, 2),
                })
    return anomalies


def _next_window(daily: list[dict[str, Any]], coverage: dict[str, Any],
                 review_hints: list[dict[str, Any]],
                 insufficient: list[dict[str, Any]],
                 round_size: int) -> list[str]:
    """按当期红灯给出下一轮观察窗口建议（只写可执行动作，不估算收益）。"""
    tips: list[str] = []
    red_days = [item for item in daily if item['red']]
    if red_days:
        fill = sum(item['missing_rows'] for item in red_days)
        days = '、'.join(item['date'] for item in red_days)
        tips.append(f'补齐 {days} 共 {fill} 单缺 calls / 耗时的行，近 '
                    f'{RECENT_WINDOW_DAYS} 天缺失率回落到 ≤{DAILY_MISSING_RED:.0%} '
                    '后才恢复趋势判定')
    rate = coverage.get('rate')
    if rate is not None and rate < COVERAGE_RED:
        need = int(-(-(COVERAGE_RED * coverage['ledger_tasks']) // 1))
        gap = max(need - coverage['token_rows'], 0)
        tips.append(f"流水行覆盖 {rate:.1%} < {COVERAGE_RED:.0%}，"
                    f"需再补 {gap} 行（量化流水 {coverage['token_rows']} / "
                    f"台账 {coverage['ledger_tasks']}）")
    if review_hints:
        tips.append(f"{len(review_hints)} 单 calls > {REVIEW_CALLS}：各写 1 条复盘"
                    '（触发条件 / 动作 / 预期收益 / 验证方式）')
    if insufficient:
        tips.append(f'{len(insufficient)} 单所在分层样本 <2，已标「{INSUFFICIENT_LABEL}」；'
                    '再攒同类样本后复判，不得跨类借用基线')
    tips.append(f'下一观察窗口：新增 {round_size} 单或满 {REMINDER_DAYS} 天（先到为准）'
                '跑一次 --reminder，并复核本节红灯是否消退')
    return tips


def build_report(tasks: list[Task], source: Path, round_size: int,
                 z_threshold: float = Z_THRESHOLD,
                 ledger_path: Path | None = None,
                 budget_config: Path | None = None) -> dict[str, Any]:
    """组装结构化复核结果。"""
    evaluated = evaluate(tasks)
    overruns = [item for item in evaluated if item['rule_hit'] or item['recorded']]
    # 超支二分：固定交接开销单列，只有 waste 计红灯；structural 只提示基线需调整。
    budgets = token_budget.load(budget_config)
    overhead = token_budget.submit_overhead(budget_config)
    overhead_items = token_budget.overhead_breakdown(budget_config)
    class_samples: dict[str, int] = {}
    for task in tasks:
        if task.calls is not None:
            class_samples[task.task_class] = class_samples.get(task.task_class, 0) + 1
    for item in evaluated:
        entry = budgets.get(item['task_class']) or {}
        budget = entry.get('budget')
        floor = token_budget.empirical_baseline(
            item['task_class'], budget_config, class_samples.get(item['task_class'], 0))
        overrun_verdict = token_budget.classify_overrun(
            item['calls'], float(budget) if budget is not None else None,
            task_class=item['task_class'],
            baseline=token_budget.class_baseline(item['task_class'], budget_config),
            attribution=item['attribution_recorded'], overhead=overhead,
            structural_floor=floor)
        item['overrun_kind'] = overrun_verdict['kind']
        item['work_calls'] = overrun_verdict['work_calls']
        item['submit_overhead'] = overhead
        item['budget_calls_used'] = budget
        item['baseline_calls'] = overrun_verdict['baseline']
        item['structural_floor'] = floor
        item['within_band'] = overrun_verdict['within_band']
        item['waste_signals'] = overrun_verdict['waste_signals']
        item['structural_reason'] = overrun_verdict['structural_reason']
    waste_overruns = [item for item in evaluated if item['overrun_kind'] == 'waste']
    structural_overruns = [item for item in evaluated
                           if item['overrun_kind'] == 'structural']
    band_overruns = [item for item in evaluated if item['within_band']]
    distribution = dict.fromkeys(ATTRIBUTIONS, 0)
    unclassified: list[dict[str, Any]] = []
    for item in waste_overruns:
        if item['attribution'] in ATTRIBUTIONS:
            distribution[item['attribution']] += 1
        else:
            unclassified.append(item)
    rounds = round_comparison(tasks, round_size)
    anomalies = find_anomalies(tasks, z_threshold)
    rule_overruns = [item for item in evaluated if item['rule_hit']]
    mismatch = [
        item for item in evaluated
        if item['rule_hit'] != item['recorded']
    ]
    missing_calls = sum(1 for task in tasks if task.calls is None)
    missing_duration = sum(1 for task in tasks if task.duration is None)
    missing_tokens = sum(1 for task in tasks if task.total_tokens is None)
    # 历史不可补（旧表迁移 / 修复生效日前）与新单未采集分开计数，不混成一个数。
    missing_tokens_historical = sum(
        1 for task in tasks
        if task.total_tokens is None
        and (task.source == 'legacy' or task.date[:10] < METERING_SINCE))
    missing_tokens_new = missing_tokens - missing_tokens_historical
    token_measured = len(tasks) - missing_tokens
    calls_measured = len(tasks) - missing_calls
    duration_measured = len(tasks) - missing_duration
    measurable_rows = sum(
        1 for task in tasks
        if task.calls is not None and task.duration is not None)
    unmeasured_rows = sum(
        1 for task in tasks
        if task.calls is None and task.duration is None)
    partial_rows = len(tasks) - measurable_rows - unmeasured_rows
    total = len(tasks)

    def _coverage(count: int) -> float:
        return round(count / total, 3) if total else 0.0

    missing_rows = sum(1 for task in tasks
                       if task.calls is None or task.duration is None)
    missing_rate = round(missing_rows / len(tasks), 3) if tasks else 0.0
    # 判定窗口：近 N 天，历史不可补行不进分母；历史累计值只用于披露。
    window_tasks, recent_start, recent_end = recent_window(tasks)
    recent_tasks = [task for task in window_tasks if not is_legacy_unmeasured(task)]
    recent_missing_rows = sum(1 for task in recent_tasks
                              if task.calls is None or task.duration is None)
    recent_missing_rate = (round(recent_missing_rows / len(recent_tasks), 3)
                           if recent_tasks else 0.0)
    recent: dict[str, Any] = {
        'days': RECENT_WINDOW_DAYS,
        'start': recent_start,
        'end': recent_end,
        'rows': len(recent_tasks),
        'missing_rows': recent_missing_rows,
        'missing_rate': recent_missing_rate,
        'coverage': (round(1 - recent_missing_rate, 3) if recent_tasks else None),
        'excluded_legacy': len(window_tasks) - len(recent_tasks),
    }
    history: dict[str, Any] = {
        'rows': len(tasks),
        'missing_rows': missing_rows,
        'missing_rate': missing_rate,
        'coverage': round(1 - missing_rate, 3) if tasks else None,
        'legacy_rows': sum(1 for task in tasks if is_legacy_unmeasured(task)),
    }
    class_counts: dict[str, int] = {}
    model_counts: dict[str, int] = {}
    for task in tasks:
        class_counts[task.task_class] = class_counts.get(task.task_class, 0) + 1
        model_counts[task.model] = model_counts.get(task.model, 0) + 1
    daily = daily_missing(tasks, exclude_legacy=True, recent_start=recent_start)
    coverage = row_coverage(tasks, ledger_path)
    groups = group_summary(tasks)
    review_hints = [item for item in evaluated if item['review_hint']]
    insufficient = [item for item in evaluated if item['insufficient']]
    red_flags: list[str] = []
    if recent['rows'] and recent['missing_rate'] > DAILY_MISSING_RED:
        red_flags.append(
            f"近 {RECENT_WINDOW_DAYS} 天度量缺失率 {recent['missing_rate']:.1%} > "
            f'{DAILY_MISSING_RED:.0%}（窗口 {recent["rows"]} 单，'
            f'{LEGACY_MISSING_REASON} 行不进分母）')
    if coverage['rate'] is not None and coverage['rate'] < COVERAGE_RED:
        red_flags.append(f"流水行覆盖 {coverage['rate']:.1%} < {COVERAGE_RED:.0%}")
    # token 三列正式定留空（2026-12-22 口径排除）：只披露，不产生红灯。
    if waste_overruns:
        red_flags.append(
            f'预算浪费性超支 {len(waste_overruns)} 单（红灯只认真 waste；'
            f'structural {len(structural_overruns)} 单、'
            f'基线带内 {len(band_overruns)} 单只提示基线需调整）')
    if len(unclassified) >= UNCLASSIFIED_RED:
        red_flags.append(f'未归类浪费超支 {len(unclassified)} 单 ≥ {UNCLASSIFIED_RED}')
    if recent['rows'] and recent['missing_rate'] > DAILY_MISSING_RED:
        rounds = {'round_size': round_size, 'rounds': rounds['rounds'],
                  'verdict': '冻结',
                  'note': (f'近 {RECENT_WINDOW_DAYS} 天度量缺失率 '
                           f"{recent['missing_rate']:.1%} 超过 "
                           f'{DAILY_MISSING_RED:.0%}，趋势判定冻结，补齐后复判')}
    verdict = '正常'
    if red_flags or rule_overruns or anomalies or unclassified or mismatch \
            or recent_missing_rows:
        verdict = '需复核'
    return {
        'source': str(source),
        'rows': len(tasks),
        'projects': project_counts(tasks),
        'task_classes': dict(sorted(class_counts.items(), key=lambda item: (-item[1], item[0]))),
        'models': dict(sorted(model_counts.items(), key=lambda item: (-item[1], item[0]))),
        'baselines': baseline_stats(tasks, evaluated),
        'daily_missing': daily,
        'overruns': overruns,
        'overrun_total': len(rule_overruns),
        'waste_overruns': waste_overruns,
        'structural_overruns': structural_overruns,
        'band_overruns': band_overruns,
        'submit_overhead': overhead,
        'submit_overhead_target': overhead_items['target'],
        'submit_overhead_items': overhead_items['items'],
        'structural_definition': {
            'overhead_calls': overhead,
            'overhead_target': overhead_items['target'],
            'work_calls_formula': 'tool_calls - submit_overhead',
            'empirical_p75': {
                name: token_budget.empirical_baseline(name, budget_config,
                                                     class_samples.get(name, 0))
                for name in sorted(class_samples)},
            'rule': ('工作量 > 派单预算 且 ≤ 类经验 P75 → within_band（只提示调整）；'
                     '> P75 → structural；有浪费证据一律 waste 计红灯'),
        },
        'baseline_hints': [
            f"{item['task_class']} 基线 {item['baseline_calls']} 或预算 "
            f"{item['budget_calls_used']} 需调整（{item['date']} {item['task_id']}）"
            for item in structural_overruns[:10]],
        'attribution': distribution,
        'unclassified': unclassified,
        'mismatch': mismatch,
        'missing_calls': missing_calls,
        'missing_duration': missing_duration,
        'calls_measured': calls_measured,
        'calls_unmeasured': missing_calls,
        'calls_coverage': _coverage(calls_measured),
        'duration_measured': duration_measured,
        'duration_unmeasured': missing_duration,
        'duration_coverage': _coverage(duration_measured),
        'measurable_rows': measurable_rows,
        'partial_rows': partial_rows,
        'unmeasured_rows': unmeasured_rows,
        'measurable_coverage': _coverage(measurable_rows),
        'missing_tokens': missing_tokens,
        'missing_tokens_historical': missing_tokens_historical,
        'missing_tokens_new': missing_tokens_new,
        'token_measured': token_measured,
        'token_metering_since': METERING_SINCE,
        'token_metering_policy': 'excluded_by_definition',
        'missing_rows': missing_rows,
        'missing_rate': missing_rate,
        'missing_reason_classes': missing_reason_classes(tasks),
        'recent_window': recent,
        'history': history,
        'coverage': coverage['rate'],
        'coverage_note': coverage['note'],
        'coverage_groups': coverage['rate_groups'],
        'coverage_groups_note': coverage['note_groups'],
        'groups': groups,
        'red_flags': red_flags,
        'review_hints': review_hints,
        'insufficient': insufficient,
        'next_window': _next_window(daily, coverage, review_hints, insufficient,
                                    round_size),
        'rounds': rounds,
        'anomalies': anomalies,
        'verdict': verdict,
    }


def writeback(path: Path, tasks: list[Task], *, apply: bool) -> dict[str, Any]:
    """把脚本判定的 ``overrun`` / 默认 ``attribution`` 回写 CSV。

    只接受新结构；旧表须先跑 ``token_log_append.py --migrate --apply``。
    人工已填的四类归因保留；规则未命中时 ``attribution`` 复位为 ``-``。
    """
    names, rows = _read_csv(path)
    if any(name not in names for name in FIELDS):
        raise ValueError('流水仍是旧表结构，请先执行 token_log_append.py --migrate --apply')
    if len(rows) != len(tasks):
        raise ValueError(f'行数不一致：CSV {len(rows)} 行，解析 {len(tasks)} 行')
    changed = 0
    details: list[dict[str, str]] = []
    for task, item in zip(tasks, evaluate(tasks), strict=True):
        row = rows[task.index]
        overrun = item['rule_overrun']
        if overrun == '是':
            attribution = (task.attribution if task.attribution in ATTRIBUTIONS
                           else item['attribution'])
        else:
            attribution = '-'
        if row.get(COLUMNS['overrun']) == overrun \
                and row.get(COLUMNS['attribution']) == attribution:
            continue
        changed += 1
        details.append({
            'task_id': task.task_id,
            'overrun': f'{row.get(COLUMNS["overrun"]) or "-"}→{overrun}',
            'attribution': f'{row.get(COLUMNS["attribution"]) or "-"}→{attribution}',
        })
        row[COLUMNS['overrun']] = overrun
        row[COLUMNS['attribution']] = attribution
    applied = False
    if apply and changed:
        tmp = path.with_suffix(path.suffix + '.tmp')
        with tmp.open('w', encoding='utf-8', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=FIELDS, lineterminator='\n')
            writer.writeheader()
            for row in rows:
                writer.writerow({field: row.get(field, '') for field in FIELDS})
        os.replace(tmp, path)
        applied = True
    return {'changed': changed, 'applied': applied, 'details': details[:20]}


def write_groups(path: Path, groups: dict[str, Any]) -> dict[str, Any]:
    """旁挂映射落盘：每组一行（日期 / 分组键 / 主题 / 行数 / 组内合计 / 成员）。

    只导出派生结果，不回写 ``logs/token_log.csv``，既有行的原始内容零改动。
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = ['date', 'group_key', 'topic', 'rows', 'duplicate', 'calls_sum',
              'duration_sum', 'calls_unmeasured_rows', 'member_task_ids',
              'member_sources']
    items = groups.get('items') or []
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, lineterminator='\n')
        writer.writeheader()
        for item in items:
            writer.writerow({
                'date': item['date'],
                'group_key': item['key'],
                'topic': item['topic'],
                'rows': item['rows'],
                'duplicate': '是' if item['duplicate'] else '否',
                'calls_sum': _fmt(item['calls_sum'], 0),
                'duration_sum': _fmt(item['duration_sum'], 1),
                'calls_unmeasured_rows': item['calls_unmeasured_rows'],
                'member_task_ids': ';'.join(member['task_id'] for member in item['members']),
                'member_sources': ';'.join(member['source'] for member in item['members']),
            })
    return {'path': str(path), 'groups': len(items),
            'duplicates': groups.get('duplicate_groups', 0)}


def _export_groups(out: str, report: dict[str, Any]) -> None:
    """``--groups-out`` 分支：导出旁挂分组映射并回报组数（未给路径直接跳过）。"""
    if not out:
        return
    info = write_groups(Path(out), report.get('groups') or {})
    print(f"分组映射已写入：{info['path']}（{info['groups']} 组，"
          f"重复记账 {info['duplicates']} 组）", file=sys.stderr)


def _fmt(value: Any, digits: int = 1) -> str:
    if value is None:
        return '?'
    if isinstance(value, float):
        return f'{value:.{digits}f}'
    return str(value)


def _daily_and_baseline_section(report: dict[str, Any]) -> list[str]:
    """单日缺失率与分层 P50/P75 基线两节。"""
    lines = [
        '',
        '## 单日缺失率',
        '',
        '| 日期 | 单数 | 缺调用 | 缺耗时 | 缺任一项 | 缺失率 | token 未计量 | 剔除历史缺测 | 窗口内 | 红灯 |',
        '|---|---:|---:|---:|---:|---:|---:|---:|---|---|',
    ]
    for item in report['daily_missing']:
        lines.append(
            f"| {item['date']} | {item['rows']} | {item['missing_calls']} | "
            f"{item['missing_duration']} | {item['missing_rows']} | "
            f"{item['missing_rate']:.1%} | {item['missing_tokens']} | "
            f"{item.get('excluded_legacy', 0)} | "
            f"{'是' if item.get('in_window') else '否'} | "
            f"{'是' if item['red'] else '否'} |")
    lines += [
        '',
        '## 分层基线（P50 / P75）',
        '',
        '| 分层 | 单数 | 调用P50 | 调用P75 | 耗时P50(min) | 耗时P75(min) | 单均token | 最大调用 | 超支 | 判定 |',
        '|---|---:|---:|---:|---:|---:|---:|---:|---:|---|',
    ]
    if not report['baselines']:
        lines.append('| 无 | 0 | - | - | - | - | - | - | - | - |')
    for stat in report['baselines']:
        verdict = '可判定' if stat['sufficient'] else INSUFFICIENT_LABEL
        group = (stat['group'] if stat['group'] != stat['task_class']
                 else f"{stat['group']}（{stat['task_class_label']}）")
        lines.append(
            f"| {group} | {stat['count']} | "
            f"{_fmt(stat['calls_p50'], 2)} | {_fmt(stat['calls_p75'], 2)} | "
            f"{_fmt(stat['duration_p50'], 2)} | {_fmt(stat['duration_p75'], 2)} | "
            f"{_fmt(stat['avg_tokens'], 1)} | {_fmt(stat['max_calls'], 0)} | "
            f"{stat['overruns']} | {verdict} |")
    if report['insufficient']:
        lines += ['', f'> 样本不足：{len(report["insufficient"])} 单所在分层单数 <2，'
                      f'统一标「{INSUFFICIENT_LABEL}」，不给超支结论、不跨层借用基线。']
    return lines


def _group_section(report: dict[str, Any]) -> list[str]:
    """同日同主题分组节：重复记账组、组内合计与两套口径并存说明。"""
    groups = report.get('groups') or {}
    if not groups.get('rows'):
        return []
    coverage = report.get('coverage')
    coverage_text = f'{coverage:.1%}' if coverage is not None else '不可得'
    ref = report.get('coverage_groups')
    ref_text = f'{ref:.1%}' if ref is not None else '不可得'
    lines = [
        '',
        f"## 同日同主题分组（重复行保留、按组汇总，{groups.get('since', GROUP_SINCE)} 起）",
        '',
        f"- 分组键：`{groups.get('key_rule', '')}`，只作派生列，不改写既有行原文",
        f"- 原始行 {groups['rows']} 行 / {groups['groups']} 组；其中重复记账组 "
        f"{groups['duplicate_groups']} 组、多出 {groups['duplicate_rows']} 行；"
        f"单行组 {groups['single_row_groups']} 组",
        f"- 组内求和：调用合计 {_fmt(groups.get('calls_sum'), 0)} 次 / 耗时合计 "
        f"{_fmt(groups.get('duration_sum'), 1)} min（对重复行求和，不合并、不删行）",
        f"- 行级口径（主口径）：覆盖率分母仍按原始行 {coverage_text}；"
        f"按组合计覆盖率 {ref_text} 只作参考，不替换主口径",
        '',
        '| 日期 | 分组主题 | 行数 | 调用合计 | 耗时合计(min) | 成员（task_id / 来源 / 调用 / 耗时） |',
        '|---|---|---:|---:|---:|---|',
    ]
    duplicates = groups.get('duplicates') or []
    if not duplicates:
        lines.append('| 无 | - | - | - | - | - |')
    for item in duplicates:
        members = '；'.join(
            f"{member['task_id'] or '-'}（{member['source']}，"
            f"{_fmt(member['calls'], 0)}/{_fmt(member['duration'], 1)}）"
            for member in item['members'])
        topic = item['topic'] if len(item['topic']) <= 48 else item['topic'][:46] + '…'
        lines.append(
            f"| {item['date']} | {topic} | {item['rows']} | "
            f"{_fmt(item['calls_sum'], 0)} | {_fmt(item['duration_sum'], 1)} | "
            f"{members} |")
    lines += [
        '',
        '> 判定为重复记账只表示「同日同主题写入多行」（补记 / 重跑 / 镜像回写 / 收尾再刷），'
        '是否真有重复劳动看成员来源与组内合计；全量分组映射可加 `--groups-out <csv>` 导出。',
    ]
    return lines


def render_markdown(report: dict[str, Any]) -> str:
    """渲染可读报告。"""
    coverage = report.get('coverage')
    coverage_text = f'{coverage:.1%}' if coverage is not None else '不可得'
    groups_coverage = report.get('coverage_groups')
    groups_coverage_text = (f'{groups_coverage:.1%}'
                            if groups_coverage is not None else '不可得')
    recent = report.get('recent_window') or {}
    recent_text = ('不可得' if recent.get('coverage') is None
                   else f"{recent['coverage']:.1%}")
    history = report.get('history') or {}
    history_text = ('不可得' if history.get('coverage') is None
                    else f"{history['coverage']:.1%}")
    window = report.get('window')
    window_text = (f"{window['since']}~{window['until']}" if window else '全历史')
    lines = [
        f"# token 消耗复核（数据源：{report['source']}）",
        '',
        f'- 统计窗口：{window_text}',
        f"- 记录 {report['rows']} 单 / {len(report['task_classes'])} 个 task_class / "
        f"{len(report['models'])} 个 model；超支 {report['overrun_total']} 单；"
        f"未归类 {len(report['unclassified'])} 单；异常 {len(report['anomalies'])} 个；"
        f"红灯 {len(report['red_flags'])} 个；判定 **{report['verdict']}**",
        '- 项目分布：' + (
            ' / '.join(f'{name} {count} 单'
                       for name, count in report['projects'].items())
            or '无'),
        '- 分类分布：' + ' / '.join(
            f'{name} {count} 单' for name, count in report['task_classes'].items()),
        '- 模型分布：' + ' / '.join(
            f'{name} {count} 单' for name, count in report['models'].items()),
        f"- 度量覆盖：调用 {report['calls_measured']}/{report['rows']} "
        f"（{report['calls_coverage']:.1%}）/ 耗时 {report['duration_measured']}/"
        f"{report['rows']}（{report['duration_coverage']:.1%}）/ 两项齐全 "
        f"{report['measurable_rows']}/{report['rows']}"
        f"（{report['measurable_coverage']:.1%}）；未度量两项皆缺 "
        f"{report['unmeasured_rows']} 单（缺调用 {report['missing_calls']} 单 / "
        f"缺耗时 {report['missing_duration']} 单 / 缺任一项 {report['missing_rows']} 单）；"
        f"token 已计量 "
        f"{report.get('token_measured', 0)} 单 / 未计量 {report['missing_tokens']} 单"
        f"（历史不可补 {report.get('missing_tokens_historical', 0)} / 新单未采集 "
        f"{report.get('missing_tokens_new', report['missing_tokens'])}）"
        f"——口径排除，只披露、不计缺口、不计红灯",
        f'- token 口径（2026-12-22 定版）：`input_tokens` / `output_tokens` / '
        f'`total_tokens` 三列正式定留空，计量以调用数与耗时为准；历史不可补 = 旧表迁移'
        f'或 {METERING_SINCE} 前落库的行，新单未采集 = 该日之后仍无 usage，两者都只披露，'
        '规则为 `口径排除`（见 `docs/数据缺口登记.md` §〇 与 '
        '`docs/ops/token流水分类映射_2026-12-08.md`），不再产生红灯',
        '- 缺因三档：{}'.format(' / '.join(
            f"{MISSING_REASON_CLASS_LABELS[key]} {count} 单"
            for key, count in (report.get('missing_reason_classes') or {}).items())),
        f"- 近 {recent.get('days', RECENT_WINDOW_DAYS)} 天覆盖"
        f"（{recent.get('start') or '?'}~{recent.get('end') or '?'}，用于 verdict 与"
        f"趋势判定）：{recent_text}（缺任一项 {recent.get('missing_rows', 0)}/"
        f"{recent.get('rows', 0)} 单；{LEGACY_MISSING_REASON} 行 "
        f"{recent.get('excluded_legacy', 0)} 单不进分母）",
        f"- 历史累计覆盖（仅披露，不参与判定）：{history_text}"
        f"（缺任一项 {history.get('missing_rows', 0)}/{history.get('rows', 0)} 单，"
        f"含 {LEGACY_MISSING_REASON} {history.get('legacy_rows', 0)} 单不可补窟窿）",
        f"- 流水行覆盖（主口径，分母 = 原始行）：{coverage_text}"
        f"（{report.get('coverage_note', '')}）",
        f"- 按组合计覆盖（参考口径，分母 = 组数，不替换主口径）："
        f"{groups_coverage_text}"
        f"（{report.get('coverage_groups_note', '未提供台账，不判定')}）",
        '- 代理口径：以 calls 与耗时为主度量，按 task_class 分层（model 有实测且同组'
        f'≥2 单时细化为 task_class × model），基线取组内 P50 / P75；超支 = 超过同组 P75'
        f'（排除自身）×{OVERRUN_FACTOR:g}；token 有值时才参与',
        '',
        '## 阈值红灯',
        '',
        f'- 近 {RECENT_WINDOW_DAYS} 天度量缺失率 >{DAILY_MISSING_RED:.0%}'
        f'（并冻结趋势判定，{LEGACY_MISSING_REASON} 行不进分母）｜'
        f'流水行覆盖 <{COVERAGE_RED:.0%}｜预算 waste 超支 ≥1｜'
        f'未归类浪费超支 ≥{UNCLASSIFIED_RED}｜'
        f'单任务 calls >{REVIEW_CALLS}（复盘提示）',
        f'- 超支二分：工作量 = 调用 - 固定交接开销 {report.get("submit_overhead", 0)} 次'
        f'（目标 {report.get("submit_overhead_target", 0)} 次，拆分见配置 `structural` / '
        '`submit_overhead.breakdown`）；有浪费证据（四类归因 / 坑位编号）记 waste 计红灯；'
        '无证据时工作量 ≤ 类经验 P75 记 within_band（基线定低，只提示调整），'
        '超过 P75 才记 structural，两者都不计红灯',
    ]
    if report['red_flags']:
        lines += [f'- 本次命中：{item}' for item in report['red_flags']]
    else:
        lines.append('- 本次无红灯')
    lines += [
        '',
        '## 度量覆盖（未度量不摊入均值）',
        '',
        '| 维度 | 已度量 | 未度量 | 覆盖率 | 说明 |',
        '|---|---:|---:|---:|---|',
        f"| tool_calls | {report['calls_measured']} | {report['calls_unmeasured']} | "
        f"{report['calls_coverage']:.1%} | 未度量不参与均值 / P50 / P75 / 超支判定 |",
        f"| duration_min | {report['duration_measured']} | "
        f"{report['duration_unmeasured']} | {report['duration_coverage']:.1%} | "
        '同上，不按 0 计入 |',
        f"| 两项齐全 | {report['measurable_rows']} | "
        f"{report['rows'] - report['measurable_rows']} | "
        f"{report['measurable_coverage']:.1%} | 同时算 calls 与耗时单均的样本量 |",
        '',
        f"> 其中部分度量 {report['partial_rows']} 单（两项只测到一项），"
        f"完全未度量 {report['unmeasured_rows']} 单；未度量统一写 `unmeasured`，"
        '不得估算成 0。',
    ]
    lines += _daily_and_baseline_section(report)
    lines += _group_section(report)
    lines += [
        '',
        '## 超支项（waste=红灯；structural=基线/预算待调整，不计红灯）',
        '',
        '| 日期 | task_id | 会话 | task_class | model | 调用 | 固定开销 | 工作量 | 预算 | 基线 | 二分 | 耗时 | token | 规则命中 | 倍数 | 归因 | 来源 |',
        '|---|---|---|---|---|---:|---:|---:|---:|---:|---|---:|---:|---|---:|---|---|',
    ]
    if not report['overruns']:
        lines.append('| 无 | - | - | - | - | - | - | - | - | - | - | - | - | - | - | - | - |')
    for item in report['overruns']:
        flag = item['rule_hit']
        origin = '记录标超支' if item['recorded'] and not flag else '脚本判定'
        lines.append(
            f"| {item['date']} | {item['task_id']} | {item['topic']} | "
            f"{item['task_class']} | {item['model']} | "
            f"{_fmt(item['calls'], 0)} | {item['submit_overhead']} | "
            f"{_fmt(item['work_calls'], 0)} | {item['budget_calls_used']} | "
            f"{item['baseline_calls']} | {item['overrun_kind']} | "
            f"{_fmt(item['duration'], 1)} | "
            f"{_fmt(item['total_tokens'], 0)} | "
            f"{'是' if flag else '否'} | {item['ratio']:.2f} | "
            f"{item['attribution']} | {origin} |")
    lines += [
        '',
        '## 复盘提示（calls > 72）',
        '',
        '| 日期 | task_id | 会话 | task_class | 调用 | 耗时(min) |',
        '|---|---|---|---|---:|---:|',
    ]
    if not report['review_hints']:
        lines.append('| 无 | - | - | - | - | - |')
    for item in report['review_hints']:
        lines.append(
            f"| {item['date']} | {item['task_id']} | {item['topic']} | "
            f"{item['task_class']} | {_fmt(item['calls'], 0)} | "
            f"{_fmt(item['duration'], 1)} |")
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
        lines.append('> 存在未归类超支：同类样本不足或比值缺失，需补样本后复判。')
    if report['mismatch']:
        lines.append('')
        lines.append(f"> 记录与规则判定不一致 {len(report['mismatch'])} 条，"
                     '可执行 `--writeback --apply` 由脚本回写。')
    recent_missing = (report.get('recent_window') or {}).get('missing_rows') or 0
    if recent_missing:
        lines.append('')
        lines.append(f"> 近 {RECENT_WINDOW_DAYS} 天新缺测 {recent_missing} 单：属待办台账 A 类"
                     '（会恶化），发现即登记，每 5 单复核时复检；历史不可补缺口'
                     '只在上方「历史累计覆盖」披露，不参与判定。')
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
        '## 下一轮观察窗口建议',
        '',
    ]
    lines += [f'- {tip}' for tip in report.get('next_window', [])]
    lines += [
        '',
        '## 异常值',
        '',
        '| 日期 | task_id | 会话 | task_class | 维度 | 数值 | 基线 | 稳健Z |',
        '|---|---|---|---|---|---:|---:|---:|',
    ]
    if not report['anomalies']:
        lines.append('| 无 | - | - | - | - | - | - | - |')
    for item in report['anomalies']:
        lines.append(
            f"| {item['date']} | {item['task_id']} | {item['topic']} | "
            f"{item['task_class']} | {item['field']} | "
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
    parser = argparse.ArgumentParser(description='token 消耗复核报告（读取 + 可选回写）')
    parser.add_argument('--log', default=str(DEFAULT_LOG), help='token 流水 CSV 路径')
    parser.add_argument('--round-size', type=int, default=5, help='每轮单数，缺省 5')
    parser.add_argument('--z-threshold', type=float, default=Z_THRESHOLD,
                        help='异常值稳健 Z 阈值，缺省 3.5')
    parser.add_argument('--json', action='store_true', help='输出 JSON 而不是 Markdown')
    parser.add_argument('--out', default='', help='写文件路径；缺省只打印到 stdout')
    parser.add_argument('--groups-out', default='',
                        help='同日同主题分组映射 CSV（旁挂，不回写流水）路径')
    parser.add_argument('--writeback', action='store_true',
                        help='把脚本判定的超支与默认归因回写 CSV（需配合 --apply）')
    parser.add_argument('--apply', action='store_true', help='--writeback 时真正落盘')
    parser.add_argument('--reminder', action='store_true',
                        help='定时任务入口：满足触发条件时只输出一行摘要')
    parser.add_argument('--force-reminder', action='store_true',
                        help='忽略触发条件，强制输出一行摘要')
    parser.add_argument('--state', default=str(DEFAULT_STATE),
                        help='提醒状态文件路径')
    parser.add_argument('--gate-skip-log', default=str(DEFAULT_GATE_SKIP_LOG),
                        help='门禁逃生口留痕，用于「未销账」判定')
    parser.add_argument('--todo-ledger', default=str(DEFAULT_TODO_LEDGER),
                        help='待派单台账（与 todo_ledger 同源），用于无责任人升级')
    parser.add_argument('--budget-config', default=str(DEFAULT_BUDGET_CONFIG),
                        help='各类默认预算配置；复核下调时写回')
    parser.add_argument('--close-gate-skip', action='append', default=[],
                        help='手工销账一条逃生口，键为 <日期>|<主题>，可重复')
    parser.add_argument('--ledger', default=str(DEFAULT_LEDGER),
                        help='任务台账 CSV，用于算流水行覆盖；缺省 logs/task_ledger.csv')
    parser.add_argument('--since', default='', help='统计窗口起日 YYYY-MM-DD（含）')
    parser.add_argument('--until', default='', help='统计窗口止日 YYYY-MM-DD（含）')
    parser.add_argument('--check-token-coverage', action='store_true',
                        help='列出窗口内未落 token 流水的台账行（task_id / 标题 / 时间）')
    args = parser.parse_args(argv)

    for label, value in (('--since', args.since), ('--until', args.until)):
        if value:
            try:
                date.fromisoformat(value)
            except ValueError:
                print(f'{label} 须为 YYYY-MM-DD，收到 {value!r}', file=sys.stderr)
                return 2

    log_path = Path(args.log)
    ledger_path = Path(args.ledger) if args.ledger else None
    tasks, error = read_rows(log_path)
    if error:
        if args.reminder or args.force_reminder:
            if args.force_reminder:
                print(f'[token-cost] 无数据：{error}；本次跳过')
            return 0
        print(f'无数据：{error}', file=sys.stderr)
        print(render_markdown({
            'source': str(log_path), 'rows': 0, 'projects': {}, 'task_classes': {},
            'models': {}, 'baselines': [], 'daily_missing': [],
            'overruns': [], 'overrun_total': 0,
            'attribution': dict.fromkeys(ATTRIBUTIONS, 0),
            'unclassified': [], 'mismatch': [],
            'missing_calls': 0, 'missing_duration': 0, 'missing_tokens': 0,
            'calls_measured': 0, 'calls_unmeasured': 0, 'calls_coverage': 0.0,
            'duration_measured': 0, 'duration_unmeasured': 0,
            'duration_coverage': 0.0,
            'measurable_rows': 0, 'partial_rows': 0, 'unmeasured_rows': 0,
            'measurable_coverage': 0.0,
            'missing_rows': 0, 'missing_rate': 0.0,
            'recent_window': {'days': RECENT_WINDOW_DAYS, 'start': '', 'end': '',
                              'rows': 0, 'missing_rows': 0, 'missing_rate': 0.0,
                              'coverage': None, 'excluded_legacy': 0},
            'history': {'rows': 0, 'missing_rows': 0, 'missing_rate': 0.0,
                        'coverage': None, 'legacy_rows': 0},
            'coverage': None, 'coverage_note': '无数据',
            'red_flags': [], 'review_hints': [], 'insufficient': [],
            'next_window': [], 'window': None,
            'rounds': {'round_size': args.round_size, 'rounds': [],
                       'verdict': '样本不足', 'note': '无数据'},
            'anomalies': [], 'verdict': '无数据',
        }), end='')
        return 0

    writeback_info: dict[str, Any] | None = None
    if args.writeback:
        try:
            writeback_info = writeback(log_path, tasks, apply=args.apply)
        except (ValueError, OSError) as exc:
            print(f'回写失败：{exc}', file=sys.stderr)
            return 2
        write_state = '已回写' if writeback_info['applied'] else '待回写（dry-run）'
        print(f"回写：{write_state} {writeback_info['changed']} 行"
              + ('' if args.apply else '；加 --apply 落盘'), file=sys.stderr)
        if writeback_info['applied']:
            tasks, error = read_rows(log_path)
            if error:
                print(f'无数据：{error}', file=sys.stderr)
                return 2

    if args.check_token_coverage:
        return _run_coverage_check(args, tasks, ledger_path)

    window, start, end = _apply_window(tasks, args.since, args.until)
    if not window:
        print(f'窗口 {start}~{end} 内无流水记录', file=sys.stderr)
        return 0
    report = build_report(window, log_path, args.round_size, args.z_threshold,
                          ledger_path=ledger_path,
                          budget_config=Path(args.budget_config))
    report['window'] = {'since': start, 'until': end}
    if writeback_info is not None:
        report['writeback'] = writeback_info
    _export_groups(args.groups_out, report)

    if args.reminder or args.force_reminder:
        return _run_reminder(args, report)

    text = (json.dumps(report, ensure_ascii=False, indent=2) + '\n'
            if args.json else render_markdown(report))
    _emit_report(text, args.out)
    return 0


if __name__ == '__main__':
    sys.exit(main())
