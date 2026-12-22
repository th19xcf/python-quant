#!/usr/bin/env python3
"""token 流水追加与迁移（标准库）。

流水结构（以 ``date + task_id`` 为主键，列名见 :data:`tools.token_cost_report.FIELDS`）::

    date, task_id, topic, task_class, source, model, tool_calls, duration_min,
    input_tokens, output_tokens, total_tokens, overrun, attribution,
    missing_reason, project, legacy_kind

- ``task_class`` 收敛为 8 类；``source`` 记来源（finalize / manual / legacy）；
- ``model`` 与 ``*_tokens`` 有实测就填，取不到写 ``unmeasured`` 并在
  ``missing_reason`` 写明原因，禁止估算成 0；
- 旧表可用 ``--migrate --apply`` 一次性迁移：不丢行、不丢字段，原「类型」保留在
  ``legacy_kind``，映射到 8 类，``task_id`` 合成 ``legacy-<yyyymmdd>-<nn>``；
  迁移前自动在同目录留一份 ``*_legacy_backup_<yyyymmdd>.csv``。

幂等：同 ``date + task_id`` 视为同一单；内容一致不新增行，值有变化就地更新
（用于把 ``unknown`` / ``unmeasured`` 补成实测值）。

账本落点：唯一写入源是仓库内 ``logs/token_log.csv``（沙箱可写），不向仓库外镜像。

用法::

    python tools/token_log_append.py --task-id 拆分增量核查 --topic 拆分增量核查 \\
        --task-class verification --calls 98 --duration unmeasured --apply
    python tools/token_log_append.py --json work/token_row.json --apply
    python tools/token_log_append.py --migrate --apply
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.token_cost_report import (  # noqa: E402
    ATTRIBUTIONS,
    COLUMNS,
    DEFAULT_LOG,
    FIELDS,
    LEGACY_COLUMNS,
    LEGACY_KIND_MAP,
    LEGACY_REQUIRED,
    TASK_CLASSES,
    UNMEASURED,
    legacy_rows_to_new,
)

UNKNOWN_TOKENS = {'', '-', 'unknown', 'unmeasured', 'none', 'null'}
OVERRUN_VALUES = {'是', '否'}
SOURCES = ('finalize', 'manual', 'legacy')

#: 账本不可写（如沙箱拦截仓库外路径）时的受管队列；``/work/`` 已被 .gitignore 忽略。
PENDING_QUEUE = ROOT / 'work' / 'logs' / 'token_pending.jsonl'
#: 唯一写入源（模块常量，固定为仓库账本）。
LEDGER_PATH = Path(DEFAULT_LOG)

#: 约定式提交的 type / scope → 8 类；未命中按 engineering。
_SCOPE_CLASS = {
    'data': 'data', 'quality': 'data', 'dataset': 'data', 'datasets': 'data',
    'backtest': 'research', 'research': 'research', 'factor': 'research',
    'factors': 'research', 'l3': 'research', 'signal': 'research',
    'docs': 'docs', 'doc': 'docs',
    'rules': 'rules', 'gate': 'rules', 'governance': 'rules',
    'daily': 'ops', 'ops': 'ops', 'ci': 'ops', 'chore': 'ops',
    'test': 'verification', 'tests': 'verification', 'audit': 'verification',
}
_TYPE_CLASS = {
    'docs': 'docs', 'test': 'verification', 'chore': 'ops', 'ci': 'ops',
    'style': 'engineering', 'build': 'ops',
}
_COMMIT_HEAD_RE = re.compile(r'^([A-Za-z]+)(?:\(([^)]+)\))?!?:')


def infer_task_class(message: str) -> str:
    """从约定式提交标题推断 task_class；推不出时归 engineering。"""
    first = (message.strip().splitlines() or [''])[0].strip()
    match = _COMMIT_HEAD_RE.match(first)
    if not match:
        return 'engineering'
    kind, scope = match.group(1).lower(), (match.group(2) or '').strip().lower()
    if scope and scope in _SCOPE_CLASS:
        return _SCOPE_CLASS[scope]
    return _TYPE_CLASS.get(kind, 'engineering')

# JSON 输入的键别名：英文键与中文旧表头都接受。
_ENGLISH_KEYS = {
    'date': COLUMNS['date'],
    'task_id': COLUMNS['task_id'],
    'topic': COLUMNS['topic'],
    'task_class': COLUMNS['task_class'],
    'source': COLUMNS['source'],
    'model': COLUMNS['model'],
    'calls': COLUMNS['calls'],
    'duration': COLUMNS['duration'],
    'input_tokens': COLUMNS['input_tokens'],
    'output_tokens': COLUMNS['output_tokens'],
    'total_tokens': COLUMNS['total_tokens'],
    'overrun': COLUMNS['overrun'],
    'attribution': COLUMNS['attribution'],
    'missing_reason': COLUMNS['missing_reason'],
    'project': COLUMNS['project'],
    'legacy_kind': COLUMNS['legacy_kind'],
}
_LEGACY_KEYS = {
    LEGACY_COLUMNS['date']: COLUMNS['date'],
    LEGACY_COLUMNS['topic']: COLUMNS['topic'],
    LEGACY_COLUMNS['kind']: COLUMNS['legacy_kind'],
    LEGACY_COLUMNS['calls']: COLUMNS['calls'],
    LEGACY_COLUMNS['duration']: COLUMNS['duration'],
    LEGACY_COLUMNS['overrun']: COLUMNS['overrun'],
    LEGACY_COLUMNS['attribution']: COLUMNS['attribution'],
    LEGACY_COLUMNS['project']: COLUMNS['project'],
}
KEY_ALIASES = {**_ENGLISH_KEYS, **_LEGACY_KEYS, **{field: field for field in FIELDS}}


def _normalize(value: Any) -> str:
    return '' if value is None else str(value).strip()


def _is_unknown(value: str) -> bool:
    return value.lower() in UNKNOWN_TOKENS


def _measure(label: str, value: str) -> str:
    """数值原样保留；unknown / 空值统一写 ``unmeasured``。"""
    if _is_unknown(value):
        return UNMEASURED
    try:
        number = float(value)
    except ValueError as exc:
        raise ValueError(
            f'{label} 须为非负数字或 unmeasured，收到 {value!r}') from exc
    if number < 0:
        raise ValueError(f'{label} 不能为负，收到 {value!r}')
    return value


def _auto_missing_reason(row: dict[str, str]) -> str:
    """按 unmeasured 字段生成缺因，明确标注而不是留空。"""
    reasons: list[str] = []
    if row[COLUMNS['calls']] == UNMEASURED:
        reasons.append('tool_calls:未取到')
    if row[COLUMNS['duration']] == UNMEASURED:
        reasons.append('duration_min:未取到')
    if row[COLUMNS['model']] == UNMEASURED:
        reasons.append('model:无会话模型缓存')
    missing_tokens = [field for field in
                      (COLUMNS['input_tokens'], COLUMNS['output_tokens'],
                       COLUMNS['total_tokens'])
                      if row[field] == UNMEASURED]
    if len(missing_tokens) == 3:
        reasons.append('tokens:本机无逐会话 token 计量')
    else:
        reasons.extend(f'{field}:未取到' for field in missing_tokens)
    return ';'.join(reasons)


#: 会话模型名环境变量：追加流水未给 ``--model`` 时读它，避免继续产出
#: 「无会话模型缓存」这类本机有源却未采的缺测。
MODEL_ENV = 'QUANT_SESSION_MODEL'
#: 可从同日同主题其他行继承的数值字段（取组内最大值，不估算）。
INHERIT_NUMERIC_FIELDS = (COLUMNS['calls'], COLUMNS['duration'],
                          COLUMNS['input_tokens'], COLUMNS['output_tokens'],
                          COLUMNS['total_tokens'])
#: 缺因分段前缀 → 账本字段；采集后把已补齐的分段改写为留痕文本。
REASON_FIELD_BY_PREFIX = {
    'tool_calls': COLUMNS['calls'],
    'duration_min': COLUMNS['duration'],
    'input_tokens': COLUMNS['input_tokens'],
    'output_tokens': COLUMNS['output_tokens'],
    'tokens': COLUMNS['total_tokens'],
    'model': COLUMNS['model'],
}
#: 历史不可补标记：命中即不采集、不改写（本机与源端都无数据可补）。
HISTORY_MISSING_TAGS = ('legacy_unmeasured', 'no_token_metering')
#: 采集留痕里的来源标签（写进 missing_reason 的已采分段）。
COLLECT_LABEL = '同日同主题行'


def _row_key(row: dict[str, str]) -> tuple[str, str]:
    return (_normalize(row.get(COLUMNS['date'])), _normalize(row.get(COLUMNS['topic'])))


def _fill_from_peers(row: dict[str, str], peers: list[dict[str, str]]) -> dict[str, str]:
    """用同日同主题其他行的实测值补齐 ``unmeasured`` 字段；返回已补字段与取值。

    数值取组内最大值（同一单被重复写入时，取值更大的一行是更完整的实测），
    模型仅在组内唯一时继承；组内无实测值就保持 ``unmeasured``，不估算、不写 0。
    """
    filled: dict[str, str] = {}
    for field in INHERIT_NUMERIC_FIELDS:
        if _normalize(row.get(field)) != UNMEASURED:
            continue
        values = [value for value in (_merge_number(item.get(field)) for item in peers)
                  if value is not None]
        if not values:
            continue
        row[field] = _merge_number_text(max(values))
        filled[field] = row[field]
    if _normalize(row.get(COLUMNS['model'])) == UNMEASURED:
        models = {_normalize(item.get(COLUMNS['model'])) for item in peers}
        models.discard(UNMEASURED)
        models.discard('')
        if len(models) == 1:
            row[COLUMNS['model']] = models.pop()
            filled[COLUMNS['model']] = row[COLUMNS['model']]
    if (COLUMNS['total_tokens'] not in filled
            and _normalize(row.get(COLUMNS['total_tokens'])) == UNMEASURED
            and _normalize(row.get(COLUMNS['input_tokens'])) != UNMEASURED
            and _normalize(row.get(COLUMNS['output_tokens'])) != UNMEASURED):
        total = (float(row[COLUMNS['input_tokens']])
                 + float(row[COLUMNS['output_tokens']]))
        row[COLUMNS['total_tokens']] = _merge_number_text(total)
        filled[COLUMNS['total_tokens']] = row[COLUMNS['total_tokens']]
    return filled


def _rewrite_reason(row: dict[str, str], filled: dict[str, str],
                    label: str = COLLECT_LABEL) -> str:
    """把已补齐字段的缺因分段改写为「已采集（来源）」，其余分段原样保留。"""
    if not filled:
        return _normalize(row.get(COLUMNS['missing_reason'])) or '-'
    segments = [part.strip() for part in
                _normalize(row.get(COLUMNS['missing_reason'])).split(';') if part.strip()]
    kept: list[str] = []
    for segment in segments:
        prefix = segment.split(':', 1)[0].strip()
        field = REASON_FIELD_BY_PREFIX.get(prefix)
        if field in filled:
            if f'{prefix}:已采集' not in segment:
                kept.append(f'{prefix}:已采集（{label}）')
            continue
        kept.append(segment)
    for field in filled:
        prefix = next((name for name, value in REASON_FIELD_BY_PREFIX.items()
                       if value == field), field)
        if not any(part.startswith(f'{prefix}:') for part in kept):
            kept.append(f'{prefix}:已采集（{label}）')
    return ';'.join(kept) if kept else '-'


def collect_rows(rows: list[dict[str, str]]) -> tuple[list[dict[str, str]], dict[str, Any]]:
    """把「能采未采」的缺测项从同日同主题行补齐；历史不可补行不动。

    只做本机有源的采集（同一单的重复写入行里已有实测值），token 缺服务端用量
    时保持 ``unmeasured`` 与明确缺因，不写 0、不估算。
    """
    new_rows = [dict(row) for row in rows]
    stats: dict[str, Any] = {
        'rows': len(new_rows),
        'rows_changed': 0,
        'skipped_history': 0,
        'filled': dict.fromkeys(INHERIT_NUMERIC_FIELDS + (COLUMNS['model'],), 0),
        'remaining_missing': 0,
    }
    for index, row in enumerate(new_rows):
        reason = _normalize(row.get(COLUMNS['missing_reason']))
        if any(tag in reason for tag in HISTORY_MISSING_TAGS):
            stats['skipped_history'] += 1
            continue
        key = _row_key(row)
        peers = [item for position, item in enumerate(new_rows)
                 if position != index and _row_key(item) == key]
        if not peers:
            continue
        filled = _fill_from_peers(row, peers)
        if not filled:
            continue
        row[COLUMNS['missing_reason']] = _rewrite_reason(row, filled)
        stats['rows_changed'] += 1
        for field in filled:
            stats['filled'][field] += 1
    stats['remaining_missing'] = sum(
        1 for row in new_rows
        if _normalize(row.get(COLUMNS['missing_reason'])) not in ('', '-'))
    return new_rows, stats


def collect_file(path: Path, *, apply: bool, archive: Path | None = None,
                 day: str = '') -> dict[str, Any]:
    """对整张账本做一次采集；``--apply`` 时先留副本再写回。"""
    if not path.is_file():
        raise ValueError(f'流水不存在：{path}')
    verify_header(path)
    _, rows = _read_raw(path)
    new_rows, stats = collect_rows(rows)
    stats['archive'] = None
    if apply and stats['rows_changed']:
        stamp = (day or date.today().isoformat()).replace('-', '')
        target = archive or path.with_name(
            f'{path.stem}_collect_backup_{stamp}{path.suffix}')
        if not target.exists():
            shutil.copy2(path, target)
        _write(path, new_rows)
        stats['archive'] = str(target)
    return stats



def validate_row(raw: dict[str, Any]) -> dict[str, str]:
    """校验并补齐一行；返回 16 列规范行。"""
    row = {field: _normalize(raw.get(field)) for field in FIELDS}
    try:
        date.fromisoformat(row[COLUMNS['date']])
    except ValueError as exc:
        raise ValueError(
            f'{COLUMNS["date"]} 须为 YYYY-MM-DD，收到 {row[COLUMNS["date"]]!r}') from exc
    row[COLUMNS['task_id']] = row[COLUMNS['task_id']] or row[COLUMNS['topic']]
    for field in (COLUMNS['task_id'], COLUMNS['topic'], COLUMNS['project']):
        if not row[field]:
            raise ValueError(f'{field} 不能为空')
    if row[COLUMNS['task_class']] not in TASK_CLASSES:
        raise ValueError(
            f'{COLUMNS["task_class"]} 须为 8 类之一（{"、".join(TASK_CLASSES)}），'
            f'收到 {row[COLUMNS["task_class"]] or "空"}')
    row[COLUMNS['source']] = row[COLUMNS['source']] or 'manual'
    if row[COLUMNS['source']] not in SOURCES:
        raise ValueError(
            f'{COLUMNS["source"]} 须为 {"、".join(SOURCES)}，'
            f'收到 {row[COLUMNS["source"]]!r}')
    row[COLUMNS['model']] = row[COLUMNS['model']] or UNMEASURED
    row[COLUMNS['calls']] = _measure(COLUMNS['calls'], row[COLUMNS['calls']])
    row[COLUMNS['duration']] = _measure(COLUMNS['duration'], row[COLUMNS['duration']])
    for field in (COLUMNS['input_tokens'], COLUMNS['output_tokens'],
                  COLUMNS['total_tokens']):
        row[field] = _measure(field, row[field])
    if row[COLUMNS['total_tokens']] == UNMEASURED \
            and row[COLUMNS['input_tokens']] != UNMEASURED \
            and row[COLUMNS['output_tokens']] != UNMEASURED:
        total = float(row[COLUMNS['input_tokens']]) + float(row[COLUMNS['output_tokens']])
        row[COLUMNS['total_tokens']] = str(int(total)) if total.is_integer() else str(total)
    if row[COLUMNS['overrun']] not in OVERRUN_VALUES:
        if not row[COLUMNS['overrun']]:
            row[COLUMNS['overrun']] = '否'
        else:
            raise ValueError(
                f'{COLUMNS["overrun"]} 只能是 是/否，收到 {row[COLUMNS["overrun"]]!r}')
    attribution = row[COLUMNS['attribution']] or '-'
    if attribution != '-' and attribution not in ATTRIBUTIONS:
        raise ValueError(
            f'{COLUMNS["attribution"]} 只能是四类之一或 -，收到 {attribution!r}')
    if row[COLUMNS['overrun']] == '是' and attribution not in ATTRIBUTIONS:
        raise ValueError(
            f'超支为「是」时 {COLUMNS["attribution"]} 必须命中四类之一'
            f'（{"、".join(ATTRIBUTIONS)}）；可先写「否」，由 '
            'token_cost_report.py --writeback --apply 由脚本回写')
    row[COLUMNS['attribution']] = attribution
    if not row[COLUMNS['missing_reason']]:
        row[COLUMNS['missing_reason']] = _auto_missing_reason(row)
    return row


def _read_raw(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open('r', encoding='utf-8-sig', newline='') as handle:
        reader = csv.DictReader(handle)
        names = [str(name).strip() for name in (reader.fieldnames or [])]
        names = [name for name in names if name]
        rows: list[dict[str, str]] = []
        for raw in reader:
            raw.pop(None, None)
            row = {str(key).strip(): _normalize(value)
                   for key, value in raw.items() if key is not None}
            if any(row.values()):
                rows.append(row)
    return names, rows


def _read_existing(path: Path) -> list[dict[str, str]]:
    """读取存量流水；旧表自动映射到新结构，未知表头直接报错。"""
    if not path.is_file():
        return []
    names, rows = _read_raw(path)
    if not names:
        return []
    if COLUMNS['task_id'] in names:
        missing = [field for field in FIELDS if field not in names]
        if missing:
            raise ValueError(f'存量流水缺少必需列：{"、".join(missing)}（{path}）')
        return rows
    missing = [LEGACY_COLUMNS[key] for key in LEGACY_REQUIRED if LEGACY_COLUMNS[key] not in names]
    if missing:
        raise ValueError(
            f'存量流水表头无法识别，缺少：{"、".join(missing)}（{path}）；'
            '可先执行 --migrate 查看迁移计划')
    return legacy_rows_to_new(rows)


def _find_same_task(row: dict[str, str], rows: list[dict[str, str]]) -> int | None:
    """同 ``date + task_id`` 视为同一单，返回已存在行下标。"""
    target = (row[COLUMNS['date']].strip(), row[COLUMNS['task_id']].strip())
    for index, existing in enumerate(rows):
        if (existing.get(COLUMNS['date'], '').strip(),
                existing.get(COLUMNS['task_id'], '').strip()) == target:
            return index
    return None


def _write(path: Path, rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + '.tmp')
    with tmp.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS, lineterminator='\n')
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field, '') for field in FIELDS})
    os.replace(tmp, path)


def _merge_number(value: Any) -> float | None:
    text = _normalize(value)
    if text.lower() in UNKNOWN_TOKENS:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _merge_number_text(value: float | None) -> str:
    if value is None:
        return UNMEASURED
    return str(int(value)) if value.is_integer() else str(value)


def merge_group(group: list[dict[str, str]]) -> tuple[dict[str, str], dict[str, Any]]:
    """合并同一日期 + 同一主题的多行：实测调用优先取大、耗时取大、归因取一致。"""
    raw_calls = [(_merge_number(row.get(COLUMNS['calls'])), row) for row in group]
    measured: list[tuple[float, dict[str, str]]] = []
    for num, row in raw_calls:
        if num is not None:
            measured.append((num, row))
    if measured:
        best_calls = max(num for num, _ in measured)
        candidates = [row for num, row in measured if num == best_calls]
        base = next((row for row in candidates
                     if _normalize(row.get(COLUMNS['source'])) == 'finalize'), candidates[0])
    else:
        best_calls = None
        base = group[0]

    durations = [num for num in
                 (_merge_number(row.get(COLUMNS['duration'])) for row in group)
                 if num is not None]
    best_duration = max(durations) if durations else None
    parts: list[str] = []
    for row in group:
        value = _normalize(row.get(COLUMNS['attribution']))
        if not value or value == '-':
            continue
        for part in value.replace('，', '+').replace('、', '+').replace(',', '+').split('+'):
            part = part.strip()
            if part and part not in parts:
                parts.append(part)

    merged = dict(base)
    merged[COLUMNS['calls']] = _merge_number_text(best_calls)
    merged[COLUMNS['duration']] = _merge_number_text(best_duration)
    merged[COLUMNS['attribution']] = '+'.join(parts) if parts else '-'
    merged[COLUMNS['overrun']] = '是' if any(
        _normalize(row.get(COLUMNS['overrun'])) in {'是', 'yes', 'true', 'True', '1'}
        for row in group) else '否'
    note = {
        'date': _normalize(merged.get(COLUMNS['date'])),
        'topic': _normalize(merged.get(COLUMNS['topic'])),
        'rows': len(group),
        'task_ids': [_normalize(row.get(COLUMNS['task_id'])) for row in group],
        'kept_task_id': _normalize(merged.get(COLUMNS['task_id'])),
        'calls': merged[COLUMNS['calls']],
        'duration': merged[COLUMNS['duration']],
        'attribution': merged[COLUMNS['attribution']],
    }
    return merged, note


def merge_duplicates(
        rows: list[dict[str, str]]) -> tuple[list[dict[str, str]], list[dict[str, Any]]]:
    """合并全部同日同主题重复行，保持首次出现顺序。"""
    groups: dict[tuple[str, str], list[dict[str, str]]] = {}
    order: list[tuple[str, str]] = []
    for row in rows:
        key = (_normalize(row.get(COLUMNS['date'])), _normalize(row.get(COLUMNS['topic'])))
        if key not in groups:
            groups[key] = []
            order.append(key)
        groups[key].append(row)
    merged_rows: list[dict[str, str]] = []
    notes: list[dict[str, Any]] = []
    for key in order:
        group = groups[key]
        if len(group) == 1:
            merged_rows.append(group[0])
            continue
        merged, note = merge_group(group)
        merged_rows.append(merged)
        notes.append(note)
    return merged_rows, notes


def dedup_file(path: Path, archive: Path | None, *, apply: bool,
               day: str) -> dict[str, Any]:
    """归档原文件后把同日同主题重复行合并写回；返回统计与归档路径。"""
    if not path.is_file():
        raise ValueError(f'文件不存在：{path}')
    _, rows = _read_raw(path)
    merged, notes = merge_duplicates(rows)
    result: dict[str, Any] = {'notes': notes, 'before': len(rows),
                              'after': len(merged), 'archive': None}
    if apply and notes:
        target = archive or (ROOT / 'work' / 'logs' / f'token_log_archive_{day}.csv')
        if target.exists():
            raise ValueError(f'归档已存在，拒绝覆盖：{target}')
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, target)
        _write(path, merged)
        result['archive'] = target
    return result


def verify_header(path: Path) -> None:
    """写入前表头严格校验：与账本现有表头逐列比对（列名与顺序）。

    文件不存在或表头为空视为空账本，允许按 :data:`FIELDS` 新建；已有表头与
    ``FIELDS`` 不完全一致（缺列 / 多列 / 顺序不同 / 仍是旧中文表）即抛
    ``ValueError`` 并带上路径，由调用方 fail-closed 阻断，不静默跳过。
    """
    if not path.is_file():
        return
    names, _ = _read_raw(path)
    if not names:
        return
    if names != FIELDS:
        raise ValueError(
            f'账本表头与写入结构不一致（{path}）：现有 {len(names)} 列'
            f'[{"、".join(names)}]，要求 {len(FIELDS)} 列[{"、".join(FIELDS)}]；'
            '请先核对账本，不得静默改表')


def append_row(path: Path, raw: dict[str, Any], *, apply: bool = True) -> dict[str, Any]:
    """追加或就地更新一行；返回 ``{'state', 'rows', 'row'}``。

    ``state`` 取 ``written`` / ``updated`` / ``duplicate`` / ``dry-run``；
    校验失败抛 ``ValueError``，由调用方决定是否阻断。
    """
    row = validate_row(raw)
    rows = _read_existing(path)
    key = _row_key(row)
    peers = [item for item in rows if _row_key(item) == key]
    if peers:
        # 同一单已落过带实测值的行（如 manual 行）时，兜底行直接继承，
        # 避免同一单出现「一行有值 + 一行全 unmeasured」的重复缺测。
        filled = _fill_from_peers(row, peers)
        if filled:
            row[COLUMNS['missing_reason']] = _rewrite_reason(row, filled)
    index = _find_same_task(row, rows)
    if index is not None:
        existing = rows[index]
        if all(_normalize(existing.get(field)) == row[field] for field in FIELDS):
            return {'state': 'duplicate', 'rows': len(rows), 'row': row}
        if not apply:
            return {'state': 'dry-run', 'rows': len(rows), 'row': row}
        rows[index] = row
        _write(path, rows)
        return {'state': 'updated', 'rows': len(rows), 'row': row}
    if not apply:
        return {'state': 'dry-run', 'rows': len(rows), 'row': row}
    rows.append(row)
    _write(path, rows)
    return {'state': 'written', 'rows': len(rows), 'row': row}


def probe_writable(path: Path) -> bool:
    """轻量可写探测：在账本目录建临时文件后立即删除，再试追加打开账本。

    沙箱或权限限制导致账本不可写时；提前探测让调用方第一次
    就得到明确结论，而不是写到一半才失败。
    """
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        probe = path.parent / f'.{path.name}.writeprobe'
        probe.write_bytes(b'')
        probe.unlink()
        if path.is_file():
            with path.open('ab'):
                pass
    except OSError:
        return False
    return True


def _read_pending(pending: Path) -> list[dict[str, str]]:
    """读取排队文件（JSONL），每行补齐为 16 列规范行。"""
    if not pending.is_file():
        return []
    rows: list[dict[str, str]] = []
    with pending.open('r', encoding='utf-8') as handle:
        for line in handle:
            text = line.strip()
            if not text:
                continue
            payload = json.loads(text)
            rows.append({field: _normalize(payload.get(field)) for field in FIELDS})
    return rows


def _write_pending(pending: Path, rows: list[dict[str, str]]) -> None:
    if not rows:
        pending.unlink(missing_ok=True)
        return
    pending.parent.mkdir(parents=True, exist_ok=True)
    tmp = pending.with_suffix(pending.suffix + '.tmp')
    with tmp.open('w', encoding='utf-8', newline='\n') as handle:
        for row in rows:
            handle.write(json.dumps({field: row.get(field, '') for field in FIELDS},
                                    ensure_ascii=False) + '\n')
    os.replace(tmp, pending)


def queue_row(row: dict[str, str], pending: Path | None = None) -> int:
    """把一行放入受管队列；同 ``date + task_id`` 就地替换，返回队列行数。"""
    target = Path(pending or PENDING_QUEUE)
    rows = _read_pending(target)
    canonical = {field: row.get(field, '') for field in FIELDS}
    index = _find_same_task(canonical, rows)
    if index is None:
        rows.append(canonical)
    else:
        rows[index] = canonical
    _write_pending(target, rows)
    return len(rows)


def flush_pending(path: Path, pending: Path | None = None) -> dict[str, Any]:
    """把排队行补写进账本并逐行回读校验，成功后才清空队列。

    账本不可写时抛 ``OSError``（队列原样保留，不丢行）；写失败或回读校验不到的
    行退回队列。幂等：重复 flush 同 ``date + task_id`` 只判 ``duplicate``，不新增行。
    """
    target = Path(pending or PENDING_QUEUE)
    rows = _read_pending(target)
    result: dict[str, Any] = {'pending': len(rows), 'flushed': 0,
                              'remaining': len(rows), 'states': []}
    if not rows:
        return result
    if not probe_writable(path):
        raise OSError(
            f'账本不可写（{path}）：沙箱拦截仓库外写入，请脱离沙箱执行 '
            'python tools/token_log_append.py --flush-pending --apply')
    remaining: list[dict[str, str]] = []
    for row in rows:
        try:
            outcome = append_row(path, row, apply=True)
        except (ValueError, OSError):
            remaining.append(row)
            continue
        result['states'].append(outcome['state'])
    existing = _read_existing(path) if path.is_file() else []
    keys = {(_normalize(item.get(COLUMNS['date'])), _normalize(item.get(COLUMNS['task_id'])))
            for item in existing}
    for row in rows:
        if row in remaining:
            continue
        if (_normalize(row[COLUMNS['date']]),
                _normalize(row[COLUMNS['task_id']])) not in keys:
            remaining.append(row)
    result['flushed'] = len(rows) - len(remaining)
    result['remaining'] = len(remaining)
    _write_pending(target, remaining)
    return result


def append_or_queue(path: Path, raw: dict[str, Any], *, pending: Path | None = None,
                    apply: bool = True) -> dict[str, Any]:
    """账本可写就写账本（先补队列），不可写就把这一行排队。

    返回 ``{'state', 'rows', 'row', 'pending', 'flushed'}``；``state`` 另含
    ``queued``（已入队、未落账本）。排队行不丢、不被重复写入。
    """
    row = validate_row(raw)
    if not apply:
        return append_row(path, row, apply=False)
    if not probe_writable(path):
        count = queue_row(row, pending)
        return {'state': 'queued', 'rows': count, 'row': row,
                'pending': count, 'flushed': 0}
    flushed = flush_pending(path, pending)
    result = append_row(path, row, apply=True)
    result['pending'] = flushed['remaining']
    result['flushed'] = flushed['flushed']
    return result


def _verify_legacy(old_rows: list[dict[str, str]],
                   new_rows: list[dict[str, str]]) -> None:
    """迁移逐行对拍：不丢行、不丢字段，unknown 只变成 unmeasured。"""
    if len(old_rows) != len(new_rows):
        raise ValueError(f'迁移行数不符：原 {len(old_rows)} 行 → 新 {len(new_rows)} 行')
    for old, new in zip(old_rows, new_rows, strict=True):
        checks = (
            (old.get(LEGACY_COLUMNS['date'], ''), new[COLUMNS['date']], '日期'),
            (old.get(LEGACY_COLUMNS['topic'], ''), new[COLUMNS['topic']], '会话主题'),
            (old.get(LEGACY_COLUMNS['project'], ''), new[COLUMNS['project']], '项目标识'),
            (old.get(LEGACY_COLUMNS['kind'], ''), new[COLUMNS['legacy_kind']], '类型'),
        )
        for before, after, label in checks:
            if _normalize(before) != _normalize(after):
                raise ValueError(f'迁移对拍失败（{label}）：{before!r} → {after!r}')
        for key in ('calls', 'duration'):
            before = _normalize(old.get(LEGACY_COLUMNS[key]))
            after = new[COLUMNS[key]]
            if _is_unknown(before):
                if after != UNMEASURED:
                    raise ValueError(f'迁移对拍失败（{key}）：{before!r} → {after!r}')
            elif before != after:
                raise ValueError(f'迁移对拍失败（{key}）：{before!r} → {after!r}')
        before_overrun = _normalize(old.get(LEGACY_COLUMNS['overrun'])) or '否'
        if before_overrun not in OVERRUN_VALUES:
            before_overrun = '否'
        if before_overrun != new[COLUMNS['overrun']]:
            raise ValueError(f'迁移对拍失败（是否超支）：{before_overrun!r} → '
                             f'{new[COLUMNS["overrun"]]!r}')


def migrate_legacy(path: Path, *, apply: bool) -> dict[str, Any]:
    """旧表一次性迁移到新结构；迁移前在原目录留无 BOM 的完整副本。"""
    if not path.is_file():
        raise ValueError(f'流水不存在：{path}')
    names, old_rows = _read_raw(path)
    if COLUMNS['task_id'] in names:
        return {'status': 'current', 'rows': len(old_rows), 'backup': None}
    missing = [LEGACY_COLUMNS[key] for key in LEGACY_REQUIRED
               if LEGACY_COLUMNS[key] not in names]
    if missing:
        raise ValueError(f'表头无法识别，缺少：{"、".join(missing)}（{path}）')
    new_rows = legacy_rows_to_new(old_rows)
    _verify_legacy(old_rows, new_rows)
    backup: Path | None = None
    if apply:
        backup = path.with_name(
            f'{path.stem}_legacy_backup_{date.today():%Y%m%d}{path.suffix}')
        if not backup.exists():
            shutil.copy2(path, backup)
        _write(path, new_rows)
    return {'status': 'migrated' if apply else 'dry-run',
            'rows': len(new_rows), 'backup': str(backup) if backup else None}


def _row_from_json(path: Path) -> dict[str, str]:
    try:
        payload = json.loads(path.read_text(encoding='utf-8-sig'))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f'读取 JSON 失败：{exc}') from exc
    if isinstance(payload, list):
        if len(payload) != 1:
            raise ValueError('一次只追加一行：JSON 数组长度须为 1')
        payload = payload[0]
    if not isinstance(payload, dict):
        raise TypeError('JSON 须为对象或单元素数组')
    row: dict[str, str] = {}
    for key, value in payload.items():
        field = KEY_ALIASES.get(str(key).strip())
        if field is None:
            raise ValueError(f'未知字段：{key!r}')
        row[field] = _normalize(value)
    return row


def _row_from_commit(repo: str, ref: str) -> dict[str, str]:
    """按提交构造兜底流水行：task_id=commit_<短哈希>，度量项全部 unmeasured。

    供 post-commit 钩子在非 finalize 提交时调用，保证 ``--no-verify`` 等直接提交
    也不会在 token 流水里留下空洞；不估算、不冒充实测值。
    """
    root = Path(repo)

    def _git(*args: str) -> str:
        proc = subprocess.run(
            ['git', '-C', str(root), *args],
            capture_output=True, text=True, encoding='utf-8', errors='replace',
            check=False,
        )
        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout).strip()
            raise ValueError(f'git {" ".join(args)} 失败：{detail}')
        return proc.stdout

    full = _git('rev-parse', ref).strip()
    short = full[:7]
    message = _git('log', '-1', '--format=%B', ref).strip()
    topic = (message.splitlines() or [f'commit_{short}'])[0].strip() or f'commit_{short}'
    return {
        COLUMNS['task_id']: f'commit_{short}',
        COLUMNS['topic']: topic,
        COLUMNS['task_class']: infer_task_class(message),
        COLUMNS['source']: 'manual',
        COLUMNS['model']: UNMEASURED,
        COLUMNS['calls']: UNMEASURED,
        COLUMNS['duration']: UNMEASURED,
        COLUMNS['input_tokens']: UNMEASURED,
        COLUMNS['output_tokens']: UNMEASURED,
        COLUMNS['total_tokens']: UNMEASURED,
        COLUMNS['overrun']: '否',
        COLUMNS['attribution']: '-',
        COLUMNS['missing_reason']: (
            'direct_commit:未走 finalize_commit;tool_calls:未取到;'
            'duration_min:未取到;model:无会话模型缓存;tokens:本机无逐会话 token 计量'
        ),
        COLUMNS['project']: '量化',
    }


def _build_row(args: argparse.Namespace) -> dict[str, Any]:
    raw: dict[str, Any] = {}
    if args.json:
        raw.update(_row_from_json(Path(args.json)))
    if args.from_commit:
        raw.update(_row_from_commit(args.repo, args.from_commit))
    overrides = {
        COLUMNS['date']: args.date,
        COLUMNS['task_id']: args.task_id,
        COLUMNS['topic']: args.topic,
        COLUMNS['task_class']: args.task_class,
        COLUMNS['source']: args.source,
        COLUMNS['model']: args.model,
        COLUMNS['calls']: args.calls,
        COLUMNS['duration']: args.duration,
        COLUMNS['input_tokens']: args.input_tokens,
        COLUMNS['output_tokens']: args.output_tokens,
        COLUMNS['total_tokens']: args.total_tokens,
        COLUMNS['overrun']: args.overrun,
        COLUMNS['attribution']: args.attribution,
        COLUMNS['missing_reason']: args.missing_reason,
        COLUMNS['project']: args.project,
        COLUMNS['legacy_kind']: args.kind,
    }
    for field, value in overrides.items():
        if value is not None:
            raw[field] = _normalize(value)
    raw.setdefault(COLUMNS['date'], date.today().isoformat())
    raw.setdefault(COLUMNS['overrun'], '否')
    raw.setdefault(COLUMNS['attribution'], '-')
    raw.setdefault(COLUMNS['source'], 'manual')
    raw.setdefault(COLUMNS['project'], '量化')
    if not raw.get(COLUMNS['model']):
        # 会话模型名本机有源（环境变量），缺省读它，不再默认写「无会话模型缓存」。
        raw[COLUMNS['model']] = os.environ.get(MODEL_ENV, '').strip()
    raw[COLUMNS['task_id']] = raw.get(COLUMNS['task_id']) or raw.get(COLUMNS['topic'], '')
    raw[COLUMNS['task_class']] = raw.get(COLUMNS['task_class']) or LEGACY_KIND_MAP.get(
        raw.get(COLUMNS['legacy_kind'], ''), '')
    for field in (COLUMNS['topic'], COLUMNS['task_class'],
                  COLUMNS['calls'], COLUMNS['duration']):
        if not raw.get(field):
            hint = ''
            if field == COLUMNS['task_class']:
                hint = f'（--task-class {"|".join(TASK_CLASSES)}）'
            raise ValueError(f'缺少字段 {field}{hint}：请在命令行或 JSON 中给出')
    return raw


def _report_collect(result: dict[str, Any], path: Path, *, apply: bool) -> None:
    """打印一次采集的结果（dry-run / apply 两态）。"""
    filled = '、'.join(f'{name} {count}' for name, count in result['filled'].items() if count)
    print(f"采集 {result['rows']} 行 → 改动 {result['rows_changed']} 行"
          f"（{filled or '无可采字段'}）；"
          f"历史不可补跳过 {result['skipped_history']} 行；"
          f"仍缺测 {result['remaining_missing']} 行")
    if not result['rows_changed']:
        print(f'无需采集：{path}')
    elif not apply:
        print('dry-run：未改动文件（加 --apply 执行备份与写回）')
    else:
        print(f"已备份：{result['archive']}")
        print(f'已写回：{path}')


def _report_dedup(result: dict[str, Any], path: Path, *, apply: bool) -> None:
    """打印一次重复合并的结果（dry-run / apply 两态）。"""
    for note in result['notes']:
        print(f"重复合并：{note['date']} {note['topic']} | "
              f"{note['rows']} 行 → 1 行 | calls={note['calls']} "
              f"duration={note['duration']} attribution={note['attribution']} | "
              f"task_id={note['task_ids']} → {note['kept_task_id']}")
    print(f"合计 {result['before']} 行 → {result['after']} 行"
          f"（减少 {result['before'] - result['after']} 行）")
    if not result['notes']:
        print(f'无同日同主题重复行：{path}（{result["before"]} 行）')
    elif not apply:
        print('dry-run：未改动文件（加 --apply 执行归档与写回）')
    else:
        print(f"已归档：{result['archive']}")
        print(f"已写回：{path}（{result['after']} 行）")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='token 流水追加与旧表迁移')
    parser.add_argument('--file', default=str(DEFAULT_LOG), help='token 流水 CSV 路径')
    parser.add_argument('--pending', default=None,
                        help='账本不可写时的排队文件；缺省 work/logs/token_pending.jsonl')
    parser.add_argument('--flush-pending', action='store_true',
                        help='把排队行补写进账本（幂等）；账本不可写时直接报错')
    parser.add_argument('--json', default=None, help='JSON 输入文件（对象或单元素数组）')
    parser.add_argument('--from-commit', default=None,
                        help='按提交补一行兜底流水：task_id=commit_<短哈希>，'
                             'calls/耗时/tokens 标 unmeasured（供 post-commit 钩子）')
    parser.add_argument('--repo', default='.', help='--from-commit 使用的 git 仓库根')
    parser.add_argument('--migrate', action='store_true',
                        help='把旧表（中文列）一次性迁移到新结构；配合 --apply 落盘')
    parser.add_argument('--dedup-duplicates', action='store_true',
                        help='合并同日同主题重复行；--apply 时先归档再写回')
    parser.add_argument('--collect', action='store_true',
                        help='采集：用同日同主题行的实测值补齐 unmeasured 调用数/耗时/'
                             'tokens/模型；--apply 时先留副本再写回，历史不可补行不动')
    parser.add_argument('--archive', default='',
                        help='去重归档路径；缺省 work/logs/token_log_archive_<日期>.csv')
    parser.add_argument('--date', default=None, help='日期 YYYY-MM-DD，缺省今天')
    parser.add_argument('--task-id', default=None, help='任务主键；缺省用 --topic')
    parser.add_argument('--topic', default=None, help='会话主题')
    parser.add_argument('--task-class', default=None,
                        help=f'8 类之一：{"、".join(TASK_CLASSES)}')
    parser.add_argument('--kind', default=None, help='旧「类型」，迁移映射后写入 legacy_kind')
    parser.add_argument('--source', default=None, help='来源：finalize / manual / legacy')
    parser.add_argument('--model', default=None, help='会话模型名，缺省 unmeasured')
    parser.add_argument('--calls', default=None,
                        help='工具调用数（数字或 unmeasured）')
    parser.add_argument('--duration', default=None,
                        help='耗时分钟（数字或 unmeasured）')
    parser.add_argument('--input-tokens', default=None, help='输入 token（数字或 unmeasured）')
    parser.add_argument('--output-tokens', default=None, help='输出 token（数字或 unmeasured）')
    parser.add_argument('--total-tokens', default=None, help='总 token（数字或 unmeasured）')
    parser.add_argument('--overrun', default=None, help='是否超支：是/否，缺省否')
    parser.add_argument('--attribution', default=None, help='归因类别，缺省 -')
    parser.add_argument('--missing-reason', default=None,
                        help='缺失原因；缺省按 unmeasured 字段自动生成')
    parser.add_argument('--project', default=None,
                        help='项目标识，本项目固定为 量化')
    parser.add_argument('--apply', action='store_true', help='真正写入；缺省 dry-run')
    args = parser.parse_args(argv)

    path = Path(args.file)
    pending = Path(args.pending) if args.pending else None
    try:
        if args.flush_pending:
            result = flush_pending(path, pending)
            print(f"队列 {result['pending']} 行 → 已补写 {result['flushed']} 行，"
                  f"剩余 {result['remaining']} 行")
            return 0 if result['remaining'] == 0 else 2
        if args.collect:
            _report_collect(collect_file(
                path, apply=args.apply,
                archive=Path(args.archive) if args.archive else None,
                day=args.date or date.today().isoformat()), path, apply=args.apply)
            return 0
        if args.dedup_duplicates:
            _report_dedup(dedup_file(
                path, Path(args.archive) if args.archive else None,
                apply=args.apply, day=args.date or date.today().isoformat()),
                path, apply=args.apply)
            return 0
        if args.migrate:
            result = migrate_legacy(path, apply=args.apply)
            if result['status'] == 'current':
                print(f'已是新结构，无需迁移：{result["rows"]} 行 → {path}')
            elif result['status'] == 'dry-run':
                print(f'待迁移：{result["rows"]} 行（dry-run，加 --apply 落盘）')
            else:
                print(f'已迁移 {result["rows"]} 行 → {path}；'
                      f'原表备份 {result["backup"]}')
            return 0
        result = append_or_queue(path, _build_row(args), pending=pending, apply=args.apply)
        row = result['row']
        state = result['state']
        label = f'{row[COLUMNS["date"]]} / {row[COLUMNS["task_id"]]}'
        if result.get('flushed'):
            print(f"已先补写排队行 {result['flushed']} 行")
        if state == 'queued':
            print(f'账本不可写：已排队 {result["pending"]} 行 → '
                  f'{pending or PENDING_QUEUE}；账本可写时自动补写，'
                  '或脱离沙箱执行 python tools/token_log_append.py '
                  '--flush-pending --apply')
        elif state == 'duplicate':
            print(f'重复未写入：{label}（存量 {result["rows"]} 行）')
        elif state == 'dry-run':
            print('待写入：' + ','.join(row[field] for field in FIELDS))
            print('dry-run：加 --apply 落盘')
        elif state == 'updated':
            print(f'已更新同单并就地覆盖，共 {result["rows"]} 行 → {path}')
        else:
            print(f'已追加，共 {result["rows"]} 行 → {path}')
        return 0
    except (ValueError, TypeError, OSError) as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
