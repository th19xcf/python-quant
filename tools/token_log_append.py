#!/usr/bin/env python3
"""token 流水追加（R22 强制落盘，标准库）。

每个会话结束前必须向 token 流水表追加一行，字段::

    日期, 会话主题, 类型, 工具调用数, 耗时分钟, 是否超支, 归因类别, 项目标识

行为：

- 字段校验：日期须为 ``YYYY-MM-DD``；主题 / 类型 / 项目标识非空；调用数与耗时须为
  非负数字或 ``unknown`` / ``unmeasured``；是否超支仅 ``是`` / ``否``；超支为「是」时
  归因必须命中四类之一（重复摸底 / 上下文重建 / 回报灌水 / 无效重试）。
- 幂等：同日期 + 同主题视为同一单；重复写入内容一致时不新增行（退出码仍为 0），
  值有变化时就地更新该行（用于把 ``unknown`` 耗时补成实测值），不产生重复行。
- 旧表兼容：若存量文件缺「项目标识」列，首次追加时自动补列，旧行该列留空，
  复核脚本把空值记为「未标注」。
- 落地文件默认 ``logs/token_log.csv``（与 ``logs/task_ledger.csv`` 同级，按 .gitignore
  不入库）；本项目标识固定为 ``量化``，不读写其它项目的流水表。
- 两种输入：命令行参数，或 ``--json`` 指定的 JSON 文件（对象或单元素数组）。
- 默认 dry-run，``--apply`` 才落盘；落盘为同目录临时文件 + ``os.replace`` 原子替换。

用法::

    python tools/token_log_append.py --topic "拆分增量核查" --kind 核查 \\
        --calls 98 --duration unknown --project 量化 --apply
    python tools/token_log_append.py --json work/token_row.json --apply
"""

from __future__ import annotations

import argparse
import csv
import json
import os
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
)

# 追加后的固定列序（中文表头）；前 7 列为旧表已有列，项目标识为新增列。
FIELD_ORDER = [
    COLUMNS['date'], COLUMNS['topic'], COLUMNS['kind'], COLUMNS['calls'],
    COLUMNS['duration'], COLUMNS['overrun'], COLUMNS['attribution'],
    COLUMNS['project'],
]
LEGACY_FIELDS = FIELD_ORDER[:-1]
UNKNOWN_TOKENS = {'unknown', 'unmeasured'}
OVERRUN_VALUES = {'是', '否'}

# JSON 输入的键别名：中文表头与英文键都接受。
_ENGLISH_KEYS = {
    'date': COLUMNS['date'], 'topic': COLUMNS['topic'], 'kind': COLUMNS['kind'],
    'calls': COLUMNS['calls'], 'duration': COLUMNS['duration'],
    'overrun': COLUMNS['overrun'], 'attribution': COLUMNS['attribution'],
    'project': COLUMNS['project'],
}
KEY_ALIASES = {**_ENGLISH_KEYS, **{field: field for field in COLUMNS.values()}}


def _normalize(value: Any) -> str:
    return '' if value is None else str(value).strip()


def _is_unknown(value: str) -> bool:
    return value.lower() in UNKNOWN_TOKENS


def _validate_number(label: str, value: str) -> str:
    if _is_unknown(value):
        return value.lower()
    try:
        number = float(value)
    except ValueError as exc:
        raise ValueError(f'{label} 须为非负数字或 unknown/unmeasured，收到 {value!r}') from exc
    if number < 0:
        raise ValueError(f'{label} 不能为负，收到 {value!r}')
    return value


def _validate_row(raw: dict[str, str]) -> dict[str, str]:
    row = {field: raw.get(field, '').strip() for field in FIELD_ORDER}
    try:
        date.fromisoformat(row[COLUMNS['date']])
    except ValueError as exc:
        raise ValueError(
            f'{COLUMNS["date"]} 须为 YYYY-MM-DD，收到 {row[COLUMNS["date"]]!r}') from exc
    for field in (COLUMNS['topic'], COLUMNS['kind'], COLUMNS['project']):
        if not row[field]:
            raise ValueError(f'{field} 不能为空')
    row[COLUMNS['calls']] = _validate_number(COLUMNS['calls'], row[COLUMNS['calls']])
    row[COLUMNS['duration']] = _validate_number(
        COLUMNS['duration'], row[COLUMNS['duration']])
    if row[COLUMNS['overrun']] not in OVERRUN_VALUES:
        raise ValueError(
            f'{COLUMNS["overrun"]} 只能是 是/否，收到 {row[COLUMNS["overrun"]]!r}')
    attribution = row[COLUMNS['attribution']] or '-'
    if row[COLUMNS['overrun']] == '是' and attribution not in ATTRIBUTIONS:
        raise ValueError(
            f'超支为「是」时 {COLUMNS["attribution"]} 必须命中四类之一'
            f'（{"、".join(ATTRIBUTIONS)}），收到 {attribution!r}')
    if attribution != '-' and attribution not in ATTRIBUTIONS:
        raise ValueError(
            f'{COLUMNS["attribution"]} 只能是四类之一或 -，收到 {attribution!r}')
    row[COLUMNS['attribution']] = attribution
    return row


def _read_existing(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    """读取存量流水；缺项目标识列时补列，旧行该列留空。"""
    if not path.is_file():
        return list(FIELD_ORDER), []
    with path.open('r', encoding='utf-8-sig', newline='') as handle:
        reader = csv.DictReader(handle)
        fields = [str(name).strip() for name in (reader.fieldnames or [])]
        fields = [name for name in fields if name]
        missing = [field for field in LEGACY_FIELDS if field not in fields]
        if missing:
            raise ValueError(f'存量流水缺少必需列：{"、".join(missing)}（{path}）')
        if COLUMNS['project'] not in fields:
            fields.append(COLUMNS['project'])
        rows: list[dict[str, str]] = []
        for raw in reader:
            raw.pop(None, None)
            row = {str(key).strip(): _normalize(value)
                   for key, value in raw.items() if key is not None}
            if not any(row.values()):
                continue
            rows.append({field: row.get(field, '') for field in fields})
    return fields, rows


def _find_same_task(row: dict[str, str], rows: list[dict[str, str]]) -> int | None:
    """同日期 + 同主题视为同一单，返回已存在行下标。"""
    target = (row[COLUMNS['date']].strip(), row[COLUMNS['topic']].strip())
    for index, existing in enumerate(rows):
        if (existing.get(COLUMNS['date'], '').strip(),
                existing.get(COLUMNS['topic'], '').strip()) == target:
            return index
    return None


def _write(path: Path, fields: list[str], rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + '.tmp')
    with tmp.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)
    os.replace(tmp, path)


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


def _build_row(args: argparse.Namespace) -> dict[str, str]:
    raw: dict[str, str] = {}
    if args.json:
        raw.update(_row_from_json(Path(args.json)))
    overrides = {
        COLUMNS['date']: args.date, COLUMNS['topic']: args.topic,
        COLUMNS['kind']: args.kind, COLUMNS['calls']: args.calls,
        COLUMNS['duration']: args.duration, COLUMNS['overrun']: args.overrun,
        COLUMNS['attribution']: args.attribution, COLUMNS['project']: args.project,
    }
    for field, value in overrides.items():
        if value is not None:
            raw[field] = _normalize(value)
    raw.setdefault(COLUMNS['date'], date.today().isoformat())
    raw.setdefault(COLUMNS['overrun'], '否')
    raw.setdefault(COLUMNS['attribution'], '-')
    for field in (COLUMNS['topic'], COLUMNS['kind'], COLUMNS['calls'],
                  COLUMNS['duration'], COLUMNS['project']):
        if field not in raw:
            raise ValueError(f'缺少字段 {field}：请在命令行或 JSON 中给出')
    return _validate_row(raw)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='token 流水追加（R22 强制落盘）')
    parser.add_argument('--file', default=str(DEFAULT_LOG), help='token 流水 CSV 路径')
    parser.add_argument('--json', default=None, help='JSON 输入文件（对象或单元素数组）')
    parser.add_argument('--date', default=None, help='日期 YYYY-MM-DD，缺省今天')
    parser.add_argument('--topic', default=None, help='会话主题')
    parser.add_argument('--kind', default=None, help='类型')
    parser.add_argument('--calls', default=None, help='工具调用数（数字或 unknown/unmeasured）')
    parser.add_argument('--duration', default=None, help='耗时分钟（数字或 unknown/unmeasured）')
    parser.add_argument('--overrun', default=None, help='是否超支：是/否，缺省否')
    parser.add_argument('--attribution', default=None, help='归因类别，缺省 -')
    parser.add_argument('--project', default='量化',
                        help='项目标识，本项目固定为 量化')
    parser.add_argument('--apply', action='store_true', help='真正写入；缺省 dry-run')
    args = parser.parse_args(argv)

    path = Path(args.file)
    try:
        row = _build_row(args)
        fields, rows = _read_existing(path)
        existing_index = _find_same_task(row, rows)
        if existing_index is not None:
            existing = rows[existing_index]
            if all(existing.get(field, '').strip() == row.get(field, '').strip()
                   for field in FIELD_ORDER):
                print(f'重复未写入：{row[COLUMNS["date"]]} / {row[COLUMNS["topic"]]}'
                      f'（存量 {len(rows)} 行）')
                return 0
            if not args.apply:
                print('待更新：' + ','.join(row.get(field, '') for field in fields))
                print('dry-run：加 --apply 落盘')
                return 0
            rows[existing_index] = {field: row.get(field, '') for field in fields}
            _write(path, fields, rows)
            print(f'已更新同单并就地覆盖，共 {len(rows)} 行 → {path}')
            return 0
        print('待追加：' + ','.join(row.get(field, '') for field in fields))
        if not args.apply:
            print('dry-run：加 --apply 落盘')
            return 0
        rows.append({field: row.get(field, '') for field in fields})
        _write(path, fields, rows)
        print(f'已追加，共 {len(rows)} 行 → {path}')
        return 0
    except (ValueError, TypeError) as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
