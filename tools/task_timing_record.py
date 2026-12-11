#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/task_ledger.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""从本地事件缓存提取当前任务实际模型名，写回 ``docs/ops/task_timing.csv``。

数据源：``%USERPROFILE%\\.trae-cn\\hub_event_cache\\TraeCode\\<uuid>\\<task_id>.jsonl``，
该缓存只保留最近一个任务、按任务覆盖，不能回溯，所以必须在任务收口时即时读取。

隐私边界：只解析 ``model_config.data.model_name``；不读取、不输出 token 用量、
密钥、请求体等任何其他字段。

取不到（目录不存在 / 无 jsonl / 无 ``model_config`` / 字段为空）一律写 ``unknown``，
返回码恒为 0，不阻断提交。

用法::

    python tools/task_timing_record.py --task-id 策略试算界面微调 --apply
    python tools/task_timing_record.py --task-id 策略试算界面微调 --date 2026-11-30 --apply
    python tools/task_timing_record.py --show-only
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
DEFAULT_FILE = ROOT / 'docs' / 'ops' / 'task_timing.csv'
#: 原位置：Trae 的 hub 事件缓存（只保留最近一个任务，可能被清理）。
DEFAULT_CACHE_ROOT = Path(os.environ.get(
    'TRAE_HUB_EVENT_CACHE',
    Path.home() / '.trae-cn' / 'hub_event_cache' / 'TraeCode',
))
#: 稳定位置：允许调度侧把 jsonl 导出到这里，避免依赖临时 / 会被清理的目录。
STABLE_CACHE_ROOT = ROOT / 'work' / 'cache' / 'session_usage'
UNKNOWN = 'unknown'


def hub_event_cache_root() -> Path:
    """原位置根：每次调用读 ``TRAE_HUB_EVENT_CACHE``，未设置用默认 hub 目录。"""
    raw = os.environ.get('TRAE_HUB_EVENT_CACHE', '').strip()
    if raw:
        return Path(raw)
    return Path.home() / '.trae-cn' / 'hub_event_cache' / 'TraeCode'


def resolve_cache_roots(explicit: str | Path | None = None) -> list[Path]:
    """会话用量缓存根的读取顺序。

    1. 显式参数（CLI ``--session-usage-root`` / 调用方传入）；
    2. 环境变量 ``QUANT_SESSION_USAGE_ROOT``；
    3. 原位置 ``TRAE_HUB_EVENT_CACHE`` 或默认 hub 目录；
    4. 稳定目录 ``work/cache/session_usage``。

    第 3、4 项会依次尝试：原位置没有 jsonl 时自动退到稳定目录，避免只依赖
    临时目录。显式指定或环境变量指定时只用该项，不再回退，便于测试与隔离。
    """
    text = str(explicit or '').strip()
    if text:
        return [Path(text)]
    from src.utils.env_settings import session_usage_root_override

    override = session_usage_root_override()
    if override:
        return [Path(override)]
    roots = [hub_event_cache_root(), STABLE_CACHE_ROOT]
    unique: list[Path] = []
    for root in roots:
        if root not in unique:
            unique.append(root)
    return unique


def latest_cache_file(cache_root: Path) -> Path | None:
    """返回缓存根下最近修改的 jsonl；目录不存在或无文件时返回 ``None``。"""
    if not cache_root.is_dir():
        return None
    files = [path for path in cache_root.rglob('*.jsonl') if path.is_file()]
    if not files:
        return None
    return max(files, key=lambda path: path.stat().st_mtime)


def _payload(raw: object) -> dict:
    """``data`` 可能是 dict 或 JSON 字符串；解析失败按空字典处理。"""
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def extract_model_name(path: Path) -> str:
    """取最后一条 ``model_config`` 的 ``model_name``；取不到返回 ``unknown``。"""
    found = ''
    try:
        with path.open(encoding='utf-8', errors='replace') as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if not isinstance(event, dict) or event.get('type') != 'model_config':
                    continue
                value = _payload(event.get('data')).get('model_name')
                if isinstance(value, str) and value.strip():
                    found = value.strip()
    except OSError:
        return UNKNOWN
    return found or UNKNOWN


def current_model(cache_root: Path | None = None) -> tuple[str, Path | None]:
    """读取当前模型名及其来源文件；取不到时返回 ``(unknown, None)``。

    ``cache_root`` 为空时按 :func:`resolve_cache_roots` 的顺序依次尝试
    （原位置 hub 缓存 → 稳定目录 ``work/cache/session_usage``）；显式给定时
    只读该目录，便于测试隔离。
    """
    roots = [cache_root] if cache_root is not None else resolve_cache_roots()
    for root in roots:
        source = latest_cache_file(root)
        if source is not None:
            return extract_model_name(source), source
    return UNKNOWN, None


def _read(path: Path) -> tuple[list[str], list[dict]]:
    with path.open(encoding='utf-8-sig', newline='') as handle:
        reader = csv.DictReader(handle)
        fields = list(reader.fieldnames or [])
        return fields, list(reader)


def record_model(
    task_id: str,
    *,
    day: str | None = None,
    model_name: str | None = None,
    file: Path = DEFAULT_FILE,
    cache_root: Path | None = None,
) -> dict:
    """把模型名写进 ``task_id``（及可选 ``day``）命中的最后一行台账。

    返回 ``{'status': ..., 'model': ..., 'source': ..., 'row': ...}``；
    ``status`` 取 ``updated`` / ``not_found``。文件缺失或无命中行均不抛错。
    """
    model = (model_name or '').strip() or current_model(cache_root)[0]
    if not model:
        model = UNKNOWN
    result: dict[str, object] = {
        'status': 'not_found', 'model': model, 'source': None, 'row': None}
    if not file.is_file():
        return result

    fields, rows = _read(file)
    if 'model_name' not in fields:
        fields.append('model_name')
    target = None
    for index, row in enumerate(rows):
        if str(row.get('task_id') or '').strip() != task_id.strip():
            continue
        if day and str(row.get('date') or '').strip() != day:
            continue
        target = index
    if target is None:
        return result

    rows[target]['model_name'] = model
    for row in rows:
        row.setdefault('model_name', '')
    with file.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)
    result.update(status='updated', row=target + 2)  # +2：表头与 1-based 行号
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='取当前任务模型名并写回任务台账（永不阻断提交）')
    parser.add_argument('--task-id', default='', help='台账 task_id（精确匹配）')
    parser.add_argument('--date', default='', help='限定日期 YYYY-MM-DD；缺省取该任务最后一行')
    parser.add_argument('--file', default=str(DEFAULT_FILE))
    parser.add_argument('--cache-root', default='',
                        help='会话事件缓存根；空=按 QUANT_SESSION_USAGE_ROOT / '
                             '原位置 / work/cache/session_usage 顺序探测')
    parser.add_argument('--show-only', action='store_true', help='只读显示当前模型，不写台账')
    args = parser.parse_args(argv)

    cache_root = Path(args.cache_root) if args.cache_root else None
    if args.show_only or not args.task_id:
        model, source = current_model(cache_root)
        print(f'模型：{model}' + (f'（来源 {source}）' if source else '（缓存缺失）'))
        return 0

    result = record_model(
        args.task_id,
        day=args.date or None,
        file=Path(args.file),
        cache_root=cache_root,
    )
    if result['status'] == 'updated':
        print(f'模型：{result["model"]}｜台账 {args.task_id} 第 {result["row"]} 行已写')
    else:
        print(f'模型：{result["model"]}｜台账未找到 {args.task_id}，未写（不阻断）')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
