#!/usr/bin/env python3

"""mypy 错误数棘轮（A2）。

背景：CI 此前没有 mypy 步骤（只在 `tests/test_mypy_ratchet.py` 里用 AST
统计未注解函数数）。本工具把 mypy 真正接入 CI，但存量错误不要求一次清零：

- 基线文件 `config/mypy_baseline.json` 记录当前错误总数与逐文件错误数；
- `--check` 要求：错误总数不高于基线、基线中已有错误的文件不得增加、
  基线中没有错误的文件必须保持零错误（新增文件天然零容忍）；
- `--write-baseline` 重新测量并覆写基线，只允许在错误数下降后执行；
- `--report` 按模块输出错误分布，供分批清零排期。

检查范围取 `pyproject.toml [tool.mypy] files`，不在这里重复维护目录清单。

用法::

    python tools/mypy_ratchet.py --check
    python tools/mypy_ratchet.py --report
    python tools/mypy_ratchet.py --write-baseline
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from collections import Counter
from datetime import date
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from tools.ruff_blind_except_check import (  # noqa: E402
    apply_temporary,
    classify_entries,
    enrich_violations,
    reclaim_summary,
    render_reclaim,
)

DEFAULT_BASELINE = REPO_ROOT / 'config' / 'mypy_baseline.json'


def _run_mypy(extra_args: list[str] | None = None) -> tuple[list[dict[str, Any]], str, int]:
    """运行 mypy 并返回 ``(error 条目列表, stderr, 退出码)``。

    使用 ``--output=json``（每行一个 JSON 对象），避免解析带盘符的
    ``C:\\path:line: error: ...`` 文本格式时被冒号切错。
    """
    # --no-incremental：棘轮判定必须可复现。增量缓存跨配置变更时会残留
    # 旧模块的推断结果（实测在 files 列表变更后虚报过 16 条市场规则错误）。
    cmd = [sys.executable, '-m', 'mypy', '--output=json', '--no-incremental',
           *(extra_args or [])]
    proc = subprocess.run(
        cmd, cwd=REPO_ROOT, capture_output=True, text=True,
        encoding='utf-8', errors='replace', check=False,
    )
    errors: list[dict[str, Any]] = []
    for line in proc.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            entry = json.loads(line)
        except json.JSONDecodeError:
            # mypy 的汇总行（Found ... / Success ...）不是 JSON，跳过。
            continue
        if entry.get('severity') == 'error':
            errors.append(entry)
    return errors, proc.stderr, proc.returncode


def _normalize(raw: str) -> str:
    path = Path(raw)
    if path.is_absolute():
        try:
            path = path.resolve().relative_to(REPO_ROOT)
        except ValueError:
            pass
    return path.as_posix()


def _module_of(relative_file: str) -> str:
    """取 ``src/<包>`` 两级作为模块桶；非 src 文件回落到顶层目录。"""
    parts = relative_file.split('/')
    if parts[0] == 'src' and len(parts) > 1:
        return f'src/{parts[1]}'
    return parts[0]


def _snapshot(errors: list[dict[str, Any]]) -> dict[str, Any]:
    by_file = Counter(_normalize(entry['file']) for entry in errors)
    by_module = Counter(_module_of(path) for path in by_file.elements())
    return {
        'total_errors': sum(by_file.values()),
        'file_count': len(by_file),
        'by_module': dict(sorted(by_module.items(), key=lambda kv: (-kv[1], kv[0]))),
        'by_file': dict(sorted(by_file.items())),
    }


def _mypy_version() -> str:
    proc = subprocess.run(
        [sys.executable, '-m', 'mypy', '--version'],
        cwd=REPO_ROOT, capture_output=True, text=True,
        encoding='utf-8', errors='replace', check=False,
    )
    return (proc.stdout or proc.stderr).strip()


def _git_head() -> str:
    proc = subprocess.run(
        ['git', 'rev-parse', '--short', 'HEAD'],
        cwd=REPO_ROOT, capture_output=True, text=True,
        encoding='utf-8', errors='replace', check=False,
    )
    return proc.stdout.strip() or 'unknown'


def _load_baseline(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise SystemExit(f'[mypy-ratchet] 基线文件不存在：{path}')
    payload = json.loads(path.read_text(encoding='utf-8'))
    for key in ('total_errors', 'by_file'):
        if key not in payload:
            raise SystemExit(f'[mypy-ratchet] 基线文件缺少字段 {key}：{path}')
    return payload


def _violations(errors: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """把 mypy 错误条目折叠成带位置锚点的基线记录。"""
    rows = [
        {
            'file': _normalize(str(entry.get('file') or '')),
            'line': int(entry.get('line') or 0),
            'rule': str(entry.get('code') or ''),
        }
        for entry in errors
    ]
    return enrich_violations(rows, REPO_ROOT)


def _write_baseline(path: Path, snapshot: dict[str, Any],
                    violations: list[dict[str, Any]]) -> None:
    payload = {
        'measured_at': date.today().isoformat(),
        'measured_by': 'python tools/mypy_ratchet.py --write-baseline',
        'commit': _git_head(),
        'command': 'python -m mypy --output=json（目录取 pyproject [tool.mypy] files）',
        'mypy_version': _mypy_version(),
        'python_version': 'mypy config 3.12；本地实测解释器 3.14.10',
        'total_errors': snapshot['total_errors'],
        'file_count': snapshot['file_count'],
        'by_module': snapshot['by_module'],
        'by_file': snapshot['by_file'],
        'violations': sorted(
            violations, key=lambda item: (item['file'], item['line'], item['rule'])),
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + '\n', encoding='utf-8',
    )


def _check(snapshot: dict[str, Any], baseline: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    current_total = snapshot['total_errors']
    base_total = int(baseline['total_errors'])
    if current_total > base_total:
        failures.append(f'错误总数 {current_total} 超过基线 {base_total}')

    base_files: dict[str, int] = {
        str(key): int(value) for key, value in (baseline.get('by_file') or {}).items()
    }
    current_files: dict[str, int] = snapshot['by_file']

    new_files = sorted(set(current_files) - set(base_files))
    if new_files:
        failures.append('以下文件不在基线中（新增文件必须零错误）：'
                        + ', '.join(f'{name}({current_files[name]})' for name in new_files))

    grown = [
        (name, base_files[name], current_files[name])
        for name in base_files
        if current_files.get(name, 0) > base_files[name]
    ]
    if grown:
        failures.append('以下文件错误数增加：'
                        + ', '.join(f'{name}({old}->{new})' for name, old, new in grown))
    return failures


def _temporary_specs(baseline: dict[str, Any]) -> list[dict[str, Any]]:
    """从 ``temporary_*`` 段构建临时条规范（按文件批量标记）。"""
    specs: list[dict[str, Any]] = []
    for key, section in baseline.items():
        if not key.startswith('temporary_') or not isinstance(section, dict):
            continue
        deadline = section.get('deadline')
        if not deadline:
            continue
        specs.append({
            'deadline': str(deadline),
            'files': [str(name) for name in section.get('files') or []],
            'reason': str(section.get('note') or ''),
        })
    return specs


def reclaim_entries(baseline_path: str | None = None) -> list[dict[str, Any]]:
    """实测 mypy 并返回可回收 / 失配 / 临时超期条目（与 ruff 共用同一套检测）。"""
    path = Path(baseline_path or DEFAULT_BASELINE)
    baseline = _load_baseline(path)
    errors, stderr, exit_code = _run_mypy()
    if exit_code not in (0, 1):
        raise SystemExit(f'[mypy-ratchet] mypy 执行失败（exit={exit_code}）：'
                         f'{stderr.strip()[-2000:] or "无输出"}')
    entries = classify_entries(
        list(baseline.get('violations') or []), _violations(errors), REPO_ROOT)
    apply_temporary(entries, _temporary_specs(baseline))
    return entries


def _print_report(snapshot: dict[str, Any]) -> None:
    print(f"mypy 错误总数：{snapshot['total_errors']}（{snapshot['file_count']} 个文件）")
    print('按模块：')
    for module, count in snapshot['by_module'].items():
        print(f'  {module:<24} {count:>3}')
    print('按文件：')
    for name, count in sorted(snapshot['by_file'].items(), key=lambda kv: (-kv[1], kv[0])):
        print(f'  {name:<56} {count:>3}')


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='mypy 错误数棘轮（A2）')
    parser.add_argument('--baseline', default=str(DEFAULT_BASELINE),
                        help='基线文件路径（默认 config/mypy_baseline.json）')
    parser.add_argument('--reclaim', action='store_true',
                        help='可回收检测：报可回收 / 失配 / 临时超期（advisory，不阻断）')
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--check', action='store_true', help='校验错误数不增长（CI 默认）')
    group.add_argument('--write-baseline', action='store_true', help='重新测量并覆写基线')
    group.add_argument('--report', action='store_true', help='按模块 / 文件输出错误分布')
    args = parser.parse_args(argv)

    baseline_path = Path(args.baseline)
    errors, stderr, exit_code = _run_mypy()
    if exit_code not in (0, 1):
        detail = stderr.strip()[-2000:] or 'mypy 未产生可解析输出'
        print(f'[mypy-ratchet] mypy 执行失败（exit={exit_code}）：{detail}', file=sys.stderr)
        return 2

    snapshot = _snapshot(errors)

    if args.write_baseline:
        _write_baseline(baseline_path, snapshot, _violations(errors))
        print(f"[mypy-ratchet] 已写入基线：{baseline_path} "
              f"(total={snapshot['total_errors']}, files={snapshot['file_count']})")
        return 0

    if args.report:
        _print_report(snapshot)
        return 0

    baseline = _load_baseline(baseline_path)
    failures = _check(snapshot, baseline)
    print(f"[mypy-ratchet] errors={snapshot['total_errors']}/"
          f"{baseline['total_errors']} files={snapshot['file_count']}")
    if args.reclaim:
        entries = classify_entries(
            list(baseline.get('violations') or []), _violations(errors), REPO_ROOT)
        apply_temporary(entries, _temporary_specs(baseline))
        print(reclaim_summary('mypy', entries, date.today()))
        for line in render_reclaim('mypy', entries, date.today()):
            print(line)
    if failures:
        for failure in failures:
            print(f'[mypy-ratchet] FAIL {failure}', file=sys.stderr)
        print('[mypy-ratchet] 修复新增错误，或确认错误数下降后执行 '
              '`python tools/mypy_ratchet.py --write-baseline` 下调基线。',
              file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
