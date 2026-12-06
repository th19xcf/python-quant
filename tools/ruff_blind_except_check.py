#!/usr/bin/env python3
"""裸捕获 / 盲捕获棘轮：用 ``--ignore-noqa`` 实测，并与冻结基线逐文件比对。

背景（P2-5）：此前 CI 只跑 ``ruff check --select E722,BLE001 .``，行内
``# noqa: BLE001`` 会生效，新增一行豁免即可绕过门禁，冻结清单
``config/ruff_blind_except_baseline.json`` 因此长期不被实际校验。本入口忽略
全部行内 noqa 重新统计 E722 / BLE001，再与基线的逐文件计数比对：

- 基线外文件出现违规、或存量文件违规数增加 → 退出码 1，门禁失败；
- 违规数下降不失败，但提示同一下调基线，避免基线留下新的豁免空间。

用法::

    python tools/ruff_blind_except_check.py --check
    python tools/ruff_blind_except_check.py --check --scope src tools tests scripts
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_BASELINE = ROOT / 'config' / 'ruff_blind_except_baseline.json'
RUFF_CONFIG = ROOT / 'pyproject.toml'
RULES = 'E722,BLE001'


def resolve_ruff() -> str:
    """优先取 PATH 上的 ruff；退回到当前解释器同目录，取不到直接报错。"""
    found = shutil.which('ruff')
    if found:
        return found
    suffix = '.exe' if os.name == 'nt' else ''
    candidate = Path(sys.executable).with_name(f'ruff{suffix}')
    if candidate.is_file():
        return str(candidate)
    raise SystemExit('ruff 未安装：请先安装 dev 依赖（poetry install --with dev）')


def run_ruff(root: Path, scope: list[str], ruff: str) -> list[dict[str, Any]]:
    """忽略行内 noqa 跑一遍 E722/BLE001，返回 ruff JSON 命中列表。"""
    cmd = [
        ruff, 'check', '--no-cache', '--select', RULES, '--ignore-noqa',
        '--output-format', 'json', '--config', str(RUFF_CONFIG), *scope,
    ]
    proc = subprocess.run(
        cmd, cwd=str(root), capture_output=True, text=True,
        encoding='utf-8', errors='replace', check=False)
    # ruff 有命中时退出码为 1，stdout 仍是合法 JSON；其它退出码才是真失败。
    if proc.returncode not in (0, 1):
        detail = (proc.stderr or proc.stdout).strip()[-2000:]
        raise SystemExit(f'ruff 执行失败（exit={proc.returncode}）：{detail}')
    try:
        return json.loads(proc.stdout or '[]')
    except json.JSONDecodeError:
        raise SystemExit(f'ruff 输出不是 JSON：{(proc.stdout or "")[:500]}') from None


def _relpath(raw: str, root: Path) -> str:
    path = Path(raw)
    if not path.is_absolute():
        return path.as_posix()
    return Path(os.path.relpath(path, root)).as_posix()


def snapshot(items: list[dict[str, Any]], root: Path) -> dict[str, Any]:
    """把 ruff 命中折叠成 total / by_rule / by_file / violations。"""
    by_file: dict[str, int] = {}
    by_rule = {'E722': 0, 'BLE001': 0}
    violations: list[dict[str, Any]] = []
    for item in items:
        code = str(item.get('code') or '')
        if code not in by_rule:
            continue
        rel = _relpath(str(item.get('filename') or ''), root)
        by_file[rel] = by_file.get(rel, 0) + 1
        by_rule[code] += 1
        location = item.get('location') or {}
        violations.append(
            {'file': rel, 'line': int(location.get('row') or 0), 'rule': code})
    return {
        'total': len(violations),
        'by_rule': by_rule,
        'by_file': by_file,
        'violations': violations,
    }


def _baseline_counts(baseline: dict[str, Any]) -> dict[str, int]:
    return {str(name): int(count)
            for name, count in (baseline.get('by_file') or {}).items()}


def check(current: dict[str, Any], baseline: dict[str, Any]) -> list[str]:
    """返回失败清单：基线外新文件、或存量文件违规数增加。"""
    failures: list[str] = []
    base = _baseline_counts(baseline)
    cur = current['by_file']
    new_files = sorted(set(cur) - set(base))
    if new_files:
        failures.append(
            '基线外文件出现裸捕获/盲捕获：'
            + ', '.join(f'{name}({cur[name]})' for name in new_files))
    grown = [(name, base[name], cur[name])
             for name in base if cur.get(name, 0) > base[name]]
    if grown:
        failures.append(
            '以下文件违规数增加（新增 noqa 不能豁免）：'
            + ', '.join(f'{name}({old}->{new})' for name, old, new in grown))
    return failures


def dropped(current: dict[str, Any], baseline: dict[str, Any]) -> list[str]:
    """违规数低于基线的文件（提示同步下调，不作为失败）。"""
    base = _baseline_counts(baseline)
    return sorted(name for name in base
                  if current['by_file'].get(name, 0) < base[name])


def write_baseline(path: Path, baseline: dict[str, Any],
                   current: dict[str, Any]) -> None:
    """按实测结果重写基线计数，其余元数据（reason / scope）沿用旧基线。"""
    payload = dict(baseline)
    payload['measured_at'] = date.today().isoformat()
    payload['command'] = (
        'ruff check --select E722,BLE001 --ignore-noqa --output-format json '
        + ' '.join(str(item) for item in baseline.get('scope') or []))
    payload['total'] = current['total']
    payload['by_rule'] = current['by_rule']
    payload['by_file'] = dict(sorted(current['by_file'].items()))
    payload['violations'] = sorted(
        current['violations'], key=lambda item: (item['file'], item['line'], item['rule']))
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + '\n',
                    encoding='utf-8')


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description='裸捕获/盲捕获棘轮：--ignore-noqa 实测并与基线逐文件比对')
    parser.add_argument('--baseline', default=str(DEFAULT_BASELINE),
                        help=f'冻结基线路径，缺省 {DEFAULT_BASELINE}')
    parser.add_argument('--scope', nargs='+', default=None,
                        help='扫描目录 / 文件，缺省取基线里的 scope')
    parser.add_argument('--root', default=str(ROOT),
                        help='ruff 执行目录（仓库根，用于相对路径归一）')
    parser.add_argument('--ruff', default=None,
                        help='ruff 可执行文件路径，缺省自动解析')
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--check', action='store_true',
                       help='校验违规数不增长（默认行为）')
    group.add_argument('--write-baseline', action='store_true',
                       help='按实测结果重写基线（仅限清理后同步下调）')
    args = parser.parse_args(argv)

    baseline_path = Path(args.baseline)
    if not baseline_path.is_file():
        print(f'[ruff-blind-except] 基线不存在：{baseline_path}', file=sys.stderr)
        return 2
    baseline = json.loads(baseline_path.read_text(encoding='utf-8'))
    root = Path(args.root).resolve()
    scope = args.scope or [str(item) for item in baseline.get('scope') or ['.']]
    items = run_ruff(root, scope, args.ruff or resolve_ruff())
    current = snapshot(items, root)

    if args.write_baseline:
        write_baseline(baseline_path, baseline, current)
        print(f'[ruff-blind-except] 已重写基线：{baseline_path} '
              f'(total={current["total"]}, files={len(current["by_file"])})')
        return 0

    print(f'[ruff-blind-except] 实测 total={current["total"]} / '
          f'基线 {baseline.get("total", "?")}；涉及 {len(current["by_file"])} 个文件，'
          f'扫描 {" ".join(scope)}')
    for name, count in sorted(current['by_file'].items(),
                              key=lambda kv: (-kv[1], kv[0])):
        print(f'  {name:<56} {count:>3}')

    failures = check(current, baseline)
    if failures:
        for failure in failures:
            print(f'[ruff-blind-except] FAIL {failure}', file=sys.stderr)
        print('[ruff-blind-except] 新增裸捕获/盲捕获必须修复；确属顶层兜底须显式 '
              'noqa 并说明理由，不得靠新增 noqa 让门禁变绿。', file=sys.stderr)
        return 1

    decreased = dropped(current, baseline)
    if decreased:
        print('[ruff-blind-except] 提示：以下文件违规数低于基线，请同步下调 '
              f'{baseline_path.name}：' + ', '.join(decreased), file=sys.stderr)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
