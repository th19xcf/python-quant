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
    python tools/ruff_blind_except_check.py --reclaim

``--reclaim`` 做「可回收检测」：逐条比对基线位置与当前实测，报出
``可回收``（源码已无该裸捕获）、``失配``（文件删除 / 函数改名）与
``临时条超期``（``increments_*`` 带 ``deadline`` 的临时回写条）。该检测
只作告警、不改变退出码，供 ``dataset_health_check`` 等体检通道展示。
"""

from __future__ import annotations

import argparse
import ast
import json
import os
import shutil
import subprocess
import sys
from collections import Counter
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


def _def_spans(path: Path) -> list[tuple[int, int, str]]:
    """解析源码，返回所有函数 / 类的 ``(起始行, 结束行, 限定名)``。"""
    try:
        tree = ast.parse(path.read_text(encoding='utf-8'))
    except (OSError, SyntaxError, UnicodeDecodeError):
        return []
    spans: list[tuple[int, int, str]] = []

    def walk(node: ast.AST, prefix: str) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                name = f'{prefix}.{child.name}' if prefix else child.name
                spans.append((child.lineno, child.end_lineno or child.lineno, name))
                walk(child, name)
            else:
                walk(child, prefix)

    walk(tree, '')
    return spans


def _anchor_for_line(spans: list[tuple[int, int, str]], line: int) -> str:
    """取包含该行的最内层定义名；模块级返回 ``<module>``。"""
    matched = [span for span in spans if span[0] <= line <= span[1]]
    if not matched:
        return '<module>'
    return min(matched, key=lambda span: (span[1] - span[0], -span[0]))[2]


def _spans_for(root: Path, rel: str,
               cache: dict[str, list[tuple[int, int, str]]]
               ) -> list[tuple[int, int, str]]:
    if rel not in cache:
        cache[rel] = _def_spans(root / rel)
    return cache[rel]


def enrich_violations(violations: list[dict[str, Any]],
                      root: Path) -> list[dict[str, Any]]:
    """给每条违规补 ``anchor``（所在函数 / 类限定名，模块级为 ``<module>``）。"""
    cache: dict[str, list[tuple[int, int, str]]] = {}
    enriched: list[dict[str, Any]] = []
    for item in violations:
        rel = str(item.get('file') or '')
        line = int(item.get('line') or 0)
        anchor = str(item.get('anchor') or '') or _anchor_for_line(
            _spans_for(root, rel, cache), line)
        enriched.append({**item, 'file': rel, 'line': line, 'anchor': anchor})
    return enriched


def _anchor_exists(root: Path, rel: str, anchor: str,
                   cache: dict[str, list[tuple[int, int, str]]]) -> bool:
    if anchor == '<module>':
        return (root / rel).is_file()
    return any(name == anchor for _, _, name in _spans_for(root, rel, cache))


def _entry(item: dict[str, Any], status: str, detail: str) -> dict[str, Any]:
    return {**item, 'status': status, 'detail': detail,
            'temporary': False, 'deadline': None}


def classify_entries(baseline_violations: list[dict[str, Any]],
                     current_violations: list[dict[str, Any]],
                     root: Path) -> list[dict[str, Any]]:
    """逐条比对基线位置，返回 ``present`` / ``recyclable`` / ``mismatch`` 状态。

    先按 ``(文件, 行, 规则)`` 精确匹配；未命中的再按 ``(文件, 函数, 规则)``
    匹配（容忍行号漂移）；仍未命中的，文件不存在或所在函数已改名判
    ``mismatch``，否则判 ``recyclable``（源码该处已无裸捕获）。
    """
    base = enrich_violations(baseline_violations, root)
    current = enrich_violations(current_violations, root)
    current_anchor = {(item['file'], item['line'], item['rule']): item['anchor']
                      for item in current}
    exact: Counter[tuple[str, int, str]] = Counter(
        (item['file'], item['line'], item['rule']) for item in current)
    anchored: Counter[tuple[str, str, str]] = Counter(
        (item['file'], item['anchor'], item['rule']) for item in current)
    remaining_file_rule: Counter[tuple[str, str]] = Counter(
        (item['file'], item['rule']) for item in current)
    entries: list[dict[str, Any]] = []
    pending: list[dict[str, Any]] = []
    for item in base:
        key = (item['file'], item['line'], item['rule'])
        if exact[key] > 0:
            exact[key] -= 1
            anchored[(key[0], current_anchor[key], key[2])] -= 1
            remaining_file_rule[(key[0], key[2])] -= 1
            entries.append(_entry(item, 'present', ''))
        else:
            pending.append(item)
    cache: dict[str, list[tuple[int, int, str]]] = {}
    for item in pending:
        anchor_key = (item['file'], item['anchor'], item['rule'])
        file_rule = (item['file'], item['rule'])
        if anchored[anchor_key] > 0:
            anchored[anchor_key] -= 1
            remaining_file_rule[file_rule] -= 1
            entries.append(_entry(item, 'present', '行号漂移，同一函数内仍在'))
        elif not (root / item['file']).is_file():
            entries.append(_entry(item, 'mismatch', '文件已删除'))
        elif item['anchor'] == '<module>' and remaining_file_rule[file_rule] > 0:
            # 基线未存准确锚点且文件仍在改（行号漂移）：同文件还有同规则裸捕获，
            # 保守判为仍在，避免把在途改动误报成「可回收」。
            remaining_file_rule[file_rule] -= 1
            entries.append(_entry(item, 'present', '行号漂移，同文件仍有同规则裸捕获'))
        elif item['anchor'] != '<module>' and not _anchor_exists(
                root, item['file'], item['anchor'], cache):
            entries.append(_entry(item, 'mismatch', f'位置失配：{item["anchor"]} 已不存在'))
        else:
            entries.append(_entry(item, 'recyclable', '源码该位置已无裸捕获'))
    return entries


def apply_temporary(entries: list[dict[str, Any]],
                    specs: list[dict[str, Any]]) -> None:
    """标记「临时回写」条目并写入期限；``spec`` 支持 files / lines。"""
    for entry in entries:
        for spec in specs:
            deadline = spec.get('deadline')
            if not deadline:
                continue
            files = {str(name) for name in spec.get('files') or []}
            lines = {(str(name), int(ln)) for name, ln in spec.get('lines') or []}
            hit = (entry['file'] in files
                   or (entry['file'], entry['line']) in lines)
            if hit:
                entry['temporary'] = True
                entry['deadline'] = str(deadline)
                entry['temporary_reason'] = str(spec.get('reason') or '')


def _increment_specs(baseline: dict[str, Any]) -> list[dict[str, Any]]:
    """从 ``increments_*`` 段构建临时条规范（没有 deadline 的跳过）。"""
    specs: list[dict[str, Any]] = []
    for key, section in baseline.items():
        if not key.startswith('increments_') or not isinstance(section, dict):
            continue
        default_deadline = section.get('deadline')
        for item in section.get('items') or []:
            if not isinstance(item, dict) or not item.get('file'):
                continue
            deadline = item.get('deadline') or default_deadline
            if not deadline:
                continue
            specs.append({
                'deadline': str(deadline),
                'lines': [(str(item['file']), int(item.get('line') or 0))],
                'reason': str(item.get('reason') or ''),
            })
    return specs


def _parse_deadline(value: Any) -> date | None:
    if not value:
        return None
    try:
        return date.fromisoformat(str(value))
    except ValueError:
        return None


def build_reclaim_entries(current: dict[str, Any], baseline: dict[str, Any],
                          root: Path) -> list[dict[str, Any]]:
    entries = classify_entries(
        list(baseline.get('violations') or []),
        list(current.get('violations') or []), root)
    apply_temporary(entries, _increment_specs(baseline))
    return entries


def reclaim_entries(root: Path, scope: list[str] | None = None,
                    ruff: str | None = None,
                    baseline_path: Path | None = None) -> list[dict[str, Any]]:
    """实测一次并返回可回收检测条目（供 CLI 与体检通道复用）。"""
    path = Path(baseline_path or DEFAULT_BASELINE)
    baseline = json.loads(path.read_text(encoding='utf-8'))
    scope = scope or [str(item) for item in baseline.get('scope') or ['.']]
    current = snapshot(run_ruff(root, scope, ruff or resolve_ruff()), root)
    return build_reclaim_entries(current, baseline, root)


def reclaim_summary(tool: str, entries: list[dict[str, Any]], today: date) -> str:
    present = sum(1 for entry in entries if entry['status'] == 'present')
    recyclable = sum(1 for entry in entries if entry['status'] == 'recyclable')
    mismatch = sum(1 for entry in entries if entry['status'] == 'mismatch')
    temporary = [entry for entry in entries if entry.get('temporary')]
    expired = [entry for entry in temporary
               if entry['status'] == 'present'
               and (_parse_deadline(entry.get('deadline')) or date.max) < today]
    return (f'[{tool}] 基线 {len(entries)} 条：仍在 {present} / 可回收 {recyclable} / '
            f'失配 {mismatch}；临时 {len(temporary)} 条（超期 {len(expired)}）')


def render_reclaim(tool: str, entries: list[dict[str, Any]],
                   today: date) -> list[str]:
    """返回可回收 / 失配 / 临时超期的告警行；无命中时返回空列表。"""
    recyclable = [entry for entry in entries if entry['status'] == 'recyclable']
    mismatch = [entry for entry in entries if entry['status'] == 'mismatch']
    expired = [entry for entry in entries
               if entry.get('temporary') and entry['status'] == 'present'
               and (_parse_deadline(entry.get('deadline')) or date.max) < today]
    lines = [
        f'[{tool}] 可回收：{entry["file"]}:{entry["line"]} {entry["rule"]}'
        f'（{entry["detail"]}，建议删除该基线条目或下调基线）'
        for entry in recyclable
    ]
    lines += [
        f'[{tool}] 失配：{entry["file"]}:{entry["line"]} {entry["rule"]}'
        f'（{entry["detail"]}，请人工确认已修复还是更新位置）'
        for entry in mismatch
    ]
    lines += [
        f'[{tool}] 临时条超期：{entry["file"]}:{entry["line"]} {entry["rule"]}'
        f' deadline={entry["deadline"]}（仍未回收，请补修后删除基线条目）'
        for entry in expired
    ]
    if lines:
        lines.append(
            f'[{tool}] 可回收检测：可回收 {len(recyclable)} / 失配 {len(mismatch)} / '
            f'超期 {len(expired)}（advisory，不阻断 CI）')
    return lines


def write_baseline(path: Path, baseline: dict[str, Any],
                   current: dict[str, Any], root: Path) -> None:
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
        enrich_violations(current['violations'], root),
        key=lambda item: (item['file'], item['line'], item['rule']))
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
    parser.add_argument('--reclaim', action='store_true',
                        help='可回收检测：报可回收 / 失配 / 临时超期（advisory，不阻断）')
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
        write_baseline(baseline_path, baseline, current, root)
        print(f'[ruff-blind-except] 已重写基线：{baseline_path} '
              f'(total={current["total"]}, files={len(current["by_file"])})')
        return 0

    reclaim_only = args.reclaim and not args.check
    failures: list[str] = []
    if not reclaim_only:
        print(f'[ruff-blind-except] 实测 total={current["total"]} / '
              f'基线 {baseline.get("total", "?")}；涉及 {len(current["by_file"])} 个文件，'
              f'扫描 {" ".join(scope)}')
        for name, count in sorted(current['by_file'].items(),
                                  key=lambda kv: (-kv[1], kv[0])):
            print(f'  {name:<56} {count:>3}')
        failures = check(current, baseline)

    if args.reclaim:
        entries = build_reclaim_entries(current, baseline, root)
        print(reclaim_summary('ruff', entries, date.today()))
        for line in render_reclaim('ruff', entries, date.today()):
            print(line)

    if failures:
        for failure in failures:
            print(f'[ruff-blind-except] FAIL {failure}', file=sys.stderr)
        print('[ruff-blind-except] 新增裸捕获/盲捕获必须修复；确属顶层兜底须显式 '
              'noqa 并说明理由，不得靠新增 noqa 让门禁变绿。', file=sys.stderr)
        return 1

    if not reclaim_only:
        decreased = dropped(current, baseline)
        if decreased:
            print('[ruff-blind-except] 提示：以下文件违规数低于基线，请同步下调 '
                  f'{baseline_path.name}：' + ', '.join(decreased), file=sys.stderr)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
