#!/usr/bin/env python3
"""跨文档待办增量扫描：只报「新增 / 状态变化 / 已消失」。

台账是人工维护的 ``docs/待办台账.md``（A/B 分类、来源``路径:行号``）。
本工具做两件事：

1. 扫描 ``docs/**/*.md`` 的待处理类关键词，以及 ``src/``、``tools/``、
   ``scripts/`` 下 Python 注释里的 ``TODO`` / ``FIXME`` / ``# XXX``；
2. 与台账和上次快照比对，只输出增量，状态快照写入 ``logs/todo_scan_state.json``。

指纹只取行文本（去空白后 sha1 前 10 位），不含文件路径：文档整体搬迁换目录
不产生新增，只有真正新增的待办行才报（同一句话在多份文件重复时按一条计）。

增量口径（2026-12-17 订正，消除「行数虚高」）：

* ``docs/evidence/**`` 是结论与记录类归档，不算待办，单独计 ``evidence_lines``；
* 主数字 ``new`` 是**根因数**：同编号（如 ``TODO-0012``）或同文件相邻行
  （行距 ≤ ``GROUP_GAP``，即同一表格/连续列表）聚合为 1 条，原始行数见
  ``new_raw_lines``；
* 台账已销账的行（Markdown 台账状态列 / ``docs/ops/todo_ledger.csv`` 的
  ``status``）按编号剔除，计 ``closed_lines``。

首次使用先建基线（之后只报基线之外的增量；快照缺失或版本过旧时自动重建基线）::

    python tools/todo_scan.py --write-baseline
    python tools/todo_scan.py                 # 人读增量
    python tools/todo_scan.py --json          # 机读增量（日更步骤用）
    python tools/todo_scan.py --dry-run       # 只报，不更新快照

退出码：发现新增项且命中「疑似 A」关键词时返回 1，其余返回 0；扫描错误返回 2。
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import sys
from datetime import date, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_LEDGER = Path('docs/待办台账.md')
DEFAULT_STATE = Path('logs/todo_scan_state.json')
#: 快照版本：1 = 指纹含相对路径；2 = 指纹只含文本（搬迁不产生新增）。
STATE_VERSION = 2

DOC_KEYWORDS = re.compile(
    r'待处理|待核|仍待|暂缓|TODO|FIXME|未收口|待补|待确认|待复核|待决|待定|待证|待办|'
    r'缺口|越界|可补|未补|未闭环|不可判定'
)
CODE_TODO = re.compile(r'\bTODO(?![-_])|\bFIXME(?![-_])|#\s*XXX\b')
SOURCE_RE = re.compile(r'([^\s；|]+\.(?:md|py)):(\d+)')
ID_RE = re.compile(r'^[A-Z][A-Z0-9]*(?:-[A-Z0-9]+)+$')
A_HINTS = re.compile(r'缺口|越界|缺段|缺失|污染|口径错|错误|失败')
SKIP_DIRS = {'.git', '.venv', 'venv', '__pycache__', '_backup', 'work', 'node_modules'}
#: 归档证据目录：结论与记录，不是待办，单独计数不入主数字。
EVIDENCE_PREFIX = 'docs/evidence/'
#: 已销账台账（与 `docs/待办台账.md` 并用，不另设状态文件）。
CLOSED_LEDGER_CSV = Path('docs/ops/todo_ledger.csv')
CLOSED_STATUS = re.compile(r'已关闭|已完成|已销账|已取消|closed|done', re.I)
#: 根因聚合：同文件行距 ≤ 该值视为同一块（同一表格 / 连续列表）。
GROUP_GAP = 3
ID_TOKEN = re.compile(r'[A-Z][A-Z0-9]*(?:-[A-Z0-9]+)+')


def _normalize(text: str) -> str:
    return re.sub(r'\s+', ' ', text).strip()


def _fingerprint(text: str) -> str:
    return hashlib.sha1(_normalize(text).encode()).hexdigest()[:10]


def _iter_files(root: Path, patterns: tuple[str, ...]):
    for pattern in patterns:
        for path in root.glob(pattern):
            if any(part in SKIP_DIRS for part in path.parts):
                continue
            if path.is_file():
                yield path


def _read_lines(path: Path) -> list[str]:
    try:
        return path.read_text(encoding='utf-8-sig', errors='ignore').splitlines()
    except OSError:
        return []


def _candidate(root: Path, path: Path, number: int, text: str, kind: str) -> dict:
    rel = path.relative_to(root).as_posix()
    return {
        'path': rel,
        'line': number,
        'text': _normalize(text)[:160],
        'kind': kind,
        'fp': _fingerprint(text),
    }


def scan_candidates(root: Path, ledger_path: Path) -> list[dict]:
    """扫描文档关键词与代码 TODO；跳过台账自身。"""
    found: list[dict] = []
    ledger_rel = ledger_path.resolve()
    for path in _iter_files(root, ('docs/**/*.md',)):
        if path.resolve() == ledger_rel:
            continue
        for number, text in enumerate(_read_lines(path), 1):
            if DOC_KEYWORDS.search(text):
                found.append(_candidate(root, path, number, text, 'doc'))
    for path in _iter_files(root, ('src/**/*.py', 'tools/**/*.py', 'scripts/**/*.py')):
        if path.resolve() == ledger_rel:
            continue
        if path.name in {'todo_ledger.py', 'todo_scan.py'}:
            continue
        for number, text in enumerate(_read_lines(path), 1):
            if CODE_TODO.search(text):
                found.append(_candidate(root, path, number, text, 'todo'))
    return found


def parse_ledger(root: Path, ledger_path: Path) -> list[dict]:
    """解析台账表格；每行返回 id/类别/状态/来源锚点与是否存在。"""
    rows: list[dict] = []
    for text in _read_lines(ledger_path):
        line = text.strip()
        if not line.startswith('|'):
            continue
        cells = [cell.strip() for cell in line.strip('|').split('|')]
        if len(cells) < 6 or not ID_RE.match(cells[0]):
            continue
        anchors = []
        for rel, number in SOURCE_RE.findall(cells[3]):
            number = int(number)
            path = (root / rel).resolve()
            exists = False
            if path.is_file():
                lines = _read_lines(path)
                exists = 1 <= number <= len(lines) and bool(lines[number - 1].strip())
            anchors.append({'path': rel, 'line': number, 'exists': exists})
        rows.append({
            'id': cells[0],
            'category': cells[1],
            'status': cells[5],
            'anchors': anchors,
            'present': any(a['exists'] for a in anchors),
        })
    return rows


def load_closed_ids(root: Path, ledger_path: Path) -> set[str]:
    """已销账编号：复用现有两份台账（Markdown 台账状态列 + CSV 台账 ``status``）。"""
    ids = {row['id'] for row in parse_ledger(root, ledger_path)
           if CLOSED_STATUS.search(row['status'])}
    try:
        with (root / CLOSED_LEDGER_CSV).open(encoding='utf-8-sig', newline='') as handle:
            for record in csv.DictReader(handle):
                if CLOSED_STATUS.search(record.get('status') or ''):
                    ident = (record.get('id') or '').strip()
                    if ident:
                        ids.add(ident)
    except OSError:
        pass
    return ids


def _ids_in(text: str) -> list[str]:
    return [token for token in ID_TOKEN.findall(text) if len(token) >= 4]


def _is_closed(item: dict, closed_ids: set[str]) -> bool:
    return any(token in closed_ids for token in _ids_in(item['text']))


def aggregate_root_causes(items: list[dict]) -> list[dict]:
    """同一根因的多行命中聚合为 1 条：同编号优先，其次同文件相邻行（表格连行）。"""
    groups: list[dict] = []
    by_id: dict[str, dict] = {}
    for item in sorted(items, key=lambda i: (i['path'], i['line'])):
        tokens = _ids_in(item['text'])
        group = next((by_id[token] for token in tokens if token in by_id), None)
        if group is None:
            prev = groups[-1] if groups else None
            if (prev and prev['path'] == item['path']
                    and 0 < item['line'] - prev['_last'] <= GROUP_GAP):
                group = prev
        if group is None:
            group = {'path': item['path'], 'line': item['line'], 'text': item['text'],
                     'kind': item['kind'], 'fp': item['fp'], 'lines': 0, 'ids': [],
                     '_last': item['line']}
            groups.append(group)
        group['lines'] += 1
        group['_last'] = item['line']
        for token in tokens:
            by_id.setdefault(token, group)
            if token not in group['ids']:
                group['ids'].append(token)
    for group in groups:
        group.pop('_last', None)
    return groups


def _load_state(path: Path) -> dict:
    """读快照；缺失或损坏按版本 0（未建基线）处理，交由 run 重建基线。"""
    if not path.is_file():
        return {'version': 0, 'known': [], 'statuses': {}}
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {'version': 0, 'known': [], 'statuses': {}}
    payload.setdefault('known', [])
    payload.setdefault('statuses', {})
    return payload


def _save_state(path: Path, known: set[str], statuses: dict[str, str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        'version': STATE_VERSION,
        'updated_at': datetime.now().isoformat(timespec='seconds'),
        'known': sorted(known),
        'statuses': statuses,
    }
    tmp = path.with_suffix(path.suffix + '.tmp')
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding='utf-8')
    tmp.replace(path)


def _report(new: list[dict], status_changed: list[dict], disappeared: list[dict],
            suspected_a: list[dict], evidence: list[dict], closed_lines: list[dict],
            as_json: bool) -> str:
    counts = {
        'new': len(new),
        'new_raw_lines': sum(group['lines'] for group in new),
        'new_suspected_a': len(suspected_a),
        'status_changed': len(status_changed),
        'disappeared': len(disappeared),
        'evidence_lines': len(evidence),
        'closed_lines': len(closed_lines),
    }
    if as_json:
        return json.dumps({
            'as_of': date.today().isoformat(),
            'counts': counts,
            'new': new,
            'suspected_a': suspected_a,
            'evidence': evidence,
            'closed_excluded': closed_lines,
            'status_changed': status_changed,
            'disappeared': disappeared,
        }, ensure_ascii=False)
    lines = [
        f'[todo_scan] 新增 {counts["new"]} 根因（原始 {counts["new_raw_lines"]} 行；'
        f'疑似 A {counts["new_suspected_a"]}）'
        f' / 证据类 {counts["evidence_lines"]} 行（不计入待办）'
        f' / 已销账剔除 {counts["closed_lines"]} 行'
        f' / 状态变化 {counts["status_changed"]} / 已消失 {counts["disappeared"]}'
    ]
    if new:
        lines.append('新增：')
        for item in new[:30]:
            mark = 'A?' if item in suspected_a else '  '
            lines.append(f'  +{mark} {item["path"]}:{item["line"]} ×{item["lines"]}行 '
                         f'{item["text"][:100]}')
        if len(new) > 30:
            lines.append(f'  ... 另有 {len(new) - 30} 条')
    if status_changed:
        lines.append('状态变化：')
        for item in status_changed[:30]:
            lines.append(f'  ~ {item["id"]} {item["old"]} -> {item["new"]}')
    if disappeared:
        lines.append('已消失：')
        for item in disappeared[:30]:
            lines.append(f'  - {item["id"]} ' + '；'.join(
                f'{a["path"]}:{a["line"]}' for a in item['anchors']))
    if not (new or status_changed or disappeared):
        lines = ['[todo_scan] 无增量']
    return '\n'.join(lines)


def run(root: Path, ledger_path: Path, state_path: Path, *, write_baseline: bool,
        dry_run: bool, as_json: bool) -> int:
    candidates = scan_candidates(root, ledger_path)
    ledger = parse_ledger(root, ledger_path)
    state = _load_state(state_path)
    known = set(state.get('known') or [])
    statuses = dict(state.get('statuses') or {})

    if write_baseline:
        known = {item['fp'] for item in candidates}
        statuses = {row['id']: row['status'] for row in ledger}
        if not dry_run:
            _save_state(state_path, known, statuses)
        message = f'[todo_scan] 基线已写入：候选 {len(known)} 条 / 台账 {len(statuses)} 条'
        print(json.dumps({'baseline': len(known), 'ledger': len(statuses)},
                         ensure_ascii=False) if as_json else message)
        return 0

    migrated = int(state.get('version') or 0) != STATE_VERSION
    if migrated:
        # 旧快照的指纹含路径（或根本没有快照），与新口径不可比：一次性按当前
        # 扫描面重建基线，本轮只报口径迁移，不把已存在的候选判成新增。
        known = {item['fp'] for item in candidates}
        statuses = {row['id']: row['status'] for row in ledger}
        if not dry_run:
            _save_state(state_path, known, statuses)
        counts = {'new': 0, 'new_suspected_a': 0, 'status_changed': 0, 'disappeared': 0}
        message = (f'[todo_scan] 指纹口径升级为文本级（不含路径），已按当前扫描面'
                   f'重建基线 {len(known)} 条 / 台账 {len(statuses)} 条，本轮不报新增')
        print(json.dumps({'migrated': True, 'baseline': len(known), 'counts': counts},
                         ensure_ascii=False) if as_json else message)
        return 0

    ledger_fps = {
        _fingerprint(_read_lines(root / anchor['path'])[anchor['line'] - 1])
        for row in ledger for anchor in row['anchors'] if anchor['exists']
    }
    closed_ids = load_closed_ids(root, ledger_path)
    fresh = [item for item in candidates
             if item['fp'] not in known and item['fp'] not in ledger_fps]
    pending: list[dict] = []
    evidence: list[dict] = []
    closed_lines: list[dict] = []
    for item in fresh:
        if _is_closed(item, closed_ids):
            closed_lines.append(item)
        elif item['path'].startswith(EVIDENCE_PREFIX):
            evidence.append(item)
        else:
            pending.append(item)
    new = aggregate_root_causes(pending)
    suspected_a = [group for group in new if A_HINTS.search(group['text'])]
    status_changed = []
    for row in ledger:
        old = statuses.get(row['id'])
        if old is not None and old != row['status']:
            status_changed.append({'id': row['id'], 'old': old, 'new': row['status']})
    disappeared = [row for row in ledger if not row['present'] and row['anchors']]

    if not dry_run:
        known.update(item['fp'] for item in fresh)
        statuses = {row['id']: row['status'] for row in ledger}
        _save_state(state_path, known, statuses)

    print(_report(new, status_changed, disappeared, suspected_a, evidence,
                  closed_lines, as_json))
    return 1 if suspected_a else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='跨文档待办增量扫描（只报新增/状态变化/已消失）')
    parser.add_argument('--root', default=str(ROOT), help='仓库根目录')
    parser.add_argument('--ledger', default=None, help='台账 Markdown 路径')
    parser.add_argument('--state', default=None, help='状态快照 JSON 路径')
    parser.add_argument('--write-baseline', action='store_true', help='把当前候选写为基线')
    parser.add_argument('--dry-run', action='store_true', help='只报，不更新状态快照')
    parser.add_argument('--json', action='store_true', help='机读 JSON 输出')
    args = parser.parse_args(argv)
    root = Path(args.root).resolve()
    ledger = Path(args.ledger) if args.ledger else root / DEFAULT_LEDGER
    state = Path(args.state) if args.state else root / DEFAULT_STATE
    try:
        return run(root, ledger, state, write_baseline=args.write_baseline,
                   dry_run=args.dry_run, as_json=args.json)
    except OSError as exc:
        print(f'[todo_scan] 扫描失败：{exc}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
