#!/usr/bin/env python3
"""任务闭环台账：发现即登记、状态可查、收口以「待派 = 0」为门禁。

台账落在 ``docs/ops/todo_ledger.csv``（入库、机器可读），列固定为::

    id, found_date, source, title, severity, status, owner_session,
    close_evidence, updated_at, note

``status`` 只允许四值：``待派`` / ``在跑`` / ``待验收`` / ``已关闭``；
``severity`` 取 ``高`` / ``中`` / ``低``。编号 ``TODO-0001`` 起按序递增，不复用。
关闭必须带 ``close_evidence``（提交短哈希或一句结论），无证据拒绝关闭。

与 ``docs/ops/task_timing.csv`` 的分工：后者只记耗时与调用数，不承载待办状态，
不得互相替代。

默认 dry-run：``add`` / ``update`` 只打印将要写入的行，``--apply`` 才落盘；
``list`` / ``summary`` / ``gate`` 只读。``gate`` 在「待派」非空时返回 1，
可直接挂进日更或收口流程。

``gate`` / ``summary`` 同时读 ``docs/待办台账.md``（TD-xx 跨文档盘点），
把「未在 csv 登记且未收口」的 TD 条目并入统计，状态映射为
待处理/待补/待证/待复核/待定夺→待派、进行中→在跑、挂起/等外部（排期）→挂起、已收口→已关闭；
``MD_TO_CSV`` 登记同一笔债的 TD↔TODO 对照（如 TD-B-21=TODO-0033），避免重复计数。
csv 出现重复编号时两条命令一律报错退出，先合并再统计::

    python tools/todo_ledger.py list
    python tools/todo_ledger.py add --source "docs/x.md" --title "补某缺口" \\
        --severity 高 --apply
    python tools/todo_ledger.py update --id TODO-0001 --status 在跑 \\
        --owner "某会话" --apply
    python tools/todo_ledger.py update --id TODO-0001 --status 已关闭 \\
        --evidence "abc1234 已补齐" --apply
    python tools/todo_ledger.py gate
    python tools/todo_ledger.py summary
"""

from __future__ import annotations

import argparse
import csv
import os
import re
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_FILE = ROOT / 'docs' / 'ops' / 'todo_ledger.csv'
DEFAULT_MD = ROOT / 'docs' / '待办台账.md'
FIELDS = [
    'id', 'found_date', 'source', 'title', 'severity',
    'status', 'owner_session', 'close_evidence', 'updated_at', 'note',
]
STATUSES = ('待派', '在跑', '待验收', '已关闭')
SEVERITIES = ('高', '中', '低')
BLOCKING_STATUS = '待派'
ID_PREFIX = 'TODO-'
_ID_RE = re.compile(r'^' + re.escape(ID_PREFIX) + r'(\d+)$')

#: gate/summary 的统计桶：csv 四态 + md 独有的「挂起」。
REPORT_BUCKETS = ('待派', '在跑', '待验收', '挂起', '已关闭')
MD_ID_RE = re.compile(r'^TD-[A-Z]+-\d+$')
#: md 台账状态 → 统计桶；不在表中的非「已收口」状态一律按待派计，避免漏统计。
MD_STATUS_BUCKET = {
    '已收口': '已关闭',
    '进行中': '在跑',
    '挂起': '挂起',
    '待处理': '待派',
    '待补': '待派',
    '待证': '待派',
    '待核': '待派',
    '待复核': '待派',
    '待定夺': '待派',
    '等外部（排期）': '挂起',
}
#: 同一笔债的 TD↔TODO 对照：命中则不计入 md 未登记，避免与 csv 重复计数。
MD_TO_CSV = {
    'TD-B-20': 'TODO-0032',
    'TD-B-21': 'TODO-0033',
}


def _today() -> str:
    return date.today().isoformat()


def _read(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    """读取台账；文件不存在时返回标准表头 + 空行（首次 add 自动建文件）。"""
    if not path.is_file():
        return list(FIELDS), []
    with path.open(encoding='utf-8-sig', newline='') as handle:
        reader = csv.DictReader(handle)
        fields = list(reader.fieldnames or FIELDS)
        rows = [{field: str(row.get(field) or '') for field in fields} for row in reader]
    for field in FIELDS:
        if field not in fields:
            fields.append(field)
    for row in rows:
        for field in FIELDS:
            row.setdefault(field, '')
    duplicates = _duplicate_ids(rows)
    if duplicates:
        raise ValueError(
            f'台账编号重复：{", ".join(sorted(set(duplicates)))}；'
            '同一编号只能出现一行，请先合并同号行再统计')
    return fields, rows


def _duplicate_ids(rows: list[dict[str, str]]) -> list[str]:
    seen: set[str] = set()
    dup: list[str] = []
    for row in rows:
        key = row.get('id', '').strip()
        if not key:
            continue
        if key in seen:
            dup.append(key)
        else:
            seen.add(key)
    return dup


def _read_md(path: Path) -> list[dict[str, str]]:
    """解析 ``docs/待办台账.md`` 主表（编号/类别/问题/…/状态/…）。

    只取首列为 ``TD-x-NN``、且至少 6 列的表格行；``4.1 分档`` 等 5 列表格自动跳过。
    """
    if not path.is_file():
        return []
    rows: list[dict[str, str]] = []
    for text in path.read_text(encoding='utf-8-sig', errors='ignore').splitlines():
        line = text.strip()
        if not line.startswith('|'):
            continue
        cells = [cell.strip() for cell in line.strip('|').split('|')]
        if len(cells) < 6 or not MD_ID_RE.match(cells[0]):
            continue
        rows.append({'id': cells[0], 'status': cells[5]})
    return rows


def _md_covered(td_id: str, csv_rows: list[dict[str, str]]) -> bool:
    """TD 条目是否已在 csv 登记：先查对照表，再查任意字段是否点名该编号。"""
    csv_ids = {row.get('id', '').strip() for row in csv_rows}
    mapped = MD_TO_CSV.get(td_id)
    if mapped and mapped in csv_ids:
        return True
    pattern = re.compile(r'(?<![\w-])' + re.escape(td_id) + r'(?![\w-])')
    return any(pattern.search(' '.join(row.values())) for row in csv_rows)


def _md_open_items(md_rows: list[dict[str, str]],
                   csv_rows: list[dict[str, str]]) -> tuple[list[dict[str, str]], list[str]]:
    """返回 md 未收口且未在 csv 登记的条目，以及已由 csv 覆盖的 TD 编号。"""
    items: list[dict[str, str]] = []
    covered: list[str] = []
    for row in md_rows:
        bucket = MD_STATUS_BUCKET.get(row['status'], '待派')
        if bucket == '已关闭':
            continue
        if _md_covered(row['id'], csv_rows):
            covered.append(row['id'])
            continue
        items.append({'id': row['id'], 'bucket': bucket})
    return items, covered


def _merged(csv_rows: list[dict[str, str]], md_rows: list[dict[str, str]]
            ) -> tuple[dict[str, int], dict[str, list[str]],
                       list[dict[str, str]], list[str]]:
    """合并 csv 与 md 未登记条目，按统计桶计数并收集编号。"""
    counts = dict.fromkeys(REPORT_BUCKETS, 0)
    ids: dict[str, list[str]] = {bucket: [] for bucket in REPORT_BUCKETS}
    for row in csv_rows:
        bucket = row.get('status', '').strip()
        if bucket in counts:
            counts[bucket] += 1
            ids[bucket].append(row.get('id', '').strip())
    md_items, covered = _md_open_items(md_rows, csv_rows)
    for item in md_items:
        counts[item['bucket']] += 1
        ids[item['bucket']].append(item['id'])
    return counts, ids, md_items, covered


def _write(path: Path, rows: list[dict[str, str]]) -> None:
    """整表原子写回：先写同目录临时文件再 ``os.replace``，避免半截台账。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + '.tmp')
    with tmp.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS, lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)
    os.replace(tmp, path)


def _next_id(rows: list[dict[str, str]]) -> str:
    numbers = [int(m.group(1)) for row in rows if (m := _ID_RE.match(row.get('id', '')))]
    return f'{ID_PREFIX}{max(numbers, default=0) + 1:04d}'


def _validate_status(value: str) -> str:
    text = value.strip()
    if text not in STATUSES:
        raise ValueError(f'status 必须是 {"/".join(STATUSES)}，收到 {value!r}')
    return text


def _validate_severity(value: str) -> str:
    text = value.strip()
    if text not in SEVERITIES:
        raise ValueError(f'severity 必须是 {"/".join(SEVERITIES)}，收到 {value!r}')
    return text


def cmd_list(args: argparse.Namespace) -> int:
    _, rows = _read(Path(args.file))
    wanted = args.status.strip()
    selected = rows if wanted == 'all' else [
        row for row in rows if row.get('status', '').strip() == wanted
    ]
    for row in selected:
        owner = row.get('owner_session') or '-'
        print(f'{row["id"]}\t{row["severity"]}\t{row["status"]}\t{row["title"]}\t{owner}')
    print(f'共 {len(selected)} 条（status={wanted}）')
    return 0


def append_pending(path: Path | str, *, source: str, title: str,
                   note: str = '', severity: str = '中') -> str:
    """自动升级入口：追加一条「待派」条目并返回编号（不覆盖历史行）。

    供 ``token_cost_report --reminder`` 把「gate_skip 无责任人」的未销账项升级为
    待派单条目；与 ``add`` 写同一本台账、同一套字段，不另开清单。
    """
    path = Path(path)
    _, rows = _read(path)
    row = {
        'id': _next_id(rows),
        'found_date': _today(),
        'source': str(source).strip(),
        'title': str(title).strip(),
        'severity': _validate_severity(severity),
        'status': BLOCKING_STATUS,
        'owner_session': '',
        'close_evidence': '',
        'updated_at': _today(),
        'note': str(note).strip(),
    }
    rows.append(row)
    _write(path, rows)
    return row['id']


def cmd_add(args: argparse.Namespace) -> int:
    title = args.title.strip()
    source = args.source.strip()
    if not title or not source:
        raise ValueError('add 必须给 --title 与 --source（来源不可为空）')
    status = _validate_status(args.status)
    severity = _validate_severity(args.severity)
    path = Path(args.file)
    _, rows = _read(path)
    row = {
        'id': _next_id(rows),
        'found_date': args.found_date or _today(),
        'source': source,
        'title': title,
        'severity': severity,
        'status': status,
        'owner_session': args.owner.strip(),
        'close_evidence': args.evidence.strip(),
        'updated_at': _today(),
        'note': args.note.strip(),
    }
    if status == '已关闭' and not row['close_evidence']:
        raise ValueError('状态为已关闭时必须给 --evidence（提交短哈希或结论），本次拒绝写入')
    if not args.apply:
        print(','.join(row[field] for field in FIELDS))
        print('dry-run：加 --apply 落盘')
        return 0
    rows.append(row)
    _write(path, rows)
    print(f'已登记 {row["id"]}（{status}）：{title}')
    return 0


def cmd_update(args: argparse.Namespace) -> int:
    path = Path(args.file)
    _, rows = _read(path)
    target = next((row for row in rows if row.get('id', '').strip() == args.id.strip()), None)
    if target is None:
        raise ValueError(f'台账没有 {args.id!r}')
    changes: dict[str, str] = {}
    if args.status:
        status = _validate_status(args.status)
        changes['status'] = status
        if status != '已关闭' and target.get('status') == '已关闭':
            # 重开必须留痕：以 note 记录，证据保留可追溯
            changes['note'] = (args.note.strip() or target.get('note', ''))
    if args.severity:
        changes['severity'] = _validate_severity(args.severity)
    if args.owner is not None:
        changes['owner_session'] = args.owner.strip()
    if args.evidence is not None:
        changes['close_evidence'] = args.evidence.strip()
    if args.note is not None and 'note' not in changes:
        changes['note'] = args.note.strip()
    if not changes:
        raise ValueError('update 至少给一个改动字段（--status/--severity/--owner/--evidence/--note）')
    merged = {**target, **changes, 'updated_at': _today()}
    final_status = merged.get('status', '').strip()
    if final_status == '已关闭' and not merged.get('close_evidence', '').strip():
        raise ValueError('关闭必须有证据：补 --evidence（提交短哈希或结论）后再关闭')
    if not args.apply:
        print(f'{args.id} → ' + '; '.join(f'{key}={value}' for key, value in changes.items()))
        print('dry-run：加 --apply 落盘')
        return 0
    target.update(changes)
    target['updated_at'] = _today()
    _write(path, rows)
    print(f'已更新 {args.id}：' + '; '.join(f'{key}={value}' for key, value in changes.items()))
    return 0


def _print_counts(counts: dict[str, int]) -> str:
    return '  '.join(f'{bucket}={counts.get(bucket, 0)}' for bucket in REPORT_BUCKETS)


def cmd_gate(args: argparse.Namespace) -> int:
    _, rows = _read(Path(args.file))
    md_rows = _read_md(Path(args.md))
    counts, ids, md_items, covered = _merged(rows, md_rows)
    unclosed = sum(counts[bucket] for bucket in REPORT_BUCKETS if bucket != '已关闭')
    print(_print_counts(counts))
    print(f'未收口合计={unclosed}'
          f'（csv {len(rows)} 条 / md 开放未登记 {len(md_items)} 条'
          + (f'；去重 {len(covered)} 条 {", ".join(covered)}' if covered else '') + '）')
    for bucket in REPORT_BUCKETS:
        if bucket != '已关闭' and ids[bucket]:
            print(f'[{bucket}] {counts[bucket]}: ' + ', '.join(ids[bucket]))
    if counts[BLOCKING_STATUS]:
        print('门禁未通过：先把待派条目派单或关闭（关闭需证据）', file=sys.stderr)
        return 1
    return 0


def cmd_summary(args: argparse.Namespace) -> int:
    _, rows = _read(Path(args.file))
    md_rows = _read_md(Path(args.md))
    csv_counts = dict.fromkeys(STATUSES, 0)
    for row in rows:
        status = row.get('status', '').strip()
        csv_counts[status] = csv_counts.get(status, 0) + 1
    counts, _, md_items, covered = _merged(rows, md_rows)
    unclosed = sum(counts[bucket] for bucket in REPORT_BUCKETS if bucket != '已关闭')
    print('csv：' + '  '.join(f'{s}={csv_counts.get(s, 0)}' for s in STATUSES)
          + f'  合计={len(rows)}')
    print('合计（含 md 开放未登记）：' + _print_counts(counts)
          + f'  未收口={unclosed}  md 未登记={len(md_items)}'
          + (f'  去重={len(covered)}' if covered else ''))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='任务闭环台账（待派 = 0 门禁）')
    sub = parser.add_subparsers(dest='command', required=True)

    def with_file(target: argparse.ArgumentParser) -> argparse.ArgumentParser:
        target.add_argument('--file', default=str(DEFAULT_FILE), help='台账 CSV 路径')
        target.add_argument('--md', default=str(DEFAULT_MD),
                            help='跨文档台账 Markdown 路径（gate/summary 合并统计）')
        return target

    p_list = with_file(sub.add_parser('list', help='列出条目（默认只列待派）'))
    p_list.add_argument('--status', default=BLOCKING_STATUS,
                        help='状态过滤；all 列全部')
    p_list.set_defaults(func=cmd_list)

    p_add = with_file(sub.add_parser('add', help='登记一条待办'))
    p_add.add_argument('--source', required=True, help='来源（哪次核验/哪份报告）')
    p_add.add_argument('--title', required=True, help='问题描述')
    p_add.add_argument('--severity', default='中', help='严重度：高/中/低')
    p_add.add_argument('--status', default=BLOCKING_STATUS, help='初始状态，默认待派')
    p_add.add_argument('--owner', default='', help='承接会话')
    p_add.add_argument('--evidence', default='', help='关闭证据（已关闭时必填）')
    p_add.add_argument('--found-date', default='', help='发现日期，默认今天')
    p_add.add_argument('--note', default='', help='备注')
    p_add.add_argument('--apply', action='store_true', help='真正写入')
    p_add.set_defaults(func=cmd_add)

    p_update = with_file(sub.add_parser('update', help='更新条目状态/承接/证据'))
    p_update.add_argument('--id', required=True, help='条目编号，如 TODO-0001')
    p_update.add_argument('--status', default='', help='新状态')
    p_update.add_argument('--severity', default='', help='新严重度')
    p_update.add_argument('--owner', default=None, help='承接会话')
    p_update.add_argument('--evidence', default=None, help='关闭证据')
    p_update.add_argument('--note', default=None, help='备注')
    p_update.add_argument('--apply', action='store_true', help='真正写入')
    p_update.set_defaults(func=cmd_update)

    p_gate = with_file(sub.add_parser('gate', help='待派 = 0 门禁；不满足返回 1'))
    p_gate.set_defaults(func=cmd_gate)

    p_summary = with_file(sub.add_parser('summary', help='按状态汇总'))
    p_summary.set_defaults(func=cmd_summary)

    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except ValueError as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
