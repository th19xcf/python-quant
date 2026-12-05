#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/task_ledger.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""日粒度台账快照一致性校验（只读）。

比对三处口径，按天输出缺口：

1. 当日 git commit 数：``git log --since="<日期> 00:00" --until="<日期> 23:59:59" --oneline``；
2. 当日台账 done 行数：``logs/task_ledger.csv`` 里 ``phase=done`` 的行（按 ``dispatched_at`` 取日期）；
3. 当日快照 done 行数：``docs/token/ledger_daily.csv`` 的 ``done_rows``。

用法::

    python tools/ledger_daily_check.py            # 近 7 天
    python tools/ledger_daily_check.py --days 30
    python tools/ledger_daily_check.py --date 2026-11-23
    python tools/ledger_daily_check.py --json
    python tools/ledger_daily_check.py --gate --days 1   # 可执行门禁

退出码：0 = 全部对齐，或缺口所在日的快照 anomaly 已显式标记 ``backfill`` / ``commit_gap``
（视为不可回溯，单列输出、不判红）；1 = 存在未标记的缺口或快照缺行。可直接挂进体检。

``--gate`` 为可执行门禁：只看「当日 git commit 数 − 台账 done 行数」，缺口 ≠ 0 即
退出 1（不认可 anomaly 豁免）；``git log`` 不可用视为无法验证，退出 2。快照行仍打印，
但不参与门禁判定。门禁失败时按天列出「哪些提交未在台账里留下 ``commit <短哈希>`` 标记」，
便于当场补记；``--json`` 的 ``missing_commits`` 给出同一清单。
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_LEDGER = ROOT / 'logs' / 'task_ledger.csv'
DEFAULT_DAILY = ROOT / 'docs' / 'token' / 'ledger_daily.csv'
#: 快照 anomaly 里出现任一标记，即视为该日缺口已显式记为「不可回溯」，不判红。
ACK_TAGS = ('backfill', 'commit_gap')


def _day_range(args: argparse.Namespace) -> list[date]:
    if args.date:
        return [date.fromisoformat(args.date)]
    today = date.today()
    return [today - timedelta(days=i) for i in range(args.days - 1, -1, -1)]


_COMMIT_NOTE_RE = re.compile(r'commit\s+([0-9a-fA-F]{7,40})')


def git_commit_entries(day: date, root: Path) -> list[dict[str, str]] | None:
    """当日提交明细（短哈希 + 标题）；git 不可用时返回 None（不当作 0）。"""
    cmd = ['git', '-C', str(root), 'log',
           '--since', f'{day.isoformat()} 00:00',
           '--until', f'{day.isoformat()} 23:59:59',
           '--pretty=format:%h\t%s']
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        return None
    if out.returncode != 0:
        return None
    entries: list[dict[str, str]] = []
    for line in out.stdout.splitlines():
        if not line.strip():
            continue
        short, _, subject = line.partition('\t')
        entries.append({'hash': short.strip(), 'subject': subject.strip()})
    return entries


def git_commits(day: date, root: Path) -> int | None:
    """当日 commit 数；git 不可用时返回 None（不当作 0）。"""
    entries = git_commit_entries(day, root)
    return None if entries is None else len(entries)


def ledger_done(day: date, path: Path) -> int:
    if not path.is_file():
        return 0
    with path.open(encoding='utf-8-sig', newline='') as handle:
        return sum(1 for row in csv.DictReader(handle)
                   if str(row.get('dispatched_at') or '').startswith(day.isoformat())
                   and str(row.get('phase') or '').strip() == 'done')


def ledger_recorded_hashes(day: date, path: Path) -> set[str]:
    """当日 done 行里出现过的 ``commit <短哈希>`` 标记（小写）。"""
    recorded: set[str] = set()
    if not path.is_file():
        return recorded
    with path.open(encoding='utf-8-sig', newline='') as handle:
        for row in csv.DictReader(handle):
            if not str(row.get('dispatched_at') or '').startswith(day.isoformat()):
                continue
            if str(row.get('phase') or '').strip() != 'done':
                continue
            text = ' '.join(str(row.get(key) or '')
                            for key in ('note', 'title', 'session_id'))
            recorded.update(match.lower() for match in _COMMIT_NOTE_RE.findall(text))
    return recorded


def missing_commits(day: date, root: Path, path: Path) -> list[dict[str, str]]:
    """当日 git 提交中，没有对应 ``commit <短哈希>`` 台账标记的那些。"""
    entries = git_commit_entries(day, root)
    if entries is None:
        return []
    recorded = ledger_recorded_hashes(day, path)
    missing: list[dict[str, str]] = []
    for entry in entries:
        short = entry['hash'].lower()
        if not any(short.startswith(tag) or tag.startswith(short) for tag in recorded):
            missing.append({'date': day.isoformat(), **entry})
    return missing


def snapshots(path: Path) -> dict[str, dict[str, object]]:
    """读快照：日期 → {done: done_rows（不可解析为 None）, anomaly: 原始异常标记}。"""
    result: dict[str, dict[str, object]] = {}
    if not path.is_file():
        return result
    with path.open(encoding='utf-8-sig', newline='') as handle:
        for row in csv.DictReader(handle):
            key = str(row.get('date') or '').strip()
            if not key:
                continue
            raw = str(row.get('done_rows') or '').strip().lower()
            try:
                done: int | None = int(raw)
            except ValueError:
                done = None
            result[key] = {
                'done': done,
                'anomaly': str(row.get('anomaly') or '').strip(),
            }
    return result


def _fmt(value: object) -> str:
    return '-' if value is None else str(value)


def _print_rows(rows: list[dict[str, object]]) -> None:
    print('日期        git_commits  ledger_done  commit缺口  snapshot_done  snapshot缺口')
    for r in rows:
        print(f"{r['date']}  {_fmt(r['git_commits']):>11}  {r['ledger_done']:>11}  "
              f"{_fmt(r['commit_gap']):>10}  {_fmt(r['snapshot_done']):>13}  "
              f"{_fmt(r['snapshot_gap']):>12}")


def _print_verdict(gate: bool, bad: list[dict[str, object]],
                   unverified: list[dict[str, object]],
                   acked: list[dict[str, object]],
                   missing: list[dict[str, str]]) -> None:
    if gate:
        if bad:
            total = sum(int(r['commit_gap']) for r in bad)
            print(f'\n门禁失败：commit 缺口 ≠ 0 共 {len(bad)} 天（合计缺 {total} 笔）：'
                  + '、'.join(str(r['date']) for r in bad))
            if missing:
                print('缺失提交（台账无对应 commit 短哈希）：')
                for item in missing[:30]:
                    print(f"  {item['date']} {item['hash']} {item['subject']}")
                if len(missing) > 30:
                    print(f'  另有 {len(missing) - 30} 笔未列出')
        elif unverified:
            print(f'\n门禁无法验证：git_commits 取不到 {len(unverified)} 天（'
                  + '、'.join(str(r['date']) for r in unverified) + '）')
        else:
            print('\n门禁通过：commit 缺口全部为 0。')
    elif bad:
        print(f'\n不一致 {len(bad)} 天：' + '、'.join(str(r['date']) for r in bad) +
              '（commit缺口 ≠ 0 或快照与台账不等，且未标记 backfill/commit_gap）')
    else:
        print('\n全部对齐。')
    if acked:
        print(f'已标记不可考 {len(acked)} 天（anomaly 含 backfill/commit_gap，缺口不算失败）：'
              + '、'.join(str(r['date']) for r in acked))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='日粒度台账快照一致性校验（只读）')
    parser.add_argument('--days', type=int, default=7)
    parser.add_argument('--date', default='', help='只校验指定日期 YYYY-MM-DD')
    parser.add_argument('--root', default=str(ROOT), help='仓库根目录（供 git log 使用）')
    parser.add_argument('--ledger', default=str(DEFAULT_LEDGER))
    parser.add_argument('--daily', default=str(DEFAULT_DAILY))
    parser.add_argument('--json', action='store_true')
    parser.add_argument('--gate', action='store_true',
                        help='可执行门禁：commit 缺口 ≠ 0 即退出 1，不接受 anomaly 豁免')
    args = parser.parse_args(argv)

    root = Path(args.root).resolve()
    ledger_path, daily_path = Path(args.ledger), Path(args.daily)
    snap = snapshots(daily_path)
    rows = []
    for day in _day_range(args):
        key = day.isoformat()
        commits = git_commits(day, root)
        done = ledger_done(day, ledger_path)
        entry = snap.get(key) or {}
        snap_done = entry.get('done')
        anomaly = str(entry.get('anomaly') or '')
        # 缺口已在快照 anomaly 里显式标记为不可考（backfill / commit_gap）时不判红
        acknowledged = any(tag in anomaly for tag in ACK_TAGS)
        gap = None if commits is None else commits - done
        snap_gap = None if snap_done is None else done - snap_done
        rows.append({
            'date': key,
            'git_commits': commits,
            'ledger_done': done,
            'commit_gap': gap,
            'snapshot_done': snap_done,
            'snapshot_gap': snap_gap,
            'anomaly': anomaly,
            'acknowledged': acknowledged,
        })

    def has_gap(r: dict[str, object]) -> bool:
        return (r['commit_gap'] not in (None, 0)
                or r['snapshot_gap'] not in (None, 0))

    if args.gate:
        unverified = [r for r in rows if r['git_commits'] is None]
        bad = [r for r in rows if r['commit_gap'] not in (None, 0)]
        acked = []
    else:
        unverified = []
        bad = [r for r in rows if has_gap(r) and not r['acknowledged']]
        acked = [r for r in rows if has_gap(r) and r['acknowledged']]

    # 门禁失败时补一份「哪些提交没进台账」的清单（只读诊断，不参与退出码判定）。
    missing = [item for r in bad for item in missing_commits(
        date.fromisoformat(str(r['date'])), root, ledger_path)] if args.gate else []

    if args.json:
        print(json.dumps({'rows': rows, 'mismatched_days': len(bad),
                          'missing_commits': missing}, ensure_ascii=False, indent=2))
    else:
        _print_rows(rows)
        _print_verdict(args.gate, bad, unverified, acked, missing)

    if args.gate and unverified:
        return 2
    return 1 if bad else 0


if __name__ == '__main__':
    sys.exit(main())
