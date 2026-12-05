#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/task_ledger.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""派单前四项检查（只读台账 + 追加一行 precheck 记录）。

输出四项：目标会话已是第几轮（读 ``logs/task_ledger.csv``，没有则 0）、
本轮建议预算（按目标类型档位）、是否触发 R20 收线（≥5 轮要求新开会话）、
该目标近 7 天是否已有同主题派单（防重复）。结论同时追加到
``docs/ops/dispatch_precheck.log``，供周报算 precheck 覆盖率。

用法::

    python tools/dispatch_precheck.py --session-id <id> --goal "核对XX口径"
    python tools/dispatch_precheck.py --new --goal "实现XX"

退出码恒为 0：只报告，不判定失败。
"""

from __future__ import annotations

import argparse
import csv
import re
from datetime import date, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_LEDGER = ROOT / 'logs' / 'task_ledger.csv'
DEFAULT_LOG = ROOT / 'docs' / 'ops' / 'dispatch_precheck.log'
LOG_FIELDS = ['time', 'target', 'rounds', 'budget', 'conclusion', 'goal']

#: 预算档位：按目标里的动作词取第一命中；都不命中给默认值。
BUDGET_TIERS = (
    ('探源', 10, ('探源', '探针', 'probe')),
    ('核对', 10, ('核对', '确认', '复核', '对拍', '备份仓', 'check')),
    ('分析', 30, ('分析', '回测', '评估', '研究', '统计', 'analysis', 'backtest')),
    ('实现', 30, ('实现', '修复', '接入', '改造', '开发', 'implement', 'fix')),
)
DEFAULT_TIER = ('通用', 30)
ACTION_WORDS = ('分析', '核对', '验证', '修复', '回填', '统计', '排查', '实现',
                '接入', '改造', '评估', '检查', '补充', '更新')


def _rows(path: Path) -> list[dict]:
    if not path.is_file():
        return []
    with path.open(encoding='utf-8-sig', newline='') as handle:
        return list(csv.DictReader(handle))


def rounds_of(session_id: str, ledger: Path) -> int:
    """同 session_id 的台账行数（dispatch + done），每行视作一轮。"""
    return sum(1 for row in _rows(ledger)
               if str(row.get('session_id') or '').strip() == session_id)


def classify(goal: str) -> tuple[str, int]:
    text = goal.lower()
    for tier, budget, words in BUDGET_TIERS:
        if any(word.lower() in text for word in words):
            return tier, budget
    return DEFAULT_TIER


def keywords(goal: str) -> list[str]:
    text = goal.strip()
    for word in ACTION_WORDS:
        text = text.replace(word, ' ')
    parts = [part for part in re.split(r'[\s\W_]+', text) if len(part) >= 2]
    return parts[:3] or ([goal.strip()] if goal.strip() else [])


def duplicates(goal: str, ledger: Path, today: date) -> list[str]:
    since = (today - timedelta(days=6)).isoformat()
    keys = keywords(goal)
    hits: list[str] = []
    for row in _rows(ledger):
        day = str(row.get('dispatched_at') or '')[:10]
        title = str(row.get('title') or '')
        if not day or day < since or not title:
            continue
        if any(key in title for key in keys) and title not in hits:
            hits.append(title)
    return hits


def append_log(path: Path, target: str, rounds: int, budget: int,
               conclusion: str, goal: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    new = not path.is_file() or path.stat().st_size == 0
    with path.open('a', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=LOG_FIELDS)
        if new:
            writer.writeheader()
        writer.writerow({
            'time': datetime.now().isoformat(timespec='seconds'),
            'target': target,
            'rounds': rounds,
            'budget': budget,
            'conclusion': conclusion,
            'goal': goal,
        })


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='派单前四项检查（只读 + 留痕）')
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--session-id', default='', help='目标会话 id（查台账轮次）')
    group.add_argument('--new', action='store_true', help='新开会话（轮次按 0 起算）')
    parser.add_argument('--goal', required=True, help='本单目标一句话')
    parser.add_argument('--ledger', default=str(DEFAULT_LEDGER))
    parser.add_argument('--log', default=str(DEFAULT_LOG))
    args = parser.parse_args(argv)

    today = date.today()
    target = 'new' if args.new else args.session_id.strip()
    if not target:
        parser.error('--session-id 不能为空')
    rounds = 0 if args.new else rounds_of(target, Path(args.ledger))
    tier, budget = classify(args.goal)
    line_closed = rounds >= 5
    dups = [] if args.new else duplicates(args.goal, Path(args.ledger), today)

    if line_closed:
        conclusion = 'R20 收线：不再追加，新会话读 handoff 起步'
    elif dups:
        conclusion = '同主题近 7 天已有派单：引用已有结论，不新开'
    else:
        conclusion = '可派单'

    print(f'目标会话：{target}（已第 {rounds} 轮）')
    print(f'建议预算：≤{budget} 次（{tier} 档）')
    print(f'R20 收线：{"触发" if line_closed else "未触发"}（阈值 ≥5 轮）')
    print('同主题（近 7 天）：' + ('；'.join(dups) if dups else '无'))
    print(f'结论：{conclusion}')

    append_log(Path(args.log), target, rounds, budget, conclusion, args.goal)
    print(f'记录：{args.log}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
