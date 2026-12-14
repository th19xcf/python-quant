#!/usr/bin/env python3
"""verdict.md 门禁与生成器（施工图 P1 闭合项）。

执行计划 P1 要求「缺 `excess_dsr` 的 verdict 写入账本时被拒绝」，但原仓库里
`verdict_template.md` 没有该字段、`task_ledger.append_finalize_row()` 也不读
verdict。本工具把这条要求落成**独立、只读**的门禁：

1. ``check_verdict(text)``：校验 verdict 必填项，其中关键数字段必须含
   ``excess_dsr``（RD-1 主判据）。缺字段/非有限值即判不通过，返回逐项报告。
2. ``build_verdict(...)``：从 ``metrics.json`` + 已算好的 ``excess_dsr`` 生成
   一份符合通用模板附录 B 的 verdict 草稿；**本工具不计算 DSR**（RD-5：
   统计函数唯一来源 ``benchmark_eval.excess_deflated_sharpe``），调用方须显式
   传入已算值，没算就留空并判门禁不通过，绝不编造数字。
3. CLI：``--check <verdict.md>`` / ``--generate ...`` / ``--selfcheck``。

不接入 ``finalize_commit`` 主流程（该流程 1814 行、牵涉提交/备份/对账，改动
风险高）；门禁以独立命令 + 单测形式存在，供 verdict 落盘前后调用。
"""
from __future__ import annotations

import argparse
import json
import math
import re
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# 通用模板附录 B 的必填字段；excess_dsr 是 RD-1 主判据，单列强制。
REQUIRED_FIELDS = ('run_id', '对象', '本地现状', '本轮判定', '关键数字', '结论')
PRIMARY_METRIC = 'excess_dsr'


def _has(text: str, label: str) -> bool:
    """字段出现即算（宽松匹配 `- 字段：` / `字段:` / `- 字段（说明）：`）。"""
    return re.search(
        rf'^\s*[-*]?\s*{re.escape(label)}\s*(?:[（(][^）)]*[）)])?\s*[：:]',
        text, re.M,
    ) is not None


def _metric_value(text: str, name: str) -> float | None:
    """从 `关键数字` 行里取 `name=值` 的浮点值；取不到或非有限返回 None。"""
    m = re.search(rf'{re.escape(name)}\s*=\s*([-+]?\d+(?:\.\d+)?)', text)
    if not m:
        return None
    try:
        v = float(m.group(1))
    except ValueError:
        return None
    return v if math.isfinite(v) else None


def check_verdict(text: str) -> dict[str, Any]:
    """校验 verdict 必填项；缺 excess_dsr（或非有限）判不通过。"""
    checks: list[dict[str, Any]] = []
    for field in REQUIRED_FIELDS:
        checks.append({'case': f'必填字段 {field}', 'pass': _has(text, field)})
    dsr = _metric_value(text, PRIMARY_METRIC)
    checks.append({'case': f'关键数字含有限 {PRIMARY_METRIC}（RD-1）',
                   'pass': dsr is not None,
                   'got': dsr})
    # 结论只接受三选一（与模板一致）。
    cm = re.search(r'^\s*[-*]?\s*结论\s*(?:[（(][^）)]*[）)])?\s*[：:]\s*(.+)$', text, re.M)
    conclusion = (cm.group(1).strip() if cm else '')
    verdict_ok = any(k in conclusion for k in ('通过', '不通过', '有条件通过'))
    checks.append({'case': '结论为三选一', 'pass': verdict_ok, 'got': conclusion})
    return {
        'all_pass': all(c['pass'] for c in checks),
        'checks': checks,
        'excess_dsr': dsr,
    }


def build_verdict(
    *,
    run_id: str,
    obj: str,
    local_state: str,
    decision: str,
    metrics: dict[str, Any] | None = None,
    excess_dsr: float | None = None,
    n_trials: int = 1,
    conclusion: str = '不通过',
    conflicts: str = '',
) -> str:
    """生成 verdict 草稿。excess_dsr 由调用方传入已算值，不在此计算。"""
    metrics = metrics or {}
    nums = []
    for k in ('annual', 'max_drawdown', 'dsr', 'turnover_two_way',
              'rebalances', 'cost_bps'):
        if k in metrics and metrics[k] is not None:
            nums.append(f'{k}={metrics[k]}')
    dsr_text = f'{excess_dsr:.6f}' if (
        excess_dsr is not None and math.isfinite(excess_dsr)) else 'MISSING'
    nums.append(f'{PRIMARY_METRIC}={dsr_text}（N={n_trials}）')
    lines = [
        f'# verdict: {obj}',
        f'- run_id: {run_id}',
        f'- 对象: {obj}',
        f'- 试验序号: 第 {n_trials} 次（累计 N={n_trials}）',
        f'- 本地现状: {local_state}',
        f'- 本轮判定: {decision}',
        f'- 关键数字: {"；".join(nums)}',
        f'- 结论: {conclusion}',
        f'- 冲突说明: {conflicts or "无"}',
        '',
        '## 依据',
        '- 统计函数来自 `src/backtest/performance/benchmark_eval.py`（RD-5）；'
        '主判据为超额 DSR（RD-1）。',
        '- 若 `excess_dsr=MISSING`，本 verdict 未通过门禁，不得作为正式结论引用。',
    ]
    return '\n'.join(lines) + '\n'


def selfcheck() -> list[dict[str, Any]]:
    ok_text = (
        '# verdict: demo\n- run_id: v1|abc|def|2026-01~2026-12\n'
        '- 对象: etf_base\n- 本地现状: 已完成\n- 本轮判定: 通过\n'
        '- 关键数字: annual=0.058；excess_dsr=1.234（N=3）\n'
        '- 结论: 通过\n'
    )
    no_dsr = ok_text.replace('excess_dsr=1.234（N=3）', 'dsr=1.234')
    nonfinite = ok_text.replace('excess_dsr=1.234', 'excess_dsr=nan')
    bad_conclusion = ok_text.replace('- 结论: 通过', '- 结论: 待定')
    return [
        {'case': '完整 verdict → 通过', 'pass': check_verdict(ok_text)['all_pass']},
        {'case': '缺 excess_dsr → 拒绝',
         'pass': not check_verdict(no_dsr)['all_pass']},
        {'case': 'excess_dsr 非有限 → 拒绝',
         'pass': not check_verdict(nonfinite)['all_pass']},
        {'case': '结论非三选一 → 拒绝',
         'pass': not check_verdict(bad_conclusion)['all_pass']},
        {'case': '生成器缺值标 MISSING 且不过门禁',
         'pass': not check_verdict(build_verdict(
             run_id='x', obj='o', local_state='未完成', decision='未执行'))['all_pass']},
    ]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='verdict.md 门禁与生成器')
    ap.add_argument('--check', type=Path, help='校验已有 verdict.md')
    ap.add_argument('--selfcheck', action='store_true')
    ap.add_argument('--json', action='store_true')
    ap.add_argument('--generate', action='store_true', help='生成 verdict 草稿到 stdout')
    ap.add_argument('--run-id', default='')
    ap.add_argument('--obj', default='')
    ap.add_argument('--excess-dsr', type=float, default=None)
    ap.add_argument('--n-trials', type=int, default=1)
    args = ap.parse_args(argv)

    if args.selfcheck:
        rows = selfcheck()
        ok = all(r['pass'] for r in rows)
        print(json.dumps({'all_pass': ok, 'checks': rows}, ensure_ascii=False, indent=2)
              if args.json else
              '\n'.join(f"[{'OK' if r['pass'] else 'FAIL'}] {r['case']}" for r in rows))
        return 0 if ok else 1

    if args.generate:
        print(build_verdict(run_id=args.run_id, obj=args.obj,
                            local_state='部分完成', decision='未执行',
                            excess_dsr=args.excess_dsr, n_trials=args.n_trials), end='')
        return 0

    if not args.check:
        ap.error('需 --check / --generate / --selfcheck')
    report = check_verdict(args.check.read_text(encoding='utf-8'))
    print(json.dumps(report, ensure_ascii=False, indent=2) if args.json else
          '\n'.join(f"[{'OK' if c['pass'] else 'FAIL'}] {c['case']}"
                    + (f" (got={c['got']})" if 'got' in c else '')
                    for c in report['checks']))
    return 0 if report['all_pass'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
