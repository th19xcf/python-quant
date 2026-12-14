#!/usr/bin/env python3
"""verdict.md 统一门禁与生成器（P1 闭合项）。

全仓只保留一套 verdict 判定入口：

1. **L3 lineage schema**（``docs/evidence/**/verdict.md``）：首行
   ``root_lineage_id=...``（新 18 字段）或 ``lineage_id=...``（旧 10 字段），
   第二行 ``evidence: {...}``。schema 的唯一解析与判据实现在
   ``tools/l3_lineage_check.py``，本门禁直接委派，不再维护第二套字段表。
2. **回测结论模板**（``src/backtest/runner/verdict_template.md``）：六项必填 +
   关键数字必须含有限 ``excess_dsr``（RD-1）。

判据阈值只引用 ``tools/l3_contract.py`` 的 RD-11 冻结口径
（``PASS_DSR`` / ``P_EMPIRICAL_MAX`` / ``K_MIN`` / ``K_SEG_MIN``），
本工具不另设阈值、不计算 DSR（RD-5 统计唯一源）。

接入点：``tools/finalize_commit.py`` 提交前校验本次选中的 ``verdict.md``；
``tools/daily_update.py`` 的 ``verdict_gate`` 步骤与 ``.github/workflows/ci.yml``
执行 ``--check-repo``。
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

from tools import l3_contract as contract  # noqa: E402
from tools import l3_lineage_check as lineage  # noqa: E402

# 回测结论模板的必填字段；excess_dsr 是 RD-1 主判据，单列强制。
REQUIRED_FIELDS = ('run_id', '对象', '本地现状', '本轮判定', '关键数字', '结论')
PRIMARY_METRIC = 'excess_dsr'
DEFAULT_EVIDENCE = ROOT / 'docs' / 'evidence'
LINEAGE_PREFIXES = (contract.VERDICT_PREFIX, 'lineage_id=')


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
        value = float(m.group(1))
    except ValueError:
        return None
    return value if math.isfinite(value) else None


def detect_schema(text: str) -> str:
    """按首行判定 schema：``l3-lineage`` 或 ``backtest-template``。"""
    first = text.splitlines()[0].strip().lstrip('\ufeff') if text.splitlines() else ''
    return 'l3-lineage' if first.startswith(LINEAGE_PREFIXES) else 'backtest-template'


def _check_lineage(text: str, path: Path | None = None) -> dict[str, Any]:
    """委派 ``l3_lineage_check`` 解析唯一 L3 schema，并套 RD-11 pass 判据。"""
    lines = text.splitlines()
    first = lines[0].strip().lstrip('\ufeff') if lines else ''
    second = lines[1].strip() if len(lines) > 1 else ''
    try:
        record = lineage.parse_verdict_text(first, second, path)
    except (ValueError, TypeError) as exc:
        return {
            'schema': 'l3-lineage',
            'all_pass': False,
            'checks': [{'case': 'L3 lineage 首行与 evidence schema',
                        'pass': False, 'error': str(exc)}],
            'excess_dsr': None,
        }
    checks: list[dict[str, Any]] = [
        {'case': 'L3 lineage 首行与 evidence schema', 'pass': True},
        {'case': 'verdict 为 pass/eliminate/suspend',
         'pass': record.verdict in ('pass', 'eliminate', 'suspend'),
         'got': record.verdict},
        {'case': 'n_trials >= 1', 'pass': record.n_trials >= 1,
         'got': record.n_trials},
    ]
    if record.verdict == 'pass':
        errors = lineage.pass_criteria_errors(record)
        checks.append({
            'case': (f'RD-11 pass 四项条件（DSR>={contract.PASS_DSR} / '
                     f'p<={contract.P_EMPIRICAL_MAX} / K>={contract.K_MIN} / '
                     f'K_seg>={contract.K_SEG_MIN}）'),
            'pass': not errors,
            'errors': errors,
        })
    return {
        'schema': 'l3-lineage',
        'all_pass': all(check['pass'] for check in checks),
        'checks': checks,
        'excess_dsr': record.dsr,
        'verdict': record.verdict,
    }


def _check_template(text: str) -> dict[str, Any]:
    """回测结论模板：六项必填 + 有限 excess_dsr + 结论三选一。"""
    checks: list[dict[str, Any]] = []
    for field in REQUIRED_FIELDS:
        checks.append({'case': f'必填字段 {field}', 'pass': _has(text, field)})
    dsr = _metric_value(text, PRIMARY_METRIC)
    checks.append({'case': f'关键数字含有限 {PRIMARY_METRIC}（RD-1）',
                   'pass': dsr is not None,
                   'got': dsr})
    # 结论只接受三选一（与模板一致）；保留新 main 的「结论（说明）：」正则增强。
    cm = re.search(r'^\s*[-*]?\s*结论\s*(?:[（(][^）)]*[）)])?\s*[：:]\s*(.+)$', text, re.M)
    conclusion = (cm.group(1).strip() if cm else '')
    verdict_ok = any(k in conclusion for k in ('通过', '不通过', '有条件通过'))
    checks.append({'case': '结论为三选一', 'pass': verdict_ok, 'got': conclusion})
    return {
        'schema': 'backtest-template',
        'all_pass': all(check['pass'] for check in checks),
        'checks': checks,
        'excess_dsr': dsr,
    }


def check_verdict(text: str, path: Path | None = None) -> dict[str, Any]:
    """统一入口：按 schema 分派到 L3 lineage 或回测结论模板。"""
    if detect_schema(text) == 'l3-lineage':
        report = _check_lineage(text, path)
    else:
        report = _check_template(text)
    if path is not None:
        report['path'] = path.as_posix()
    return report


def check_file(path: Path) -> dict[str, Any]:
    """读取并校验单个 verdict 文件。"""
    return check_verdict(path.read_text(encoding='utf-8-sig'), path)


def repo_verdicts(root: Path = DEFAULT_EVIDENCE) -> list[Path]:
    """扫描仓库内 verdict.md，历史白名单（与 l3_lineage_check 同一份）跳过。"""
    return [path for path in sorted(root.rglob('verdict.md'))
            if path.resolve() not in lineage.LEGACY_VERDICTS]


def check_repo(root: Path = DEFAULT_EVIDENCE) -> list[dict[str, Any]]:
    """逐文件跑统一门禁，返回全部报告（由调用方决定退出码）。"""
    return [check_file(path) for path in repo_verdicts(root)]


def build_verdict(
    *,
    run_id: str,
    obj: str,
    local_state: str,
    decision: str,
    n_trials: int,
    metrics: dict[str, Any] | None = None,
    excess_dsr: float | None = None,
    conclusion: str = '不通过',
    conflicts: str = '',
) -> str:
    """生成 verdict 草稿。excess_dsr 由调用方传入已算值，不在此计算。"""
    metrics = metrics or {}
    nums = []
    for key in ('annual', 'max_drawdown', 'dsr', 'turnover_two_way',
                'rebalances', 'cost_bps'):
        if key in metrics and metrics[key] is not None:
            nums.append(f'{key}={metrics[key]}')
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
        '主判据为超额 DSR（RD-1），阈值引用 RD-11（DSR>=0.85 + 四项条件）。',
        '- 若 `excess_dsr=MISSING`，本 verdict 未通过门禁，不得作为正式结论引用。',
    ]
    return '\n'.join(lines) + '\n'


def selfcheck() -> list[dict[str, Any]]:
    ok_text = (
        '- run_id: v1|abc|def|2026-01~2026-12\n'
        '- 对象: etf_base\n- 本地现状: 已完成\n- 本轮判定: 通过\n'
        '- 关键数字: annual=0.058；excess_dsr=1.234（N=3）\n'
        '- 结论: 通过\n'
    )
    no_dsr = ok_text.replace('excess_dsr=1.234（N=3）', 'dsr=1.234')
    nonfinite = ok_text.replace('excess_dsr=1.234', 'excess_dsr=nan')
    bad_conclusion = ok_text.replace('- 结论: 通过', '- 结论: 待定')
    evidence = {'K': 90, 'T_eff': 180, 'h': 2, 'K_seg': [30, 30, 30],
                'B': 500, 'batch_key': 'b', 'p_empirical': 0.01,
                'M_batch': 1, 'v3_n': 0, 'veto': 'none',
                'diag_missing': 0, 'nw_lag': 6}
    lineage_ok = (
        'lineage_id=' + 'a' * 12 + ' parent_lineage_id=none family_id=fam1 '
        'judge_seq=1 verdict=pass DSR=0.86 n_trials=1 data_end=2026-06-30 '
        'unfreeze=none v3=no_control\n'
        'evidence: ' + json.dumps(evidence) + '\n'
    )
    lineage_dsr_fail = lineage_ok.replace('DSR=0.86', 'DSR=0.80')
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
             run_id='x', obj='o', local_state='未完成', decision='未执行',
             n_trials=1))['all_pass']},
        {'case': 'L3 lineage schema 被统一入口识别',
         'pass': check_verdict(lineage_ok)['schema'] == 'l3-lineage'},
        {'case': 'L3 pass 满足 RD-11 四项条件',
         'pass': check_verdict(lineage_ok)['all_pass']},
        {'case': 'L3 pass 的 DSR<0.85 → 拒绝',
         'pass': not check_verdict(lineage_dsr_fail)['all_pass']},
    ]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='verdict.md 统一门禁与生成器')
    ap.add_argument('--check', type=Path, help='校验单个 verdict 文件')
    ap.add_argument('--check-repo', action='store_true',
                    help='扫描 docs/evidence/**/verdict.md（历史白名单除外）')
    ap.add_argument('--repo-root', type=Path, default=DEFAULT_EVIDENCE)
    ap.add_argument('--selfcheck', action='store_true')
    ap.add_argument('--json', action='store_true')
    ap.add_argument('--generate', action='store_true', help='生成 verdict 草稿到 stdout')
    ap.add_argument('--run-id', default='')
    ap.add_argument('--obj', default='')
    ap.add_argument('--excess-dsr', type=float, default=None)
    ap.add_argument('--n-trials', type=int, required=False,
                    help='试验数 N；--generate 时必填')
    args = ap.parse_args(argv)

    if args.selfcheck:
        rows = selfcheck()
        ok = all(row['pass'] for row in rows)
        print(json.dumps({'all_pass': ok, 'checks': rows}, ensure_ascii=False, indent=2)
              if args.json else
              '\n'.join(f"[{'OK' if row['pass'] else 'FAIL'}] {row['case']}"
                        for row in rows))
        return 0 if ok else 1

    if args.check_repo:
        reports = check_repo(args.repo_root)
        failed = [report for report in reports if not report['all_pass']]
        if args.json:
            print(json.dumps({'checked': len(reports),
                              'failed': len(failed),
                              'reports': reports}, ensure_ascii=False, indent=2))
        else:
            for report in reports:
                mark = 'OK' if report['all_pass'] else 'FAIL'
                print(f'[{mark}] {report["path"]}')
            print(f'[verdict-gate] 检查 {len(reports)} 个 verdict，失败 {len(failed)}')
        return 0 if not failed else 1

    if args.generate:
        if args.n_trials is None:
            ap.error('--generate 必须显式给 --n-trials')
        print(build_verdict(run_id=args.run_id, obj=args.obj,
                            local_state='部分完成', decision='未执行',
                            excess_dsr=args.excess_dsr,
                            n_trials=args.n_trials), end='')
        return 0

    if not args.check:
        ap.error('需 --check / --check-repo / --generate / --selfcheck')
    report = check_file(args.check)
    print(json.dumps(report, ensure_ascii=False, indent=2) if args.json else
          '\n'.join(f"[{'OK' if c['pass'] else 'FAIL'}] {c['case']}"
                    + (f" (got={c['got']})" if 'got' in c else '')
                    for c in report['checks']))
    return 0 if report['all_pass'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
