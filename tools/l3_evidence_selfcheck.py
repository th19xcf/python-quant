#!/usr/bin/env python3
"""L3 判决证据自洽性自检（只读核验 + 落 calibration_check.json）。

对一份正式判决 evidence 目录重跑可从落盘证据独立复算的全部校验：
- spec_hash 由 prereg.spec 经项目专用 canonical_spec_hash 派生；
- DSR 由 evidence.stat 经 l3_deflated_sharpe_ratio 重算；
- 经验 p 按 (rank+1)/(B+1) 反推 rank，核对落盘 p 在合法档位；
- state 按 classify 的固定门槛映射复算；
- equity_curve.csv 逐日复利重算 cum/年化/MDD，与 run_summary.drawdown 对账；
- 校准门禁四行对拍表 + N=1 零基准（0.947587）逐行通过。

每项记录 pass/明细，只写 ``calibration_check.json``，不改 evidence.json /
verdict.md / run_summary.json / preregistration.json 等已冻结产物。
默认 dry-run（只打印不落盘），--apply 才写文件。

用法：
    python tools/l3_evidence_selfcheck.py --check
    python tools/l3_evidence_selfcheck.py --dir docs/evidence/4eee68f6a610_2026-12-11 --apply
    python tools/l3_evidence_selfcheck.py --apply        # 全部四份正式判决
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.backtest.performance.benchmark_eval import (  # noqa: E402
    l3_calibration_gate,
    l3_deflated_sharpe_ratio,
)
from tools.l3_contract import canonical_spec_hash  # noqa: E402
from tools.l3_judge_model import classify  # noqa: E402

#: 四份正式判决（judge_seq=1、state 由 pipeline 落盘）。
FORMAL_DIRS = (
    'a8b43d5da8fd_2026-12-04',
    'be41b07b35a5_2026-12-04',
    '495d58a5c8ab_2026-12-11',
    '4eee68f6a610_2026-12-11',
)
EPS = 1e-9
TOL = 0.005  # 校准门禁容差（与标准 §2.1 一致）
CHECK_NAME = 'calibration_check.json'


def _load(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding='utf-8'))


def _verdict_first_line(path: Path) -> dict[str, str]:
    parts = path.read_text(encoding='utf-8').splitlines()[0].split()
    out: dict[str, str] = {}
    for tok in parts:
        if '=' in tok:
            k, v = tok.split('=', 1)
            out[k] = v
    return out


def _item(case: str, ok: bool, **detail: Any) -> dict[str, Any]:
    return {'case': case, 'pass': bool(ok), **detail}


def _check_spec_hash(pre: dict, ev: dict, vline: dict) -> dict[str, Any]:
    calc = canonical_spec_hash(pre.get('spec', {}))
    landed = pre.get('spec_hash')
    ev_h = ev.get('spec_hash')
    v_h = vline.get('spec_hash')
    ok = calc == landed == ev_h == v_h
    return _item('spec_hash', ok, recomputed=calc, prereg=landed,
                 evidence=ev_h, verdict=v_h,
                 lineage_prefix=calc[:12] == vline.get('lineage_id'))


def _check_dsr(ev: dict, rs: dict, vline: dict) -> dict[str, Any]:
    s = ev.get('stat') or {}
    try:
        recomputed = l3_deflated_sharpe_ratio(
            s['sharpe'], s['skew'], s['kurtosis'], s['n_windows'],
            ev['n_trials'], ev['h'] / ev['T_eff'])
    except (KeyError, TypeError, ZeroDivisionError) as exc:
        return _item('dsr_recompute', False, error=str(exc))
    landed = ev['DSR']
    ok = (abs(recomputed - landed) < EPS
          and abs(rs['DSR'] - landed) < EPS
          and abs(float(vline['DSR']) - landed) < 1e-6)
    return _item('dsr_recompute', ok, recomputed=recomputed, evidence=landed,
                 run_summary=rs['DSR'], verdict=float(vline['DSR']))


def _check_p(ev: dict, rs: dict) -> dict[str, Any]:
    p = ev.get('p_empirical')
    bf = ev.get('B_final')
    stage = ev.get('p_stage') or {}
    detail: dict[str, Any] = {
        'p_empirical': p, 'B': ev.get('B'), 'B_final': bf,
        'p_first': stage.get('p_first'), 'expanded': stage.get('expanded'),
        'p_expand_blocked': stage.get('p_expand_blocked'),
        'method': (ev.get('null_distribution') or {}).get('method'),
    }
    if p is None:
        # 样本不足时契约允许 NA：须置 sample_limited，不得用常数补齐。
        ok = bool(ev.get('sample_limited')) and rs.get('p_empirical') is None
        detail['note'] = 'p=NA（样本不足，需 sample_limited=true）'
        return _item('empirical_p', ok, **detail)
    ok = (bf is not None and bf > 0
          and abs(p * (bf + 1) - round(p * (bf + 1))) < 1e-6
          and abs(rs['p_empirical'] - p) < 1e-12)
    detail['implied_rank'] = round(p * (bf + 1)) if bf else None
    return _item('empirical_p', ok, **detail)


def _check_state(ev: dict, rs: dict, vline: dict) -> dict[str, Any]:
    expected = classify(ev.get('DSR'), ev.get('p_empirical'))
    ok = expected == ev.get('state') == rs.get('state') == vline.get('state')
    return _item('state_gate', ok, expected=expected, evidence=ev.get('state'),
                 run_summary=rs.get('state'), verdict=vline.get('state'),
                 verdict_word=ev.get('verdict'), veto=ev.get('veto'))


def _check_drawdown(root: Path, rs: dict) -> dict[str, Any]:
    dd = rs.get('drawdown')
    if not dd:
        return _item('equity_drawdown', True, note='无 drawdown 块（早期判决，跳过）')
    curve = dd.get('equity_curve')
    curve_path = Path(curve) if curve else None
    if curve_path is not None and not curve_path.is_absolute():
        # 证据按仓库相对路径记录（见 l3_pipeline._repo_relative），换机器仍可定位。
        curve_path = ROOT / curve_path
    if curve_path is None or not curve_path.is_file():
        return _item('equity_drawdown', False, note='equity_curve 缺失')
    with open(curve_path, encoding='utf-8', newline='') as fh:
        rows = list(csv.DictReader(fh))
    col = 'nav' if rows and 'nav' in rows[0] else ('equity' if rows and 'equity' in rows[0] else None)
    if col is None:
        return _item('equity_drawdown', False, note=f'净值列未知：{list(rows[0]) if rows else []}')
    nav = [float(r[col]) for r in rows]
    cum = nav[-1] - 1.0
    ann = (1.0 + cum) ** (252.0 / dd['T_total']) - 1.0
    peak, mdd = nav[0], 0.0
    for v in nav:
        peak = max(peak, v)
        mdd = min(mdd, v / peak - 1.0)
    ok = (len(nav) == dd['n_days']
          and abs(cum - dd['cum_return']) < 1e-9
          and abs(ann - dd['annual_return']) < 1e-9
          and abs(mdd - dd['max_drawdown']) < 1e-9)
    return _item('equity_drawdown', ok, rows=len(nav), reported_rows=dd['n_days'],
                 cum=cum, reported_cum=dd['cum_return'],
                 annual=ann, reported_annual=dd['annual_return'],
                 mdd=mdd, reported_mdd=dd['max_drawdown'])


def _check_calibration() -> dict[str, Any]:
    rows = l3_calibration_gate()
    ok = all(r['pass'] for r in rows)
    return _item('calibration_gate', ok, rows=rows, tolerance=TOL)


def _check_crosscheck(ev: dict) -> dict[str, Any]:
    """crosscheck 是契约可选字段、属 L6 工具验收；not_run 只提示不判失败。"""
    cc = ev.get('crosscheck') or {}
    status = cc.get('status', 'absent')
    return _item('crosscheck_status', True, status=status,
                 note='L3 契约可选字段，not_run 属预期（对拍属 L6 工具验收）')


def check_dir(d: Path) -> dict[str, Any]:
    """核验单个 evidence 目录，返回可直接落盘的 JSON 对象。"""
    ev = _load(d / 'evidence.json')
    rs = _load(d / 'run_summary.json')
    pre = _load(d / 'preregistration.json')
    vline = _verdict_first_line(d / 'verdict.md')

    items = [
        _check_spec_hash(pre, ev, vline),
        _check_dsr(ev, rs, vline),
        _check_p(ev, rs),
        _check_state(ev, rs, vline),
        _check_drawdown(d, rs),
        _check_calibration(),
        _check_crosscheck(ev),
    ]
    failed = [it['case'] for it in items if not it['pass']]
    try:
        display_dir = str(d.relative_to(ROOT)).replace('\\', '/')
    except ValueError:  # 测试用临时目录，不在仓库内
        display_dir = str(d).replace('\\', '/')
    return {
        'schema': 'l3-calibration-check-v1',
        'generated_at': datetime.now(UTC).isoformat(timespec='seconds'),
        'evidence_dir': display_dir,
        'lineage_id': vline.get('lineage_id'),
        'family_id': vline.get('family_id'),
        'judge_seq': vline.get('judge_seq'),
        'state': vline.get('state'),
        'all_pass': not failed,
        'failed': failed,
        'checks': items,
        'note': '逐案证据自洽性复核；不修改已冻结的 evidence.json/verdict.md/'
                'run_summary.json/preregistration.json。',
    }


def _print_report(report: dict[str, Any]) -> None:
    tag = 'PASS' if report['all_pass'] else 'FAIL'
    print(f"[{tag}] {report['evidence_dir']} "
          f"lineage={report['lineage_id']} state={report['state']}")
    if report['failed']:
        print('  失败项：' + ', '.join(report['failed']))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='L3 判决证据自洽性自检（只读核验）')
    ap.add_argument('--dir', action='append', default=[],
                    help='单个 evidence 目录（相对仓库根或绝对），可重复；'
                         '不给则跑四份正式判决')
    ap.add_argument('--check', action='store_true',
                    help='只打印核验结果，不落盘（默认）')
    ap.add_argument('--apply', action='store_true',
                    help='写 calibration_check.json 到各 evidence 目录')
    args = ap.parse_args(argv)

    if args.apply and args.check:
        ap.error('--check 与 --apply 互斥')

    dirs = ([Path(p) if Path(p).is_absolute() else ROOT / p for p in args.dir]
            if args.dir else [ROOT / 'docs' / 'evidence' / d for d in FORMAL_DIRS])
    reports: list[tuple[Path, dict[str, Any]]] = []
    bad = 0
    for d in dirs:
        if not d.is_dir():
            print(f'[ERROR] 目录不存在：{d}', file=sys.stderr)
            bad += 1
            continue
        try:
            report = check_dir(d)
        except (OSError, ValueError, KeyError) as exc:
            print(f'[ERROR] {d.name}: {exc}', file=sys.stderr)
            bad += 1
            continue
        _print_report(report)
        reports.append((d, report))
        if args.apply and report['all_pass']:
            out = d / CHECK_NAME
            out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n',
                           encoding='utf-8')
            print(f'  已落证：{out.relative_to(ROOT)}')
        bad += 0 if report['all_pass'] else 1

    print(f'\n合计 {len(reports)} 份；失败 {bad} 份。'
          f'{"（dry-run，未落盘）" if not args.apply else "（已落证）"}')
    return 1 if bad else 0


if __name__ == '__main__':
    raise SystemExit(main())
