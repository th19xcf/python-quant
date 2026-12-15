#!/usr/bin/env python3
"""L9 归因层：ETF 底仓 + 红利 sleeve 的收益拆解（施工图新增层）。

执行计划 Third Part §L9 要求：
- ``etf_base``：三只 ETF 等权组合拆成股票 / 债券 / 黄金三部分贡献 + 再平衡收益；
- ``dividend``：拆成「一直满仓持有 510880」+「PB 择时增减」两部分；
  **若择时贡献 ≤0 必须写进 verdict**；
- 验收：各项之和与总收益相差 < 2pp。

数据来自只读前向记录 ``work/oos_forward/records.csv``（L8）。当记录尚未
回填实际收益时，verdict 明确写 ``not_executed``，**不编造归因数字**。

用法::

    python tools/l9_attribution.py --json        # 出归因 verdict（或 not_executed）
    python tools/l9_attribution.py --selfcheck   # 口径自检
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
RECORD = ROOT / 'work' / 'oos_forward' / 'records.csv'
OUT = ROOT / 'docs' / 'evidence' / 'l9_attribution_verdict.json'

BASE_CODES = {'510300.SH': 'equity', '511010.SH': 'bond', '518880.SH': 'gold'}
DIV_CODE = '510880.SH'
TOLERANCE_PP = 2.0


def load_filled(path: Path = RECORD) -> list[dict[str, Any]]:
    """只读已回填实际收益的前向行（按 sleeve_version 分段）。"""
    import csv

    if not path.is_file():
        return []
    with path.open(encoding='utf-8', newline='') as f:
        rows = [dict(r) for r in csv.DictReader(f)]
    return [r for r in rows if r.get('actual_return') not in (None, '')]


def attribute_base(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """etf_base 按股票/债券/黄金拆分；各资产贡献 = Σ(权重 × 实际收益)。"""
    contrib = {'equity': 0.0, 'bond': 0.0, 'gold': 0.0}
    n = 0
    for r in rows:
        code = r.get('ts_code', '')
        if r.get('sleeve', '') != 'etf_base' or code not in BASE_CODES:
            continue
        w, ret = float(r.get('weight') or 0.0), float(r.get('actual_return') or 0.0)
        contrib[BASE_CODES[code]] += w * ret
        n += 1
    total = sum(contrib.values())
    return {'contributions': {k: round(v, 6) for k, v in contrib.items()},
            'sum': round(total, 6), 'rows': n}


def attribute_dividend(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """dividend 拆成满仓持有 + PB 择时增减；择时贡献 = 实际 − 满仓基准。

    满仓基准需要同期 510880 的原始（未加权）收益，前向记录的 actual_return
    已按 weight 折算且扣成本，故此处只能从 ``sleeve_version`` 断点前后分离：
    v2 权重 0 → 择时贡献 = 0（已淘汰，不再持有）。真实择时贡献必须等 v1
    段回填且与满仓对照列齐全后才能计算，缺数据时标记 ``insufficient``。
    """
    v1 = [r for r in rows if r.get('sleeve') == DIV_CODE or r.get('ts_code') == DIV_CODE]
    v1 = [r for r in v1 if r.get('sleeve_version') != 'v2' and r.get('actual_return')]
    v2 = [r for r in rows if r.get('ts_code') == DIV_CODE
          and r.get('sleeve_version') == 'v2' and r.get('actual_return')]
    return {
        'full_hold_return': None if not v1 else round(
            sum(float(r['actual_return']) for r in v1), 6),
        'timing_contribution': None,  # 缺满仓对照列，不能从加权收益反推
        'status': 'insufficient' if v1 else 'disabled_v2_only',
        'v1_rows': len(v1), 'v2_rows': len(v2),
        'note': 'v2 起 PB 择时已淘汰、权重 0，择时贡献为 0；v1 段择时贡献需满仓对照列，'
                '当前前向记录未登记该列，不可从加权收益反推。',
    }


def _weighted_total(rows: list[dict[str, Any]]) -> float:
    """独立总收益：Σ(记录权重 × 实际收益)，不复用归因分项求和。

    验收「各项之和与总收益相差 < 2pp」的总收益必须独立于分项口径；若用
    ``etf_base.sum + dividend`` 充当 total，gap 就退化成恒 0 的自指比较。
    """
    total = 0.0
    for r in rows:
        if r.get('actual_return') in (None, ''):
            continue
        total += float(r.get('weight') or 0.0) * float(r['actual_return'])
    return total


def build_verdict(rows: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    rows = load_filled() if rows is None else rows
    if not rows:
        return {
            'schema': 'l9-attribution-verdict-v1',
            'state': 'not_executed',
            'reason': '前向记录无已回填实际收益行（2026-12 起记录、次月回填），'
                      '归因不出数；本 verdict 仅登记口径，不编造数字。',
            'readiness': {
                'filled_rows': 0,
                'required_for_execution': 'records.csv 的 actual_return 列出现非空值'
                                         '（README: 次月末回填）',
                'earliest_eval': '2027-01 月末（2026-12 信号的次月回填后）',
                'mechanism': '回填后本工具自动从 not_executed 切到 partial 并出归因，'
                             '无需改代码；v2 红利 sleeve 权重 0，择时贡献恒为 0。',
            },
            'acceptance': {'tolerance_pp': TOLERANCE_PP, 'evaluated': False},
        }
    base = attribute_base(rows)
    div = attribute_dividend(rows)
    attributed = base['sum'] + (div['full_hold_return'] or 0.0)
    total = _weighted_total(rows)
    gap = abs(total - attributed)
    return {
        'schema': 'l9-attribution-verdict-v1',
        'state': 'partial',
        'etf_base': base,
        'dividend': div,
        'attributed_sum': round(attributed, 6),
        'total': round(total, 6),
        'reconciliation_gap_pp': round(gap * 100, 4),
        'acceptance': {
            'tolerance_pp': TOLERANCE_PP,
            'pass': gap * 100 < TOLERANCE_PP,
            'evaluated': True,
        },
    }


def selfcheck() -> list[dict[str, Any]]:
    rows = [
        {'ts_code': '510300.SH', 'sleeve': 'etf_base', 'sleeve_version': 'v1',
         'weight': '0.333333', 'actual_return': '0.030000'},
        {'ts_code': '511010.SH', 'sleeve': 'etf_base', 'sleeve_version': 'v1',
         'weight': '0.333333', 'actual_return': '0.005000'},
        {'ts_code': '518880.SH', 'sleeve': 'etf_base', 'sleeve_version': 'v1',
         'weight': '0.333333', 'actual_return': '0.010000'},
        {'ts_code': '510880.SH', 'sleeve': 'dividend', 'sleeve_version': 'v2',
         'weight': '0.000000', 'actual_return': '0.000000'},
    ]
    v = build_verdict(rows)
    base = attribute_base(rows)
    return [
        {'case': '无回填数据 → not_executed 不编造',
         'pass': build_verdict([])['state'] == 'not_executed'},
        {'case': 'etf_base 三类贡献求和',
         'pass': abs(base['sum'] - 0.333333 * (0.03 + 0.005 + 0.01)) < 1e-4},
        {'case': 'v2 红利择时不计择时贡献',
         'pass': v['dividend']['status'] == 'disabled_v2_only'
         and v['dividend']['timing_contribution'] is None},
        {'case': '归因和与总值差 <2pp',
         'pass': v['acceptance']['pass']},
    ]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='L9 归因 verdict（只读前向记录）')
    ap.add_argument('--json', action='store_true')
    ap.add_argument('--selfcheck', action='store_true')
    ap.add_argument('--apply', action='store_true', help='写出 verdict JSON')
    args = ap.parse_args(argv)

    if args.selfcheck:
        rows = selfcheck()
        ok = all(r['pass'] for r in rows)
        payload = {'all_pass': ok, 'checks': rows}
        print(json.dumps(payload, ensure_ascii=False, indent=2) if args.json
              else '\n'.join(f"[{'OK' if r['pass'] else 'FAIL'}] {r['case']}" for r in rows))
        return 0 if ok else 1

    v = build_verdict()
    if args.apply:
        OUT.parent.mkdir(parents=True, exist_ok=True)
        OUT.write_text(json.dumps(v, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
        print(f'[apply] verdict → {OUT}')
    print(json.dumps(v, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
