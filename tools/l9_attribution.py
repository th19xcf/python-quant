#!/usr/bin/env python3
"""L9 归因层：ETF 底仓 + 红利 sleeve 的收益拆解（施工图新增层）。

执行计划 Third Part §L9 要求：
- ``etf_base``：三只 ETF 等权组合拆成股票 / 债券 / 黄金三部分贡献 + 再平衡收益；
- ``dividend``：拆成「一直满仓持有 510880」+「PB 择时增减」两部分；
  **若择时贡献 ≤0 必须写进 verdict**；
- 验收：各项之和与**独立的**组合总收益相差 < 2pp；前向记录尚未登记组合级
  总收益列（``portfolio_return`` / ``total_return``）时，总收益只能退回
  ``Σ(权重×实际收益)``，verdict 明确标注 ``not_independently_verifiable``，
  不把自洽检查当成验收通过。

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


def _total_return(rows: list[dict[str, Any]]) -> tuple[float, str, bool]:
    """组合总收益：优先取记录里的组合级收益列，缺列时退回加权求和并标非独立。

    验收「各项之和与总收益相差 < 2pp」只有在总收益来自独立列（组合级
    ``portfolio_return`` / ``total_return``）时才成立；退回 ``Σ(权重×实际收益)``
    时两侧同源于 ``actual_return``，系统性偏差会互相抵消，只能算自洽检查。
    """
    for column in ('portfolio_return', 'total_return'):
        by_key: dict[str, float] = {}
        for index, row in enumerate(rows):
            value = row.get(column)
            if value in (None, ''):
                continue
            by_key[str(row.get('date') or index)] = float(value)
        if by_key:
            return sum(by_key.values()), f'records.{column}', True
    total = 0.0
    for r in rows:
        if r.get('actual_return') in (None, ''):
            continue
        total += float(r.get('weight') or 0.0) * float(r['actual_return'])
    return total, 'sum(weight*actual_return)', False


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
    total, total_source, independent = _total_return(rows)
    gap = abs(total - attributed)
    within = gap * 100 < TOLERANCE_PP
    return {
        'schema': 'l9-attribution-verdict-v1',
        'state': 'partial',
        'etf_base': base,
        'dividend': div,
        'attributed_sum': round(attributed, 6),
        'total': round(total, 6),
        'total_source': total_source,
        'self_verifiable': independent,
        'reconciliation_gap_pp': round(gap * 100, 4),
        'acceptance': {
            'tolerance_pp': TOLERANCE_PP,
            'pass': within if independent else None,
            'evaluated': independent,
            'status': (('pass' if within else 'fail') if independent
                       else 'not_independently_verifiable'),
            'benchmark_source': total_source,
            'note': ('总收益来自组合级独立列，gap<2pp 方可判验收通过'
                     if independent else
                     '总收益退回 Σ(权重×实际收益)，与分项同源于 actual_return，'
                     '只能证明自洽、不能证明归因正确；需组合级 portfolio_return '
                     '列才能判验收'),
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
    independent_rows = [*rows,
                        {'date': '2026-10-30', 'portfolio_return': '0.014999985'}]
    vi = build_verdict(independent_rows)
    return [
        {'case': '无回填数据 → not_executed 不编造',
         'pass': build_verdict([])['state'] == 'not_executed'},
        {'case': 'etf_base 三类贡献求和',
         'pass': abs(base['sum'] - 0.333333 * (0.03 + 0.005 + 0.01)) < 1e-4},
        {'case': 'v2 红利择时不计择时贡献',
         'pass': v['dividend']['status'] == 'disabled_v2_only'
         and v['dividend']['timing_contribution'] is None},
        {'case': '缺独立总收益列 → 只算自洽、不判验收通过',
         'pass': v['self_verifiable'] is False
         and v['acceptance']['pass'] is None
         and v['acceptance']['status'] == 'not_independently_verifiable'},
        {'case': '有组合级总收益列才判 <2pp',
         'pass': vi['self_verifiable'] is True
         and vi['acceptance']['pass'] is True
         and vi['reconciliation_gap_pp'] < TOLERANCE_PP},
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
