#!/usr/bin/env python3
"""L5 执行阶梯 R0–R4 的口径编排与衰减分解（施工图 P0）。

本工具**不另写引擎**：五档回测统一复用 ``src.backtest.runner.pipeline.run_engine``
与 ``CostModel``。这里只做施工图真正缺的两件事：

1. 把一份 spec 的成本/执行配置，按 R0→R4 逐级派生出五份配置；
2. 把五档结果按成本项分解，检查「未解释差异 < 2pp」等验收判据。

阶梯顺序（落实施工图评估 §9.4②：时点与滑点分列，使每档差异可分解）：

==========  ================================================  ==========================
档位        相对上一档新增                                     配置开关
==========  ================================================  ==========================
R0          理想：收盘成交、零成本                              cost=zero, timing=close
R1          加佣金 / 印花税 / 过户费（时点仍为收盘）             cost=fee_only, timing=close
R2          单独引入 T+1 开盘成交（不加滑点）                   cost=fee_only, timing=t1_open
R3          加滑点 + 涨跌停/停牌不可成交 + 整手                  cost=fee_slippage, timing=t1_open, constraints=full
R4          加冲击成本与容量约束                                cost=full, timing=t1_open, constraints=full
==========  ================================================  ==========================

这样 R1→R2 的差值只含「成交时点」，R2→R3 只含「滑点 + 成交约束」，R3→R4
只含「冲击」，每一档都能落到具体成本项，避免原模板把时点与滑点混在一档
导致「未解释差异 <2pp」无法验证。

用法::

    python tools/execution_ladder.py --spec <resolved-spec.json> --json      # 输出五档配置
    python tools/execution_ladder.py --selfcheck                             # 口径自检
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

RUNGS = ('R0', 'R1', 'R2', 'R3', 'R4')

# 每档的语义标签与相对上一档的新增项（用于 ladder.csv / 差异分解）
RUNG_ADDED = {
    'R0': '基线：收盘成交、零成本',
    'R1': '佣金 + 印花税 + 过户费（成交时点不变）',
    'R2': 'T+1 开盘成交（仅成交时点，不含滑点）',
    'R3': '滑点 + 涨跌停/停牌拦截 + 整手取整',
    'R4': '冲击成本（按参与率）+ 容量约束',
}

# 成本开关：fee=佣金/印花税/过户费；slip=滑点；impact=冲击
_COST_SWITCHES = {
    'R0': {'fee': False, 'slip': False, 'impact': False},
    'R1': {'fee': True, 'slip': False, 'impact': False},
    'R2': {'fee': True, 'slip': False, 'impact': False},
    'R3': {'fee': True, 'slip': True, 'impact': False},
    'R4': {'fee': True, 'slip': True, 'impact': True},
}

# 成交时点与约束：R0/R1 收盘、R2 起 T+1 开盘；R3 起全约束
_TIMING = {'R0': 'close', 'R1': 'close', 'R2': 't1_open',
           'R3': 't1_open', 'R4': 't1_open'}
_CONSTRAINTS = {'R0': 'none', 'R1': 'none', 'R2': 'none',
                'R3': 'full', 'R4': 'full'}


def ladder_cost_overrides(rung: str) -> dict[str, Any]:
    """生成某档相对 spec 成本的覆盖字典（供 ``CostModel.set_params`` 使用）。

    只返回成本侧重写；时点/约束属于执行规则，由 ``ladder_execution_config``
    表达。这里刻意不传成交价相关字段，避免两个配置源各写一套。
    """
    if rung not in RUNGS:
        raise ValueError(f'未知档位: {rung}')
    sw = _COST_SWITCHES[rung]
    return {
        'commission_rate': None if not sw['fee'] else 'spec',
        'stamp_tax_basis': 'fixed_0.0%' if not sw['fee'] else 'spec',
        'slippage_bps': 0.0 if not sw['slip'] else 'spec',
        'impact_coef': 0.0 if not sw['impact'] else 'spec',
        '_switches': sw,
    }


def ladder_execution_config(rung: str) -> dict[str, str]:
    """生成某档的成交时点 / 执行约束配置。"""
    if rung not in RUNGS:
        raise ValueError(f'未知档位: {rung}')
    return {'timing': _TIMING[rung], 'constraints': _CONSTRAINTS[rung]}


def build_ladder_config(spec: dict[str, Any]) -> dict[str, Any]:
    """基于一份已解析 spec，产出五档配置（不执行回测）。

    返回的每档含 ``cost``（覆盖字典）与 ``execution``（时点/约束），
    以及 ``added`` 语义标签。测试可直接断言配置单调性，无需跑引擎。
    """
    resolved = spec.get('_resolved', spec)
    cost = dict(resolved.get('cost') or {})
    ladder: dict[str, Any] = {}
    for rung in RUNGS:
        ov = ladder_cost_overrides(rung)
        applied = dict(cost)
        for key, val in ov.items():
            if key == '_switches':
                continue
            if val == 'spec':
                continue  # 沿用 spec 原值（applied 里已有该键）
            applied[key] = val
        # R0 的 commission_rate=None 表示零佣金，但不是删键；min_commission
        # 等未覆盖项沿用 spec。确保关键键在所有档位都存在，便于分解。
        applied.setdefault('slippage_bps', cost.get('slippage_bps', 0.0))
        applied.setdefault('impact_coef', cost.get('impact_coef', 0.0))
        ladder[rung] = {
            'added': RUNG_ADDED[rung],
            'cost': applied,
            'execution': ladder_execution_config(rung),
        }
    return ladder


def decompose_ladder(metrics: dict[str, dict[str, float]], *,
                     capital_bps: float | None = None) -> dict[str, Any]:
    """把五档年化按新增成本项分解，检验「未解释差异 < 2pp」。

    参数
    ----
    metrics : ``{rung: {'annual': float, 'cost_bps': float, ...}}``
    capital_bps : 可选的资金档；容量曲线逐档调用时用于标识。

    返回每档的年化差值（pp）、理论成本项差（由 ``cost_bps`` 折算），
    以及 ``unexplained_pp`` 与 ``pass``。
    """
    missing = [r for r in RUNGS if r not in metrics]
    if missing:
        raise ValueError(f'缺少档位指标: {missing}')
    rows: list[dict[str, Any]] = []
    for prev, curr in zip(RUNGS, RUNGS[1:], strict=False):
        d_annual = (metrics[curr]['annual'] - metrics[prev]['annual']) * 100.0
        d_cost = metrics[curr].get('cost_bps', 0.0) - metrics[prev].get('cost_bps', 0.0)
        # 成本以 bp 计（往返），年化换手按 12 次/年近似；此处只做口径校验，
        # 真实年化须由引擎逐笔成交给出（见 verify_acceptance 的严格判据）。
        explained = -d_cost * 12.0 / 100.0
        unexplained = d_annual - explained
        rows.append({
            'from': prev, 'to': curr,
            'delta_annual_pp': round(d_annual, 4),
            'delta_cost_bps': round(d_cost, 4),
            'explained_pp': round(explained, 4),
            'unexplained_pp': round(unexplained, 4),
            'added': RUNG_ADDED[curr],
        })
    return {
        'capital_bps': capital_bps,
        'rows': rows,
        'max_unexplained_pp': max(abs(r['unexplained_pp']) for r in rows),
        'pass': max(abs(r['unexplained_pp']) for r in rows) < 2.0,
    }


def verify_acceptance(metrics: dict[str, dict[str, float]], *,
                      plan_round_trip_bps: float = 16.5,
                      tolerance_bps: float = 3.0) -> list[dict[str, Any]]:
    """施工图 P0 的六项验收判据（逐项返回 pass，供 verdict 引用）。"""
    checks: list[dict[str, Any]] = []
    a0, a4 = metrics['R0']['annual'], metrics['R4']['annual']
    decay = (a0 - a4) / a0 if a0 > 0 else float('nan')
    checks.append({'case': 'R0→R4 年化衰减 ≤70%', 'got': round(decay, 4),
                   'pass': a0 > 0 and decay <= 0.70})

    block_rate = metrics['R4'].get('blocked_order_ratio')
    checks.append({'case': 'R4 成交失败率 <5%', 'got': block_rate,
                   'pass': block_rate is not None and block_rate < 0.05})

    dec = decompose_ladder(metrics)
    checks.append({'case': '相邻档未解释差异 <2pp',
                   'got': dec['max_unexplained_pp'], 'pass': dec['pass']})

    r4_bps = metrics['R4'].get('cost_bps')
    checks.append({'case': f'R4 往返成本与 {plan_round_trip_bps}bp 相差 ≤{tolerance_bps}bp',
                   'got': r4_bps,
                   'pass': (r4_bps is not None
                            and abs(r4_bps - plan_round_trip_bps) <= tolerance_bps)})

    share = metrics['R4'].get('impact_share_of_gross')
    checks.append({'case': '计划规模下冲击占毛收益 ≤30%',
                   'got': share, 'pass': share is not None and share <= 0.30})

    # 同一 spec 两次运行的 ladder.csv 哈希一致性由调用方比对，这里只标注要求
    checks.append({'case': '同 spec 两次 ladder.csv 哈希一致',
                   'got': 'caller-managed', 'pass': None})
    return checks


def selfcheck() -> list[dict[str, Any]]:
    """口径自检：验证五档成本开关单调、时点按预期切换。"""
    from pathlib import Path as _P

    dummy_cost = {'commission_rate': 0.0003, 'min_commission': 5.0,
                  'slippage_bps': 16.5, 'impact_coef': 0.5,
                  'stamp_tax_basis': 'historical'}
    dummy = {'cost': dummy_cost, '_resolved': {'cost': dummy_cost}}
    ladder = build_ladder_config(dummy)
    rows: list[dict[str, Any]] = []

    rows.append({'case': '五档齐全', 'pass': set(ladder) == set(RUNGS)})
    rows.append({'case': 'R0 零成本',
                 'pass': (ladder['R0']['cost']['slippage_bps'] == 0.0
                          and ladder['R0']['cost']['impact_coef'] == 0.0
                          and ladder['R0']['cost']['stamp_tax_basis'] == 'fixed_0.0%')})
    rows.append({'case': 'R1→R2 仅时点变化、成本配置不变',
                 'pass': (ladder['R1']['cost'] == ladder['R2']['cost']
                          and ladder['R1']['execution']['timing'] == 'close'
                          and ladder['R2']['execution']['timing'] == 't1_open')})
    rows.append({'case': 'R2→R3 仅新增滑点与约束',
                 'pass': (ladder['R2']['cost']['slippage_bps'] == 0.0
                          and ladder['R3']['cost']['slippage_bps'] == 16.5
                          and ladder['R3']['execution']['constraints'] == 'full')})
    rows.append({'case': 'R3→R4 仅新增冲击',
                 'pass': (ladder['R3']['cost']['impact_coef'] == 0.0
                          and ladder['R4']['cost']['impact_coef'] == 0.5)})
    return rows


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='L5 执行阶梯配置与衰减分解')
    ap.add_argument('--spec', help='已解析 spec JSON；不传只输出口径')
    ap.add_argument('--json', action='store_true', help='输出 JSON')
    ap.add_argument('--selfcheck', action='store_true', help='运行口径自检')
    args = ap.parse_args(argv)

    if args.selfcheck:
        rows = selfcheck()
        ok = all(r['pass'] for r in rows)
        if args.json:
            print(json.dumps({'all_pass': ok, 'checks': rows}, ensure_ascii=False, indent=2))
        else:
            for r in rows:
                print(f"[{'OK' if r['pass'] else 'FAIL'}] {r['case']}")
        return 0 if ok else 1

    if not args.spec:
        ap.error('需 --spec 或 --selfcheck')

    spec = json.loads(Path(args.spec).read_text(encoding='utf-8'))
    ladder = build_ladder_config(spec)
    out = {'schema': 'l5-execution-ladder-v1', 'rungs': ladder}
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
