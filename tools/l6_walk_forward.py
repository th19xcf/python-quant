#!/usr/bin/env python3
"""L6 滚动 walk-forward 诊断（只作诊断，不作去留依据）。

依据《本项目执行计划 v2》第三部分 L6：「滚动 walk-forward 只作诊断，不作去留
依据」；以及《量化分析回测策略框架（汇总）》第 6 周交付「训练 3 年 / 预测 6
个月，输出分年度超额、超额最大回撤、月度胜率」。

边界（不可越）：
- **不做参数寻优**：train 窗口只用来定义滚动起点，不用于选参或调切点
  （RD-3 固定三段、禁止全样本调参）；因此本工具不产出 pass/fail 判决，
  ``state`` 恒为 ``diagnostic_only``、``used_for_decision=false``。
- 统计检验仍只走 ``benchmark_eval``（RD-5）；本工具只算描述性指标
  （累计/年化超额、超额回撤、月度胜率），不另造 DSR/PBO。
- 数据源不编造：策略取 L5 执行器 R4 档真实净值（复用 run_engine），基准取
  510300.SH 买入持有月频收益（与 ``l6_robustness`` 同源）。

用法::

    python tools/l6_walk_forward.py --out <verdict.json>
    python tools/l6_walk_forward.py --selfcheck
"""
from __future__ import annotations

import argparse
import json
import math
import sys
from datetime import date
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

BENCH_CODE = '510300.SH'
TRAIN_MONTHS = 36
TEST_MONTHS = 6
STEP_MONTHS = 6
PERIODS_PER_YEAR = 12


def rolling_windows(n: int, train: int = TRAIN_MONTHS,
                    test: int = TEST_MONTHS,
                    step: int = STEP_MONTHS) -> list[tuple[int, int, int]]:
    """返回 ``(起点, 训练末, 测试末)`` 的半开索引；不重叠地按 step 前进。"""
    if min(n, train, test, step) <= 0 or train + test > n:
        return []
    out = []
    start = 0
    while start + train + test <= n:
        out.append((start, start + train, start + train + test))
        start += step
    return out


def window_metrics(months: list[str], strat: list[float],
                   bench: list[float]) -> dict[str, Any]:
    """单个 test 窗口的描述性指标（累计超额、年化超额、超额回撤、月度胜率）。"""
    pairs = [(s, b) for s, b in zip(strat, bench, strict=False)
             if math.isfinite(s) and math.isfinite(b)]
    if not pairs:
        return {'months': 0, 'cum_excess': None, 'annual_excess': None,
                'excess_max_drawdown': None, 'monthly_win_rate': None}
    curve: list[float] = []
    cum = 1.0
    for s, b in pairs:
        cum *= (1.0 + s) / (1.0 + b)
        curve.append(cum)
    total = curve[-1] - 1.0
    years = len(pairs) / PERIODS_PER_YEAR
    annual = (1.0 + total) ** (1.0 / years) - 1.0 if years > 0 else None
    peak = 1.0
    mdd = 0.0
    for value in [1.0, *curve]:
        peak = max(peak, value)
        mdd = min(mdd, value / peak - 1.0)
    wins = sum(1 for s, b in pairs if s > b) / len(pairs)
    return {
        'months': len(pairs),
        'first_month': months[0] if months else None,
        'last_month': months[-1] if months else None,
        'cum_excess': round(total, 6),
        'annual_excess': round(float(annual), 6) if annual is not None else None,
        'excess_max_drawdown': round(mdd, 6),
        'monthly_win_rate': round(wins, 6),
    }


def walk_forward(months: list[str], strat: list[float], bench: list[float],
                 train: int = TRAIN_MONTHS, test: int = TEST_MONTHS,
                 step: int = STEP_MONTHS) -> dict[str, Any]:
    """滚动窗口诊断报告；不含任何去留判决。"""
    windows = []
    for i, (_, tr_end, te_end) in enumerate(
            rolling_windows(len(months), train, test, step), start=1):
        metrics = window_metrics(months[tr_end:te_end],
                                 strat[tr_end:te_end], bench[tr_end:te_end])
        windows.append({'window': i, 'train_months': train,
                        'train_range': [months[tr_end - train], months[tr_end - 1]],
                        **metrics})
    # 分年度超额（全对齐样本，按自然年聚合），仅作描述性诊断。
    annual_excess: dict[str, float] = {}
    for year in sorted({m[:4] for m in months}):
        idx = [i for i, m in enumerate(months) if m[:4] == year]
        pairs = [(strat[i], bench[i]) for i in idx
                 if math.isfinite(strat[i]) and math.isfinite(bench[i])]
        if pairs:
            cum = 1.0
            for s, b in pairs:
                cum *= (1.0 + s) / (1.0 + b)
            annual_excess[year] = round(cum - 1.0, 6)
    valid = [w for w in windows if w['cum_excess'] is not None]
    return {
        'schema': 'l6-walk-forward-diagnostic-v1',
        'state': 'diagnostic_only',
        'used_for_decision': False,
        'train_months': train, 'test_months': test, 'step_months': step,
        'aligned_months': len(months),
        'window_count': len(windows),
        'windows': windows,
        'annual_excess': annual_excess,
        'summary': {
            'positive_windows': sum(1 for w in valid if w['cum_excess'] > 0),
            'mean_cum_excess': (round(sum(w['cum_excess'] for w in valid)
                                      / len(valid), 6) if valid else None),
            'worst_cum_excess': (min(w['cum_excess'] for w in valid)
                                 if valid else None),
            'mean_monthly_win_rate': (
                round(sum(w['monthly_win_rate'] for w in valid) / len(valid), 6)
                if valid else None),
        },
        'note': '滚动 walk-forward 只作诊断，不作去留依据（执行计划第三部分 L6）；'
                'train 窗口只定义滚动起点、不用于选参（RD-3）；'
                '不产出 pass/fail，统计检验仍归 benchmark_eval（RD-5）。',
    }


def real_inputs() -> tuple[list[str], list[float], list[float]]:
    """真实取数：R4 档净值月频收益 vs 510300.SH 买入持有基准月频收益。"""
    import os
    os.environ.setdefault('LOGURU_LEVEL', 'ERROR')

    from src.backtest.runner import compute, pipeline
    from src.quant.strategy_lab.switch_timing import load_legs
    from tools.execution_ladder import (
        BASE_COST,
        DEFAULT_PERIOD,
        ETF_BASE,
        real_cost_for,
    )
    from tools.l6_robustness import _bench_monthly, _monthly_returns

    period = dict(DEFAULT_PERIOD)
    codes = list(ETF_BASE)
    data = load_legs(codes, date.fromisoformat(period['start']),
                     date.fromisoformat(period['end']))
    _, month_ends, prev_day = compute.build_calendar(data)
    days = compute.rebalance_days(month_ends, 'monthly',
                                  date.fromisoformat(period['start']))
    schedules = pipeline.build_schedules(dict.fromkeys(days, codes), prev_day, 0.01)
    cost = real_cost_for('R4', BASE_COST)
    cost['impact_coef'] = 0.005  # 与 execution_ladder.run_ladder 的阶梯冲击一致
    spec = {'_resolved': {
        'portfolio': {'initial_capital': 1e8, 'lot_size': 100,
                      'pooled_cash': True, 'cash_buffer': 0.01,
                      'cash_annual_rate': 0.015},
        'cost': cost, 'period': period,
        'dividend_tax': {'enabled': False},
    }}
    result, _, _ = pipeline.run_engine(data, schedules, spec, None, None)
    months, strat = _monthly_returns(result.get('equity_curve') or [])
    bench = _bench_monthly(BENCH_CODE, months)
    return months, strat, bench


def build_report() -> dict[str, Any]:
    months, strat, bench = real_inputs()
    report = walk_forward(months, strat, bench)
    report['benchmark'] = BENCH_CODE
    report['period_months'] = [months[0], months[-1]] if months else []
    return report


def selfcheck() -> list[dict[str, Any]]:
    """离线自检：窗口切分、指标方向、诊断态不被误用为判决。"""
    months = [f'{2020 + i // 12}-{i % 12 + 1:02d}' for i in range(60)]
    flat = [0.01] * 60
    zero = [0.0] * 60
    wins = window_metrics(['2023-01', '2023-02'], [0.02, 0.03], [0.01, 0.01])
    loses = window_metrics(['2023-01', '2023-02'], [-0.02, -0.01], [0.01, 0.01])
    report = walk_forward(months, flat, zero)
    return [
        {'case': '窗口按 train+test 滚动且 step 生效',
         'pass': rolling_windows(60, 36, 6, 6)
                 == [(0, 36, 42), (6, 42, 48), (12, 48, 54), (18, 54, 60)]},
        {'case': '样本不足不出窗口',
         'pass': rolling_windows(10, 36, 6) == []},
        {'case': '正超额与月度胜率方向正确',
         'pass': wins['cum_excess'] > 0 and wins['monthly_win_rate'] == 1.0},
        {'case': '负超额与超额回撤方向正确',
         'pass': loses['cum_excess'] < 0 and loses['excess_max_drawdown'] < 0},
        {'case': '诊断态且无去留判决',
         'pass': (report['state'] == 'diagnostic_only'
                  and report['used_for_decision'] is False
                  and 'pass' not in report
                  and report['window_count'] == 4)},
        {'case': '分年度超额按自然年聚合',
         'pass': set(report['annual_excess']) == {'2020', '2021', '2022',
                                                  '2023', '2024'}},
    ]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='L6 滚动 walk-forward 诊断')
    ap.add_argument('--out', type=Path, help='诊断 verdict JSON 落盘路径')
    ap.add_argument('--selfcheck', action='store_true', help='离线逻辑自检')
    args = ap.parse_args(argv)
    if args.selfcheck:
        rows = selfcheck()
        for r in rows:
            print(f"[{'OK' if r['pass'] else 'FAIL'}] {r['case']}")
        return 0 if all(r['pass'] for r in rows) else 1
    report = build_report()
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n',
                            encoding='utf-8')
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
