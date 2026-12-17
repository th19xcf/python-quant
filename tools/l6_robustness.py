#!/usr/bin/env python3
"""L6 稳健性判据：在真实净值上算超额 DSR 与 PBO/CSCV（施工图 v2 L6）。

数据源不编造：
- 候选集合 = L5 执行器的 R0–R4 五档净值（同一策略的成本变体，天然构成
  CSCV 所需的 M 条同期候选序列），由 ``execution_ladder.run_ladder`` 现跑；
- 基准 = 510300.SH 买入持有（实盘配置的对照列，spec_live_config §基准），
  从 fund parquet 前复权收盘取同期月频收益；
- DSR 用 ``benchmark_eval.excess_deflated_sharpe``（RD-5 唯一统计源），
  N 取真实试验数；PBO 用 ``pbo_cscv``（S=16）。

判据只引用 RD-11 冻结口径（``tools/l3_contract.py`` 的 ``PASS_DSR`` /
``P_EMPIRICAL_MAX`` / ``K_MIN`` / ``K_SEG_MIN``），本工具不再自带
0.95 / 0.2 阈值，也不把 PBO 当通过门槛（仅诊断）。L6 单独不能给出 pass，
经验 p / K / K_seg 由 L3 verdict 提供；``n_trials`` 缺省按族表 N_family
取值，显式传入仅作对账断言。

用法::

    python tools/l6_robustness.py --family-id <family> --json
    python tools/l6_robustness.py --family-id <family> --n-trials <N> --json  # 显式 N 仅作对账
    python tools/l6_robustness.py --family-id <family> --out <verdict.json>
    python tools/l6_robustness.py --selfcheck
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

BENCH_CODE = '510300.SH'  # 实盘配置的对照基准（仅作对照列，不参与决策）
PERIODS_PER_YEAR = 12  # 月频调仓口径（RD-1）
DEFAULT_FAMILIES = ROOT / 'config' / 'l3_families.json'


def family_n_trials(family_id: str, path: Path = DEFAULT_FAMILIES) -> int:
    """按族表取 ``N_family``：本族事件序列的最大 ``n_seq``（跨族不合并）。"""
    from tools.l3_lineage_check import _max_n_seq, load_families

    if not isinstance(family_id, str) or not family_id:
        raise ValueError('family_id 必填：--n-trials 必须与族表对账')
    events = load_families(path)
    n = _max_n_seq(events, family_id)
    if n < 1:
        raise ValueError(f'family {family_id} 未在族表 {path} 登记 preregister/verdict 事件')
    return n


def _resolve_n_trials(n_trials: int | None, family_id: str,
                      families_path: Path = DEFAULT_FAMILIES) -> int:
    """N 一律按族表统计：缺省直接取族表，显式传入仅作对账断言。"""
    expected = family_n_trials(family_id, families_path)
    if n_trials is None:
        return expected
    if not isinstance(n_trials, int) or isinstance(n_trials, bool) or n_trials < 1:
        raise ValueError(f'n_trials 必须是 >=1 的整数，实际 {n_trials!r}')
    if n_trials != expected:
        raise ValueError(
            f'n_trials={n_trials} 与族表 {family_id} 的 N_family={expected} 不一致；'
            'n_trials 必须按族表重算，不得自报')
    return expected


def _monthly_returns(equity: list[dict[str, Any]]) -> tuple[list[str], list[float]]:
    """日频净值 → 月末收益序列（按自然月最后一个净值点）。"""
    by_month: dict[str, float] = {}
    for row in equity:
        d = row['date']
        key = d.isoformat()[:7] if hasattr(d, 'isoformat') else str(d)[:7]
        by_month[key] = float(row['equity'])  # 同月后者覆盖 → 月末值
    months = sorted(by_month)
    rets = [(by_month[m] / by_month[months[i - 1]]) - 1.0
            for i, m in enumerate(months) if i > 0]
    return months[1:], rets


def _bench_monthly(code: str, months: list[str]) -> list[float]:
    """从 fund parquet 取基准前复权收盘，按策略月份对齐算月频收益。"""
    import polars as pl

    paths = sorted((ROOT / 'data' / 'local_store' / 'quotes' / 'fund'
                    ).glob(f'**/{code}.parquet'))
    if not paths:
        raise RuntimeError(f'基准行情缺失：{code}')
    df = pl.read_parquet(paths[0])
    df = df.with_columns(pl.col('date').cast(pl.Date, strict=False))
    factor = next((c for c in ('qfq_factor', 'hfq_factor') if c in df.columns), None)
    if factor:
        df = df.with_columns(
            (pl.col(c) * pl.col(factor).cast(pl.Float64, strict=False).fill_null(1.0))
            .alias(c) for c in ('close',))
    close = {d.isoformat(): float(c) for d, c in
             zip(df['date'].to_list(), df['close'].to_list(), strict=True)}
    out: list[float] = []
    prev: float | None = None
    for m in months:
        # 取该月最后一个有行情的交易日
        days = sorted(d for d in close if d.startswith(m))
        if not days:
            out.append(float('nan'))
            continue
        cur = close[days[-1]]
        out.append((cur / prev - 1.0) if prev else float('nan'))
        prev = cur
    return out


def build_report(
    ladder: dict[str, Any] | None = None,
    *,
    n_trials: int | None = None,
    family_id: str,
    families_path: Path = DEFAULT_FAMILIES,
) -> dict[str, Any]:
    """在真实五档净值与基准上算 DSR/PBO，输出 L6 verdict。

    ``n_trials`` 缺省时直接取族表（``config/l3_families.json``）中
    ``family_id`` 的 ``N_family``；显式传入只作对账断言，不一致直接拒绝，
    避免自报 N 放大 DSR（RD-11）。
    """
    from src.backtest.performance.benchmark_eval import (
        excess_deflated_sharpe,
        pbo_cscv,
    )
    from tools import l3_contract as contract
    from tools.execution_ladder import run_ladder

    n_trials = _resolve_n_trials(n_trials, family_id, families_path)

    ladder = ladder or run_ladder()
    # 用 run_engine 结果重跑一次以拿 equity_curve（run_ladder 只回指标），
    # 这里用一个精简复算：逐档重跑并收集净值，不落盘、不改产物。
    from datetime import date as _date

    from src.backtest.runner import compute, pipeline
    from src.quant.strategy_lab.switch_timing import load_legs

    period = ladder['period']
    codes = ladder['codes']
    data = load_legs(codes, _date.fromisoformat(period['start']),
                     _date.fromisoformat(period['end']))
    _, month_ends, prev_day = compute.build_calendar(data)
    days = compute.rebalance_days(month_ends, 'monthly',
                                  _date.fromisoformat(period['start']))
    schedules = pipeline.build_schedules(dict.fromkeys(days, codes), prev_day, 0.01)
    from tools.execution_ladder import BASE_COST, real_cost_for
    matrices: list[list[float]] = []
    r4_rets: list[float] = []
    months: list[str] = []
    for rung in ('R0', 'R1', 'R2', 'R3', 'R4'):
        cost = real_cost_for(rung, BASE_COST)
        if rung == 'R4':
            cost['impact_coef'] = 0.005
        spec = {'_resolved': {
            'portfolio': {'initial_capital': 1e8, 'lot_size': 100,
                          'pooled_cash': True, 'cash_buffer': 0.01,
                          'cash_annual_rate': 0.015},
            'cost': cost, 'period': period,
            'dividend_tax': {'enabled': False},
        }}
        result, _, _ = pipeline.run_engine(data, schedules, spec, None, None)
        m, rets = _monthly_returns(result.get('equity_curve') or [])
        months = m
        matrices.append(rets)
        if rung == 'R4':
            r4_rets = rets

    bench = _bench_monthly(BENCH_CODE, months)
    aligned = [(s, b) for s, b in zip(r4_rets, bench, strict=False)
               if math.isfinite(s) and math.isfinite(b)]
    strat = [s for s, _ in aligned]
    base = [b for _, b in aligned]
    dsr = excess_deflated_sharpe(strat, base, n_trials=n_trials,
                                 periods_per_year=PERIODS_PER_YEAR)
    # PBO 需要等长 M×T 矩阵；五档等长，直接转置校验。
    lengths = {len(r) for r in matrices}
    if len(lengths) == 1 and min(lengths) >= 32:
        pbo = pbo_cscv(matrices, n_blocks=16)
        pbo_state = 'executed'
    else:
        pbo = None
        pbo_state = 'insufficient'
    dsr_ok = bool(math.isfinite(dsr) and dsr >= contract.PASS_DSR)
    # L6 不产出经验 p / K / K_seg：这三项标未评估，不能以 L6 单独判 pass。
    not_evaluated = ('p_empirical', 'K', 'K_seg')
    return {
        'schema': 'l6-robustness-verdict-v2',
        'state': 'executed',
        'codes': codes, 'period': period,
        'n_trials': n_trials, 'periods_per_year': PERIODS_PER_YEAR,
        'family_id': family_id, 'n_trials_source': 'family_table',
        'benchmark': BENCH_CODE, 'aligned_months': len(aligned),
        'excess_dsr': round(float(dsr), 6) if math.isfinite(dsr) else None,
        'pbo': round(float(pbo), 6) if pbo is not None else None,
        'pbo_state': pbo_state,
        'criteria': {
            'source': 'RD-11',
            'pass_dsr': contract.PASS_DSR,
            'p_empirical_max': contract.P_EMPIRICAL_MAX,
            'k_min': contract.K_MIN,
            'k_seg_min': contract.K_SEG_MIN,
        },
        'acceptance': {
            'excess_dsr': {'threshold': contract.PASS_DSR, 'pass': dsr_ok,
                           'evaluated': True},
            'p_empirical': {'threshold': contract.P_EMPIRICAL_MAX,
                            'pass': None, 'evaluated': False},
            'K': {'threshold': contract.K_MIN, 'pass': None,
                  'evaluated': False},
            'K_seg': {'threshold': contract.K_SEG_MIN, 'pass': None,
                      'evaluated': False},
            'pbo': {'threshold': None, 'pass': None, 'evaluated': pbo is not None,
                    'role': 'diagnostic'},
        },
        'pass': False,
        'not_evaluated': list(not_evaluated),
        'note': '判据引用 RD-11 冻结口径（DSR>=0.85 + p<=0.05 + K>=30 + '
                '三段 K_seg>=30）；L6 只算超额 DSR 与 PBO，经验 p/K/K_seg 由 L3 '
                'verdict 提供，故本报告不能单独判 pass。PBO 的候选集合为 L5 五档'
                '（同一策略的成本变体），仅作成本过拟合诊断，不设通过阈值。',
    }


def selfcheck() -> list[dict[str, Any]]:
    import math as _m

    from src.backtest.performance.benchmark_eval import (
        excess_deflated_sharpe,
        pbo_cscv,
    )

    cases = {'R0': [0.01, 0.02, -0.01, 0.015] * 8,
             'R1': [0.009, 0.019, -0.011, 0.014] * 8}
    return [
        {'case': '月度收益按月末聚合',
         'pass': len(_monthly_returns([
             {'date': date(2023, 1, 2), 'equity': 100.0},
             {'date': date(2023, 1, 31), 'equity': 110.0},
             {'date': date(2023, 2, 28), 'equity': 121.0}])[1]) == 1},
        {'case': '有限 DSR 判据',
         'pass': _m.isfinite(excess_deflated_sharpe([0.01, 0.02, 0.015, 0.01],
                                                    [0.0, 0.0, 0.0, 0.0],
                                                    n_trials=1))},
        {'case': 'PBO 合成自检（两策略等长）',
         'pass': 0 <= pbo_cscv([cases['R0'], cases['R1']], n_blocks=16) <= 1},
        {'case': '缺基准对齐不出 DSR',
         'pass': _m.isnan(excess_deflated_sharpe([], [], n_trials=1))},
    ]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='L6 稳健性判据（真实净值 DSR/PBO）')
    ap.add_argument('--json', action='store_true')
    ap.add_argument('--selfcheck', action='store_true')
    ap.add_argument('--out', type=Path, help='verdict JSON 落盘路径')
    ap.add_argument('--n-trials', type=int, default=None,
                    help='可选；给出时只作与族表 N_family 的对账断言，缺省按族表取值')
    ap.add_argument('--family-id',
                    help='L3 族表 family_id；--n-trials 必须等于该族 N_family')
    ap.add_argument('--families', type=Path, default=DEFAULT_FAMILIES,
                    help='L3 族表路径（默认 config/l3_families.json）')
    args = ap.parse_args(argv)

    if args.selfcheck:
        rows = selfcheck()
        ok = all(r['pass'] for r in rows)
        print(json.dumps({'all_pass': ok, 'checks': rows}, ensure_ascii=False, indent=2)
              if args.json else
              '\n'.join(f"[{'OK' if r['pass'] else 'FAIL'}] {r['case']}" for r in rows))
        return 0 if ok else 1

    if not args.family_id:
        ap.error('出 verdict 必须显式给 --family-id（N 按族表取值）')
    report = build_report(n_trials=args.n_trials, family_id=args.family_id,
                          families_path=args.families)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n',
                            encoding='utf-8')
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
