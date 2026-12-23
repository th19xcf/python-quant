"""ep 首判修复前后对照：只读两版证据，算指标并写 comparison.json。

修复前 = work/l3_ep_cost_fix_2026-12-12/old/（2026-12-12 成本口径核查时的产物）
修复后 = docs/evidence/4eee68f6a610_2026-12-11/（L3 执行层透传 total_mv 后重算）
"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(r'E:\code\python\quant')
OLD = ROOT / 'work' / 'l3_ep_cost_fix_2026-12-12' / 'old'
NEW = ROOT / 'docs' / 'evidence' / '4eee68f6a610_2026-12-11'
OUT = ROOT / 'work' / 'l3_ep_cost_fix_2026-12-12'
BENCH = 0.058
T_TOTAL = 4114
TRADING_DAYS = 252


def load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding='utf-8'))


def metrics_from_old() -> dict:
    dd = load_json(OLD / 'drawdown.json')
    ev = load_json(OLD / 'evidence.json')
    rs = load_json(OLD / 'run_summary.json')
    cb = rs['cost_breakdown']
    cum = float(dd['cum_return'])
    annual = float(dd['annual_return'])
    bench_cum = (1.0 + BENCH) ** (T_TOTAL / TRADING_DAYS) - 1.0
    return {
        'cum': cum,
        'annual': annual,
        'mdd': float(dd['max_drawdown']),
        'sharpe': float(ev['stat']['sharpe']),
        'sharpe_annualized': float(ev['stat']['annualized_net_sharpe']),
        'dsr': float(ev['DSR']),
        'p': float(ev['p_empirical']),
        'B': int(ev['B']),
        'excess_annual_pp': (annual - BENCH) * 100.0,
        'cum_excess_ratio': (1.0 + cum) / (1.0 + bench_cum) - 1.0,
        'cost_bps_two_way': float(cb['realized_round_trip_bps']),
        'slippage_bps_two_way': float(cb['two_way']['slippage_bps']),
        'commission_bps_two_way': float(cb['two_way']['commission_bps']),
        'tax_fee_bps_two_way': float(cb['two_way']['stamp_bps'])
        + float(cb['two_way']['transfer_bps']),
        'state': rs['state'],
        'verdict': rs['verdict'],
        'turnover_annual': float(cb['annual_turnover']),
    }


def metrics_from_new() -> dict:
    dd = load_json(NEW / 'drawdown.json')
    ev = load_json(NEW / 'evidence.json')
    rs = load_json(NEW / 'run_summary.json')
    cash = ev['cash_reconciliation']
    cm = ev['cost_model']
    cum = float(dd['cum_return'])
    annual = float(dd['annual_return'])
    bench_cum = (1.0 + BENCH) ** (T_TOTAL / TRADING_DAYS) - 1.0
    slip = cm.get('realized_slippage_bps') or {}
    cost_bps = float(cash['cost_bps_two_way'])
    commission_bps = 5.0  # 0.00025 × 2 × 1e4，min_commission=0
    slippage_bps = float(slip.get('two_way') or 0.0)
    return {
        'cum': cum,
        'annual': annual,
        'mdd': float(dd['max_drawdown']),
        'sharpe': float(ev['stat']['sharpe']),
        'sharpe_annualized': float(ev['stat']['annualized_net_sharpe']),
        'dsr': float(ev['DSR']),
        'p': float(ev['p_empirical']),
        'B': int(ev['B']),
        'excess_annual_pp': (annual - BENCH) * 100.0,
        'cum_excess_ratio': (1.0 + cum) / (1.0 + bench_cum) - 1.0,
        'cost_bps_two_way': cost_bps,
        'slippage_bps_two_way': slippage_bps,
        'commission_bps_two_way': commission_bps,
        'tax_fee_bps_two_way': cost_bps - commission_bps - slippage_bps,
        'state': rs['state'],
        'verdict': rs['verdict'],
        'turnover_annual': float(ev['actual_turnover']) / (T_TOTAL / TRADING_DAYS),
        'slippage_tiering': cm.get('slippage_tiering') or {},
        'data_quality': rs.get('data_quality'),
    }


def main() -> None:
    before = metrics_from_old()
    after = metrics_from_new()
    delta = {
        'cum_pp': (after['cum'] - before['cum']) * 100.0,
        'annual_pp': (after['annual'] - before['annual']) * 100.0,
        'mdd_pp': (after['mdd'] - before['mdd']) * 100.0,
        'sharpe': after['sharpe'] - before['sharpe'],
        'sharpe_annualized': (
            after['sharpe_annualized'] - before['sharpe_annualized']),
        'dsr': after['dsr'] - before['dsr'],
        'p': after['p'] - before['p'],
        'excess_annual_pp': (
            after['excess_annual_pp'] - before['excess_annual_pp']),
        'cost_bps_two_way': (
            after['cost_bps_two_way'] - before['cost_bps_two_way']),
        'slippage_bps_two_way': (
            after['slippage_bps_two_way'] - before['slippage_bps_two_way']),
    }
    payload = {
        'benchmark_annual': BENCH,
        'T_total': T_TOTAL,
        'trading_days_per_year': TRADING_DAYS,
        'return_convention': ('累计=逐日复利净值末值-1；'
                              '年化=(1+累计)^(252/T_total)-1'),
        'before': before,
        'after': after,
        'delta': delta,
        'thresholds': {'dsr_pass': 0.85, 'p_max': 0.05},
        'threshold_crossed': bool(
            (before['dsr'] >= 0.85) != (after['dsr'] >= 0.85)
            or (before['p'] <= 0.05) != (after['p'] <= 0.05)),
    }
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / 'comparison.json').write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + '\n',
        encoding='utf-8')
    print(json.dumps({
        'before': {k: before[k] for k in (
            'cum', 'annual', 'mdd', 'sharpe_annualized', 'dsr', 'p',
            'excess_annual_pp', 'cost_bps_two_way',
            'slippage_bps_two_way', 'state', 'verdict')},
        'after': {k: after[k] for k in (
            'cum', 'annual', 'mdd', 'sharpe_annualized', 'dsr', 'p',
            'excess_annual_pp', 'cost_bps_two_way',
            'slippage_bps_two_way', 'state', 'verdict', 'slippage_tiering',
            'data_quality')},
        'delta': delta,
        'threshold_crossed': payload['threshold_crossed'],
    }, ensure_ascii=False, indent=1))


if __name__ == '__main__':
    main()
