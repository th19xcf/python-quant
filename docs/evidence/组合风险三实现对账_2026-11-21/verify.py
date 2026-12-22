"""组合风险三实现对账（只读）：src.risk 规则 vs portfolio_risk_state 纯计算 vs 本地装配口径。

不修改任何实现，只 import 既有函数并喂入同一份输入。
产物：result.json（本脚本）+ 对比表写入报告。
"""
from __future__ import annotations

import json
import sys
from datetime import date
from pathlib import Path

import polars as pl

from src.backtest.performance.performance_analyzer import PerformanceAnalyzer
from src.quant.analysis.portfolio_risk_state import (
    check_constraints,
    drawdown_factor,
    drawdown_from_peak,
    evaluate_position,
    realized_volatility,
    vol_scale,
)
from src.risk import (
    MaxDrawdownCircuit,
    MaxPositionWeight,
    Order,
    Portfolio,
)

ROOT = Path(__file__).resolve().parents[2]
OUT = Path(__file__).resolve().parent / 'result.json'
IDX = ROOT / 'data/local_store/quotes/index/sh/000300.SH.parquet'


def load_index() -> tuple[list[str], list[float]]:
    f = pl.read_parquet(IDX, columns=['date', 'close']).drop_nulls('close').sort('date')
    return f['date'].to_list(), f['close'].to_list()


def src_dd(closes: list[float], window: int) -> float | None:
    """src.risk 口径：正数回撤 = (peak-current)/peak。"""
    pf = Portfolio(equity_curve=[{'date': f'd{i:05d}', 'equity': c}
                                for i, c in enumerate(closes)])
    return pf.current_drawdown(window)


def ui_dd(closes: list[float], window: int) -> float | None:
    """portfolio_risk_state 口径：负数回撤 = current/peak-1。"""
    return drawdown_from_peak(closes, window)


def window_max_dd(closes: list[float], window: int) -> float:
    seq = closes[-window:]
    peak = seq[0]
    worst = 0.0
    for v in seq:
        peak = max(peak, v)
        worst = max(worst, 1 - v / peak)
    return worst


def gate_weight(post_weight: float, limit: float):
    """构造「某票买入后权重 = post_weight」的组合，跑 MaxPositionWeight。"""
    total = 1_000_000.0
    held = post_weight * total
    pf = Portfolio(
        positions={'000001.SZ': 100},
        last_prices={'000001.SZ': held / 100},
        cash=total - held,
    )
    # 买入 1 元，买入后权重 ≈ post_weight
    order = Order(ts_code='000001.SZ', side='buy', qty=1, price=1.0)
    return MaxPositionWeight(limit).check(order, pf)


def main() -> None:
    dates, closes = load_index()
    res: dict = {'index': {'rows': len(closes), 'last_date': dates[-1],
                           'last_close': closes[-1]}}

    # ---- T1 同一份 000300.SH 收盘序列，两套回撤口径 ----
    res['t1_real_index'] = {
        'src_dd_252': src_dd(closes, 252),
        'ui_dd_250': ui_dd(closes, 250),
        'src_dd_250': src_dd(closes, 250),
        'ui_dd_252': ui_dd(closes, 252),
        'full_sample_max_dd': PerformanceAnalyzer()._calculate_max_drawdown(closes) / 100,
        'window252_max_dd': window_max_dd(closes, 252),
        'window250_max_dd': window_max_dd(closes, 250),
        'realized_vol_20': realized_volatility(closes),
        'vol_scale': vol_scale(realized_volatility(closes)),
    }

    # ---- T2 最小复现：252 vs 250 窗口跨掉旧高点 ----
    synth = [200.0, 150.0] + [100.0 - i * 0.04 for i in range(251)]
    res['t2_window'] = {
        'len': len(synth),
        'src_dd_252': src_dd(synth, 252),
        'ui_dd_250': ui_dd(synth, 250),
    }

    # ---- T3 同一组合净值序列：熔断判定 vs 回撤系数 ----
    # 用真实指数序列尾部构造「组合净值 = 指数路径」的等价输入
    dd_cases = {}
    for label, curve in (
        ('real_index', closes),
        ('synthetic_dd12', [100.0] * 200 + [100.0 - i * 0.6 for i in range(20)]),
        ('synthetic_dd16', [100.0] * 200 + [100.0 - i * 0.8 for i in range(20)]),
    ):
        s = src_dd(curve, 252)
        u = ui_dd(curve, 250)
        pf = Portfolio(equity_curve=[{'date': f'd{i:05d}', 'equity': c}
                                    for i, c in enumerate(curve)],
                       cash=1.0)
        circuit = MaxDrawdownCircuit(0.15, 252).check(
            Order(ts_code='000001.SZ', side='buy', qty=1, price=1.0), pf)
        dd_cases[label] = {
            'src_dd_252': s,
            'ui_dd_250': u,
            'circuit_15_rejects_buy': not circuit.passed,
            'circuit_reason': circuit.reason,
            'ui_drawdown_factor': drawdown_factor(u),
            'target_from_60pct_tier': evaluate_position(0.2, '偏多', None, u).target_position,
        }
    res['t3_circuit'] = dd_cases

    # ---- T4 仓位越界：同一份「买入后权重」，两套阈值 ----
    w_cases = {}
    for label, w in (('9.0%', 0.09), ('9.5%', 0.095), ('10.5%', 0.105), ('33.3%', 0.333)):
        gate10 = gate_weight(w, 0.10)
        gate_relaxed = gate_weight(w, 1.0 / 3 + 0.01)  # 3 只组合放宽后的上限
        ui = check_constraints({'000001.SZ': w}, {'000001.SZ': '银行'},
                               None, asof='2026-11-16', source='synthetic')
        name_item = [i for i in ui.items if i.name == '单标的权重'][0]
        w_cases[label] = {
            'gate_10pct_passed': gate10.passed,
            'gate_34_33pct_passed': gate_relaxed.passed,
            'ui_8pct_passed': name_item.passed,
            'ui_detail': name_item.detail,
        }
    res['t4_weight'] = w_cases

    # ---- T5 真实目标持仓在 UI 约束下的判定 ----
    hold = pl.read_csv(ROOT / 'reports/target_holdings/目标持仓_2026-11-16.csv',
                       infer_schema_length=0)
    weights = {str(c): float(w) for c, w in zip(hold['代码'].to_list(),
                                                hold['目标权重'].to_list(), strict=False)
               if c and w not in (None, '')}
    pit = ROOT / 'data/local_store/meta/industry_pit/industry_pit_sw.parquet'
    industry_of: dict[str, str] = {}
    if pit.is_file():
        day = date(2026, 11, 16)
        frame = (
            pl.read_parquet(pit, columns=['ts_code', 'industry_l1_name', 'in_date', 'out_date'])
            .filter(pl.col('ts_code').is_in(list(weights)))
            .filter(pl.col('in_date') <= day)
            .filter(pl.col('out_date').is_null() | (pl.col('out_date') > day))
            .filter(pl.col('industry_l1_name').is_not_null())
            .unique(subset=['ts_code'], keep='last')
        )
        industry_of = dict(zip(frame['ts_code'].to_list(),
                               frame['industry_l1_name'].to_list(), strict=False))
    report = check_constraints(weights, industry_of, None, asof='2026-11-16',
                               source='target_holdings')
    res['t5_real_holdings'] = {
        'n': len(weights), 'sum': sum(weights.values()),
        'max_weight': max(weights.values()),
        'items': [{'name': i.name, 'actual': i.actual, 'passed': i.passed,
                   'detail': i.detail} for i in report.items],
        'industry_covered': len(industry_of),
    }

    # ---- T6 3 只真实股票等权组合 vs 指数代理：回撤分叉 ----
    codes = ['000001.SZ', '000002.SZ', '000006.SZ']
    frames = []
    for code in codes:
        p = ROOT / 'data/local_store/quotes/stock' / ('sz' if code.endswith('SZ') else 'sh') / f'{code}.parquet'
        f = pl.read_parquet(p, columns=['date', 'close']).drop_nulls('close')
        frames.append(f.rename({'close': code}))
    joined = frames[0]
    for f in frames[1:]:
        joined = joined.join(f, on='date', how='inner')
    joined = joined.sort('date').tail(300)
    nav = [(joined[codes[0]][i] / joined[codes[0]][0]
            + joined[codes[1]][i] / joined[codes[1]][0]
            + joined[codes[2]][i] / joined[codes[2]][0]) / 3
           for i in range(joined.height)]
    idx_tail = [c for d, c in zip(dates, closes, strict=False) if d >= joined['date'][0]]
    res['t6_portfolio_vs_index'] = {
        'span': [joined['date'][0], joined['date'][-1]],
        'src_dd_on_portfolio_nav_252': src_dd(nav, 252),
        'ui_dd_on_portfolio_nav_250': ui_dd(nav, 250),
        'src_dd_on_index_252': src_dd(idx_tail, 252),
        'ui_dd_on_index_250': ui_dd(idx_tail, 250),
        'portfolio_window_max_dd_250': window_max_dd(nav, 250),
        'index_window_max_dd_250': window_max_dd(idx_tail, 250),
    }

    # ---- T7 单票组合净值回撤 vs UI 代用的指数回撤：真实分叉样例 ----
    scan = {}
    for code in ('000001.SZ', '000002.SZ', '600036.SH', '601398.SH', '600519.SH', '300750.SZ'):
        p = (ROOT / 'data/local_store/quotes/stock'
             / ('sz' if code.endswith('SZ') else 'sh') / f'{code}.parquet')
        if not p.is_file():
            continue
        f = pl.read_parquet(p, columns=['date', 'close']).drop_nulls('close').sort('date')
        nav = [c / f['close'][0] for c in f['close'].to_list()][-252:]
        idx_map = dict(zip(dates, closes, strict=False))
        window_dates = f['date'].to_list()[-252:]
        idx_tail = [idx_map[d] for d in window_dates if d in idx_map]
        scan[code] = {
            'own_dd_252': src_dd(nav, 252),
            'index_dd_250': ui_dd(idx_tail, 250),
            'circuit_on_own_nav': not MaxDrawdownCircuit(0.15, 252).check(
                Order(ts_code=code, side='buy', qty=1, price=1.0),
                Portfolio(equity_curve=[{'date': f'd{i:05d}', 'equity': v}
                                        for i, v in enumerate(nav)])).passed,
            'ui_factor_from_index_dd': drawdown_factor(ui_dd(idx_tail, 250)),
        }
    res['t7_single_nav_vs_index'] = scan

    OUT.write_text(json.dumps(res, ensure_ascii=False, indent=2, default=str),
                   encoding='utf-8')
    sys.stdout.write(json.dumps(res, ensure_ascii=False, indent=2, default=str) + '\n')


if __name__ == '__main__':
    main()
