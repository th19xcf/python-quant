#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/dataset_health_check.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""L2 基准校准：用引擎复现登记的全 A 等权基准（5.80%）。

口径（施工图第 0 节 / docs/数据资产主文档.md 第 11 条，登记值 5.80%）：
- 股票池：本地列存全部 A 股；「含退市」变体把 stock_basic 中 status != 'L' 的
  退市股（237 只）补回，其余管线完全一致；
- 权重：等权；调仓：月频（月末收盘发信号，T+1 开盘成交）；
- 成本：0.13% 往返 = 佣金 1.5bp/边 + 卖出印花税 5bp + 余额按双边滑点；
- 区间：2015-01-30 ~ 2026-10-30（回测预热 2013-06-01）；
- 可交易性：沿用已发布基准的口径（月频在册 ≥60 个交易日、非 ST）。

不改引擎、不改成本默认值、不改基准定义：本脚本只做数据装载与
「月末 → 等权目标权重」的接线，撮合/成本/权益估值全部走
``PortfolioBacktestEngine``。

用法::

    .venv\\Scripts\\python.exe tools/l2_benchmark_calibration.py
"""
from __future__ import annotations

import argparse
import bisect
import json
import sys
import time
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

import numpy as np
import polars as pl
from loguru import logger

ROOT = Path(__file__).resolve().parents[1]
for _p in (ROOT, ROOT / 'tools'):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import baseline_pv_val_equal_weight as base
import cross_section_score as css
import factor_lowvol_quantile as f
import factor_lowvol_variants as v
from src.backtest.engine.input_contract import BAR_CONTRACT
from src.backtest.engine.portfolio_backtest_engine import PortfolioBacktestEngine
from src.usecases.run_backtest import _load_local_dividends, _load_st_status
from src.risk import NoSuspendedTrade, PriceLimitTradable, RiskEngine

OUT = ROOT / 'work' / 'l2_benchmark_20261130'
WARMUP_START = '2013-06-01'
START = date(2015, 1, 30)
END = date(2026, 10, 30)
MIN_BARS = 60
COST_BPS = 13.0
INITIAL_CAPITAL = 1e9
CASH_BUFFER = 0.01
REGISTERED_ANNUAL = 0.0580


def load_universe(with_delisted: bool) -> Tuple[Dict[str, pl.DataFrame], Dict[str, Any]]:
    """装载全 A 行情；含退市变体绕过 DataFetcher 的退市剔除（不改引擎）。"""
    import src.data.managers.data_fetcher as dfmod

    orig = dfmod._delisted_codes
    if with_delisted:
        dfmod._delisted_codes = lambda codes: []
    try:
        data = base.load_universe(WARMUP_START, END.isoformat())
    finally:
        dfmod._delisted_codes = orig
    data, violations = base.drop_contract_violations(data)
    sb = pl.read_parquet(ROOT / 'data/local_store/meta/stock_basic.parquet',
                         columns=['ts_code', 'status'])
    delisted = set(sb.filter(pl.col('status').is_not_null()
                             & (pl.col('status') != 'L'))['ts_code'].to_list())
    files = {Path(p).stem for p in
             (ROOT / 'data/local_store/quotes/stock').rglob('*.parquet')}
    diag = {
        'with_delisted': with_delisted,
        'codes_loaded': len(data),
        'delisted_in_basic': len(delisted),
        'delisted_with_local_quote': sum(c in files for c in delisted),
        'delisted_loaded': sum(c in data for c in delisted),
        'contract_violations': len(violations),
        'contract_violation_codes': [x['code'] for x in violations[:20]],
    }
    return data, diag


def build_path(data: Dict[str, pl.DataFrame], months: List[date]
               ) -> Dict[date, List[str]]:
    """月末在册且上市 ≥MIN_BARS、非 ST 的全部标的等权（与已发布基准同口径）。"""
    quoted = v.quoted_sets(data, months)
    _, bars = css.load_momentum(data, months)
    st_sets = css.load_st_sets(months)
    path: Dict[date, List[str]] = {}
    for m in months:
        path[m] = sorted(c for c in quoted[m]
                         if bars[m].get(c, 0) >= MIN_BARS and c not in st_sets[m])
    return path


def build_schedules(path: Dict[date, List[str]], prev_day: Dict[date, date],
                    cash_buffer: float = CASH_BUFFER
                    ) -> Dict[str, Dict[date, Tuple[str, float]]]:
    """月末成分 → 两腿信号（月末买 / 前一交易日卖），按代码有序遍历。

    与 ``factor_lowvol_variants.schedules_from_path`` 语义一致，唯一差异是
    遍历顺序固定为 sorted：后者按 set 迭代，跨进程（PYTHONHASHSEED）顺序会漂移，
    引擎按 data 字典顺序撮合，整手取整与现金截断会跟着漂移（实测两次运行
    年化差 0.014pp / 成交差 147 笔）。此处固定顺序后结果可复现。
    """
    schedules: Dict[str, Dict[date, Tuple[str, float]]] = {}
    prev: Set[str] = set()
    for m in sorted(path):
        cur = set(path[m])
        if not cur:
            prev = cur
            continue
        w = (1.0 - cash_buffer) / len(cur)
        sell_day = prev_day.get(m)
        for code in sorted(cur):
            sig = schedules.setdefault(code, {})
            if sell_day is not None:
                sig[sell_day] = ('sell', w)
            sig[m] = ('buy', w)
        for code in sorted(prev - cur):
            if sell_day is not None:
                schedules.setdefault(code, {})[sell_day] = ('sell', 0.0)
        prev = cur
    return schedules


def run_variant(data: Dict[str, pl.DataFrame], path: Dict[date, List[str]],
                prev_day: Dict[date, date], dividends: Any, st_status: Any,
                cost_bps: float) -> Tuple[Dict[str, Any], List[Tuple[date, float]], List[Dict[str, Any]]]:
    schedules = build_schedules(path, prev_day)
    used = {code: data[code] for code in schedules if code in data}
    strategies = {code: base.MonthlyTargetWeightStrategy(sig)
                  for code, sig in schedules.items() if code in used and sig}
    used = {code: df for code, df in used.items() if code in strategies}
    engine = PortfolioBacktestEngine(used)
    engine.input_contract = BAR_CONTRACT
    engine.price_basis = 'auto'
    engine.risk_engine = RiskEngine([PriceLimitTradable(), NoSuspendedTrade()])
    engine.risk_gate_policy = 'adv_gate'
    engine.set_strategies(strategies)
    engine.set_cost_model(css.RoundTrip13bp(cost_bps))
    t0 = time.perf_counter()
    result = engine.run_backtest(initial_capital=INITIAL_CAPITAL, lot_size=100,
                                 industry_map={}, st_status=st_status,
                                 dividends=dividends, pooled_cash=True)
    elapsed = time.perf_counter() - t0
    curve = f.curve_of(result)
    trades = result.get('trades') or []
    logger.info('引擎完成：{} 秒，净值 {} 点，成交 {} 笔', round(elapsed, 1),
                len(curve), len(trades))
    return result, curve, trades


def metrics(curve: List[Tuple[date, float]], trades: List[Dict[str, Any]],
            months: List[date], calendar: List[date]) -> Dict[str, Any]:
    rows = [(d, e) for d, e in curve if START <= d <= END]
    if len(rows) < 2:
        raise RuntimeError('净值曲线为空')
    (d0, e0), (d1, e1) = rows[0], rows[-1]
    years = (d1 - d0).days / 365.25
    annual = (e1 / e0) ** (1.0 / years) - 1.0
    peak, mdd = e0, 0.0
    for _, eq in rows:
        peak = max(peak, eq)
        mdd = min(mdd, eq / peak - 1.0)
    buy_days = {base.to_date(t['date']) for t in trades
                if t.get('signal') == 'buy' and t.get('date') is not None}
    # 调仓事件数：月末信号 → T+1 成交日；成交日落在区间内才算一次区间内调仓。
    # 不能按 buy 成交日去重计数：涨停/停牌会把同一笔调仓顺延到后续交易日重试。
    rebalances = 0
    for m in months:
        i = bisect.bisect_right(calendar, m)
        nxt = calendar[i] if i < len(calendar) else None
        if nxt is not None and START <= nxt <= END:
            rebalances += 1
    sel = [t for t in trades
           if t.get('date') is not None and START <= base.to_date(t['date']) <= END]
    buy_notional = sum(float(t['price']) * float(t['shares'])
                       for t in sel if t.get('signal') == 'buy')
    sell_notional = sum(float(t['price']) * float(t['shares'])
                        for t in sel if t.get('signal') == 'sell')
    notional = buy_notional + sell_notional
    cost_total = sum(float(t.get('cost') or 0.0) for t in sel)
    avg_equity = sum(e for _, e in rows) / len(rows)
    return {
        'start': d0.isoformat(), 'end': d1.isoformat(),
        'years': round(years, 4),
        'annual': round(annual, 6),
        'max_drawdown': round(mdd, 6),
        'initial_equity': round(e0, 2), 'final_equity': round(e1, 2),
        'signal_months': len(months),
        'rebalances_executed': rebalances,
        'rebalances_expected': round(years * 12, 2),
        'buy_execution_days': len({d for d in buy_days if START <= d <= END}),
        'trades': len(trades),
        'buy_notional': round(buy_notional, 2),
        'sell_notional': round(sell_notional, 2),
        'cost_total': round(cost_total, 2),
        'cost_bps_of_notional': round(cost_total / notional * 1e4, 3) if notional else None,
        'turnover_2way_annual': round(notional / avg_equity / years, 4) if years > 0 else None,
        'slippage_rates': sorted({round(float(t.get('slippage_rate') or 0.0), 6)
                                  for t in sel}),
    }


def main(argv: List[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='L2 基准校准（引擎复现 5.80%）')
    ap.add_argument('--out', type=Path, default=OUT)
    ap.add_argument('--cost-bps', type=float, default=COST_BPS,
                    help='往返成本（bp），登记口径 13bp；用于成本敏感性 A/B')
    ap.add_argument('--variants', default='with_delisted,without_delisted')
    args = ap.parse_args(argv)
    out: Path = args.out if args.out.is_absolute() else ROOT / args.out
    out.mkdir(parents=True, exist_ok=True)
    logger.remove()
    logger.add(sys.stderr, level='INFO')
    logger.add(out / 'run.log', level='INFO', encoding='utf-8')

    wanted = {x.strip() for x in args.variants.split(',') if x.strip()}
    summaries: List[Dict[str, Any]] = []
    diags: List[Dict[str, Any]] = []
    for tag, with_delisted in (('with_delisted', True), ('without_delisted', False)):
        if tag not in wanted:
            continue
        logger.info('=== 变体 {}（成本 {}bp）===', tag, args.cost_bps)
        data, diag = load_universe(with_delisted)
        logger.info('装载诊断：{}', json.dumps(diag, ensure_ascii=False))
        calendar, month_ends, prev_day = f.build_calendar(data)
        months = [m for m in month_ends if START <= m <= END]
        logger.info('调仓月 {} 个：{} ~ {}', len(months), months[0], months[-1])
        path = build_path(data, months)
        logger.info('每期成分数：首 {} / 末 {}', len(path[months[0]]), len(path[months[-1]]))
        dividends = _load_local_dividends(list(data), None, None)
        st_status = _load_st_status(None, data, None, WARMUP_START,
                                    END.isoformat(), None, None)
        _, curve, trades = run_variant(data, path, prev_day, dividends, st_status,
                                       args.cost_bps)
        m = metrics(curve, trades, months, calendar)
        m['variant'] = tag
        m['cost_bps_round_trip'] = args.cost_bps
        summaries.append(m)
        diag['signal_months'] = len(months)
        diag['avg_holdings'] = round(float(np.mean([len(x) for x in path.values()])), 1)
        diags.append(diag)
        pl.DataFrame({'date': [d for d, _ in curve],
                      'equity': [e for _, e in curve]}).write_csv(
            out / f'nav_{tag}.csv')
        del data, path, curve, trades

    by_tag = {s['variant']: s for s in summaries}
    delta = None
    if 'with_delisted' in by_tag and 'without_delisted' in by_tag:
        delta = (by_tag['with_delisted']['annual']
                 - by_tag['without_delisted']['annual'])
    payload = {
        'registered_annual': REGISTERED_ANNUAL,
        'registered_window': f'{START} ~ {END}',
        'cost_bps_round_trip': args.cost_bps,
        'tolerance_pp': 1.0,
        'variants': {k: v_ for k, v_ in by_tag.items()},
        'annual_diff_with_minus_without': round(delta, 6) if delta is not None else None,
        'annual_diff_pp': round(delta * 100, 3) if delta is not None else None,
        'acceptance': {
            'annual_within_1pp': abs(by_tag['with_delisted']['annual']
                                     - REGISTERED_ANNUAL) <= 0.01,
            'rebalances_within_1': abs(by_tag['with_delisted']['rebalances_executed']
                                       - by_tag['with_delisted']['rebalances_expected']) <= 1.0,
            'delisted_diff_reported': delta is not None,
        },
        'diag': diags,
    }
    (out / 'summary.json').write_text(
        json.dumps(payload, ensure_ascii=False, indent=2), encoding='utf-8')
    pl.DataFrame(summaries).write_csv(out / 'metrics.csv')
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
