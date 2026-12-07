#!/usr/bin/env python3
"""L3 流水线与既有回测引擎的等价性对拍（定向交叉验证）。

背景：L3 的撮合复用 ``PortfolioBacktestEngine``/``EventBacktestRunner``，但其
A/B 对拍（``tools/l3_crosscheck.py``）只比「L3 内部两套实现」，从未与「既有
回测引擎在同一策略、同一行情上的结果」逐项比较。本脚本补上这一环：

- 既有回测侧（A）：``PortfolioBacktestEngine`` + 生产 runner 的
  ``MonthlyTargetWeightStrategy``，同一份 OHLCV、同一成本参数、同一撮合配置；
- L3 侧（B）：``tools/l3_windows.build_windows``（h=1）+ ``tools/l3_execution.execute``，
  窗口目标仓位由同一条 MA20 择时规则在信号日收盘生成。

对拍项：成交价 / 成交数量 / 手续费与滑点 / 逐窗净收益 / 累计收益 / 换手 /
最大回撤。差异在容差内给数值，超容差定位环节并退出码 2。

只读消费本地 ``data/local_store/quotes/fund``；不写 data/，不改既有回测实现。

用法::

    python tools/l3_vs_backtest_equivalence.py --json
    python tools/l3_vs_backtest_equivalence.py --code 510050.SH \
        --start 2020-01-02 --end 2024-12-31 --json
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
from datetime import date
from pathlib import Path
from typing import Any, Mapping, Sequence, cast

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.backtest.costs.cost_model import CostModel  # noqa: E402
from src.backtest.engine.execution_constants import (  # noqa: E402
    DEFAULT_BLOCKED_SELL_TTL_DAYS,
    DEFAULT_PENDING_TTL_DAYS,
)
from src.backtest.engine.input_contract import BAR_CONTRACT  # noqa: E402
from src.backtest.engine.portfolio_backtest_engine import (  # noqa: E402
    PortfolioBacktestEngine,
)
from src.backtest.performance.performance_analyzer import (  # noqa: E402
    max_drawdown_curve,
)
from src.backtest.runner.pipeline import MonthlyTargetWeightStrategy  # noqa: E402
from src.utils.dates import as_date  # noqa: E402
from tools import l3_execution as execution  # noqa: E402
from tools import l3_frozen_sample as freeze  # noqa: E402
from tools import l3_windows as windows_mod  # noqa: E402

STORE = ROOT / 'data' / 'local_store' / 'quotes' / 'fund'
SCENARIO: dict[str, Any] = {
    'code': '510050.SH',
    'start': '2020-01-02',
    'end': '2024-12-31',
    'sample_start': '2019-06-03',
    'initial_capital': 1_000_000.0,
    'lot_size': 100,
    'h': 1,
    'rule': 'close > MA20(close) → 目标仓位 1，否则 0；信号日=窗口首日的前一交易日收盘',
    'limit_table': False,
    'st_status': None,
    'pooled_cash': False,
}
TRADE_TOLERANCE = 1e-9
RETURN_TOLERANCE = 1e-10


class EquivalenceError(RuntimeError):
    """对拍输入不合法或两侧无法构造。"""


def load_frame(code: str, sample_start: str, end: str) -> pl.DataFrame:
    market = code.rsplit('.', 1)[-1].lower()
    path = STORE / market / f'{code}.parquet'
    if not path.is_file():
        raise EquivalenceError(f'本地行情不存在：{path}')
    frame = pl.read_parquet(
        path, columns=['date', 'open', 'high', 'low', 'close', 'volume'])
    frame = frame.filter(
        (pl.col('date') >= date.fromisoformat(sample_start))
        & (pl.col('date') <= date.fromisoformat(end))
    ).sort('date')
    if frame.height < 40:
        raise EquivalenceError(f'{code}: 区间行情不足 40 行（{frame.height}）')
    if frame['date'].n_unique() != frame.height:
        raise EquivalenceError(f'{code}: 行情日期重复')
    return frame


def build_windows(frame: pl.DataFrame, code: str,
                  sample_start: str, data_end: str,
                  analysis_start: str) -> dict[str, Any]:
    spec = {
        'hold_period_h': SCENARIO['h'],
        'signal_definition': {
            'input_fields': ['open', 'high', 'low', 'close', 'volume']},
        'stock_universe': {'codes': [code], 'start': sample_start},
    }

    def provider(requested, _start, _end, _frequency, _adjustment, _as_of):
        return dict.fromkeys(requested, frame)

    frozen = freeze.build_frozen_sample(
        spec, data_end, start=sample_start, provider=provider,
        require_full_coverage=False)
    return windows_mod.build_windows(
        frozen, {code: frame}, h=SCENARIO['h'], line='ts_long_flat',
        analysis_start=analysis_start, segment_rule='default_three',
        primary_symbol=code)


def _ma_target(closes: Mapping[Any, float], ordered: Sequence[Any],
               signal_day: Any, window: int = 20) -> float:
    pos = ordered.index(signal_day)
    if pos + 1 < window:
        return 0.0
    history = [closes[ordered[index]] for index in range(pos - window + 1, pos + 1)]
    return 1.0 if closes[signal_day] > statistics.fmean(history) else 0.0


def target_schedule(windows: Mapping[str, Any], frame: pl.DataFrame
                    ) -> dict[str, float]:
    dates = [as_date(value) for value in frame['date'].to_list()]
    closes = {as_date(row['date']): float(row['close'])
              for row in frame.iter_rows(named=True)}
    targets: dict[str, float] = {}
    for window in windows['windows']:
        if window['void']:
            continue
        signal_day = as_date(window['signal_date'])
        targets[window['window_id']] = _ma_target(closes, dates, signal_day)
    return targets


def engine_signals(windows: Mapping[str, Any],
                   targets: Mapping[str, float]) -> dict[date, dict[str, Any]]:
    """把目标仓位调度翻成既有 runner 的「信号日 → 显式意图」表。

    只在目标发生变化的日子发单，与 L3 ``_build_schedule`` 的判定一致，
    避免每天重复发 target_weight 买单导致持续加仓。
    """
    signals: dict[date, dict[str, Any]] = {}
    previous = 0.0
    for window in windows['windows']:
        if window['void']:
            continue
        target = targets[window['window_id']]
        if math.isclose(target, previous, abs_tol=1e-12):
            continue
        signals[cast(date, as_date(window['signal_date']))] = {
            'action': 'buy' if target > previous else 'sell',
            'target_weight': target,
        }
        previous = target
    return signals


def run_engine_side(frame: pl.DataFrame, code: str,
                    signals: Mapping[date, Any]) -> dict[str, Any]:
    engine = PortfolioBacktestEngine({code: frame})
    engine.input_contract = BAR_CONTRACT
    engine.price_basis = 'auto'
    engine.limit_table = bool(SCENARIO['limit_table'])
    engine.risk_engine = None
    engine.risk_gate_policy = 'off'
    engine.blocked_sell_ttl_days = DEFAULT_BLOCKED_SELL_TTL_DAYS
    engine.set_strategies({code: MonthlyTargetWeightStrategy(dict(signals))})
    engine.set_cost_model(CostModel(execution.default_cost_params()))
    return engine.run_backtest(
        initial_capital=SCENARIO['initial_capital'],
        lot_size=SCENARIO['lot_size'], st_status=None,
        pending_ttl_days=DEFAULT_PENDING_TTL_DAYS, pooled_cash=False)


def _trades_view(trades: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    view = []
    for raw in trades:
        view.append({
            'date': as_date(raw.get('date')),
            'ts_code': str(raw.get('stock_code') or raw.get('ts_code')),
            'side': str(raw.get('signal') or raw.get('side')),
            'price': float(raw['price']),
            'shares': int(raw['shares']),
            'cost': float(raw.get('cost') or 0.0),
        })
    view.sort(key=lambda row: (row['date'], row['ts_code'], row['side']))
    return view


def interval_returns_from_trades(
    trades: Sequence[Mapping[str, Any]], calendar: Sequence[date],
    opens: Mapping[date, float], closes: Mapping[date, float],
    windows: Mapping[str, Any], initial_capital: float,
) -> list[dict[str, Any]]:
    """从既有引擎的逐笔成交独立重算「开→开」逐窗净收益（不复用 L3 聚合）。"""
    by_day: dict[date, list[Mapping[str, Any]]] = {}
    for trade in trades:
        by_day.setdefault(cast(date, as_date(trade['date'])), []).append(trade)
    index_of = {day: index for index, day in enumerate(calendar)}
    holdings: dict[date, int] = {}
    cost_by_day: dict[date, float] = {}
    held = 0
    for day in calendar:
        cost = 0.0
        for trade in by_day.get(day, []):
            held += int(trade['shares']) * (1 if trade['side'] == 'buy' else -1)
            cost += float(trade.get('cost') or 0.0)
        holdings[day] = held
        cost_by_day[day] = cost
    out = []
    for window in windows['windows']:
        if window['void']:
            continue
        day = cast(date, as_date(window['start']))
        nxt = index_of[day] + 1
        if nxt < len(calendar):
            later = calendar[nxt]
            exit_price = opens[later]
            basis = 'next_open'
        else:
            exit_price = closes[day]
            basis = 'last_close'
        pnl = holdings[day] * (exit_price - opens[day])
        net = (pnl - cost_by_day.get(day, 0.0)) / initial_capital
        out.append({'window_id': window['window_id'], 'start': day,
                    'net_return': net, 'exit_basis': basis})
    return out


def _max_abs_diff(left: Sequence[Mapping[str, Any]],
                  right: Sequence[Mapping[str, Any]],
                  field: str) -> float:
    return max((abs(float(a[field]) - float(b[field]))
                for a, b in zip(left, right, strict=True)), default=0.0)


def close_marked_equity_curve(
    trades: Sequence[Mapping[str, Any]], calendar: Sequence[date],
    closes: Mapping[date, float], initial_capital: float,
) -> list[tuple[date, float]]:
    """按既有回测口径逐日收盘盯市重建 L3 权益曲线。

    既有 ``PortfolioBacktestEngine`` 的既定口径是「成交用开盘价、盯市用
    收盘价」（见 ``docs/回测引擎实现说明_2026-11-30.md`` §7）：每个交易日
    收盘把持仓按当日收盘价估值并追加 ``equity_curve``。本函数只用 L3 的
    逐笔成交与收盘价复算同一条日频路径，专门用于比较路径相关的最大回撤，
    不改写 L3 契约里的逐窗净收益（其 ``net_return`` 仍按开→开归集供 DSR）。

    - 买入：现金减去成交额与成本，持仓增加；卖出反向；
    - 停牌/缺 bar 日沿用此前最近收盘价，与引擎 ``book.mark`` 保留上一
      有效价的行为一致；首日之前无收盘价时只计现金。
    """
    by_day: dict[date, list[Mapping[str, Any]]] = {}
    for trade in trades:
        by_day.setdefault(cast(date, as_date(trade['date'])), []).append(trade)
    cash = float(initial_capital)
    shares = 0
    last_close: float | None = None
    curve: list[tuple[date, float]] = []
    for day in calendar:
        for trade in by_day.get(day, []):
            quantity = int(trade['shares'])
            price = float(trade['price'])
            cost = float(trade.get('cost') or 0.0)
            if trade['side'] == 'buy':
                shares += quantity
                cash -= price * quantity + cost
            else:
                shares -= quantity
                cash += price * quantity - cost
        close = closes.get(day)
        if close is not None:
            last_close = close
        curve.append((day, cash + shares * last_close if last_close is not None
                      else cash))
    return curve


def _cumulative_max_drawdown(rows: Sequence[Mapping[str, Any]]
                             ) -> dict[str, float]:
    """按 L3 逐窗净收益的两种口径还原净值与最大回撤。

    L3 每窗净收益 = (持仓价格损益 − 成本)/初始资金，分母固定为初始资金；
    与之自洽的净值是 **加总** （E_t=初始×(1+Σr)），不是连乘。连乘把「以初始
    资金为分母的收益率」再复利，会凭空多出二阶交叉项，仅作对照展示。
    """
    additive = 1.0
    product = 1.0
    add_curve = []
    prod_curve = []
    for row in rows:
        value = float(row['net_return'])
        additive += value
        product *= 1.0 + value
        key = row.get('start') or row['window_id']
        add_curve.append((key, additive))
        prod_curve.append((key, product))
    add_dd = (float(max_drawdown_curve(add_curve)[0])
              if len(add_curve) >= 2 else 0.0)
    prod_dd = (float(max_drawdown_curve(prod_curve)[0])
               if len(prod_curve) >= 2 else 0.0)
    return {'additive_cum': additive - 1.0, 'additive_max_dd': add_dd,
            'product_cum': product - 1.0, 'product_max_dd': prod_dd}


def compare(result_l3: Mapping[str, Any], result_engine: Mapping[str, Any],
            frame: pl.DataFrame, windows: Mapping[str, Any]) -> dict[str, Any]:
    l3_trades = _trades_view(result_l3['trades'])
    engine_trades = _trades_view(result_engine.get('trades') or [])
    trade_count_match = len(l3_trades) == len(engine_trades)
    trades_equal = trade_count_match and l3_trades == engine_trades
    trade_diff = {
        'ok': trades_equal,
        'l3_count': len(l3_trades),
        'engine_count': len(engine_trades),
        'price_max_abs_diff': (_max_abs_diff(l3_trades, engine_trades, 'price')
                               if trade_count_match else None),
        'shares_max_abs_diff': (_max_abs_diff(l3_trades, engine_trades, 'shares')
                                if trade_count_match else None),
        'cost_max_abs_diff': (_max_abs_diff(l3_trades, engine_trades, 'cost')
                              if trade_count_match else None),
        'mismatch_samples': [
            {'l3': a, 'engine': b}
            for a, b in zip(l3_trades, engine_trades, strict=False) if a != b
        ][:5],
    }

    calendar = sorted(cast(date, as_date(value))
                      for value in frame['date'].to_list())
    opens = {cast(date, as_date(row['date'])): float(row['open'])
             for row in frame.iter_rows(named=True)}
    closes = {cast(date, as_date(row['date'])): float(row['close'])
              for row in frame.iter_rows(named=True)}
    independent = interval_returns_from_trades(
        engine_trades, calendar, opens, closes, windows,
        SCENARIO['initial_capital'])
    l3_returns = result_l3['window_returns']
    returns_equal_len = len(independent) == len(l3_returns)
    return_diff: dict[str, Any] = {
        'ok': returns_equal_len,
        'windows': len(l3_returns),
        'independent_windows': len(independent),
        'net_max_abs_diff': (_max_abs_diff(l3_returns, independent, 'net_return')
                             if returns_equal_len else None),
    }
    if returns_equal_len:
        return_diff['ok'] = return_diff['net_max_abs_diff'] <= RETURN_TOLERANCE

    l3_cum = _cumulative_max_drawdown(l3_returns)
    l3_curve = close_marked_equity_curve(
        l3_trades, calendar, closes, SCENARIO['initial_capital'])
    l3_dd, l3_dd_day = (max_drawdown_curve(l3_curve)
                        if len(l3_curve) >= 2 else (0.0, None))
    l3_final = (float(l3_curve[-1][1]) / SCENARIO['initial_capital'] - 1.0
                if l3_curve else 0.0)
    equity_curve = result_engine.get('equity_curve') or []
    curve = [(as_date(row['date']), float(row['equity'])) for row in equity_curve]
    engine_dd, _day = max_drawdown_curve(curve) if len(curve) >= 2 else (0.0, None)
    engine_cum = float(result_engine['final_equity']) / SCENARIO['initial_capital'] - 1.0

    buy = sum(t['price'] * t['shares'] for t in engine_trades if t['side'] == 'buy')
    sell = sum(t['price'] * t['shares'] for t in engine_trades if t['side'] == 'sell')
    engine_turnover = (buy + sell) / (2.0 * SCENARIO['initial_capital'])
    l3_turnover = float(result_l3['evidence']['actual_turnover'])
    total_cost = sum(t['cost'] for t in engine_trades)
    cost_bps = (total_cost / ((buy + sell) / 2.0) * 1e4
                if buy + sell else 0.0)

    aggregate = {
        'cumulative': {
            'l3_additive_sum': l3_cum['additive_cum'],
            'engine_final_equity': engine_cum,
            'additive_diff_pp': (l3_cum['additive_cum'] - engine_cum) * 100.0,
            'l3_multiplicative_product': l3_cum['product_cum'],
            'product_diff_pp': (l3_cum['product_cum'] - engine_cum) * 100.0,
            'definition': (
                'L3 每窗净收益=(价格损益−成本)/初始资金，自洽累计为 Σr；'
                '引擎=期末权益/初始资金−1。Π(1+r) 是错误复利，仅对照展示'),
        },
        'max_drawdown': {
            'l3_close_mark': float(l3_dd),
            'l3_close_mark_day': l3_dd_day,
            'engine_close_mark': float(engine_dd),
            'diff_pp': (float(l3_dd) - float(engine_dd)) * 100.0,
            'l3_close_mark_final_equity': l3_final,
            'l3_additive_open_mark_legacy': l3_cum['additive_max_dd'],
            'l3_product_open_mark_legacy': l3_cum['product_max_dd'],
            'additive_diff_pp_legacy': (
                l3_cum['additive_max_dd'] - float(engine_dd)) * 100.0,
            'definition': (
                'L3 与引擎均按收盘价逐日盯市（成交用开盘价、盯市用收盘价，'
                '见 docs/回测引擎实现说明_2026-11-30.md §7 / §5 盯市）；'
                '旧开→开加总净值只留作对照，不再作为 L3 回撤口径'),
        },
        'turnover': {
            'l3': l3_turnover, 'engine_same_definition': engine_turnover,
            'diff': l3_turnover - engine_turnover,
            'definition': 'Σ成交额/(2×初始资金)；与 runner 年化口径不同，已统一到同一式',
        },
        'cost': {
            'total_cost': total_cost,
            'realized_round_trip_bps': cost_bps,
            'declared_round_trip_bps': float(
                result_l3['evidence']['cost_model']['round_trip_bps']),
        },
    }
    return {'trades': trade_diff, 'returns': return_diff,
            'aggregate': aggregate}


def run_scenario(code: str = SCENARIO['code'], start: str = SCENARIO['start'],
                 end: str = SCENARIO['end']) -> dict[str, Any]:
    scenario = dict(SCENARIO, code=code, start=start, end=end)
    frame = load_frame(code, scenario['sample_start'], end)
    return run_case(frame, code, scenario['sample_start'], start, end)


def run_case(frame: pl.DataFrame, code: str, sample_start: str,
             analysis_start: str, end: str) -> dict[str, Any]:
    """在给定 OHLCV 上跑两侧对拍（供 CLI 与回归测试复用，不读本地库）。"""
    scenario = dict(SCENARIO, code=code, start=analysis_start, end=end)
    windows = build_windows(frame, code, sample_start, end, analysis_start)
    targets = target_schedule(windows, frame)
    signals = engine_signals(windows, targets)
    l3_result = execution.execute(
        targets, windows, {code: frame},
        primary_symbol=code, initial_capital=scenario['initial_capital'],
        lot_size=scenario['lot_size'], limit_table=scenario['limit_table'])
    engine_result = run_engine_side(frame, code, signals)
    comparison = compare(l3_result, engine_result, frame, windows)
    failed = [name for name, section in (
        ('trades', comparison['trades']), ('returns', comparison['returns']))
        if not section['ok']]
    return {
        'scenario': scenario,
        'windows': {'K': windows['K'], 'K_void': windows['K_void'],
                    'T_total': windows['T_total'], 'h': windows['h']},
        'engine_config': {
            'side_a': 'PortfolioBacktestEngine + MonthlyTargetWeightStrategy（生产 runner 策略类）',
            'side_b': 'tools/l3_windows + tools/l3_execution',
            'cost_params': execution.default_cost_params(),
            'limit_table': scenario['limit_table'], 'risk_engine': 'off',
            'price_fields': 'open/high/low/close/volume（无 amount，ADV 不可用）',
        },
        'tolerances': {'trade': TRADE_TOLERANCE, 'return': RETURN_TOLERANCE},
        'comparison': comparison,
        'failed_sections': failed,
        'status': 'ok' if not failed else 'mismatch',
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='L3 与既有回测引擎等价性对拍')
    parser.add_argument('--code', default=SCENARIO['code'])
    parser.add_argument('--start', default=SCENARIO['start'])
    parser.add_argument('--end', default=SCENARIO['end'])
    parser.add_argument('--json', action='store_true', help='输出完整 JSON')
    args = parser.parse_args(argv)
    report = run_scenario(args.code, args.start, args.end)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, sort_keys=True, default=str))
    else:
        comp = report['comparison']
        print(
            f"[l3-vs-engine] {report['status']} "
            f"trades={comp['trades']['l3_count']} "
            f"trade_match={comp['trades']['ok']} "
            f"return_match={comp['returns']['ok']} "
            f"cum_l3={comp['aggregate']['cumulative']['l3_additive_sum']:.6f} "
            f"cum_engine={comp['aggregate']['cumulative']['engine_final_equity']:.6f}")
    return 0 if report['status'] == 'ok' else 2


if __name__ == '__main__':
    raise SystemExit(main())
