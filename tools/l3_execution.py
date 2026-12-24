#!/usr/bin/env python3
# [LEGACY] P2-1 登记：内部执行模块，无命令行入口，不单独对外提供入口。
"""L3 执行与成交（S4）：复用回测引擎撮合，把成交归集成窗口净收益。

职责边界：不做统计（S5）、不做诊断（S6）、不做编排（S7/S8）。本模块只做三件事：

1. 把「逐窗目标仓位」翻译成 ``src/backtest`` 既有撮合内核能消费的信号表；
2. 由 ``PortfolioBacktestEngine`` 完成成交判定（涨跌停、停牌、ST、T+1、整手、
   成本），L3 不另写成交器；
3. 把引擎的 ``trades`` / ``expired_orders`` / ``blocked_orders`` 归集成窗口
   净收益与受限统计，映射到 ``tools/l3_contract.py`` 既有 evidence 键。

执行口径（与回测引擎一致）::

- 信号日 = 窗口首日在交易日历上的紧邻前一交易日（S3 的 ``signal_date``），
  在信号日收盘生成目标仓位；
- 生效日 = 窗口首日，成交价 = 该日开盘价（引擎优先 raw_open，无 raw 列用 open）；
- 成本 = ``src/backtest/costs/cost_model.py`` 的 ``CostModel``；默认参数取
  研究口径 ETF 往返 16.5bp（佣金 2.5bp×2 + 滑点 5.75bp×2，免印花税/过户费）；
- 整手向下取整、现金逐手回退；不可成交（涨停买入、跌停卖出、停牌、ST 收窄）
  时保留原持仓并逐条记录原因与数量，不静默丢弃；
- 窗口净收益 = ``期末组合市值 ÷ 期初组合市值 − 1``（唯一口径，实现在
  ``tools/l3_portfolio_returns.py``）：两端都取引擎「当日开盘成交后权益」
  ＝ 当日收盘权益 − 持仓收盘市值 + 持仓开盘市值，区间内买入持有、权重随
  价格漂移，成本已随成交扣进权益、不再二次扣减。
- 不变量：单期收益不得跌破 −100%，持仓权重逐项 ∈ [0,1] 且 Σw ≤ 1，逐期
  复利回算净值与引擎净值相对误差 < 1e-9；任一违反直接抛错。不再保留
  ``initial_capital`` 作分母的分支：那等于给每期收益乘上「权益/初始资本」
  的隐形杠杆，跌破 −100% 后会被摊成 0%、净值永久归零。

显式失败（``L3ExecutionError``）：行情缺执行必需列、窗口信号非法、窗口首日
无可成交开盘价、信号日不在交易日历内。
"""

from __future__ import annotations

import math
from bisect import bisect_left, bisect_right
from datetime import date, datetime
from typing import Any, Mapping, Sequence

import polars as pl

from src.backtest.costs.cost_model import RESEARCH_ROUND_TRIP_BPS, CostModel
from src.backtest.engine.execution_constants import (
    DEFAULT_BLOCKED_SELL_TTL_DAYS,
    DEFAULT_PENDING_TTL_DAYS,
)
from src.backtest.engine.input_contract import BAR_CONTRACT
from src.backtest.engine.limit_table_rules import (
    LimitTableRules,
    limit_table_enabled,
)
from src.backtest.engine.portfolio_backtest_engine import PortfolioBacktestEngine
from src.backtest.strategies.base_strategy import BaseStrategy
from src.core.market_rules import ExecutionRules
from tools.l3_contract import EVIDENCE_FIELDS
from tools.l3_portfolio_returns import (
    PortfolioReturnError,
    assert_nav_matches,
    check_weights,
    period_return,
)

EXECUTION_VERSION = 'L3-EXEC-v2'
COST_VERSION = 'L3-COST-v2'
REQUIRED_BAR_FIELDS = ('open', 'high', 'low', 'close', 'volume')
#: 分档滑点/冲击成本的输入列：行情里存在就必须原样透传给撮合内核，
#: 否则 ``universe_preprocessor`` 取不到列，个股滑点会静默退化为 30bp 兜底档。
OPTIONAL_COST_FIELDS = ('total_mv', 'total_mv_yi', 'amount', 'category')
DEFAULT_INITIAL_CAPITAL = 1_000_000.0
DEFAULT_LOT_SIZE = 100
#: 无操作类订单：目标仓位已满足或本来无仓可卖，不是被市场约束拦住。
NOOP_REASONS = frozenset({'already_holding', 'no_position', 'zero_order'})

EXECUTION_EVIDENCE_KEYS = (
    'execution_rule',
    'cost_model',
    'turnover_model',
    'target_turnover',
    'actual_turnover',
    'turnover_gap',
    'unfilled_orders',
    'cash_reconciliation',
    'delisting_recovery_rule',
    'delisting_recovery_basis',
    'delisting_price_rule',
    'st_source',
)


class L3ExecutionError(ValueError):
    """执行输入非法或成交归集无法闭合。"""


class _WindowSignalStrategy(BaseStrategy):
    """把「执行日 → 目标仓位」调度表交给既有撮合内核，不参与撮合判定。"""

    def __init__(self, schedule: Mapping[date, dict]) -> None:
        super().__init__('l3_window_signal')
        self.schedule = dict(schedule)

    def generate_signal(self, row: Any, index: int) -> Any:
        return None

    def generate_signals_vectorized(self, df: pl.DataFrame) -> pl.Series:
        out: list[Any] = []
        for value in df['date'].to_list():
            out.append(self.schedule.get(_as_date(value)))
        return pl.Series('signal', out, dtype=pl.Object)


def _as_date(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError as exc:
        raise L3ExecutionError(f'不是合法日期：{value!r}') from exc


def _frame_dates(frame: pl.DataFrame) -> list[date]:
    dtype = frame.schema['date']
    if dtype == pl.Date:
        series = frame['date']
    elif isinstance(dtype, pl.Datetime):
        series = frame['date'].dt.date()
    elif dtype == pl.Utf8:
        series = frame['date'].str.slice(0, 10).str.to_date('%Y-%m-%d')
    else:
        series = frame['date'].cast(pl.Date)
    return [_as_date(value) for value in series.to_list()]


def _normalize_frame(code: str, frame: Any) -> pl.DataFrame:
    if not isinstance(frame, pl.DataFrame) or frame.height == 0:
        raise L3ExecutionError(f'{code}: 执行行情必须是非空 DataFrame')
    missing = [name for name in REQUIRED_BAR_FIELDS if name not in frame.columns]
    if 'date' not in frame.columns:
        missing.insert(0, 'date')
    if missing:
        raise L3ExecutionError(
            f'{code}: 执行行情缺列 {missing}；请把 '
            f'{list(REQUIRED_BAR_FIELDS)} 纳入 '
            'spec.signal_definition.input_fields 后重新冻结')
    dates = _frame_dates(frame)
    if len(set(dates)) != len(dates):
        raise L3ExecutionError(f'{code}: 行情日期重复')
    columns = {name: frame[name].to_list() for name in REQUIRED_BAR_FIELDS}
    # 分档成本输入（总市值/成交额/品种标签）必须随行情进入撮合内核：
    # 撮合在 t 日开盘成交，内核按 t-1 的可得分档信息定价，这里只透传不滞后。
    columns.update({
        name: frame[name].to_list()
        for name in OPTIONAL_COST_FIELDS if name in frame.columns
    })
    return pl.DataFrame({'date': dates, **columns}).sort('date')


def default_cost_params() -> dict[str, float]:
    """研究口径 ETF 往返 16.5bp 的唯一参数来源（与 CostModel 同源）。

    拆法固定为佣金 2.5bp/边 + 滑点 5.75bp/边（ETF 免印花税、免过户费），
    两边合计 16.5bp；与 ``RESEARCH_ROUND_TRIP_BPS`` 逐位对账。
    """
    params = {
        'commission_rate': 0.00025,
        'min_commission': 0.0,
        'stamp_tax_rate': 0.0,
        'transfer_fee_rate': 0.0,
        'slippage': 0.000575,
        'impact_coef': 0.0,
    }
    expected = RESEARCH_ROUND_TRIP_BPS / 1e4
    actual = (params['commission_rate'] + params['slippage']) * 2
    if not math.isclose(actual, expected, rel_tol=0, abs_tol=1e-12):
        raise L3ExecutionError(
            f'默认成本与 RESEARCH_ROUND_TRIP_BPS 不一致：{actual} ≠ {expected}')
    return params


def _normalize_weights(value: Any, codes: Sequence[str]) -> dict[str, float]:
    shared: Mapping[str, Any] | None = None
    if isinstance(value, Mapping):
        shared = value
        scalar = None
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        scalar = float(value)
    else:
        raise L3ExecutionError(f'窗口信号必须是数值或标的→权重对象，实际 {value!r}')
    weights: dict[str, float] = {}
    for code in codes:
        raw = shared.get(code, 0.0) if shared is not None else scalar
        number = float(raw)
        if not math.isfinite(number) or not 0.0 <= number <= 1.0:
            raise L3ExecutionError(f'{code}: 目标仓位必须在 [0,1]，实际 {raw!r}')
        weights[code] = number
    if shared is not None:
        unknown = sorted(set(shared) - set(codes))
        if unknown:
            raise L3ExecutionError(f'窗口信号含非样本标的：{unknown}')
    return weights


def _build_schedule(
    windows: Mapping[str, Any],
    signal: Mapping[str, Any],
    codes: Sequence[str],
    primary: str | None,
    calendar: Sequence[date],
) -> tuple[dict[str, dict[date, dict]], dict[str, dict[str, float]],
           float, dict[tuple[date, str], float]]:
    position = dict.fromkeys(codes, 0.0)
    schedules: dict[str, dict[date, dict]] = {code: {} for code in codes}
    targets_by_window: dict[str, dict[str, float]] = {}
    execution_targets: dict[tuple[date, str], float] = {}
    target_turnover = 0.0
    index_of = {day: index for index, day in enumerate(calendar)}
    for window in windows['windows']:
        if window['void']:
            continue
        targets = _normalize_weights(
            signal.get(window['window_id'], 0.0), codes)
        targets_by_window[window['window_id']] = targets
        target_turnover += 0.5 * math.fsum(
            abs(targets[code] - position[code]) for code in codes)
        for code in codes:
            if math.isclose(targets[code], position[code], abs_tol=1e-12):
                continue
            signal_day = window['signal_date']
            if signal_day is None:
                raise L3ExecutionError(
                    f'{window["window_id"]}: 目标仓位变化但无信号日（缺前一交易日）')
            signal_date = _as_date(signal_day)
            if signal_date not in index_of:
                raise L3ExecutionError(
                    f'{window["window_id"]}: 信号日 {signal_date} 不在交易日历内')
            next_pos = index_of[signal_date] + 1
            if next_pos >= len(calendar):
                raise L3ExecutionError(
                    f'{window["window_id"]}: 信号日之后没有执行日')
            execution_day = calendar[next_pos]
            if execution_day != _as_date(window['start']):
                raise L3ExecutionError(
                    f'{window["window_id"]}: 执行日 {execution_day} 与窗口首日 '
                    f'{window["start"]} 不一致')
            schedules[code][signal_date] = {
                'action': 'buy' if targets[code] > position[code] else 'sell',
                'target_weight': targets[code],
                'explicit': True,
            }
            execution_targets[(execution_day, code)] = targets[code]
        position = dict(targets)
    return schedules, targets_by_window, target_turnover, execution_targets


def _run_engine(
    frames: Mapping[str, pl.DataFrame],
    schedules: Mapping[str, Mapping[date, dict]],
    *,
    initial_capital: float,
    lot_size: int,
    cost_model: CostModel,
    st_status: Mapping[str, Any] | None,
    limit_table: bool,
    pending_ttl_days: int,
    blocked_sell_ttl_days: int,
) -> dict[str, Any]:
    engine = PortfolioBacktestEngine(dict(frames))
    engine.input_contract = BAR_CONTRACT
    engine.price_basis = 'auto'
    engine.limit_table = bool(limit_table)
    # 撮合规则已由内核 ExecutionRules/LimitTableRules 承担；这里显式关闭
    # 可选风控闸门，避免 A 侧 PriceLimitTradable 再用旧口径二次否决。
    engine.risk_engine = None
    engine.risk_gate_policy = 'off'
    engine.blocked_sell_ttl_days = blocked_sell_ttl_days
    engine.set_strategies({
        code: _WindowSignalStrategy(schedule)
        for code, schedule in schedules.items()
    })
    engine.set_cost_model(cost_model)
    return engine.run_backtest(
        initial_capital=initial_capital,
        lot_size=lot_size,
        st_status=dict(st_status) if st_status else None,
        pending_ttl_days=pending_ttl_days,
        pooled_cash=len(frames) > 1,
    )


def _normalized_trades(result: Mapping[str, Any]) -> list[dict[str, Any]]:
    trades: list[dict[str, Any]] = []
    for seq, raw in enumerate(result.get('trades') or []):
        code = raw.get('stock_code') or raw.get('ts_code')
        day = _as_date(raw.get('date'))
        side = str(raw.get('signal'))
        if side not in ('buy', 'sell'):
            raise L3ExecutionError(f'成交方向非法：{side!r}')
        trades.append({
            'date': day,
            'ts_code': str(code),
            'side': side,
            'price': float(raw['price']),
            'shares': int(raw['shares']),
            'cost': float(raw.get('cost') or 0.0),
            'slippage_rate': float(raw.get('slippage_rate') or 0.0),
            '_seq': seq,
        })
    trades.sort(key=lambda row: (row['date'], row['ts_code'], row['_seq']))
    return trades


def _position_curve(
    trades: Sequence[dict[str, Any]], calendar: Sequence[date],
    codes: Sequence[str],
) -> dict[tuple[str, date], int]:
    by_day: dict[date, list[dict[str, Any]]] = {}
    for trade in trades:
        by_day.setdefault(trade['date'], []).append(trade)
    held = dict.fromkeys(codes, 0)
    curve: dict[tuple[str, date], int] = {}
    for day in calendar:
        for trade in by_day.get(day, []):
            if trade['ts_code'] not in held:
                raise L3ExecutionError(f'成交含非样本标的：{trade["ts_code"]}')
            sign = 1 if trade['side'] == 'buy' else -1
            held[trade['ts_code']] += sign * trade['shares']
        for code in codes:
            curve[(code, day)] = held[code]
    return curve


def _next_calendar(calendar: Sequence[date], day: date) -> date | None:
    index = bisect_left(calendar, day)
    if index >= len(calendar) or calendar[index] != day:
        raise L3ExecutionError(f'{day}: 不在交易日历内')
    return calendar[index + 1] if index + 1 < len(calendar) else None


def _window_returns(  # noqa: C901
    windows: Mapping[str, Any],
    trades: Sequence[dict[str, Any]],
    curve: Mapping[tuple[str, date], int],
    calendar: Sequence[date],
    opens: Mapping[str, Mapping[date, float]],
    closes: Mapping[str, Mapping[date, float]],
    codes: Sequence[str],
    *,
    equity_by_day: Mapping[date, float],
    final_equity: float,
) -> list[dict[str, Any]]:
    """按窗口归集毛/净收益（唯一口径：期初组合市值作分母）。

    期初/期末市值都取引擎「当日开盘成交后权益」＝ 当日收盘权益 − 持仓收盘
    市值 + 持仓开盘市值；成本已随成交扣进权益，不再二次扣减。末窗末段取
    当日收盘权益。逐窗复利回算净值与 ``final_equity`` 误差超 1e-9 直接抛错，
    禁止把跌破 −100% 的收益摊成 0%。
    """
    cost_by_day: dict[date, float] = {}
    trade_days: dict[date, int] = {}
    for trade in trades:
        cost_by_day[trade['date']] = (
            cost_by_day.get(trade['date'], 0.0) + trade['cost'])
        trade_days[trade['date']] = trade_days.get(trade['date'], 0) + 1
    price_dates = {code: sorted(closes[code]) for code in codes}

    def price_on(code: str, day: date) -> float | None:
        """当日开盘价；停牌/缺行按此前最后一个收盘价计价，无更早数据返回 None。"""
        value = opens[code].get(day)
        if value is not None:
            return value
        index = bisect_right(price_dates[code], day) - 1
        if index < 0:
            return None
        return closes[code][price_dates[code][index]]

    def open_equity(day: date, where: str) -> float:
        """当日开盘成交后权益（成本已扣）；缺失或非正当场抛错。"""
        equity_day = equity_by_day.get(day)
        if equity_day is None or not math.isfinite(equity_day) or equity_day <= 0:
            raise L3ExecutionError(
                f'{where} {day.isoformat()}: 引擎权益缺失或非正（{equity_day!r}），'
                '禁止按组合市值口径归集')
        holdings_open = holdings_close = 0.0
        for code in codes:
            shares = curve[(code, day)]
            if shares == 0:
                continue
            open_price = price_on(code, day)
            if open_price is not None:
                holdings_open += shares * open_price
            close_price = closes[code].get(day)
            if close_price is None:
                close_price = open_price
            if close_price is not None:
                holdings_close += shares * close_price
        value = float(equity_day) - holdings_close + holdings_open
        if not math.isfinite(value) or value <= 0:
            raise L3ExecutionError(
                f'{where} {day.isoformat()}: 开盘口径组合市值非正（{value!r}）')
        return value

    results: list[dict[str, Any]] = []
    covered: list[date] = []
    for window in windows['windows']:
        if window['void']:
            continue
        days = [_as_date(value) for value in window['days']]
        if not days:
            raise L3ExecutionError(f'{window["window_id"]}: 窗口无交易日')
        covered.extend(days)
        next_day = _next_calendar(calendar, days[-1])
        intervals = list(zip(days, days[1:], strict=False))
        exit_basis = 'next_open'
        if next_day is None:
            intervals.append((days[-1], None))
            exit_basis = 'last_close'
        else:
            intervals.append((days[-1], next_day))
        gross_product = net_product = 1.0
        weight_start: dict[str, float] = {}
        for offset, (day, later) in enumerate(intervals):
            begin_value = open_equity(day, window['window_id'])
            if later is None:
                # 末窗末段：当日开盘成交后权益 → 当日收盘权益。
                end_value = float(equity_by_day[day])
                cost_next = 0.0
            else:
                end_value = open_equity(later, window['window_id'])
                # 期末那一端的成交也在开盘价上完成，成本已从期末权益扣掉；
                # 毛收益口径把它加回来，毛/净之差即该期成交成本。
                cost_next = cost_by_day.get(later, 0.0)
            net = period_return(
                begin_value, end_value,
                label=f'{window["window_id"]} {day.isoformat()}')
            gross = ((end_value + cost_next) / begin_value - 1.0
                     if later is not None else net)
            if offset == 0:
                for code in codes:
                    shares = curve[(code, day)]
                    if shares == 0:
                        continue
                    price = price_on(code, day)
                    if price is not None:
                        weight_start[code] = shares * price / begin_value
                check_weights(
                    weight_start,
                    label=f'{window["window_id"]} 首日持仓权重')
            gross_product *= 1.0 + gross
            net_product *= 1.0 + net
        results.append({
            'window_id': window['window_id'],
            'index': window['index'],
            'segment': window['segment'],
            'start': days[0].isoformat(),
            'end': days[-1].isoformat(),
            'weight_start': math.fsum(weight_start.values()),
            'gross_return': gross_product - 1.0,
            'net_return': net_product - 1.0,
            'fills': sum(trade_days.get(day, 0) for day in days),
            'exit_basis': exit_basis,
        })

    # 覆盖日必须从首窗首日连续到样本末日（末窗末段收到收盘权益），链式复利才
    # 恰好等于引擎净值；有作废窗/缺口时按契约不参与归集，跳过该断言而不是摊平。
    if covered:
        start = calendar.index(covered[0])
        if covered == list(calendar[start:]):
            begin_equity = open_equity(covered[0], '样本首日')
            try:
                assert_nav_matches(
                    (row['net_return'] for row in results), final_equity,
                    begin_equity, label='逐期复利净值 vs 引擎净值')
            except PortfolioReturnError as exc:
                raise L3ExecutionError(str(exc)) from exc
    return results


def _bar_values(
    frames: Mapping[str, pl.DataFrame], code: str, day: date,
) -> dict[str, Any]:
    frame = frames[code]
    rows = frame.filter(pl.col('date') == day)
    if rows.height == 0:
        return {}
    row = rows.row(0, named=True)
    return {name: row[name] for name in REQUIRED_BAR_FIELDS}


def _blocked_reason(
    rules: ExecutionRules,
    frames: Mapping[str, pl.DataFrame],
    calendar: Sequence[date],
    *,
    code: str,
    day: date,
    side: str,
    is_st: Any,
) -> str | None:
    values = _bar_values(frames, code, day)
    if not values:
        return None
    index = bisect_left(calendar, day)
    prev_close = None
    if index > 0:
        previous = _bar_values(frames, code, calendar[index - 1])
        prev_close = previous.get('close')
    return rules.block_reason(
        side,
        prev_close=prev_close,
        open_price=values.get('open'),
        high=values.get('high'),
        low=values.get('low'),
        close=values.get('close'),
        volume=values.get('volume'),
        ts_code=code,
        is_st=is_st,
        trade_date=day,
    )


def _intended_shares(
    *,
    side: str,
    target: float | None,
    held_before: int,
    price: float,
    code: str,
    day: date,
    initial_capital: float,
    lot_size: int,
    cost_model: CostModel,
) -> int:
    if side == 'sell':
        return max(int(held_before), 0)
    if target is None or price <= 0:
        return 0
    rate = cost_model.get_buy_cost_rate(trade_date=day, ts_code=code)
    budget = initial_capital * float(target)
    affordable = budget / (price * (1.0 + rate)) if price > 0 else 0.0
    return int(max(affordable, 0.0) // lot_size) * lot_size


def _collect_unfilled(  # noqa: C901
    result: Mapping[str, Any],
    trades: Sequence[dict[str, Any]],
    curve: Mapping[tuple[str, date], int],
    calendar: Sequence[date],
    frames: Mapping[str, pl.DataFrame],
    windows: Mapping[str, Any],
    execution_targets: Mapping[tuple[date, str], float],
    *,
    initial_capital: float,
    lot_size: int,
    cost_model: CostModel,
    st_status: Mapping[str, Any] | None,
    rules: ExecutionRules,
) -> list[dict[str, Any]]:
    day_to_window: dict[date, str] = {}
    for window in windows['windows']:
        if window['void']:
            continue
        for value in window['days']:
            day_to_window.setdefault(_as_date(value), window['window_id'])
    events = (
        list(result.get('expired_orders') or [])
        + list(result.get('blocked_orders') or [])
        + list(result.get('rejected_orders') or [])
    )
    records: list[dict[str, Any]] = []
    for raw in events:
        reason = str(raw.get('reason') or '')
        if reason in NOOP_REASONS:
            continue
        code = str(raw.get('ts_code') or raw.get('stock_code'))
        day = _as_date(raw.get('date'))
        side = str(raw.get('side') or ('sell' if reason == 'sell_locked' else 'buy'))
        index = bisect_left(calendar, day)
        held_before = curve.get((code, calendar[index - 1]), 0) if index > 0 else 0
        target = execution_targets.get((day, code))
        price = float(_bar_values(frames, code, day).get('open') or 0.0)
        intended = _intended_shares(
            side=side, target=target, held_before=held_before, price=price,
            code=code, day=day, initial_capital=initial_capital,
            lot_size=lot_size, cost_model=cost_model)
        if side == 'sell':
            intended = max(intended, int(raw.get('qty') or 0))
        blocked_by = raw.get('blocked_by')
        if blocked_by is None and reason not in ('insufficient_cash',):
            blocked_by = _blocked_reason(
                rules, frames, calendar, code=code, day=day, side=side,
                is_st=(st_status or {}).get(code))
        record = {
            'date': day.isoformat(),
            'ts_code': code,
            'side': side,
            'reason': reason,
            'blocked_by': blocked_by or '',
            'blocked_days': int(raw.get('blocked_days') or 0),
            'window_id': day_to_window.get(day, ''),
            'intended_qty': int(intended),
            'filled_qty': 0,
            'unfilled_qty': int(intended),
            'fill_confidence': str(raw.get('fill_confidence') or ''),
        }
        records.append(record)

    for trade in trades:
        held_before = curve.get((trade['ts_code'], trade['date']), 0)
        if trade['side'] == 'sell':
            held_before += trade['shares']
            intended = held_before
        else:
            target = execution_targets.get(
                (trade['date'], trade['ts_code']))
            intended = _intended_shares(
                side='buy', target=target, held_before=held_before,
                price=trade['price'], code=trade['ts_code'], day=trade['date'],
                initial_capital=initial_capital, lot_size=lot_size,
                cost_model=cost_model)
        if intended > trade['shares']:
            records.append({
                'date': trade['date'].isoformat(),
                'ts_code': trade['ts_code'],
                'side': trade['side'],
                'reason': 'partial_fill',
                'blocked_by': '',
                'blocked_days': 0,
                'window_id': day_to_window.get(trade['date'], ''),
                'intended_qty': int(intended),
                'filled_qty': int(trade['shares']),
                'unfilled_qty': int(intended - trade['shares']),
                'fill_confidence': 'high',
            })
    records.sort(key=lambda row: (
        row['date'], row['ts_code'], row['side'], row['reason']))
    return records


def _cash_reconciliation(
    trades: Sequence[dict[str, Any]],
    frames: Mapping[str, pl.DataFrame],
    result: Mapping[str, Any],
    *,
    initial_capital: float,
) -> dict[str, Any]:
    buy_notional = math.fsum(
        t['price'] * t['shares'] for t in trades if t['side'] == 'buy')
    sell_notional = math.fsum(
        t['price'] * t['shares'] for t in trades if t['side'] == 'sell')
    buy_cost = math.fsum(t['cost'] for t in trades if t['side'] == 'buy')
    sell_cost = math.fsum(t['cost'] for t in trades if t['side'] == 'sell')
    total_cost = buy_cost + sell_cost
    cash = initial_capital - buy_notional - buy_cost + sell_notional - sell_cost
    last_close = {
        code: float(frame['close'].to_list()[-1])
        for code, frame in frames.items()
    }
    positions = {code: int(value) for code, value in
                 (result.get('positions') or {}).items() if int(value)}
    residual_value = math.fsum(
        shares * last_close.get(code, 0.0)
        for code, shares in positions.items())
    computed = cash + residual_value
    engine_equity = float(result.get('final_equity') or 0.0)
    diff = computed - engine_equity
    tolerance = 1e-6 * max(1.0, abs(engine_equity))
    return {
        'initial_capital': float(initial_capital),
        'buy_notional': buy_notional,
        'sell_notional': sell_notional,
        'buy_cost': buy_cost,
        'sell_cost': sell_cost,
        'total_cost': total_cost,
        'cost_bps_two_way': (
            total_cost / ((buy_notional + sell_notional) / 2.0) * 1e4
            if buy_notional + sell_notional else 0.0),
        'final_cash': cash,
        'residual_positions': positions,
        'residual_value': residual_value,
        'computed_equity': computed,
        'engine_equity': engine_equity,
        'identity_diff': diff,
        'identity_ok': abs(diff) <= tolerance,
        'trade_count': len(trades),
    }


def _cost_input_quality(cost_inputs: Mapping[str, Any]) -> dict[str, Any] | None:
    """把分档滑点输入缺失转成 ``data_quality.warnings`` 条目，禁止静默兜底。

    撮合内核在标的整段缺 ``total_mv``（个股）或 ``amount``（ETF）时会把滑点
    落到兜底档（个股 30bp/边、ETF 取 ``params.slippage``）；二者口径不同，
    必须在结果里显式标记，不能只在进程日志里出现。
    """
    fallback = [str(code) for code in (cost_inputs.get('fallback_symbols') or [])]
    if not fallback:
        return None
    shown = '、'.join(fallback[:5]) + ('…' if len(fallback) > 5 else '')
    return {
        'degraded': False,
        'warnings': [{
            'stage': 'cost_slippage_fallback',
            'severity': 'warning',
            'impact': (
                f'{len(fallback)} 只标的分档滑点输入缺失，已降级到兜底档计费'
                '（个股 30bp/边、ETF 取 params.slippage），与分档滑点口径不一致'),
            'error': f'codes: {shown}',
        }],
    }


def execute(  # noqa: C901
    signal: Mapping[str, Any],
    windows: Mapping[str, Any],
    frames: Mapping[str, Any],
    *,
    primary_symbol: str | None = None,
    initial_capital: float = DEFAULT_INITIAL_CAPITAL,
    lot_size: int = DEFAULT_LOT_SIZE,
    cost_params: Mapping[str, float] | None = None,
    st_status: Mapping[str, Any] | None = None,
    limit_table: bool | None = None,
    pending_ttl_days: int = DEFAULT_PENDING_TTL_DAYS,
    blocked_sell_ttl_days: int = DEFAULT_BLOCKED_SELL_TTL_DAYS,
    rules: ExecutionRules | None = None,
) -> dict[str, Any]:
    """按窗口信号执行成交并归集窗口净收益与受限统计。

    Args:
        signal: ``{window_id: 目标仓位}``；目标仓位可为 ``0..1`` 数值（全部标的
            同权重）或 ``{ts_code: 权重}``。缺省窗口视为空仓。
        windows: ``tools/l3_windows.build_windows`` 的输出。
        frames: ``{ts_code: DataFrame}``，必须含 date/open/high/low/close/volume。
        rules: 可选的外部规则实例；默认按 ``limit_table`` 新建同口径规则。
    """
    if not isinstance(windows, Mapping) or 'windows' not in windows:
        raise L3ExecutionError('windows 必须是 l3_windows.build_windows 的输出')
    if not isinstance(signal, Mapping):
        raise L3ExecutionError('signal 必须是 {window_id: 目标仓位} 映射')
    if not isinstance(frames, Mapping) or not frames:
        raise L3ExecutionError('frames 必须是非空 {ts_code: DataFrame} 映射')
    if isinstance(lot_size, bool) or not isinstance(lot_size, int) or lot_size < 1:
        raise L3ExecutionError(f'lot_size 必须是正整数，实际 {lot_size!r}')
    if initial_capital <= 0:
        raise L3ExecutionError(f'initial_capital 必须为正，实际 {initial_capital!r}')

    codes = sorted(frames)
    normalized = {code: _normalize_frame(code, frames[code]) for code in codes}
    calendar = sorted({day for frame in normalized.values()
                       for day in _frame_dates(frame)})
    if not calendar:
        raise L3ExecutionError('交易日历为空')
    primary = primary_symbol or windows.get('primary_symbol') or (
        codes[0] if len(codes) == 1 else None)
    if primary is not None and primary not in normalized:
        raise L3ExecutionError(f'主标的 {primary} 不在 frames 内')

    opens: dict[str, dict[date, float]] = {}
    closes: dict[str, dict[date, float]] = {}
    for code, frame in normalized.items():
        opens[code] = {}
        closes[code] = {}
        for row in frame.iter_rows(named=True):
            day = _as_date(row['date'])
            price = row['open']
            if price is None or not math.isfinite(float(price)) or float(price) <= 0:
                raise L3ExecutionError(f'{code} {day}: 开盘价缺失或非正，禁止成交归集')
            opens[code][day] = float(price)
            closes[code][day] = float(row['close'])

    schedules, targets_by_window, target_turnover, execution_targets = (
        _build_schedule(windows, signal, codes, primary, calendar))

    params = default_cost_params()
    if cost_params:
        unknown = sorted(set(cost_params) - set(params))
        if unknown:
            raise L3ExecutionError(f'cost_params 含未知键：{unknown}')
        params.update({key: float(value) for key, value in cost_params.items()})
    cost_model = CostModel(params)

    use_table = limit_table_enabled() if limit_table is None else bool(limit_table)
    result = _run_engine(
        normalized, schedules,
        initial_capital=initial_capital, lot_size=lot_size,
        cost_model=cost_model, st_status=st_status,
        limit_table=use_table, pending_ttl_days=pending_ttl_days,
        blocked_sell_ttl_days=blocked_sell_ttl_days)
    if not result:
        raise L3ExecutionError('回测引擎未返回结果（信号表为空或全部无效）')

    cost_inputs = dict(result.get('cost_inputs') or {})
    data_quality = _cost_input_quality(cost_inputs)
    trades = _normalized_trades(result)
    curve = _position_curve(trades, calendar, codes)
    equity_by_day: dict[date, float] = {}
    for row in result.get('equity_curve') or []:
        equity_by_day[_as_date(row['date'])] = float(row['equity'])
    if not equity_by_day:
        raise L3ExecutionError('引擎未返回 equity_curve，无法按组合市值口径归集')
    window_returns = _window_returns(
        windows, trades, curve, calendar, opens, closes, codes,
        equity_by_day=equity_by_day,
        final_equity=float(result.get('final_equity') or equity_by_day[
            max(equity_by_day)]))

    if rules is None:
        rules = (LimitTableRules(lot_size=lot_size) if use_table
                 else ExecutionRules(lot_size=lot_size))
    unfilled = _collect_unfilled(
        result, trades, curve, calendar, normalized, windows,
        execution_targets, initial_capital=initial_capital,
        lot_size=lot_size, cost_model=cost_model, st_status=st_status,
        rules=rules)
    cash = _cash_reconciliation(
        trades, normalized, result, initial_capital=initial_capital)
    if not cash['identity_ok']:
        raise L3ExecutionError(
            f'现金对账不闭合：差额 {cash["identity_diff"]:.6f}')

    delisting_codes = sorted(
        code for code, frame in normalized.items()
        if frame['date'].to_list()[-1] < _as_date(windows['data_end'])
        and curve.get((code, _as_date(frame['date'].to_list()[-1])), 0) != 0)

    round_trip_bps = (params['commission_rate'] + params['slippage']) * 2 * 1e4
    # 实测滑点：按每笔 ``slippage_rate × 成交额`` 汇总，用于核对分档是否真的生效。
    slippage_amount = {
        side: math.fsum(
            t['price'] * t['shares'] * t['slippage_rate']
            for t in trades if t['side'] == side)
        for side in ('buy', 'sell')
    }
    slippage_bps = {
        side: (slippage_amount[side] / cash[f'{side}_notional'] * 1e4
               if cash[f'{side}_notional'] else 0.0)
        for side in ('buy', 'sell')
    }
    two_way_denominator = (cash['buy_notional'] + cash['sell_notional']) / 2.0
    slippage_bps['two_way'] = (
        math.fsum(slippage_amount.values()) / two_way_denominator * 1e4
        if two_way_denominator else 0.0)
    cost_record = {
        'version': COST_VERSION,
        'round_trip_bps': round(round_trip_bps, 6),
        'commission_rate': params['commission_rate'],
        'slippage': params['slippage'],
        'min_commission': params['min_commission'],
        'stamp_tax_rate': params['stamp_tax_rate'],
        'transfer_fee_rate': params['transfer_fee_rate'],
        'impact_coef': params['impact_coef'],
        'source': 'src/backtest/costs/cost_model.py::RESEARCH_ROUND_TRIP_BPS',
        'fill_price_adjustment': 'none（滑点计入成本，不改成交价）',
        'realized_slippage_bps': {
            key: round(float(value), 6) for key, value in slippage_bps.items()
        },
        'slippage_tiering': {
            'tiered_symbols': int(cost_inputs.get('tiered_count') or 0),
            'fallback_symbols': int(cost_inputs.get('fallback_count') or 0),
            'input_columns': ['total_mv (元, shift 1)',
                              'total_mv_yi (亿元, shift 1)',
                              'amount (元, shift 1)', 'category'],
            'lag_bars': 1,
            'note': ('分档输入随行情透传到撮合内核；整段缺失的标的落兜底档，'
                     '并在 data_quality.warnings 显式留痕'),
        },
    }
    actual_turnover = (
        (cash['buy_notional'] + cash['sell_notional'])
        / (2.0 * initial_capital))
    if windows.get('line') == 'cs_top_decile_long':
        delisting_rule = 'a47_priority_recovery'
        delisting_basis = (
            '有整理期成交价按开盘价优先、收盘价次之；有清算价值按清算值；'
            '都无按最后收盘×0.5 核销并标 basis=折价')
        delisting_price_rule = 'open_then_close_then_last_close_x0.5'
    else:
        delisting_rule = 'window_void_and_last_close_mark'
        delisting_basis = (
            'S3 窗内退市作废；末窗剩余持仓按最后可得收盘盯市，不补价、不回收现金')
        delisting_price_rule = 'last_available_close'
    evidence = {
        'execution_rule': {
            'version': EXECUTION_VERSION,
            'signal_rule': 'window.signal_date 收盘信号（交易日历紧邻前一交易日）',
            'fill_rule': 'next_trading_day_open',
            'price_field': 'open（有 raw_open 时引擎优先 raw_open）',
            'price_basis': 'qfq 主列；除权日以前一根 bar 收盘为前收',
            'lot_size': lot_size,
            'partial_fill': '整手向下取整 + 现金逐手回退；不足一手不成交并记账',
            'pending_ttl_days': pending_ttl_days,
            'blocked_sell_ttl_days': blocked_sell_ttl_days,
            'limit_table': bool(use_table),
            'limit_table_stats': dict(result.get('limit_table_stats') or {}),
            't_plus_one': '引擎 AccountBook 守卫：当日买入不可当日卖出',
            'unfilled_policy': '保留原持仓并逐条记录原因与数量，不静默丢弃',
            'engine': 'PortfolioBacktestEngine/EventBacktestRunner',
            'noop_orders_filtered': [
                'already_holding', 'no_position', 'zero_order'],
        },
        'cost_model': cost_record,
        'turnover_model': {
            'basis': 'half_turnover_units',
            'definition': '目标=0.5*Σ|w_t−w_{t−1}|；实际=Σ成交额/(2*初始资金)',
            'unit': 'round_trip',
        },
        'target_turnover': float(target_turnover),
        'actual_turnover': float(actual_turnover),
        'turnover_gap': float(actual_turnover - target_turnover),
        'unfilled_orders': unfilled,
        'cash_reconciliation': cash,
        'delisting_recovery_rule': delisting_rule,
        'delisting_recovery_basis': delisting_basis,
        'delisting_price_rule': delisting_price_rule,
        'st_source': ('caller_supplied' if st_status
                      else 'unknown_board_default'),
    }
    missing = [key for key in EXECUTION_EVIDENCE_KEYS if key not in evidence]
    unknown = [key for key in evidence if key not in EVIDENCE_FIELDS]
    if missing or unknown:
        raise L3ExecutionError(
            f'execution evidence 与契约不一致：缺 {missing} 多 {unknown}')

    return {
        'evidence': evidence,
        'window_returns': window_returns,
        'trades': trades,
        'cost_inputs': cost_inputs,
        'data_quality': data_quality,
        'targets': targets_by_window,
        'delisting_codes': delisting_codes,
        'limit_table_stats': dict(result.get('limit_table_stats') or {}),
        'fill_confidence': result.get('fill_confidence'),
        'st_unknown': bool(result.get('st_unknown')),
        'scaled_buy_orders': int(result.get('scaled_buy_orders') or 0),
    }


def execution_evidence(result: Mapping[str, Any]) -> dict[str, Any]:
    """只返回 S4 负责的 evidence 键，交给 S7 汇总；不新造字段。"""
    evidence = result.get('evidence') or {}
    missing = [key for key in EXECUTION_EVIDENCE_KEYS if key not in evidence]
    if missing:
        raise L3ExecutionError(f'execution evidence 缺键：{missing}')
    return {key: evidence[key] for key in EXECUTION_EVIDENCE_KEYS}


__all__ = [
    'EXECUTION_EVIDENCE_KEYS',
    'EXECUTION_VERSION',
    'L3ExecutionError',
    'REQUIRED_BAR_FIELDS',
    'default_cost_params',
    'execute',
    'execution_evidence',
]
