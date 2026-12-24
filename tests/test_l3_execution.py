"""L3 执行与成交（tools/l3_execution.py）的定向测试。

覆盖：正常成交、涨停无法买入、跌停无法卖出、停牌日、ST 档差异、T+1 限制、
逐笔顺序与费用/整手边界，以及与 S1 契约 evidence 键的对齐。
"""

from datetime import date, timedelta

import polars as pl
import pytest

from src.backtest.engine.execution_types import AccountBook
from tools import l3_contract as contract
from tools import l3_execution as execution
from tools import l3_frozen_sample as freeze
from tools import l3_windows as windows

CODE = '510050.SH'
STOCK = '600000.SH'


def _weekdays(start: date, count: int) -> list[date]:
    days: list[date] = []
    current = start
    while len(days) < count:
        if current.weekday() < 5:
            days.append(current)
        current += timedelta(days=1)
    return days


def _frame(days, opens, closes, volumes=None):
    volumes = volumes or [10_000.0] * len(days)
    highs = [max(open_, close)
             for open_, close in zip(opens, closes, strict=True)]
    lows = [min(open_, close)
            for open_, close in zip(opens, closes, strict=True)]
    return pl.DataFrame({
        'date': list(days),
        'open': [float(value) for value in opens],
        'high': highs,
        'low': lows,
        'close': [float(value) for value in closes],
        'volume': [float(value) for value in volumes],
    })


def _manual_windows(days):
    return {
        'line': 'ts_long_flat',
        'h': 1,
        'primary_symbol': CODE,
        'data_end': days[-1].isoformat(),
        'windows': [
            {
                'window_id': f'{CODE}#{index:04d}',
                'index': index,
                'segment': 0,
                'start': day.isoformat(),
                'end': day.isoformat(),
                'days': [day.isoformat()],
                'signal_date': days[index - 1].isoformat() if index else None,
                'void': False,
            }
            for index, day in enumerate(days)
        ],
    }


def _signal(windows_payload, targets):
    return {
        item['window_id']: targets[index]
        for index, item in enumerate(windows_payload['windows'])
        if index in targets
    }


def _run(days, opens, closes, targets, *, code=CODE, **kwargs):
    frames = {code: _frame(days, opens, closes)}
    payload = _manual_windows(days)
    signal = _signal(payload, targets)
    kwargs.setdefault('limit_table', False)
    return execution.execute(signal, payload, frames, **kwargs)


def test_normal_fill_and_cost_accounting():
    days = _weekdays(date(2024, 1, 2), 40)
    opens = [10.0] * len(days)
    opens[2] = 11.0
    closes = [10.0] * len(days)
    closes[2] = 11.0
    result = _run(days, opens, closes, {1: 1.0, 2: 0.0})

    trades = result['trades']
    assert len(trades) == 2
    buy, sell = trades
    assert (buy['side'], buy['date']) == ('buy', days[1])
    assert (sell['side'], sell['date']) == ('sell', days[2])
    assert buy['price'] == pytest.approx(10.0)
    assert sell['price'] == pytest.approx(11.0)
    assert buy['shares'] % 100 == 0 and buy['shares'] > 0
    assert sell['shares'] == buy['shares']

    buy_cost_rate = buy['cost'] / (buy['price'] * buy['shares'])
    sell_cost_rate = sell['cost'] / (sell['price'] * sell['shares'])
    assert buy_cost_rate == pytest.approx(0.000825, abs=1e-12)
    assert sell_cost_rate == pytest.approx(0.000825, abs=1e-12)
    cash = result['evidence']['cash_reconciliation']
    assert cash['cost_bps_two_way'] == pytest.approx(16.5, abs=1e-9)
    assert cash['identity_ok'] is True

    entry = next(row for row in result['window_returns']
                 if row['index'] == 1)
    weight = buy['shares'] * 10.0 / execution.DEFAULT_INITIAL_CAPITAL
    expected = weight * (11.0 / 10.0 - 1.0) - (
        buy['cost'] / execution.DEFAULT_INITIAL_CAPITAL)
    assert entry['net_return'] == pytest.approx(expected, abs=1e-12)

    assert result['evidence']['target_turnover'] == pytest.approx(1.0)
    expected_actual = (
        buy['price'] * buy['shares'] + sell['price'] * sell['shares']
    ) / (2.0 * execution.DEFAULT_INITIAL_CAPITAL)
    assert result['evidence']['actual_turnover'] == pytest.approx(
        expected_actual)
    assert result['evidence']['turnover_gap'] == pytest.approx(
        expected_actual - 1.0)


def test_limit_up_cannot_buy_records_reason_and_quantity():
    days = _weekdays(date(2024, 1, 2), 40)
    opens = [10.0] * len(days)
    opens[1] = 11.0
    closes = [10.0] * len(days)
    closes[1] = 11.0
    result = _run(days, opens, closes, {1: 1.0, 2: 0.0})

    assert [t for t in result['trades'] if t['side'] == 'buy'] == []
    blocked = [row for row in result['evidence']['unfilled_orders']
               if row['date'] == days[1].isoformat() and row['side'] == 'buy']
    assert len(blocked) == 1
    row = blocked[0]
    assert row['blocked_by'] == 'limit_up'
    assert row['intended_qty'] > 0 and row['intended_qty'] % 100 == 0
    assert row['unfilled_qty'] == row['intended_qty']
    assert row['window_id'] == f'{CODE}#0001'
    entry = next(item for item in result['window_returns'] if item['index'] == 1)
    assert entry['net_return'] == pytest.approx(0.0, abs=1e-12)


def test_limit_down_cannot_sell_and_retries_next_day():
    days = _weekdays(date(2024, 1, 2), 40)
    opens = [10.0] * len(days)
    closes = [10.0, 10.0, 9.0, 9.5] + [9.5] * (len(days) - 4)
    opens[2] = 9.0
    opens[3] = 9.5
    result = _run(days, opens, closes, {1: 1.0, 2: 0.0})

    buys = [t for t in result['trades'] if t['side'] == 'buy']
    sells = [t for t in result['trades'] if t['side'] == 'sell']
    assert len(buys) == 1 and buys[0]['date'] == days[1]
    assert len(sells) == 1 and sells[0]['date'] == days[3]
    assert sells[0]['shares'] == buys[0]['shares']

    blocked = [row for row in result['evidence']['unfilled_orders']
               if row['date'] == days[2].isoformat() and row['side'] == 'sell']
    assert blocked and blocked[0]['blocked_by'] == 'limit_down'
    assert blocked[0]['intended_qty'] == buys[0]['shares']
    assert blocked[0]['unfilled_qty'] == buys[0]['shares']
    assert blocked[0]['blocked_days'] == 1


def test_suspended_day_blocks_entry():
    days = _weekdays(date(2024, 1, 2), 40)
    opens = [10.0] * len(days)
    closes = [10.0] * len(days)
    volumes = [10_000.0] * len(days)
    volumes[1] = 0.0
    frames = {CODE: _frame(days, opens, closes, volumes)}
    payload = _manual_windows(days)
    result = execution.execute(
        _signal(payload, {1: 1.0, 2: 0.0}), payload, frames, limit_table=False)

    blocked = [row for row in result['evidence']['unfilled_orders']
               if row['date'] == days[1].isoformat()]
    assert blocked and blocked[0]['blocked_by'] == 'suspended'
    assert blocked[0]['intended_qty'] > 0
    assert result['trades'] == []


def test_held_stock_suspended_mid_window_uses_last_close():
    """持仓标的窗内停牌（缺行）时按停牌前收盘计价，不得因缺开盘价中断。"""
    days = _weekdays(date(2024, 1, 2), 12)
    suspended = {days[3], days[4]}
    stock_days = [day for day in days if day not in suspended]
    frames = {
        CODE: _frame(days, [10.0] * len(days), [10.0] * len(days)),
        STOCK: _frame(stock_days, [10.0] * len(stock_days),
                      [10.0] * len(stock_days)),
    }
    payload = {
        'line': 'cs_top_decile_long',
        'h': 1,
        'data_end': days[-1].isoformat(),
        'windows': [
            {
                'window_id': f'w{index:04d}',
                'index': index,
                'segment': 0,
                'start': day.isoformat(),
                'end': day.isoformat(),
                'days': [day.isoformat()],
                'signal_date': days[index - 1].isoformat() if index else None,
                'void': False,
            }
            for index, day in enumerate(days)
        ],
    }
    signal = {
        payload['windows'][1]['window_id']: {CODE: 0.5, STOCK: 0.5},
        payload['windows'][6]['window_id']: {},
    }
    result = execution.execute(signal, payload, frames, limit_table=False)

    rows = {row['index']: row for row in result['window_returns']}
    assert len(rows) == len(days)
    for index in (3, 4):
        assert rows[index]['gross_return'] == pytest.approx(0.0, abs=1e-12)
        assert rows[index]['net_return'] == pytest.approx(0.0, abs=1e-12)


def test_st_narrowing_changes_fillability():
    days = _weekdays(date(2024, 1, 2), 40)
    opens = [10.0] * len(days)
    opens[1] = 10.5
    closes = [10.0, 10.5] + [10.5] * (len(days) - 2)
    payload = _manual_windows(days)
    payload['primary_symbol'] = STOCK
    frames = {STOCK: _frame(days, opens, closes)}
    signal = _signal(payload, {1: 1.0, 2: 0.0})

    st_result = execution.execute(
        signal, payload, frames, st_status={STOCK: True}, limit_table=False)
    assert [t for t in st_result['trades'] if t['side'] == 'buy'] == []
    blocked = [row for row in st_result['evidence']['unfilled_orders']
               if row['date'] == days[1].isoformat() and row['side'] == 'buy']
    assert blocked and blocked[0]['blocked_by'] == 'limit_up'

    normal = execution.execute(
        signal, payload, frames, st_status={STOCK: False}, limit_table=False)
    assert [t for t in normal['trades']
            if t['side'] == 'buy' and t['date'] == days[1]]


def test_t_plus_one_guard_in_reused_account_book():
    days = _weekdays(date(2024, 1, 2), 40)
    opens = [10.0] * len(days)
    closes = [10.0] * len(days)
    result = _run(days, opens, closes, {1: 1.0, 2: 0.0})
    buy = next(t for t in result['trades'] if t['side'] == 'buy')
    sell = next(t for t in result['trades'] if t['side'] == 'sell')
    assert sell['date'] > buy['date']

    book = AccountBook(100_000.0, [STOCK])
    book.buy(STOCK, 10.0, 100, 0.0, trade_date=days[1])
    with pytest.raises(ValueError, match='T\\+1'):
        book.sell(STOCK, 10.0, 100, 0.0, trade_date=days[1])
    book.sell(STOCK, 10.0, 100, 0.0, trade_date=days[2])
    assert book.position(STOCK) == 0


def test_trade_order_lot_and_cost_boundaries():
    days = _weekdays(date(2024, 1, 2), 40)
    opens = [10.0] * len(days)
    closes = [10.0] * len(days)
    result = _run(days, opens, closes, {1: 1.0, 2: 0.0, 3: 1.0, 4: 0.0})

    keys = [(t['date'], t['ts_code'], 0 if t['side'] == 'buy' else 1)
            for t in result['trades']]
    assert keys == sorted(keys)
    assert all(t['shares'] % 100 == 0 for t in result['trades'])

    tiny = execution.execute(
        _signal(_manual_windows(days), {1: 1.0}),
        _manual_windows(days),
        {CODE: _frame(days, opens, closes)},
        initial_capital=1005.0, limit_table=False)
    buys = [t for t in tiny['trades'] if t['side'] == 'buy']
    assert len(buys) == 1 and buys[0]['shares'] == 100


def test_evidence_keys_match_contract():
    days = _weekdays(date(2024, 1, 2), 40)
    result = _run(days, [10.0] * 40, [10.0] * 40, {1: 1.0})
    evidence = execution.execution_evidence(result)
    assert tuple(evidence) == execution.EXECUTION_EVIDENCE_KEYS
    assert set(evidence) <= set(contract.EVIDENCE_FIELDS)
    assert evidence['cost_model']['round_trip_bps'] == pytest.approx(16.5)
    assert evidence['st_source'] == 'unknown_board_default'
    assert evidence['execution_rule']['fill_rule'] == 'next_trading_day_open'


def test_windows_from_s3_are_consumed():
    days = _weekdays(date(2024, 1, 2), 40)
    frame = _frame(days, [10.0] * 40, [10.0] * 40)
    spec = {
        'hold_period_h': 1,
        'signal_definition': {
            'input_fields': list(execution.REQUIRED_BAR_FIELDS)},
        'stock_universe': {'codes': [CODE], 'start': days[0].isoformat()},
    }

    def provider(requested, start, end, frequency, adjustment, as_of):
        return dict.fromkeys(requested, frame)

    frozen = freeze.build_frozen_sample(
        spec, days[-1].isoformat(), provider=provider)
    frames = freeze.load_frozen_sample(frozen, provider=provider)
    built = windows.build_windows(
        frozen, frames, h=1, analysis_start=days[0].isoformat(),
        segment_rule='alternative_three',
        segment_boundaries=[days[13].isoformat(), days[26].isoformat()])
    signal = {
        item['window_id']: (1.0 if item['index'] == 1 else 0.0)
        for item in built['windows']
    }
    result = execution.execute(signal, built, frames, limit_table=False)
    assert len(result['window_returns']) == built['K']
    assert [row['window_id'] for row in result['window_returns']] == [
        item['window_id'] for item in built['windows'] if not item['void']]


def _run_stock(days, opens, closes, targets, *, total_mv=None):
    """个股执行：可选注入 ``total_mv``（元）以验证分档滑点是否贯通。"""
    frame = _frame(days, opens, closes)
    if total_mv is not None:
        frame = frame.with_columns(
            pl.Series('total_mv', [float(value) for value in total_mv]))
    payload = _manual_windows(days)
    signal = _signal(payload, targets)
    return execution.execute(
        signal, payload, {STOCK: frame}, primary_symbol=STOCK,
        limit_table=False)


def test_stock_slippage_uses_total_mv_tier():
    """市值列透传后个股滑点按分档计费，且不产生兜底档告警。"""
    days = _weekdays(date(2024, 1, 2), 6)
    result = _run_stock(
        days, [10.0] * 6, [10.0] * 6, {1: 1.0, 2: 0.0},
        total_mv=[800e8] * 6)
    buy = next(t for t in result['trades'] if t['side'] == 'buy')
    sell = next(t for t in result['trades'] if t['side'] == 'sell')
    # 总市值 800 亿元 ≥ 500 亿档 → 15bp/边，而不是缺失时的 30bp
    assert buy['slippage_rate'] == pytest.approx(0.0015)
    assert sell['slippage_rate'] == pytest.approx(0.0015)
    assert result['data_quality'] is None
    assert result['cost_inputs']['tiered_symbols'] == [STOCK]


def test_missing_total_mv_warns_fallback_not_silent():
    """市值整段缺失时必须显式报「降级到兜底档」并留痕 data_quality.warnings。"""
    days = _weekdays(date(2024, 1, 2), 6)
    result = _run_stock(days, [10.0] * 6, [10.0] * 6, {1: 1.0, 2: 0.0})
    buy = next(t for t in result['trades'] if t['side'] == 'buy')
    assert buy['slippage_rate'] == pytest.approx(0.003)
    warnings = result['data_quality']['warnings']
    assert warnings[0]['stage'] == 'cost_slippage_fallback'
    assert '降级到兜底档' in warnings[0]['impact']
    assert STOCK in warnings[0]['error']
    assert result['cost_inputs']['fallback_symbols'] == [STOCK]



# --- 窗口收益分母口径：默认初始资本 / 可选引擎权益 -------------------------

def _basis_fixture(*, trade_cost: float = 0.0):
    """两区间单标的窗口：d1(建仓)->d2 涨 10%，d2->d3 再涨等比例。

    初始资本 1000、持仓 10 股，d1 开盘 10 元 => 历史口径权重 0.1；
    权益口径给 d1 权益 100（权重 1.0）、d2 权益 200（权重 0.55）。
    """
    d1, d2, d3 = date(2020, 1, 2), date(2020, 1, 3), date(2020, 1, 6)
    payload = {'windows': [{
        'window_id': 'W1', 'index': 0, 'segment': 0, 'void': False,
        'days': [d1.isoformat(), d2.isoformat()],
    }]}
    curve = {('A', d1): 10, ('A', d2): 10, ('A', d3): 10}
    opens = {'A': {d1: 10.0, d2: 11.0, d3: 12.0}}
    closes = {'A': {d1: 10.0, d2: 11.0, d3: 12.0}}
    trades = ([{'date': d1, 'cost': trade_cost}] if trade_cost else [])
    return payload, curve, [d1, d2, d3], opens, closes, trades


def test_window_returns_default_basis_is_initial_capital():
    payload, curve, calendar, opens, closes, _ = _basis_fixture()
    rows = execution._window_returns(
        payload, [], curve, calendar, opens, closes, ['A'],
        initial_capital=1000.0)
    row = rows[0]
    assert row['weight_start'] == pytest.approx(0.1)
    expected = 1.01 * (1.0 + 0.11 * (12.0 / 11.0 - 1.0)) - 1.0
    assert row['gross_return'] == pytest.approx(expected)
    assert row['net_return'] == pytest.approx(expected)


def test_window_returns_equity_basis_uses_daily_equity_as_denominator():
    payload, curve, calendar, opens, closes, _ = _basis_fixture()
    equity = {calendar[0]: 100.0, calendar[1]: 200.0, calendar[2]: 200.0}
    rows = execution._window_returns(
        payload, [], curve, calendar, opens, closes, ['A'],
        initial_capital=1000.0, equity_by_day=equity)
    row = rows[0]
    assert row['weight_start'] == pytest.approx(1.0)
    expected = 1.10 * (1.0 + 0.55 * (12.0 / 11.0 - 1.0)) - 1.0
    assert row['gross_return'] == pytest.approx(expected)
    # 权益口径单期收益约为真实涨幅 20%，不再被 10 倍杠杆放大
    assert row['net_return'] == pytest.approx(expected)


def test_window_returns_equity_basis_does_not_double_charge_cost():
    payload, curve, calendar, opens, closes, trades = _basis_fixture(
        trade_cost=5.0)
    base = execution._window_returns(
        payload, trades, curve, calendar, opens, closes, ['A'],
        initial_capital=1000.0)[0]
    equity = {calendar[0]: 100.0, calendar[1]: 200.0, calendar[2]: 200.0}
    equity_row = execution._window_returns(
        payload, trades, curve, calendar, opens, closes, ['A'],
        initial_capital=1000.0, equity_by_day=equity)[0]
    assert base['net_return'] < base['gross_return'] - 0.004
    assert equity_row['net_return'] == pytest.approx(equity_row['gross_return'])


def test_window_returns_equity_basis_missing_equity_raises():
    payload, curve, calendar, opens, closes, _ = _basis_fixture()
    with pytest.raises(execution.L3ExecutionError, match='引擎权益缺失'):
        execution._window_returns(
            payload, [], curve, calendar, opens, closes, ['A'],
            initial_capital=1000.0, equity_by_day={calendar[0]: 100.0})


def test_execute_return_basis_default_matches_legacy():
    days = _weekdays(date(2024, 1, 2), 40)
    frame = _frame(days, [10.0] * 40, [10.0] * 40)

    class _Spy(dict):
        pass

    payload = _manual_windows(days)
    signal = _signal(payload, {1: 1.0})
    legacy = execution.execute(signal, payload, {CODE: frame},
                               limit_table=False)
    same = execution.execute(signal, payload, {CODE: frame},
                             limit_table=False,
                             return_basis='initial_capital')
    assert legacy['window_returns'] == same['window_returns']
    with pytest.raises(execution.L3ExecutionError, match='return_basis'):
        execution.execute(signal, payload, {CODE: frame},
                          limit_table=False, return_basis='nav')
