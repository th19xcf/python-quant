"""L8 订单闭环：回测结果直出订单 + 目标 / 成交 / 持仓三方自动对账（适配层）。"""

import json
import math
from datetime import date, timedelta

import polars as pl
import pytest

from src.backtest.reporting.order_adapter import (
    RECON_COLUMNS,
    reconcile_result,
)
from tools import live_order_reconcile as lr

DAY1 = date(2026, 12, 10)
DAY2 = date(2026, 12, 11)


def _trade(day, code, side, shares, position, price=4.0):
    return {'date': day, 'stock_code': code, 'signal': side, 'shares': shares,
            'position': position, 'price': price, 'capital': 0.0}


def _normal_result():
    """两标的、两个成交日：先建仓再清仓，目标与成交、持仓完全一致。"""
    return {
        'trades': [
            _trade(DAY1, '510300.SH', 'buy', 1000, 1000),
            _trade(DAY1, '510880.SH', 'buy', 2000, 2000),
            _trade(DAY2, '510880.SH', 'sell', 2000, 0),
        ],
        'position_snapshots': [
            {'date': DAY1, 'positions': {'510300.SH': 1000, '510880.SH': 2000}},
            {'date': DAY2, 'positions': {'510300.SH': 1000}},
        ],
    }


NORMAL_TARGETS = {
    (DAY1.isoformat(), '510300.SH'): 1000,
    (DAY1.isoformat(), '510880.SH'): 2000,
    (DAY2.isoformat(), '510300.SH'): 1000,
    (DAY2.isoformat(), '510880.SH'): 0,
}


def test_normal_three_way_pass():
    outcome = reconcile_result(_normal_result(), targets=NORMAL_TARGETS)
    assert outcome['status'] == 'ok'
    assert outcome['pass'] is True
    assert outcome['order_count'] == outcome['matched'] == 4
    assert outcome['mismatch_count'] == 0
    assert all(tuple(row) == RECON_COLUMNS for row in outcome['rows'])
    sold = next(row for row in outcome['rows']
                if row['date'] == DAY2.isoformat() and row['ts_code'] == '510880.SH')
    assert (sold['target_shares'], sold['fill_shares'],
            sold['position_shares']) == (0, -2000, 0)
    assert sold['target_diff'] == 0 and sold['position_diff'] == 0


def test_missing_price_marks_requires_data():
    targets = dict(NORMAL_TARGETS)
    targets[(DAY1.isoformat(), '510300.SH')] = None
    outcome = reconcile_result(_normal_result(), targets=targets)
    assert outcome['status'] == 'requires_data'
    assert outcome['pass'] is False
    assert outcome['missing'] == [{'date': DAY1.isoformat(), 'ts_code': '510300.SH'}]
    row = next(r for r in outcome['rows']
               if r['date'] == DAY1.isoformat() and r['ts_code'] == '510300.SH')
    assert row['match'] is False and row['reason'] == 'missing_price'
    assert row['target_shares'] == ''


def test_quantity_mismatch_rejected():
    targets = dict(NORMAL_TARGETS)
    targets[(DAY1.isoformat(), '510300.SH')] = 1500
    outcome = reconcile_result(_normal_result(), targets=targets)
    assert outcome['status'] == 'ok'
    assert outcome['pass'] is False
    assert outcome['matched'] == 3 and outcome['mismatch_count'] == 1
    row = next(r for r in outcome['rows']
               if r['date'] == DAY1.isoformat() and r['ts_code'] == '510300.SH')
    assert row['target_diff'] == -500
    assert row['reason'] == 'target_mismatch'


def test_empty_orders_not_counted_as_pass():
    outcome = reconcile_result({})
    assert outcome['status'] == 'empty'
    assert outcome['rows'] == [] and outcome['pass'] is False
    assert outcome['order_count'] == 0
    assert math.isnan(outcome['match_rate'])


def test_position_identity_broken_flagged():
    result = {'trades': [_trade(DAY1, '510300.SH', 'buy', 500, 1200)],
              'position_snapshots': []}
    outcome = reconcile_result(result)
    assert outcome['pass'] is False
    assert outcome['rows'][0]['position_diff'] == 700
    assert outcome['rows'][0]['reason'] == 'position_mismatch'


def test_unfilled_order_explains_target_gap():
    result = {'trades': [],
              'expired_orders': [{'date': DAY1, 'side': 'buy',
                                  'ts_code': '510300.SH',
                                  'reason': 'pending_ttl', 'qty': 1000}]}
    targets = {(DAY1.isoformat(), '510300.SH'): 1000}
    outcome = reconcile_result(result, targets=targets)
    assert outcome['pass'] is False
    assert outcome['explained'] == 1
    assert outcome['rows'][0]['reason'] == 'unfilled:expired:pending_ttl'


def test_closure_mode_reads_result_json(tmp_path, monkeypatch):
    payload = _normal_result()
    payload['trades'] = [
        {**row, 'date': row['date'].isoformat()} for row in payload['trades']]
    payload['position_snapshots'] = [
        {**row, 'date': row['date'].isoformat()}
        for row in payload['position_snapshots']]
    result_path = tmp_path / 'run.json'
    result_path.write_text(json.dumps(payload), encoding='utf-8')
    monkeypatch.setattr(lr, 'ORDERS', tmp_path / 'orders')
    monkeypatch.setattr(lr, 'RECON', tmp_path / 'reconciliation')

    outcome = lr.closure_from_result(result_path)
    assert outcome['reconciliation']['status'] == 'ok'
    assert outcome['reconciliation']['pass'] is True
    assert len(outcome['orders']) == 3

    assert lr.main(['--mode', 'closure', '--result', str(result_path)]) == 0
    recon_csv = tmp_path / 'reconciliation' / 'closure_run.csv'
    assert recon_csv.is_file()
    header = recon_csv.read_text(encoding='utf-8').splitlines()[0]
    assert header == ','.join(RECON_COLUMNS)


def _weekdays(count):
    days, day = [], date(2024, 1, 2)
    while len(days) < count:
        if day.weekday() < 5:
            days.append(day)
        day += timedelta(days=1)
    return days


def _frame(days, opens):
    return pl.DataFrame({
        'date': days,
        'open': opens,
        'high': [price * 1.005 for price in opens],
        'low': [price * 0.995 for price in opens],
        'close': opens,
        'volume': [1e8] * len(days),
    })


def test_engine_export_reconciles_in_memory():
    """跑一次 R4 即直出订单与三方对账，不再写 R4 股数 CSV 再读回。"""
    days = _weekdays(10)
    data = {
        '510998.SH': _frame(days, [2.0 + 0.01 * i for i in range(len(days))]),
        '510999.SH': _frame(days, [1.0 + 0.01 * i for i in range(len(days))]),
    }
    signals = [
        {'date': days[2].isoformat(), 'ts_code': '510998.SH',
         'weight': '0.500000', 'sleeve': 'etf_base'},
        {'date': days[2].isoformat(), 'ts_code': '510999.SH',
         'weight': '0.500000', 'sleeve': 'etf_base'},
    ]
    payload = lr.engine_export(signals, capital=1_000_000,
                               end=days[-1].isoformat(), sleeve='etf_base',
                               data=data)
    rec = payload['reconciliation']
    assert rec['status'] == 'ok' and rec['pass'] is True
    assert rec['order_count'] > 0
    assert all(row['position_diff'] == 0 for row in rec['rows'])
    assert {row['ts_code'] for row in rec['rows']} == {'510998.SH', '510999.SH'}


@pytest.mark.requires_data
def test_real_signal_generation_rounds_to_lots():
    """真实前向记录 + fund 行情可用时，直出订单须按整手取整（离线自动跳过）。"""
    signals = lr.load_signals()
    assert signals, '真实前向记录缺失时本用例应由 requires_data 标记跳过'
    day = signals[0]['date']
    orders = lr.derive_orders(lr.load_signals(on_date=day), capital=1_000_000,
                              price_of=lr._fund_price)
    assert all(int(order['target_shares']) % 100 == 0 for order in orders)
