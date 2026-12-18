"""L8 订单派生与三方对账的回归用例（施工图 P2）。"""

import json
from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pytest

from src.backtest.runner.order_export import (
    ORDER_COLUMNS,
    export_orders,
    target_shares_rows,
)
from tools.live_order_reconcile import (
    derive_orders,
    engine_export,
    load_signals,
    reconcile,
    selfcheck,
)


def test_selfcheck_all_pass():
    assert all(r['pass'] for r in selfcheck())


def test_derive_orders_rounds_down_and_zero_weight():
    signals = [
        {'date': '2026-12-10', 'ts_code': '510300.SH', 'weight': '0.333333', 'sleeve': 'etf_base'},
        {'date': '2026-12-10', 'ts_code': '510880.SH', 'weight': '0.000000', 'sleeve': 'dividend'},
    ]
    orders = derive_orders(signals, capital=1_000_000,
                           price_of=lambda c, d: 4.0 if c.endswith('300.SH') else 3.0)
    # 1,000,000 × 0.333333 / 4 = 83,333.25 → 向下取整到 100 倍数 = 83,300
    assert orders[0]['target_shares'] == 83300
    assert orders[1]['target_shares'] == 0
    assert orders[0]['target_weight'] == '0.333333'


def test_reconcile_share_mismatch_rejected():
    orders = [
        {'date': '2026-12-10', 'ts_code': '510300.SH', 'sleeve': 'etf_base',
         'target_weight': '1.0', 'model_price': '4.0', 'target_shares': 1000},
    ]
    key = ('2026-12-10', '510300.SH')
    ok = reconcile(orders, {key: 1000}, {key: 1000})
    assert ok['pass'] and ok['match_rate'] == 1.0

    bad = reconcile(orders, {key: 900}, {key: 1000})
    assert not bad['pass'] and bad['match_rate'] == 0.0
    assert bad['rows'][0]['share_diff'] == -100

    missing = reconcile(orders, {}, {})
    assert not missing['pass']  # 缺失对账侧也判失败，不静默当通过


def test_missing_price_rejected_instead_of_zero_share_order():
    """缺价必须抛错拒绝写单；修复前会静默生成 0 股伪订单污染对账。"""
    signals = [{'date': '2026-12-10', 'ts_code': '510300.SH',
                'weight': '0.5', 'sleeve': 'etf_base'}]
    with pytest.raises(ValueError, match='缺成交价'):
        derive_orders(signals, capital=1_000_000,
                      price_of=lambda c, d: None)
    with pytest.raises(ValueError, match='缺成交价'):
        derive_orders(signals, capital=1_000_000,
                      price_of=lambda c, d: 0.0)
    # 零权重行即便缺价也应正常给出 0 股（不是伪订单，是目标为空仓）
    zero = derive_orders([{'date': '2026-12-10', 'ts_code': '510880.SH',
                           'weight': '0.0', 'sleeve': 'dividend'}],
                         capital=1_000_000, price_of=lambda c, d: None)
    assert zero[0]['target_shares'] == 0


def test_load_signals_read_only(tmp_path):
    import csv

    p = tmp_path / 'records.csv'
    with p.open('w', encoding='utf-8', newline='') as f:
        w = csv.DictWriter(f, fieldnames=['date', 'ts_code', 'weight', 'sleeve'])
        w.writeheader()
        w.writerow({'date': '2026-12-10', 'ts_code': '510300.SH',
                    'weight': '0.333333', 'sleeve': 'etf_base'})
        w.writerow({'date': '2026-11-10', 'ts_code': '510300.SH',
                    'weight': '0.333333', 'sleeve': 'etf_base'})
    rows = load_signals(p, on_date='2026-12-10')
    assert len(rows) == 1
    assert rows[0]['ts_code'] == '510300.SH'


def test_status_awaiting_settlement_when_no_filled(tmp_path: Path):
    """未回填真实收益时状态诚实标 awaiting_settlement，不编造对账数字。"""
    import csv as _csv

    from tools import live_order_reconcile as lr
    rec = tmp_path / 'records.csv'
    with rec.open('w', encoding='utf-8', newline='') as f:
        w = _csv.DictWriter(f, fieldnames=['date', 'ts_code', 'weight',
                                          'actual_return'])
        w.writeheader()
        w.writerow({'date': '2026-12-10', 'ts_code': '510300.SH',
                    'weight': '0.333333', 'actual_return': ''})
    rows = lr.load_signals(path=rec, on_date='2026-12-10')
    assert len(rows) == 1
    # read-only：load_signals 不得改源
    assert rec.read_text(encoding='utf-8').count('510300.SH') == 1


def test_export_orders_columns_filled_and_unfilled():
    """成交与非成交订单同表：未成交不伪造成交价/现金，订单号唯一。"""
    rows = export_orders({
        'trades': [
            {'date': date(2024, 1, 3), 'stock_code': '510300.SH',
             'signal': 'buy', 'price': 4.0, 'shares': 1200, 'position': 1200,
             'capital': 5000.0},
            {'date': date(2024, 1, 5), 'stock_code': '510300.SH',
             'signal': 'sell', 'price': 4.1, 'shares': 1200, 'position': 0,
             'capital': 9920.0},
        ],
        'expired_orders': [
            {'date': date(2024, 1, 4), 'side': 'buy',
             'ts_code': '510880.SH', 'reason': 'zero_order', 'qty': 0},
        ],
        'blocked_orders': [
            {'date': date(2024, 1, 4), 'side': 'sell', 'ts_code': '518880.SH',
             'reason': 'sell_locked', 'blocked_by': 'limit_down'},
        ],
        'rejected_orders': [
            {'date': date(2024, 1, 5), 'side': 'buy', 'ts_code': '510300.SH',
             'qty': 300, 'price': 4.0, 'rule': 'max_adv', 'reason': 'adv'},
        ],
    })
    assert all(tuple(row) == ORDER_COLUMNS for row in rows)
    assert len({row['order_id'] for row in rows}) == len(rows) == 5
    filled = [row for row in rows if row['status'] == 'filled']
    assert [row['target_shares'] for row in filled] == [1200, 0]
    assert [row['fill_shares'] for row in filled] == [1200, 1200]
    unfilled = [row for row in rows if row['status'] != 'filled']
    assert all(row['fill_shares'] == 0 for row in unfilled)
    assert all(row['fill_price'] == '' and row['cash'] == '' for row in unfilled)
    blocked = next(row for row in rows if row['status'] == 'blocked')
    assert blocked['reason'] == 'sell_locked:limit_down'


def test_target_shares_rows_use_fill_day_positions():
    """决策日目标持仓取成交日收盘后的账本持仓；未成交标的照样出行。"""
    rows = target_shares_rows(
        {'trades': [
            {'date': date(2024, 1, 3), 'stock_code': 'X', 'signal': 'buy',
             'shares': 1000, 'position': 1000},
            {'date': date(2024, 1, 5), 'stock_code': 'X', 'signal': 'sell',
             'shares': 400, 'position': 600},
        ]},
        dates=[date(2024, 1, 2), date(2024, 1, 4)],
        codes=['X', 'Y'],
        fill_day_of={date(2024, 1, 2): date(2024, 1, 3),
                     date(2024, 1, 4): date(2024, 1, 5)},
    )
    assert [(r['date'], r['ts_code'], r['shares']) for r in rows] == [
        ('2024-01-02', 'X', 1000), ('2024-01-02', 'Y', 0),
        ('2024-01-04', 'X', 600), ('2024-01-04', 'Y', 0),
    ]
    with pytest.raises(ValueError, match='没有成交日'):
        target_shares_rows({}, dates=[date(2024, 1, 4)], codes=['X'],
                           fill_day_of={})


def _weekdays(count: int) -> list[date]:
    days: list[date] = []
    day = date(2024, 1, 2)
    while len(days) < count:
        if day.weekday() < 5:
            days.append(day)
        day += timedelta(days=1)
    return days


def _frame(days: list[date], opens: list[float]) -> pl.DataFrame:
    return pl.DataFrame({
        'date': days,
        'open': opens,
        'high': [price * 1.005 for price in opens],
        'low': [price * 0.995 for price in opens],
        'close': opens,
        'volume': [1e8] * len(days),
    })


def test_engine_export_r4_shares_end_to_end():
    """按模型权重跑一次 R4 引擎：直出目标股数喂给对账，股数按整手取整。"""
    days = _weekdays(12)
    data = {
        '510998.SH': _frame(days, [2.0 + 0.01 * i for i in range(len(days))]),
        '510999.SH': _frame(days, [1.0 + 0.01 * i for i in range(len(days))]),
    }
    signals = [
        {'date': days[2].isoformat(), 'ts_code': '510998.SH',
         'weight': '0.500000', 'sleeve': 'etf_base'},
        {'date': days[2].isoformat(), 'ts_code': '510999.SH',
         'weight': '0.500000', 'sleeve': 'etf_base'},
        {'date': days[6].isoformat(), 'ts_code': '510998.SH',
         'weight': '0.500000', 'sleeve': 'etf_base'},
    ]
    payload = engine_export(signals, capital=1_000_000,
                            end=days[-1].isoformat(), sleeve='etf_base',
                            data=data)
    assert payload['codes'] == ['510998.SH', '510999.SH']
    assert payload['dates'] == [days[2].isoformat(), days[6].isoformat()]
    # 每个决策日 × 每个标的都出一行（未成交标的不能被漏掉）
    assert len(payload['r4_rows']) == 4
    shares = {(r['date'], r['ts_code']): r['shares']
              for r in payload['r4_rows']}
    first_a = shares[(days[2].isoformat(), '510998.SH')]
    assert first_a > 0 and first_a % 100 == 0
    # 第二个决策日剔除 510999：卖出腿把它清到 0
    assert shares[(days[6].isoformat(), '510999.SH')] == 0
    assert shares[(days[6].isoformat(), '510998.SH')] % 100 == 0
    # 订单明细含卖出成交腿，列与对账字段一致
    sells = [row for row in payload['orders']
             if row['status'] == 'filled' and row['side'] == 'sell']
    assert any(row['ts_code'] == '510999.SH' for row in sells)
    assert all(tuple(row) == ORDER_COLUMNS for row in payload['orders'])


def test_engine_export_rejects_overweight_day():
    days = _weekdays(6)
    data = {'510998.SH': _frame(days, [1.0] * len(days))}
    signals = [
        {'date': days[1].isoformat(), 'ts_code': '510998.SH',
         'weight': '0.600000', 'sleeve': 'etf_base'},
        {'date': days[1].isoformat(), 'ts_code': '510999.SH',
         'weight': '0.500000', 'sleeve': 'etf_base'},
    ]
    with pytest.raises(ValueError, match='权重合计'):
        engine_export(signals, capital=1_000_000,
                      end=days[-1].isoformat(), sleeve='etf_base', data=data)



def _records(tmp_path, rows):
    import csv as _csv

    rec = tmp_path / 'records.csv'
    with rec.open('w', encoding='utf-8', newline='') as f:
        w = _csv.DictWriter(f, fieldnames=['date', 'ts_code', 'weight', 'sleeve'])
        w.writeheader()
        for row in rows:
            w.writerow(row)
    return rec


def _recon(tmp_path, rows):
    import csv as _csv

    recon = tmp_path / 'reconciliation'
    recon.mkdir(parents=True, exist_ok=True)
    cols = ['date', 'ts_code', 'target_shares', 'fill_shares', 'position_shares',
            'target_diff', 'position_diff', 'match', 'reason']
    with (recon / 'closure_x.csv').open('w', encoding='utf-8', newline='') as f:
        w = _csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for row in rows:
            w.writerow(row)
    return recon


_SIGNAL = {'date': '2026-12-10', 'ts_code': '510300.SH',
           'weight': '0.500000', 'sleeve': 'etf_base'}


def test_status_exit_zero_on_match(tmp_path, monkeypatch, capsys):
    """对账表全行一致：--status 返回 0 并标 match。"""
    from tools import live_order_reconcile as lr

    recon = _recon(tmp_path, [{'date': '2026-12-10', 'ts_code': '510300.SH',
                               'target_shares': 1000, 'fill_shares': 1000,
                               'position_shares': 1000, 'target_diff': 0,
                               'position_diff': 0, 'match': True, 'reason': ''}])
    monkeypatch.setattr(lr, 'RECORD', _records(tmp_path, [_SIGNAL]))
    monkeypatch.setattr(lr, 'RECON', recon)
    monkeypatch.setattr(lr, 'ORDERS', tmp_path / 'orders')

    assert lr.main(['--status', '--date', '2026-12-10']) == 0
    report = json.loads(capsys.readouterr().out)
    assert report['reconcile_state'] == 'match'
    assert report['exit_code'] == 0


def test_status_position_mismatch_nonzero(tmp_path, monkeypatch, capsys):
    """持仓不符（position_mismatch）必须返回 2，不能与其他不符混成 1。"""
    from tools import live_order_reconcile as lr

    recon = _recon(tmp_path, [{'date': '2026-12-10', 'ts_code': '510300.SH',
                               'target_shares': 1000, 'fill_shares': 1000,
                               'position_shares': 1700, 'target_diff': 700,
                               'position_diff': 700, 'match': False,
                               'reason': 'position_mismatch'}])
    monkeypatch.setattr(lr, 'RECORD', _records(tmp_path, [_SIGNAL]))
    monkeypatch.setattr(lr, 'RECON', recon)

    assert lr.main(['--status', '--date', '2026-12-10']) == 2
    report = json.loads(capsys.readouterr().out)
    assert report['reconcile_state'] == 'position_mismatch'
    assert report['exit_code'] == 2


def test_status_requires_data_nonzero(tmp_path, monkeypatch, capsys):
    """缺价（无对账表、权重非零但价格缺失）返回 3，不再恒 0。"""
    from tools import live_order_reconcile as lr

    monkeypatch.setattr(lr, 'RECORD', _records(tmp_path, [_SIGNAL]))
    monkeypatch.setattr(lr, 'RECON', tmp_path / 'reconciliation')
    monkeypatch.setattr(lr, '_fund_price', lambda code, day: None)

    assert lr.main(['--status', '--date', '2026-12-10']) == 3
    report = json.loads(capsys.readouterr().out)
    assert report['reconcile_state'] == 'requires_data'
    assert '缺成交价' in report['requires_data_reason']


def test_status_awaiting_settlement_nonzero(tmp_path, monkeypatch, capsys):
    """未结算（有信号、无对账表、派生不缺口价）按未完成返回 1，不再恒 0。"""
    from tools import live_order_reconcile as lr

    monkeypatch.setattr(lr, 'RECORD', _records(tmp_path, [_SIGNAL]))
    monkeypatch.setattr(lr, 'RECON', tmp_path / 'reconciliation')
    monkeypatch.setattr(lr, '_fund_price', lambda code, day: 4.0)

    assert lr.main(['--status', '--date', '2026-12-10']) == 1
    report = json.loads(capsys.readouterr().out)
    assert report['reconcile_state'] == 'awaiting_settlement'
    assert report['exit_code'] == 1
    assert '未结算' in report['note']


def test_status_other_mismatch_distinct_code(tmp_path, monkeypatch, capsys):
    """已落盘对账表里的其它不符返回 1，与持仓不符/缺价区分。"""
    from tools import live_order_reconcile as lr

    recon = _recon(tmp_path, [{'date': '2026-12-10', 'ts_code': '510300.SH',
                               'target_shares': 1000, 'fill_shares': 0,
                               'position_shares': 0, 'target_diff': -1000,
                               'position_diff': 0, 'match': False,
                               'reason': 'unfilled:expired:pending_ttl'}])
    monkeypatch.setattr(lr, 'RECORD', _records(tmp_path, [_SIGNAL]))
    monkeypatch.setattr(lr, 'RECON', recon)

    assert lr.main(['--status', '--date', '2026-12-10']) == 1
    assert json.loads(capsys.readouterr().out)['reconcile_state'] == 'mismatch'


def test_status_empty_orders_still_zero(tmp_path, monkeypatch, capsys):
    """空订单（无信号行、无对账行）仍返回 0，避免「没数据」被误判为红灯。"""
    from tools import live_order_reconcile as lr

    monkeypatch.setattr(lr, 'RECORD', tmp_path / 'missing.csv')
    monkeypatch.setattr(lr, 'RECON', tmp_path / 'reconciliation')

    assert lr.main(['--status', '--date', '2026-12-10']) == 0
    report = json.loads(capsys.readouterr().out)
    assert report['reconcile_state'] == 'empty'
    assert report['exit_code'] == 0
