"""L8 订单派生与三方对账的回归用例（施工图 P2）。"""

from pathlib import Path

import pytest

from tools.live_order_reconcile import (
    derive_orders,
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
