"""纸上交易前向记录层（切片 A）用例。

覆盖：涨跌停不可成交、停牌顺延、整手取整、16.5bp 往返费用、settle 六类偏差
回填对账、账本按日幂等、缺必需输入的 SpecError 分支。全部离线，不读
``data/local_store`` 真实行情。
"""

from __future__ import annotations

import json

import pandas as pd
import pytest

from tools.paper_account import ledger, matching, run_day
from tools.paper_account.matching import SpecError

DAY = '2026-11-17'


def _market(open_px: float = 10.0, close_px: float = 10.2, *,
            can_buy: bool = True, can_sell: bool = True,
            suspended: bool = False) -> dict:
    return {'date': DAY, 'open': open_px, 'close': close_px,
            'limit': {'can_buy': can_buy, 'can_sell': can_sell,
                      'suspended': suspended}}


def _fill(code: str, side: str, shares: int, price: float, *, time: str = '') -> dict:
    cost = matching.trade_cost(side, shares, price)
    return {'trade_date': DAY, 'ts_code': code, 'side': side, 'shares': shares,
            'price': price, 'fee': cost['fee'], 'slip': cost['slip'],
            'notional': cost['notional'], 'status': 'filled', 'reason': '',
            'time': time}


def test_limit_up_buy_carries() -> None:
    fill = matching.match_order({'ts_code': '600000.SH', 'side': 'buy',
                                 'shares': 1000}, _market(can_buy=False))
    assert fill['status'] == 'carry' and fill['reason'] == 'limit_up'
    assert fill['shares'] == 1000 and fill['price'] == 0.0 and fill['notional'] == 0.0
    assert matching.carry_orders([fill]) == [
        {'ts_code': '600000.SH', 'side': 'buy', 'shares': 1000}]


def test_limit_down_sell_carries() -> None:
    fill = matching.match_order({'ts_code': '600000.SH', 'side': 'sell',
                                 'shares': 800}, _market(can_sell=False))
    assert fill['status'] == 'carry' and fill['reason'] == 'limit_down'
    assert fill['shares'] == 800


def test_suspended_carries_both_sides() -> None:
    for side in matching.SIDES:
        fill = matching.match_order({'ts_code': '600000.SH', 'side': side,
                                     'shares': 500}, _market(suspended=True))
        assert fill['status'] == 'carry' and fill['reason'] == 'suspended'
        assert fill['shares'] == 500


def test_round_lot_and_below_lot() -> None:
    assert matching.round_lot(1234) == 1200
    assert matching.round_lot(99) == 0
    fill = matching.match_order({'ts_code': '600000.SH', 'side': 'buy',
                                 'shares': 60}, _market())
    assert fill['status'] == 'skipped' and fill['reason'] == 'below_lot'
    filled = matching.match_order({'ts_code': '600000.SH', 'side': 'buy',
                                   'shares': 1234}, _market())
    assert filled['status'] == 'filled' and filled['shares'] == 1200
    assert filled['price'] == pytest.approx(10.0)


def test_round_trip_cost_is_16_5bp() -> None:
    buy = matching.trade_cost('buy', 1000, 100.0)
    sell = matching.trade_cost('sell', 1000, 100.0)
    assert buy['notional'] == pytest.approx(100_000.0)
    assert buy['fee'] == pytest.approx(25.0)    # 佣金 2.5bp
    assert buy['slip'] == pytest.approx(57.5)   # 滑点 5.75bp
    round_trip_bp = (buy['cost'] + sell['cost']) / buy['notional'] * 1e4
    assert round_trip_bp == pytest.approx(16.5, abs=1e-9)
    small = matching.trade_cost('buy', 100, 5.0)  # 成交额 500 → 佣金取下限 5 元
    assert small['fee'] == pytest.approx(5.0)


def test_settle_reconciliation_six_classes() -> None:
    paper = [
        _fill('600000.SH', 'buy', 1000, 10.0),
        _fill('600001.SH', 'buy', 500, 8.0),
        _fill('600002.SH', 'sell', 300, 6.0),
        _fill('600003.SH', 'buy', 200, 4.0),
        _fill('600004.SH', 'buy', 100, 3.0),
        _fill('600006.SH', 'sell', 100, 5.0),
    ]
    actual = [
        {'ts_code': '600000.SH', 'side': 'buy', 'shares': 1000, 'price': 10.0, 'fee': 2.5},
        {'ts_code': '600001.SH', 'side': 'buy', 'shares': 400, 'price': 8.0, 'fee': 2.0},
        {'ts_code': '600002.SH', 'side': 'sell', 'shares': 300, 'price': 6.1,
         'fee': 2.0, 'time': '10:15'},
        {'ts_code': '600003.SH', 'side': 'buy', 'shares': 200, 'price': 4.2, 'fee': 2.0},
        {'ts_code': '600004.SH', 'side': 'buy', 'shares': 100, 'price': '', 'fee': ''},
        {'ts_code': '600005.SH', 'side': 'buy', 'shares': 100, 'price': 5.0, 'fee': 2.0},
    ]
    rows = {r['ts_code']: r for r in run_day.classify_reconciliation(paper, actual)}
    assert rows['600000.SH']['match'] is True and rows['600000.SH']['diff_class'] == ''
    assert rows['600001.SH']['diff_class'] == 'partial'
    assert rows['600002.SH']['diff_class'] == 'timing'
    assert rows['600003.SH']['diff_class'] == 'price_slip'
    assert rows['600004.SH']['diff_class'] == 'no_quote'
    assert rows['600005.SH']['diff_class'] == 'manual_override'
    assert rows['600006.SH']['diff_class'] == 'not_filled'
    assert {r['diff_class'] for r in rows.values()
            if not r['match']} <= set(run_day.DIFF_CLASSES)


def test_apply_fills_and_position_valuation() -> None:
    book = [{'ts_code': '600000.SH', 'shares': 1000, 'cost_basis': 10_010.0}]
    fills = [_fill('600000.SH', 'sell', 400, 10.2), _fill('600001.SH', 'buy', 300, 8.0)]
    applied = ledger.apply_fills(book, 100_000.0, fills,
                                 {'600000.SH': 10.3, '600001.SH': 8.1},
                                 account_id='paper_mid', trade_date=DAY)
    rows = {r['ts_code']: r for r in applied['positions']}
    assert rows['600000.SH']['shares'] == 600
    assert rows['600001.SH']['shares'] == 300
    assert rows['600000.SH']['cost_basis'] == pytest.approx(10_010.0 * 0.6, rel=1e-9)
    assert applied['mv'] == pytest.approx(600 * 10.3 + 300 * 8.1, rel=1e-9)
    assert applied['traded'] == pytest.approx(4080.0 + 2400.0)


def test_apply_fills_rejects_oversell_and_missing_close() -> None:
    with pytest.raises(SpecError, match='超过持仓'):
        ledger.apply_fills([{'ts_code': '600000.SH', 'shares': 100, 'cost_basis': 1000.0}],
                           0.0, [_fill('600000.SH', 'sell', 200, 10.0)], {},
                           account_id='paper_mid', trade_date=DAY)
    with pytest.raises(SpecError, match='缺收盘价'):
        ledger.apply_fills([{'ts_code': '600000.SH', 'shares': 100, 'cost_basis': 1000.0}],
                           0.0, [], {}, account_id='paper_mid', trade_date=DAY)


def test_ledger_idempotent_and_manifest(tmp_path) -> None:
    rows = [{'account_id': 'paper_mid', 'trade_date': DAY, 'ts_code': '600000.SH',
             'shares': 1000, 'cost_basis': 10_010.0, 'close': 10.2, 'mv': 10_200.0}]
    nav = ledger.nav_row(DAY, 989_990.0, 10_200.0, 10_000.0, None, 1)
    first = ledger.write_ledger(tmp_path, 'paper_mid', DAY, rows, nav,
                                engine_version=matching.ENGINE_VERSION,
                                input_digest={'advice': 'x'}, expected_days=1)
    again = ledger.write_ledger(tmp_path, 'paper_mid', DAY, rows, nav,
                                engine_version=matching.ENGINE_VERSION,
                                input_digest={'advice': 'x'}, expected_days=1)
    assert first['files']['positions.parquet']['rows'] == 1
    assert again['files']['positions.parquet']['rows'] == 1  # 同日重跑不追加
    assert len(ledger.load_nav(tmp_path, 'paper_mid')) == 1
    assert set(again) >= {'rows', 'bytes', 'sha256', 'coverage',
                          'engine_version', 'input_digest'}

    day2 = '2026-11-18'
    nav2 = ledger.nav_row(day2, 989_990.0, 10_300.0, 0.0, 1_000_190.0, 1)
    merged = ledger.write_ledger(tmp_path, 'paper_mid', day2, [dict(rows[0], trade_date=day2)],
                                 nav2, engine_version=matching.ENGINE_VERSION,
                                 input_digest={'advice': 'y'}, expected_days=2)
    assert merged['coverage'] == {'start': DAY, 'end': day2,
                                  'expected_days': 2, 'actual_days': 2}
    assert len(ledger.load_positions(tmp_path, 'paper_mid')) == 1
    assert ledger.load_positions(tmp_path, 'paper_mid')[0]['trade_date'] == day2


def test_build_targets_lot_rounding_and_order_sides() -> None:
    advice = {'trade_date': '2026-11-16',
              'tiers': [{'tier': 'mid', 'items': [
                  {'ts_code': '600000.SH', 'target_weight_pct': 5.0, 'ref_price': 6.94},
                  {'ts_code': '600001.SH', 'target_weight_pct': 0.0, 'ref_price': 8.0}]}]}
    targets = run_day.build_targets(advice, 'mid', 1_000_000.0)
    assert targets['rows'][0]['target_shares'] == 7200  # 7204.6 → 整手 7200
    orders = run_day.derive_day_orders(
        targets['rows'], [{'ts_code': '600001.SH', 'shares': 500, 'cost_basis': 1.0}])
    assert orders == [{'ts_code': '600001.SH', 'side': 'sell', 'shares': 500},
                      {'ts_code': '600000.SH', 'side': 'buy', 'shares': 7200}]


def test_missing_inputs_raise_spec_error(tmp_path) -> None:
    with pytest.raises(SpecError, match='缺目标持仓文件'):
        run_day.load_advice(tmp_path / '20261116.json')

    advice = {'trade_date': '2026-11-16',
              'tiers': [{'tier': 'mid', 'items': [
                  {'ts_code': '600000.SH', 'target_weight_pct': 5.0}]}]}
    with pytest.raises(SpecError, match='ref_price'):
        run_day.build_targets(advice, 'mid', 1_000_000.0)

    good = {'trade_date': '2026-11-16',
            'tiers': [{'tier': 'mid', 'items': [
                {'ts_code': '600000.SH', 'target_weight_pct': 5.0, 'ref_price': 10.0}]}]}
    with pytest.raises(SpecError, match='tier'):
        run_day.build_targets(good, 'long', 1_000_000.0)

    over = {'trade_date': '2026-11-16',
            'tiers': [{'tier': 'mid', 'items': [
                {'ts_code': '600000.SH', 'target_weight_pct': 60.0, 'ref_price': 10.0},
                {'ts_code': '600001.SH', 'target_weight_pct': 60.0, 'ref_price': 10.0}]}]}
    with pytest.raises(SpecError, match='现金约束'):
        run_day.build_targets(over, 'mid', 1_000_000.0)


def test_missing_quote_and_open_price_raise_spec_error(tmp_path) -> None:
    with pytest.raises(SpecError, match='缺行情文件'):
        matching.load_bar(tmp_path, '600000.SH', DAY)
    quote_dir = tmp_path / 'quotes' / 'stock' / 'sh'
    quote_dir.mkdir(parents=True)
    pd.DataFrame({'date': [DAY], 'open': [float('nan')], 'close': [10.0]}).to_parquet(
        quote_dir / '600000.SH.parquet', index=False)
    with pytest.raises(SpecError, match='开盘价'):
        matching.load_bar(tmp_path, '600000.SH', DAY)
    pd.DataFrame({'date': ['2026-11-20'], 'open': [10.0], 'close': [10.0]}).to_parquet(
        quote_dir / '600000.SH.parquet', index=False)
    with pytest.raises(SpecError, match='行情行'):
        matching.load_bar(tmp_path, '600000.SH', DAY)
    with pytest.raises(SpecError, match='涨跌停'):
        matching.load_limit_status(tmp_path, '600000.SH', DAY)


def test_settle_requires_fills_file(tmp_path) -> None:
    actual = tmp_path / 'actual.csv'
    actual.write_text('ts_code,side,shares,price\n600000.SH,buy,100,10.0\n',
                      encoding='utf-8')
    with pytest.raises(SpecError, match='paper 成交文件'):
        run_day.settle(DAY, actual, root=tmp_path / 'live')
    fills = tmp_path / 'live' / 'paper_mid' / 'fills_20261117.csv'
    fills.parent.mkdir(parents=True)
    fills.write_text('trade_date,ts_code,side,shares,price,fee,slip,notional,status,reason\n'
                     f'{DAY},600000.SH,buy,100,10.0,5.0,0.575,1000.0,filled,\n',
                     encoding='utf-8')
    out = run_day.settle(DAY, actual, root=tmp_path / 'live')
    assert out['rows'] == 1 and out['matched'] == 1 and out['deviations'] == {}
    bad = tmp_path / 'bad.csv'
    bad.write_text('ts_code,side\n600000.SH,buy\n', encoding='utf-8')
    with pytest.raises(SpecError, match='缺必需列'):
        run_day.settle(DAY, bad, root=tmp_path / 'live')


def test_advice_file_roundtrip(tmp_path) -> None:
    payload = {'trade_date': '2026-11-16', 'tiers': [
        {'tier': 'mid', 'items': [{'ts_code': '600000.SH',
                                   'target_weight_pct': 5.0, 'ref_price': 10.0}]}]}
    path = tmp_path / '20261116.json'
    path.write_text(json.dumps(payload), encoding='utf-8')
    loaded = run_day.load_advice(path)
    assert run_day.build_targets(loaded, 'mid', 1_000_000.0)['signal_date'] == '2026-11-16'
