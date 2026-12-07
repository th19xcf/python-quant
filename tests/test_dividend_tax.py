#!/usr/bin/env python3

"""分红税按持股期限分档 + 基金免税口径回归。"""

from datetime import date

import polars as pl
import pytest

from src.backtest.engine.corporate_actions import CorporateActionSchedule
from src.backtest.engine.dividend_tax import (
    DividendTaxPolicy,
    DividendTaxTiers,
    add_months,
)
from src.backtest.engine.execution_core import AccountBook

CODE = '600000.SH'
FUND = '510300.SH'


def test_policy_tier_boundaries_are_inclusive():
    policy = DividendTaxPolicy()
    buy = date(2024, 1, 15)
    assert policy.rate_for(buy_date=buy, ex_date=date(2024, 2, 15)) == (0.20, 'short')
    assert policy.rate_for(buy_date=buy, ex_date=date(2024, 2, 16)) == (0.10, 'mid')
    assert policy.rate_for(buy_date=buy, ex_date=date(2025, 1, 15)) == (0.10, 'mid')
    assert policy.rate_for(buy_date=buy, ex_date=date(2025, 1, 16)) == (0.0, 'long')


def test_month_end_boundary_clamps_to_last_day():
    # 2024-01-31 + 1 自然月 = 2024-02-29（闰年），边界日仍算 short
    assert add_months(date(2024, 1, 31), 1) == date(2024, 2, 29)
    policy = DividendTaxPolicy()
    assert policy.rate_for(
        buy_date=date(2024, 1, 31), ex_date=date(2024, 2, 29)) == (0.20, 'short')


def test_fund_distribution_is_tax_exempt_even_in_holding_mode():
    policy = DividendTaxPolicy()
    assert policy.rate_for(
        buy_date=date(2024, 1, 2), ex_date=date(2024, 1, 10),
        is_fund=True) == (0.0, 'fund')


def test_flat_mode_reproduces_legacy_rate():
    policy = DividendTaxPolicy(mode='flat', flat_rate=0.2)
    assert policy.rate_for(
        buy_date=date(2020, 1, 1), ex_date=date(2026, 1, 1)) == (0.2, 'flat')


def test_default_is_tiered_and_flat_requires_explicit_mode():
    """分档是唯一默认主口径；flat（旧口径，2026-12-07 作废）必须显式启用。"""
    assert DividendTaxPolicy().mode == 'holding_period'
    assert DividendTaxPolicy.from_mapping(None).mode == 'holding_period'
    assert DividendTaxPolicy.from_mapping({}).mode == 'holding_period'
    flat = DividendTaxPolicy.from_mapping({'mode': 'flat', 'flat_rate': 0.0})
    assert flat.mode == 'flat'
    assert flat.rate_for(
        buy_date=date(2024, 1, 1), ex_date=date(2024, 1, 10)) == (0.0, 'flat')


def test_custom_tier_rates_are_configurable():
    policy = DividendTaxPolicy(stock=DividendTaxTiers(
        short_rate=0.3, mid_rate=0.15, long_rate=0.05))
    assert policy.rate_for(
        buy_date=date(2024, 1, 1), ex_date=date(2024, 1, 20)) == (0.3, 'short')
    assert policy.rate_for(
        buy_date=date(2024, 1, 1), ex_date=date(2024, 6, 1)) == (0.15, 'mid')
    assert policy.rate_for(
        buy_date=date(2024, 1, 1), ex_date=date(2025, 6, 1)) == (0.05, 'long')


def test_account_book_taxes_each_lot_by_its_own_holding_period():
    book = AccountBook(100_000.0, [CODE], track_lots=True)
    book.buy(CODE, 10.0, 100, 0.0, trade_date=date(2024, 1, 1))
    book.buy(CODE, 10.0, 100, 0.0, trade_date=date(2024, 6, 1))
    book.last_prices[CODE] = 10.0
    record = book.apply_corporate_action(
        CODE, cash_per_share=1.0, share_ratio=0.0,
        tax_policy=DividendTaxPolicy(), ex_date=date(2024, 6, 10),
    )
    # 第一批 5 个多月 → 10%；第二批 9 天 → 20%
    assert record['cash_dividend_gross'] == pytest.approx(200.0)
    assert record['dividend_tax'] == pytest.approx(30.0)
    assert record['cash_dividend'] == pytest.approx(170.0)
    assert record['dividend_tax_tiers'] == {'mid': 100, 'short': 100}
    assert record['tax_basis'] == 'tiered'


def test_fifo_sell_consumes_oldest_lot_before_dividend():
    book = AccountBook(100_000.0, [CODE], track_lots=True)
    book.buy(CODE, 10.0, 100, 0.0, trade_date=date(2024, 1, 1))
    book.buy(CODE, 10.0, 100, 0.0, trade_date=date(2024, 6, 1))
    book.last_prices[CODE] = 10.0
    book.sell(CODE, 10.0, 100, 0.0, trade_date=date(2024, 7, 1))
    record = book.apply_corporate_action(
        CODE, cash_per_share=1.0, share_ratio=0.0,
        tax_policy=DividendTaxPolicy(), ex_date=date(2024, 12, 10),
    )
    # 1 月批次已按 FIFO 卖出；剩余 6 月批次持股 6 个多月 → 10%
    assert record['cash_dividend_gross'] == pytest.approx(100.0)
    assert record['dividend_tax'] == pytest.approx(10.0)
    assert record['dividend_tax_tiers'] == {'mid': 100}


def test_fund_frame_parsed_from_cash_amount_and_marked_exempt():
    frame = pl.DataFrame({
        'ts_code': [FUND],
        'ex_date': [date(2024, 6, 1)],
        'record_date': [date(2024, 5, 31)],
        'cash_amount': [0.05],
        'source': ['test'],
        'fetched_at': [None],
    })
    schedule = CorporateActionSchedule.from_frames({FUND: frame})
    events = schedule.events_for(FUND)
    assert len(events) == 1
    assert events[0].is_fund is True
    assert events[0].cash_per_share == pytest.approx(0.05)

    book = AccountBook(100_000.0, [FUND], track_lots=True)
    book.buy(FUND, 1.0, 10_000, 0.0, trade_date=date(2024, 1, 2))
    book.last_prices[FUND] = 1.0
    record = book.apply_corporate_action(
        FUND, cash_per_share=0.05, share_ratio=0.0,
        tax_policy=DividendTaxPolicy(), ex_date=date(2024, 6, 1),
        is_fund=True,
    )
    assert record['dividend_tax'] == pytest.approx(0.0)
    assert record['cash_dividend'] == pytest.approx(500.0)
    assert record['tax_basis'] == 'fund'


def test_no_policy_keeps_legacy_flat_zero_behavior():
    book = AccountBook(100_000.0, [CODE], track_lots=False)
    book.buy(CODE, 10.0, 100, 0.0, trade_date=date(2024, 1, 1))
    book.last_prices[CODE] = 10.0
    record = book.apply_corporate_action(
        CODE, cash_per_share=1.0, share_ratio=0.0,
        tax_rate=0.0, ex_date=date(2024, 2, 1),
    )
    assert record['dividend_tax'] == pytest.approx(0.0)
    assert record['cash_dividend'] == pytest.approx(100.0)


def _base_spec(**extra):
    spec = {
        'spec_version': 'backtest_spec/v1',
        'name': 'dividend_tax_spec',
        'period': {'warmup_start': '2023-01-01', 'start': '2023-01-03',
                   'end': '2023-01-31'},
        'universe': {'mode': 'explicit', 'codes': ['600000.SH']},
        'factor': None,
        'exclusions': [],
        'rebalance': {'frequency': 'monthly', 'first_date': '2023-01-03'},
        'portfolio': {'initial_capital': 100_000, 'lot_size': 100},
        'cost': {'slippage_bps': 10, 'stamp_tax_basis': 'historical'},
        'random_seed': None,
    }
    spec.update(extra)
    return spec


def test_spec_default_dividend_tax_is_holding_period():
    from src.backtest.runner.spec import validate_spec

    resolved = validate_spec(_base_spec())['_resolved']['dividend_tax']
    assert resolved['mode'] == 'holding_period'
    assert resolved['stock']['short_rate'] == pytest.approx(0.20)
    assert resolved['stock']['mid_rate'] == pytest.approx(0.10)
    assert resolved['stock']['long_rate'] == pytest.approx(0.0)
    assert resolved['fund']['rate'] == pytest.approx(0.0)


def test_spec_explicit_flat_zero_is_supported():
    from src.backtest.runner.spec import validate_spec

    resolved = validate_spec(_base_spec(
        dividend_tax={'mode': 'flat', 'flat_rate': 0.0}))[
        '_resolved']['dividend_tax']
    assert resolved['mode'] == 'flat'
    assert resolved['flat_rate'] == pytest.approx(0.0)


def test_spec_rejects_invalid_dividend_tax():
    from src.backtest.runner.spec import SpecError, validate_spec

    with pytest.raises(SpecError):
        validate_spec(_base_spec(dividend_tax={'mode': 'nope'}))
    with pytest.raises(SpecError):
        validate_spec(_base_spec(dividend_tax={
            'mode': 'holding_period', 'stock': {'short_rate': 1.5}}))
    with pytest.raises(SpecError):
        validate_spec(_base_spec(dividend_tax={'mode': 'flat', 'typo': 1}))
