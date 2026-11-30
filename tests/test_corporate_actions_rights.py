"""配股（rights issue）记账分支的单元测试。

锁定 ``AccountBook.apply_corporate_action`` 的三条配股路径：现金充足全额
认购、现金不足按 ``partial`` 部分认购、``abandon`` 放弃；同时锁定
``CorporateActionSchedule`` 能从本地分红快照列（含 ``*_fix`` / ``no_ex_rights``）
解析出配股比例与配股价，避免引擎「读到了分红但漏掉配股」。
"""

from datetime import date

import polars as pl

from src.backtest.engine.corporate_actions import CorporateActionSchedule
from src.backtest.engine.execution_core import AccountBook

CODE = '000001.SZ'


def _book(cash: float, position: int) -> AccountBook:
    book = AccountBook(initial_capital=cash, codes=[CODE], pooled_cash=True)
    book.positions[CODE] = position
    book.last_prices[CODE] = 10.0
    return book


def test_rights_full_subscription_when_cash_enough():
    book = _book(cash=100_000.0, position=1_000)
    record = book.apply_corporate_action(
        CODE, cash_per_share=0.0, share_ratio=0.0,
        rights_ratio=0.3, rights_price=5.0, rights_policy='partial')

    # 应配 300 股，现金足够 → 全额认购，成本 300 × 5 = 1500
    assert record['rights_shares'] == 300
    assert record['rights_abandoned_shares'] == 0
    assert record['rights_cost'] == 1500.0
    assert book.position(CODE) == 1_300
    assert book.cash[CODE] == 98_500.0


def test_rights_partial_subscription_when_cash_short():
    book = _book(cash=1_000.0, position=1_000)
    record = book.apply_corporate_action(
        CODE, cash_per_share=0.0, share_ratio=0.0,
        rights_ratio=0.3, rights_price=5.0, rights_policy='partial')

    # 应配 300 股，但现金只能买 200 股，剩 100 股放弃
    assert record['rights_shares'] == 200
    assert record['rights_abandoned_shares'] == 100
    assert record['rights_cost'] == 1_000.0
    assert book.position(CODE) == 1_200
    assert book.cash[CODE] == 0.0


def test_rights_abandon_policy_keeps_position_and_cash():
    book = _book(cash=100_000.0, position=1_000)
    record = book.apply_corporate_action(
        CODE, cash_per_share=0.0, share_ratio=0.0,
        rights_ratio=0.3, rights_price=5.0, rights_policy='abandon')

    assert record['rights_shares'] == 0
    assert record['rights_abandoned_shares'] == 300
    assert record['rights_cost'] == 0.0
    assert book.position(CODE) == 1_000
    assert book.cash[CODE] == 100_000.0


def test_schedule_parses_rights_fields_from_effective_layer():
    frame = pl.DataFrame({
        'ex_date': [date(2023, 6, 27), date(2023, 12, 8)],
        'cash_div': [0.0, 0.75],
        'share_div': [0.0, 0.0],
        'rights_issue_ratio': [0.3, 0.3],
        'rights_issue_price': [2.02, 21.16],
        'cash_div_fix': [None, None],
        'share_div_fix': [None, None],
        'no_ex_rights': [False, True],
    })
    schedule = CorporateActionSchedule.from_frames({CODE: frame})

    events = schedule.events_for(CODE)
    assert len(events) == 1
    event = events[0]
    assert event.ex_date == date(2023, 6, 27)
    assert event.rights_ratio == 0.3
    assert event.rights_price == 2.02
    assert event.has_rights is True
