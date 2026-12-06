"""P1 边界回归：日历覆盖范围外不得判交易日；涨跌停幅度按当日规则取值。

覆盖两类问题：

1. 交易日历覆盖止于官方未来日历末日（当前为当年年末），其后的 2027 年元旦、
   春节等工作日不得再被静默近似为交易日，必须判「未覆盖」；
2. ``next_tradable`` 的涨跌停幅度必须按 ``(ts_code, 当日 date)`` 取规则表，
   创业板 2020-08-24 改革日前后分别为 10% / 20%，不得全历史固定 20%。
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl

from src.core.market_rules import ExecutionRules
from src.data.trading_calendar import (
    OFFICIAL_FUTURE_REL,
    SESSION_LEDGER_REL,
    get_calendar,
    reset_calendar_cache,
    trading_status,
)
from src.quant.factor_lib import data


# ---------------------------------------------------------------------------
# 交易日历：覆盖范围外判未覆盖
# ---------------------------------------------------------------------------
def _write_calendar_files(root: Path, *, official: tuple[date, ...]) -> None:
    index = root / 'quotes' / 'index' / 'sh' / '000001.SH.parquet'
    index.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {'date': [date(2026, 12, 1), date(2026, 12, 2)]},
        schema={'date': pl.Date},
    ).write_parquet(index)

    ledger = root / SESSION_LEDGER_REL
    ledger.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {'date': [date(2026, 12, 5)], 'status': ['closed']},
        schema={'date': pl.Date, 'status': pl.String},
    ).write_parquet(ledger)

    if official:
        path = root / OFFICIAL_FUTURE_REL
        path.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame(
            {'trade_date': list(official)}, schema={'trade_date': pl.Date},
        ).write_parquet(path)


def _official_future() -> tuple[date, ...]:
    """2026-12-03 起至年末的工作日（模拟官方未来交易日历）。"""
    days: list[date] = []
    cursor = date(2026, 12, 3)
    while cursor <= date(2026, 12, 31):
        if cursor.weekday() < 5:
            days.append(cursor)
        cursor = date.fromordinal(cursor.toordinal() + 1)
    return tuple(days)


def test_official_future_extends_coverage(tmp_path: Path) -> None:
    reset_calendar_cache()
    try:
        official = _official_future()
        _write_calendar_files(tmp_path, official=official)
        cal = get_calendar(tmp_path, as_of=date(2026, 12, 6))

        assert cal.authoritative_end == date(2026, 12, 2)
        assert cal.coverage_end == date(2026, 12, 31)
        assert cal.approx_from == date(2026, 12, 3)
        assert 'official_future' in cal.source
        assert cal.is_trading_day(date(2026, 12, 3))
    finally:
        reset_calendar_cache()


def test_future_dates_beyond_coverage_are_not_trading(tmp_path: Path) -> None:
    """2027 年元旦与春节落在工作日，也必须判休市/未覆盖而不是交易日。"""
    reset_calendar_cache()
    try:
        _write_calendar_files(tmp_path, official=_official_future())
        cal = get_calendar(tmp_path, as_of=date(2026, 12, 6))
        # 2027-01-01 为周五；2027-02-08 为周一（春节假期内）
        for day in (date(2027, 1, 1), date(2027, 2, 8), date(2027, 2, 9)):
            assert not cal.is_trading_day(day), day
            trading, reason = trading_status(day, tmp_path)
            assert not trading, (day, reason)
            assert '未覆盖' in reason, (day, reason)
    finally:
        reset_calendar_cache()


def test_missing_official_future_marks_tail_uncovered(tmp_path: Path) -> None:
    """官方未来日历缺失：权威段之后判未覆盖，不静默按工作日近似。"""
    reset_calendar_cache()
    try:
        _write_calendar_files(tmp_path, official=())
        cal = get_calendar(tmp_path, as_of=date(2026, 12, 6))
        assert cal.coverage_end == date(2026, 12, 2)
        assert not cal.is_trading_day(date(2026, 12, 3))
        trading, reason = trading_status(date(2026, 12, 3), tmp_path)
        assert not trading
        assert '未覆盖' in reason
    finally:
        reset_calendar_cache()


# ---------------------------------------------------------------------------
# next_tradable：涨跌停幅度按当日规则取值
# ---------------------------------------------------------------------------
def _border_panel() -> pl.DataFrame:
    """创业板改革日前后三个交易日：次日开盘统一较当日收盘 +15%。"""
    days = (date(2020, 8, 21), date(2020, 8, 24), date(2020, 8, 25))
    rows: list[dict[str, object]] = []
    for code in ('300001.SZ', '600000.SH'):
        # 次日开盘 = 11.5（相对收盘 10.0 为 +15%）
        opens = (10.0, 11.5, 11.5)
        for day, open_price in zip(days, opens, strict=True):
            rows.append({
                'date': day, 'ts_code': code,
                'open': open_price, 'raw_open': open_price,
                'raw_close': 10.0, 'volume': 1000.0,
            })
    return pl.DataFrame(rows).sort(['ts_code', 'date'])


def test_limit_rate_uses_trade_date_across_chinext_reform() -> None:
    panel = _border_panel()
    out = data._with_derived(panel).sort(['ts_code', 'date'])
    chinext = out.filter(pl.col('ts_code') == '300001.SZ')

    # 改革前一交易日 10%、改革日与后一交易日 20%
    assert chinext['limit_rate'].to_list() == [0.10, 0.20, 0.20]
    # 改革前一日 +15% 已越过 10% 限制 → 不可成交；改革日起 +15% 仍可成交
    assert chinext['next_tradable'].to_list() == [False, True, False]

    # 主板全程 10%
    main = out.filter(pl.col('ts_code') == '600000.SH')
    assert main['limit_rate'].to_list() == [0.10, 0.10, 0.10]
    assert main['next_tradable'].to_list() == [False, False, False]


def test_limit_rate_matches_scalar_rule_per_row() -> None:
    """向量化结果必须与逐行 ``resolve_limit_pct(..., trade_date=day)`` 等价。"""
    out = data._with_derived(_border_panel())
    for row in out.iter_rows(named=True):
        expected = ExecutionRules.resolve_limit_pct(
            row['ts_code'], trade_date=row['date'])
        assert row['limit_rate'] == expected, row
