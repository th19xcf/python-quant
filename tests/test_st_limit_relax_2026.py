"""2026-07-06 沪深主板 ST 涨跌幅由 5% 放宽到 10% 的规则回归。"""

from datetime import date

from src.core.market_rules import ExecutionRules


def test_main_board_st_limit_relaxes_on_2026_07_06():
    assert ExecutionRules.resolve_limit_pct(
        '600000.SH', is_st=True, trade_date=date(2026, 7, 3)) == 0.05
    assert ExecutionRules.resolve_limit_pct(
        '600000.SH', is_st=True, trade_date=date(2026, 7, 6)) == 0.10


def test_growth_and_star_st_limit_unchanged():
    assert ExecutionRules.resolve_limit_pct(
        '300750.SZ', is_st=True, trade_date=date(2026, 7, 6)) == 0.20
    assert ExecutionRules.resolve_limit_pct(
        '688001.SH', is_st=True, trade_date=date(2026, 7, 6)) == 0.20
