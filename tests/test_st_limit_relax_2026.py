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


def test_st_narrowing_single_source_across_three_entry_points():
    """B2：按代码、按 sector、按 board 三个入口的 ST 收窄必须同源同结果。

    覆盖主板放宽日前后、改革前创业板（不该收窄）、科创板、北交所与基金；
    任一处单独改条件都会在这里暴露。
    """
    before = date(2026, 7, 3)
    after = date(2026, 7, 6)
    cases = [
        # (ts_code, board 标签, 交易日, 期望幅度, 期望 sector)
        ('600000.SH', '沪市主板', before, 0.05, 'ST'),
        ('600000.SH', '沪市主板', after, 0.10, '主板'),
        ('000001.SZ', '深市主板', before, 0.05, 'ST'),
        ('900901.SH', '沪市主板', before, 0.05, 'ST'),   # B 股按主板收窄
        # 改革前创业板 ST 不额外收窄，sector 回退主板档位
        ('300372.SZ', '创业板', date(2020, 8, 21), 0.10, '主板'),
        ('300750.SZ', '创业板', after, 0.20, '创业板'),
        ('688001.SH', '科创板', before, 0.20, '科创板'),
        ('920001.BJ', '北交所', before, 0.30, '北交所'),
    ]
    for code, board, day, expected, sector in cases:
        assert ExecutionRules.resolve_limit_pct(
            code, is_st=True, trade_date=day) == expected, (code, day)
        assert ExecutionRules.resolve_limit_pct_by_board(
            board, is_st=True, trade_date=day) == expected, (code, board, day)
        assert ExecutionRules.resolve_sector_by_board(
            board, is_st=True, trade_date=day) == sector, (code, board, day)

    # 按代码推导的 sector 与按 board 推导在相同标的上一致
    for code, board, day, _expected, sector in cases:
        assert ExecutionRules.resolve_sector(
            code, is_st=True, trade_date=day) == sector, (code, day)
