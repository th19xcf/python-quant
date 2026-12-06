"""涨跌停比例规则表回归：板块取值、制度生效日、基金与未知标的兜底。

规则唯一真源在 ``src.core.market_rules`` 的 ``BOARD_LIMIT_RULES`` /
``FUND_LIMIT_RULES``；本文件锁定表内容与推导结果，防止再次把比例写回业务逻辑。
"""
from __future__ import annotations

from datetime import date

from src.core.market_rules import ExecutionRules
from src.risk import PriceLimitTradable

CHINEXT_BEFORE = date(2020, 8, 21)
CHINEXT_ON = date(2020, 8, 24)
CHINEXT_AFTER = date(2020, 8, 25)


def test_board_regular_limits():
    cases = [
        ('600000.SH', 0.10),   # 沪市主板
        ('000001.SZ', 0.10),   # 深市主板
        ('688001.SH', 0.20),   # 科创板
        ('689001.SH', 0.20),   # 科创板 CDR
        ('920001.BJ', 0.30),   # 北交所
        ('900901.SH', 0.10),   # 沪市 B 股
        ('200002.SZ', 0.10),   # 深市 B 股
    ]
    for code, expected in cases:
        assert ExecutionRules.resolve_limit_pct(code, is_st=False) == expected


def test_chinext_limit_follows_registration_reform_date():
    for code in ('300001.SZ', '301001.SZ', '302132.SZ'):
        assert ExecutionRules.resolve_limit_pct(
            code, is_st=False, trade_date=CHINEXT_BEFORE) == 0.10
        assert ExecutionRules.resolve_limit_pct(
            code, is_st=False, trade_date=CHINEXT_ON) == 0.20
        assert ExecutionRules.resolve_limit_pct(
            code, is_st=False, trade_date=CHINEXT_AFTER) == 0.20
    # 无交易日上下文时取当前制度（20%）
    assert ExecutionRules.resolve_limit_pct('300001.SZ', is_st=False) == 0.20


def test_board_limit_table_expresses_effective_dates():
    rules = ExecutionRules.BOARD_LIMIT_RULES
    assert rules['创业板'][0].effective_from is None
    assert rules['创业板'][-1].limit_pct == ExecutionRules.CHINEXT_LIMIT_PCT
    assert rules['创业板'][-1].effective_from == ExecutionRules.CHINEXT_REG_DATE
    assert ExecutionRules.board_limit_pct(
        '创业板', CHINEXT_BEFORE) == 0.10
    assert ExecutionRules.board_limit_pct('创业板', CHINEXT_ON) == 0.20
    assert ExecutionRules.board_limit_pct('创业板') == 0.20


def test_fund_20_pct_rules_are_table_driven():
    cases = [
        ('588000.SH', 0.20, '科创板'),   # 科创板 ETF
        ('589850.SH', 0.20, '科创板'),
        ('159915.SZ', 0.20, '创业板'),   # 显式登记的创业板 ETF
        ('510300.SH', 0.10, '主板'),     # 常规 ETF
        ('161725.SZ', 0.10, '主板'),     # LOF
        ('150018.SZ', 0.10, '主板'),     # 分级
    ]
    for code, pct, sector in cases:
        assert ExecutionRules.resolve_limit_pct(code, is_st=True) == pct
        assert ExecutionRules.resolve_sector(code, is_st=True) == sector
        assert ExecutionRules.is_20_pct_fund(code) is (pct == 0.20)
    # 基金规则表最后一条必须是无条件兜底，避免新基金落到空匹配
    fallback = ExecutionRules.FUND_LIMIT_RULES[-1]
    assert not fallback.prefixes and not fallback.codes
    assert fallback.limit_pct == ExecutionRules.DEFAULT_LIMIT_PCT


def test_unknown_security_falls_back_explicitly():
    # 未登记个股按既有默认主板 10%，不是静默取 20% 或 30%
    assert ExecutionRules.resolve_limit_pct(
        '777001.SZ', is_st=False) == ExecutionRules.DEFAULT_LIMIT_PCT
    assert ExecutionRules.resolve_limit_pct('') == ExecutionRules.DEFAULT_LIMIT_PCT
    # 未列名基金显式按常规 10% 兜底
    assert ExecutionRules.resolve_limit_pct(
        '159999.SZ', is_st=None) == ExecutionRules.DEFAULT_LIMIT_PCT
    # 未知板块返回 None，由调用方显式回退，不得静默套用 10%
    assert ExecutionRules.board_limit_pct('未知板块') is None
    assert ExecutionRules.resolve_limit_pct_by_board('未知板块') is None


def test_risk_table_is_derived_from_same_source():
    limits = PriceLimitTradable.DEFAULT_LIMITS
    probes = {
        '主板': '600000.SH',
        '创业板': '300001.SZ',
        '科创板': '688001.SH',
        '北交所': '920001.BJ',
        'ST': '600000.SH',
    }
    for sector, probe in probes.items():
        is_st = sector == 'ST'
        assert limits[sector] == ExecutionRules.resolve_limit_pct(
            probe, is_st=is_st, trade_date=CHINEXT_AFTER if sector == '创业板' else None)
        assert ExecutionRules.resolve_sector(
            probe, is_st=is_st,
            trade_date=CHINEXT_AFTER if sector == '创业板' else None) == sector
