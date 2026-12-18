"""外部可补数据契约测试（2026-12-15 Tushare 实测 B 类 5 张表）。

锁定：契约已注册、语义已声明、PIT 口径分层、源口径标注不可混用。
"""
from __future__ import annotations

import polars as pl
import pytest

from src.data.dataset_contracts import (
    CONTRACTS,
    SEMANTIC_RULES,
    ContractViolation,
    contract_for_key,
    semantic_inventory,
    validate_frame,
)

NEW_KEYS = ('etf_share_daily', 'index_valuation_daily',
            'stock_moneyflow_daily', 'northbound_daily')


def test_new_datasets_registered():
    keys = {c.key for c in CONTRACTS}
    for key in NEW_KEYS:
        assert key in keys
    inv = semantic_inventory()
    assert not inv['undeclared']
    for key in NEW_KEYS:
        assert key in SEMANTIC_RULES
        assert SEMANTIC_RULES[key].declared
        assert SEMANTIC_RULES[key].pit_usable is True


def test_source_column_is_mandatory_for_caliber_separation():
    for key in NEW_KEYS:
        c = contract_for_key(key)
        assert 'source' in c.columns, key
        assert 'source' in c.dtypes, key



def test_index_valuation_caliber_not_mixed():
    daily = contract_for_key('index_valuation_daily')
    monthly = contract_for_key('index_valuation')
    assert daily.pattern != monthly.pattern
    assert 'index_dailybasic' in daily.note
    assert '严禁混用' in daily.note


def test_moneyflow_source_marks_classic_caliber():
    c = contract_for_key('stock_moneyflow_daily')
    assert 'moneyflow_dc' in c.note
    assert 'classic' in c.note
    assert 'source' in c.columns


def test_northbound_disclosure_segment_noted():
    c = contract_for_key('northbound_daily')
    assert '2024-08' in c.note


def test_northbound_south_semantics_segmented():
    """南向三列断点 2023-11-24：前段当日净买入（百万元），后段累计净买入（亿元）。"""
    c = contract_for_key('northbound_daily')
    assert '2023-11-24' in c.note
    notes = c.column_notes or {}
    assert set(notes) == {'ggt_ss', 'ggt_sz', 'south_money'}
    for column in notes:
        assert '2023-11-24' in notes[column]
        assert '百万元' in notes[column] and '亿元' in notes[column]
        assert '百万元(<=2023-11-23) / 亿元(>=2023-11-24)' == c.units[column]
    assert '当日净买入' in notes['ggt_ss'] and '累计净买入' in notes['ggt_ss']
    assert SEMANTIC_RULES['northbound_daily'].column_notes == notes


def test_validate_frame_rejects_missing_columns():
    c = contract_for_key('etf_share_daily')
    bad = pl.DataFrame({'ts_code': ['510300.SH']})
    with pytest.raises(ContractViolation):
        validate_frame(c, bad)
