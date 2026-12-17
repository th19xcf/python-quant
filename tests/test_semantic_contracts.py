"""语义契约与 A11–A14 不变量测试。"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from src.data.dataset_contracts import (
    SEMANTIC_RULES,
    contract_for_key,
    semantic_inventory,
    validate_semantics_incremental,
)
from src.data.quality.l0_health import (
    _check_a7,
    _check_a11,
    _check_a12,
    _check_a13,
    _check_a14,
)


def test_semantic_inventory_covers_high_risk_tables():
    inv = semantic_inventory()
    for key in ('quotes_stock', 'valuation_daily', 'financials_income',
                'st_daily', 'st_intervals', 'margin_detail',
                'implied_suspension', 'stock_dividend', 'index_weight_monthly',
                'state_vector_daily', 'trading_calendar',
                'universe_layers', 'factor_panel'):
        assert key in inv['declared'], key
    assert inv['undeclared'] == []
    assert set(inv['semantic_only']) == {'universe_layers'}
    assert contract_for_key('factor_panel').pattern == 'factors/factor_panel.parquet'
    assert inv['unit_unknown'] == {}


def test_semantic_fields_merged_into_dataset_contract():
    valuation = contract_for_key('valuation_daily')
    assert valuation.units['pb'] == '倍'
    assert valuation.null_ratio_segments['pb']['2018-2025'] == pytest.approx(0.02)
    assert 'pb' not in valuation.max_null_ratio
    assert valuation.pit_usable is True
    st_intervals = contract_for_key('st_intervals')
    assert st_intervals.open_ended_sentinel == 'NULL'
    # 重复键经实测确认是「多版本/多来源」而非写重复：改主键定义，不删行
    assert SEMANTIC_RULES['universe_exclusions'].primary_key == (
        'ts_code', 'asset_class', 'reason_code', 'last_trade_date')
    assert SEMANTIC_RULES['st_daily_intervals'].primary_key == (
        'ts_code', 'start_date', 'name', 'end_date', 'source')
    # 已实测判定的单位写入契约
    assert contract_for_key('fund_dividend').units['cash_amount'] == '元/份'
    assert contract_for_key('cn_bond_index').units['value'] == '指数点'
    assert contract_for_key('futures_contracts').units['multiplier'] == '合约乘数'
    # factor_panel：比值按小数、gross_margin 百分数、ep_ind_pct 0–100 分位
    # （2026-12-14 补 D2 units 登记，收口见 docs/ops/todo_ledger.csv TODO-0008）
    factor_units = contract_for_key('factor_panel').units
    assert factor_units['ep'] == '小数'
    assert factor_units['gross_margin'] == '%'
    assert factor_units['ep_ind_pct'] == '分位（0–100）'
    # 期货价格随品种采用不同报价单位：逐品种映射落在 config/futures_quote_units.json，
    # 列级 unit 只声明「随品种」并指向该文件
    for key, columns in (
            ('futures_continuous',
             ('close_raw', 'settle_raw', 'close_adj')),
            ('futures_roll_events',
             ('from_close_prev_day', 'to_close', 'from_close_same_day'))):
        contract = contract_for_key(key)
        assert contract.unit_unknown == ()
        for column in columns:
            assert 'config/futures_quote_units.json' in contract.units[column]


def test_futures_quote_unit_mapping_covers_pipeline_varieties():
    mapping = json.loads(
        (Path(__file__).resolve().parents[1] / 'config' /
         'futures_quote_units.json').read_text(encoding='utf-8'))
    exchanges = mapping['exchanges']
    assert set(exchanges) == {'CFFEX', 'SHFE', 'INE', 'DCE', 'CZCE', 'GFEX'}
    assert mapping['price_columns'] == [
        'close_raw', 'settle_raw', 'close_adj',
        'from_close_prev_day', 'to_close', 'from_close_same_day']
    for exchange, spec in exchanges.items():
        overrides = spec.get('quote_unit_overrides') or {}
        default = spec.get('default_quote_unit')
        quote_units = spec.get('quote_units') or {}
        for code, name in spec['varieties'].items():
            unit = overrides.get(code) or default or quote_units.get(code)
            assert unit, f'{exchange}.{code}（{name}）缺报价单位'
    # futures_continuous / futures_roll_events 当前实际落盘的 10 个品种必须可解析
    for code in ('IF', 'IH', 'IC', 'IM', 'T', 'TF', 'TS', 'TL', 'AG', 'SC'):
        assert any(code in spec['varieties'] for spec in exchanges.values()), code


def test_incremental_semantics_flags_null_ratio_and_unit(tmp_path: Path):
    target = tmp_path / 'meta' / 'financials' / 'valuation_daily.parquet'
    target.parent.mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['a', 'b', 'c', 'd'],
        'trade_date': [date(2026, 1, 5)] * 4,
        'close': [10.0] * 4,
        'pe': [None] * 4,
        'pe_static': [None] * 4,
        'pb': [None, None, None, 2.0],
        'ps': [None] * 4,
        'dv_ratio': [None] * 4,
        'total_mv': [0.0, 0.0, 0.0, 0.0],
        'circ_mv': [1.0] * 4,
    }).write_parquet(target)
    result = validate_semantics_incremental('valuation_daily', tmp_path)
    kinds = {(f['kind'], f.get('column')) for f in result['findings']}
    assert ('null_ratio_segment', 'pb') in kinds
    assert ('unit_magnitude', 'total_mv') in kinds
    assert result['rows'] == 4


def test_a11_factor_change_without_action(tmp_path: Path):
    (tmp_path / 'factors').mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['x', 'x', 'x'],
        'trade_date': [date(2026, 1, 5), date(2026, 1, 6), date(2026, 1, 7)],
        'hfq_factor': [1.0, 1.1, 1.2],
    }).write_parquet(tmp_path / 'factors' / 'stock_adj_factor.parquet')
    pl.DataFrame({
        'ts_code': ['x'],
        'ex_date': [date(2026, 1, 6)],
    }).write_parquet(tmp_path / 'factors' / 'stock_dividend.parquet')
    item = _check_a11(tmp_path, tmp_path / 'work')
    assert item.violations == 1  # 01-07 无公司行为


def test_a11_gap_window_price_match(tmp_path: Path):
    """停牌缺口：事件在 (prev_date, date] 内但不在因子行日期上，价格复算对上即不违规。"""
    (tmp_path / 'factors').mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000001.SZ'],
        'trade_date': [date(2026, 1, 2), date(2026, 1, 6)],
        'hfq_factor': [1.0, 1.1],
    }).write_parquet(tmp_path / 'factors' / 'stock_adj_factor.parquet')
    pl.DataFrame({
        'ts_code': ['000001.SZ'],
        'ex_date': [date(2026, 1, 3)],
        'cash_div': [1.0],
        'share_div': [0.0],
    }).write_parquet(tmp_path / 'factors' / 'stock_dividend.parquet')
    quotes = tmp_path / 'quotes' / 'stock' / 'sz'
    quotes.mkdir(parents=True)
    pl.DataFrame({
        'date': [date(2026, 1, 2), date(2026, 1, 6)],
        'close': [11.0, 10.0],
        'pre_close': [11.0, 10.0],
    }).write_parquet(quotes / '000001.SZ.parquet')
    item = _check_a11(tmp_path, tmp_path / 'work')
    assert item.violations == 0


def test_a11_no_event_small_jump_tolerated(tmp_path: Path):
    """无公司行为但因子相对跳变 ≤1%：视为口径内小调整，不判违规。"""
    (tmp_path / 'factors').mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['x', 'x'],
        'trade_date': [date(2026, 1, 5), date(2026, 1, 6)],
        'hfq_factor': [1.0, 1.005],
    }).write_parquet(tmp_path / 'factors' / 'stock_adj_factor.parquet')
    item = _check_a11(tmp_path, tmp_path / 'work')
    assert item.violations == 0


def test_a11_shares_effective_date_column(tmp_path: Path):
    """股本表日期列为 effective_date 时也必须识别为精确公司行为日。"""
    (tmp_path / 'factors').mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000001.SZ'],
        'trade_date': [date(2026, 1, 5), date(2026, 1, 6)],
        'hfq_factor': [1.0, 1.1],
    }).write_parquet(tmp_path / 'factors' / 'stock_adj_factor.parquet')
    shares = tmp_path / 'meta' / 'factors'
    shares.mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000001.SZ'],
        'effective_date': [date(2026, 1, 5), date(2026, 1, 6)],
        'total_share': [100, 200],
    }).write_parquet(shares / 'stock_shares.parquet')
    item = _check_a11(tmp_path, tmp_path / 'work')
    assert item.violations == 0


def test_a12_date_coverage_gap(tmp_path: Path):
    cal = [date(2026, 1, d) for d in (5, 6, 7)]
    q = tmp_path / 'quotes' / 'stock' / '000001.SZ'
    q.mkdir(parents=True)
    pl.DataFrame({'date': [cal[0], cal[2]], 'ts_code': ['000001.SZ'] * 2}
                 ).write_parquet(q / '000001.SZ.parquet')
    item = _check_a12(tmp_path, cal, tmp_path / 'work')
    assert item.violations == 1  # 缺 01-06
    detail = (tmp_path / 'work' / 'a12_date_coverage.csv').read_text(encoding='utf-8')
    assert 'quotes_stock' in detail


def test_incremental_semantics_empty_partition_is_error(tmp_path: Path):
    """假绿 H2 回归：增量分区存在但 0 行时不得判「无 finding / errors=0」。"""
    target = tmp_path / 'meta' / 'financials' / 'valuation_daily.parquet'
    target.parent.mkdir(parents=True)
    pl.DataFrame(schema={
        'ts_code': pl.Utf8, 'trade_date': pl.Date, 'close': pl.Float64,
        'pe': pl.Float64, 'pe_static': pl.Float64, 'pb': pl.Float64,
        'ps': pl.Float64, 'dv_ratio': pl.Float64, 'total_mv': pl.Float64,
        'circ_mv': pl.Float64,
    }).write_parquet(target)
    result = validate_semantics_incremental('valuation_daily', tmp_path)
    assert result['rows'] == 0
    assert result['errors'] == 1
    assert [f['kind'] for f in result['findings']] == ['empty']


def test_a7_empty_delist_list_is_unknown(tmp_path: Path):
    """假绿 H1 回归：退市名单 0 只时不得判 pass（改前 rate=1.0 → pass）。"""
    meta = tmp_path / 'meta'
    meta.mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ'], 'name': ['平安银行'],
        'list_date': [date(1991, 4, 3)], 'delist_date': [None],
        'status': ['L'],
    }, schema_overrides={'list_date': pl.Date, 'delist_date': pl.Date}
    ).write_parquet(meta / 'stock_basic.parquet')
    quotes = tmp_path / 'quotes' / 'stock' / 'sz'
    quotes.mkdir(parents=True)
    pl.DataFrame({'ts_code': ['000001.SZ'], 'date': [date(2026, 1, 5)]}
                 ).write_parquet(quotes / '000001.SZ.parquet')
    item = _check_a7(tmp_path, tmp_path / 'work')
    assert item.status == 'unknown'
    assert item.violations is None


def test_a7_delisted_with_quote_still_passes(tmp_path: Path):
    """分母非 0 回归：退市股行情可匹配时仍判 pass，未被误伤。"""
    meta = tmp_path / 'meta'
    meta.mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['600001.SH'], 'name': ['退市股'],
        'list_date': [date(2000, 1, 4)], 'delist_date': [date(2020, 1, 10)],
        'status': ['D'],
    }).write_parquet(meta / 'stock_basic.parquet')
    quotes = tmp_path / 'quotes' / 'stock' / 'sh'
    quotes.mkdir(parents=True)
    pl.DataFrame({'ts_code': ['600001.SH'], 'date': [date(2020, 1, 10)]}
                 ).write_parquet(quotes / '600001.SH.parquet')
    item = _check_a7(tmp_path, tmp_path / 'work')
    assert item.status == 'pass'
    assert item.violations == 0


def test_a13_null_ratio_violation(tmp_path: Path):
    target = tmp_path / 'meta' / 'financials' / 'valuation_daily.parquet'
    target.parent.mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['a', 'b', 'c', 'd'],
        'trade_date': [date(2026, 1, 5)] * 4,
        'close': [10.0] * 4,
        'pe': [15.0] * 4,
        'pe_static': [None] * 4,
        'pb': [None, None, None, None],
        'ps': [None] * 4,
        'dv_ratio': [None] * 4,
        'total_mv': [1.0] * 4,
        'circ_mv': [1.0] * 4,
    }).write_parquet(target)
    item = _check_a13(tmp_path, tmp_path / 'work')
    assert item.violations == 1


def test_a13_empty_table_is_violation(tmp_path: Path):
    """假绿 H3 回归：表文件存在但 0 行时不得报「空值率达标」（改前 violations=0）。"""
    target = tmp_path / 'meta' / 'financials' / 'valuation_daily.parquet'
    target.parent.mkdir(parents=True)
    pl.DataFrame(schema={
        'ts_code': pl.Utf8, 'trade_date': pl.Date, 'close': pl.Float64,
        'pe': pl.Float64, 'pe_static': pl.Float64, 'pb': pl.Float64,
        'ps': pl.Float64, 'dv_ratio': pl.Float64, 'total_mv': pl.Float64,
        'circ_mv': pl.Float64,
    }).write_parquet(target)
    item = _check_a13(tmp_path, tmp_path / 'work')
    assert item.violations is not None and item.violations >= 1
    detail = (tmp_path / 'work' / 'a13_null_ratio.csv').read_text(encoding='utf-8')
    assert 'empty' in detail


def test_a14_primary_key_duplicate(tmp_path: Path):
    target = tmp_path / 'meta' / 'state' / 'state_vector_daily.parquet'
    target.parent.mkdir(parents=True)
    pl.DataFrame({
        'date': [date(2026, 1, 5)] * 2,
        'val_earn_yield': [1.0, 2.0],
    }).write_parquet(target)
    item = _check_a14(tmp_path, tmp_path / 'work')
    assert item.violations == 1
