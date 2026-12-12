"""L3 EP 面板桥接测试：TTM 跨期、ann_date 可见性、缺失与负值四类口径。"""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from tools import l3_ep_panel as ep
from tools import l3_frozen_sample as freeze


def _income(rows: list[tuple[str, str, str, float]]) -> pl.DataFrame:
    return pl.DataFrame({
        'ts_code': [row[0] for row in rows],
        'end_date': [date.fromisoformat(row[1]) for row in rows],
        'ann_date': [date.fromisoformat(row[2]) for row in rows],
        'parent_net_profit': [float(row[3]) for row in rows],
    })


def _valuation(rows: list[tuple[str, str, float]]) -> pl.DataFrame:
    return pl.DataFrame({
        'ts_code': [row[0] for row in rows],
        'trade_date': [date.fromisoformat(row[1]) for row in rows],
        'total_mv': [float(row[2]) for row in rows],
    })


def _frame(code: str, days: list[str]) -> pl.DataFrame:
    return pl.DataFrame({
        'ts_code': [code] * len(days),
        'date': [date.fromisoformat(day) for day in days],
        'close': [10.0] * len(days),
    })


#: 2019Q1 / 2019 年报 / 2020Q1 三期，上年同期与上年年报均先于本期公告。
_INCOME = [
    ('000001.SZ', '2018-03-31', '2018-04-20', 15.0),
    ('000001.SZ', '2018-12-31', '2019-03-15', 90.0),
    ('000001.SZ', '2019-03-31', '2019-04-25', 20.0),
    ('000001.SZ', '2019-12-31', '2020-03-20', 100.0),
    ('000001.SZ', '2020-03-31', '2020-04-25', 30.0),
]


def test_ttm_cross_period_matches_frozen_formula():
    view = ep.ttm_view(_income(_INCOME))
    ttm = dict(zip(view['end_date'].to_list(), view[ep.TTM_FIELD].to_list(),
                   strict=False))
    # 年报期直接取本期值
    assert ttm[date(2019, 12, 31)] == pytest.approx(100.0)
    # 非年报期：本期累计 + 上年年报 − 上年同期累计 = 20 + 90 − 15
    assert ttm[date(2019, 3, 31)] == pytest.approx(95.0)
    assert ttm[date(2020, 3, 31)] == pytest.approx(110.0)


def test_ann_date_lag_is_not_peeked():
    days = ['2020-03-19', '2020-03-20', '2020-04-24', '2020-04-25']
    val = _valuation([
        ('000001.SZ', '2020-03-19', 1000.0),
        ('000001.SZ', '2020-03-20', 2000.0),
        ('000001.SZ', '2020-04-24', 1000.0),
        ('000001.SZ', '2020-04-25', 4000.0),
    ])
    frames = {'000001.SZ': _frame('000001.SZ', days)}
    out = ep.attach_ep(ep.attach_inputs(
        frames, income_view=ep.ttm_view(_income(_INCOME)), valuation=val))
    frame = out['000001.SZ']
    # 2020-04-25 之前只能用 2019 年报（TTM=100），不能用当天公告的 2020Q1
    assert frame[ep.TTM_FIELD].to_list()[:3] == pytest.approx([95.0, 100.0, 100.0])
    assert frame[ep.EP_FIELD].to_list()[2] == pytest.approx(100.0 / 1000.0)
    assert frame[ep.EP_FIELD].to_list()[3] == pytest.approx(110.0 / 4000.0)


def test_missing_ttm_or_invalid_market_cap_gives_null():
    inc = _income([
        # 无上年年报/上年同期，TTM 不可算
        ('000002.SZ', '2020-03-31', '2020-04-25', 30.0),
        ('000001.SZ', '2019-12-31', '2020-03-20', 100.0),
    ])
    val = _valuation([
        ('000002.SZ', '2020-05-06', 1000.0),
        ('000001.SZ', '2020-05-06', -5.0),      # 市值非正 → MV_INVALID
    ])
    frames = {
        '000002.SZ': _frame('000002.SZ', ['2020-05-06']),
        '000001.SZ': _frame('000001.SZ', ['2020-05-06']),
    }
    out = ep.attach_ep(ep.attach_inputs(
        frames, income_view=ep.ttm_view(inc), valuation=val))
    assert out['000002.SZ'][ep.TTM_FIELD].to_list() == [None]
    assert out['000002.SZ'][ep.EP_FIELD].to_list() == [None]
    assert out['000001.SZ'][ep.EP_FIELD].to_list() == [None]


def test_missing_valuation_row_gives_null_without_forward_fill():
    val = _valuation([('000001.SZ', '2020-03-19', 1000.0)])
    frames = {'000001.SZ': _frame('000001.SZ', ['2020-03-19', '2020-03-20'])}
    out = ep.attach_ep(ep.attach_inputs(
        frames, income_view=ep.ttm_view(_income(_INCOME)), valuation=val))
    frame = out['000001.SZ']
    assert frame[ep.MV_FIELD].to_list() == [1000.0, None]
    assert frame[ep.EP_FIELD].to_list()[1] is None


def test_negative_profit_is_kept():
    inc = _income([
        ('000001.SZ', '2019-06-30', '2019-08-20', 200.0),
        ('000001.SZ', '2019-12-31', '2020-03-20', 100.0),
        ('000001.SZ', '2020-06-30', '2020-08-20', -50.0),
    ])
    val = _valuation([('000001.SZ', '2020-09-01', 1000.0)])
    frames = {'000001.SZ': _frame('000001.SZ', ['2020-09-01'])}
    out = ep.attach_ep(ep.attach_inputs(
        frames, income_view=ep.ttm_view(inc), valuation=val))
    # TTM = -50 + 100 − 200 = -150，负数保留不截断
    assert out['000001.SZ'][ep.TTM_FIELD].to_list() == pytest.approx([-150.0])
    assert out['000001.SZ'][ep.EP_FIELD].to_list() == pytest.approx([-0.15])


def test_store_read_table_selects_columns(tmp_path):
    from src.data.financials import store as fin_store

    frame = pl.DataFrame({
        'ts_code': ['000001.SZ'],
        'end_date': [date(2020, 3, 31)],
        'ann_date': [date(2020, 4, 25)],
        'parent_net_profit': [30.0],
    })
    fin_store.write_table(frame, 'income', tmp_path)
    out = fin_store.read_table(
        'income', tmp_path, columns=['ts_code', 'parent_net_profit'])
    assert out.columns == ['ts_code', 'parent_net_profit']
    with pytest.raises(ValueError, match='不在 income 表结构内'):
        fin_store.read_table('income', tmp_path, columns=['not_a_column'])


def test_freeze_allows_null_inputs_only_with_flag():
    spec = {
        'signal_definition': {'input_fields': ['parent_net_profit', 'total_mv']},
        'stock_universe': {'codes': ['000001.SZ'], 'start': '2020-01-01'},
    }

    def provider(codes, start, end, frequency, adjustment, as_of):
        return {'000001.SZ': pl.DataFrame({
            'date': [date(2020, 1, 2)],
            'close': [10.0],
            'parent_net_profit': [None],
            'total_mv': [1000.0],
        })}

    with pytest.raises(freeze.FreezeDataError, match='空值'):
        freeze.build_frozen_sample(spec, '2020-12-31', provider=provider,
                                   require_full_coverage=False)
    frozen = freeze.build_frozen_sample(
        spec, '2020-12-31', provider=provider, allow_null_fields=True,
        require_full_coverage=False)
    assert frozen['allow_null_fields'] is True
