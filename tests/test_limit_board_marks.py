"""limit_board 涨跌停标记：档位解析、上市阶段、封板/可成交判定。

只用内存构造的中间态表调用 ``_apply_marks``，不读 data/local_store；
价格与可买可卖仍由 ``ExecutionRules`` 裁决（模块内部会抽样对拍，口径不一致会直接抛错）。
"""
from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl
import pytest

from src.core.market_rules import ExecutionRules
from src.data.limit_board import (
    _apply_marks,
    _board_expr,
    _limit_pct_map,
    _month_spans,
    _prepare,
)

_SCHEMA = {
    'date': pl.Date, 'ts_code': pl.Utf8,
    'open': pl.Float64, 'high': pl.Float64, 'low': pl.Float64,
    'close': pl.Float64, 'pre_close': pl.Float64, 'volume': pl.Float64,
    'board': pl.Utf8, 'list_date': pl.Date, 'listing_days': pl.Int32,
    'issue_price': pl.Float64, 'issue_price_is_zero': pl.Boolean,
    'st_status': pl.Utf8, 'st_rank': pl.Int8, 'era': pl.Int8,
    'is_resume': pl.Boolean,
}

_BASE = {
    'date': date(2024, 6, 3), 'ts_code': '600000.SH',
    'open': 10.0, 'high': 10.5, 'low': 9.8, 'close': 10.2,
    'pre_close': 10.0, 'volume': 1_000_000.0,
    'board': '沪市主板', 'list_date': date(2000, 1, 4), 'listing_days': 5000,
    'issue_price': None, 'issue_price_is_zero': None,
    'st_status': 'non_st', 'st_rank': 0, 'era': 1, 'is_resume': False,
}


def _frame(*rows: dict) -> pl.DataFrame:
    return pl.DataFrame([{**_BASE, **row} for row in rows], schema=_SCHEMA)


def _mark(row: dict) -> dict:
    out = _apply_marks(_frame(row), {})
    assert out.height == 1
    return out.row(0, named=True)


def test_month_spans_clip_to_year_boundary_and_partial_months():
    spans = list(_month_spans(date(2023, 11, 15), date(2024, 1, 10)))
    assert [key for _, _, key in spans] == ['202311', '202312', '202401']
    assert spans[0][0] == date(2023, 11, 15) and spans[0][1] == date(2023, 11, 30)
    assert spans[1] == (date(2023, 12, 1), date(2023, 12, 31), '202312')
    assert spans[2] == (date(2024, 1, 1), date(2024, 1, 10), '202401')


def test_limit_pct_map_follows_board_and_st_rank():
    mapped = _limit_pct_map(['600000.SH', '300750.SZ', '688981.SH', '302132.SZ'])
    by_key = {(r['ts_code'], r['era'], r['st_rank']): r['pct']
              for r in mapped.iter_rows(named=True)}
    pre = date(2019, 1, 2)
    # 主板：普通 10%、ST 5%；改革前创业板同样 10%
    assert by_key[('600000.SH', 0, 0)] == 10
    assert by_key[('600000.SH', 0, 1)] == 5
    assert by_key[('300750.SZ', 0, 0)] == 10
    # 302 为创业板新号段，改革前同 10%
    assert by_key[('302132.SZ', 0, 0)] == 10
    # 注册制后创业板 20%（302 号段同档），科创板两段都是 20%
    assert by_key[('300750.SZ', 1, 0)] == 20
    assert by_key[('302132.SZ', 1, 0)] == 20
    assert by_key[('688981.SH', 0, 0)] == 20
    # 创业板的 20% 板块上 ST 不降档，仍按 20%（st_wide 分支由 limit_basis 标注）
    assert by_key[('300750.SZ', 1, 1)] == 20
    assert by_key[('302132.SZ', 1, 1)] == 20
    assert by_key[('688981.SH', 0, 1)] == 20
    assert ExecutionRules.resolve_limit_pct('600000.SH', is_st=True, trade_date=pre) == 0.05


def test_chinext_302_segment_respects_registration_date_boundary():
    before = date(2020, 8, 21)
    on = date(2020, 8, 24)
    assert ExecutionRules.resolve_limit_pct('302132.SZ', trade_date=before) == 0.10
    assert ExecutionRules.resolve_limit_pct('302132.SZ', trade_date=on) == 0.20
    assert ExecutionRules.resolve_board_label('302132.SZ') == '创业板'


def test_board_expr_falls_back_to_code_prefix_when_board_missing():
    frame = pl.DataFrame({
        'ts_code': ['600000.SH', '688001.SH', '300750.SZ', '302132.SZ',
                    '920001.BJ', '830799.BJ'],
        'board': [None, None, None, None, None, None],
    })
    assert frame.with_columns(_board_expr())['board'].to_list() == [
        '沪市主板', '科创板', '创业板', '创业板', '北交所', '北交所']
    # stock_basic 有值时以其为准，不被代码段覆盖
    kept = pl.DataFrame({'ts_code': ['300750.SZ'], 'board': ['主板']})
    assert kept.with_columns(_board_expr())['board'].to_list() == ['主板']


def test_normal_day_limit_prices_and_touch_flags():
    row = _mark({})
    assert row['limit_basis'] == 'board'
    assert row['limit_pct'] == pytest.approx(0.10)
    assert row['limit_up_price'] == pytest.approx(11.00)
    assert row['limit_down_price'] == pytest.approx(9.00)
    assert row['prev_close_source'] == 'quote'
    assert row['listing_phase'] == 'normal'
    assert row['touch_up'] is False and row['close_at_up'] is False
    assert row['one_word_up'] is False
    assert row['can_buy'] is True and row['can_sell'] is True


def test_touch_limit_intraday_but_not_sealed():
    row = _mark({'high': 11.0, 'close': 10.8})
    assert row['touch_up'] is True
    assert row['close_at_up'] is False
    assert row['can_buy'] is True


def test_one_word_limit_up_blocks_buying():
    row = _mark({'open': 11.0, 'high': 11.0, 'low': 11.0, 'close': 11.0})
    assert row['one_word_up'] is True
    assert row['close_at_up'] is True and row['touch_up'] is True
    assert row['can_buy'] is False
    assert row['can_sell'] is True


def test_st_rows_use_five_percent_band_and_basis():
    row = _mark({'ts_code': '000001.SZ', 'board': '深市主板',
                 'st_status': 'st', 'st_rank': 1})
    assert row['limit_basis'] == 'st'
    assert row['limit_up_price'] == pytest.approx(10.50)
    assert row['limit_down_price'] == pytest.approx(9.50)


def test_unknown_st_status_keeps_board_band_but_flags_basis():
    row = _mark({'st_status': 'unknown', 'st_rank': 2})
    assert row['limit_basis'] == 'st_unknown'
    assert row['limit_up_price'] == pytest.approx(11.00)


def test_suspended_row_blocks_both_sides():
    row = _mark({'volume': 0.0})
    assert row['suspended'] is True
    assert row['can_buy'] is False and row['can_sell'] is False


def test_suspected_limit_up_unresolved_blocks_buy_only():
    """除权类 unresolved 中 close==high 的显式名单：只禁买、保留 basis。"""
    row = _mark({'ts_code': '002975.SZ', 'date': date(2026, 5, 11),
                 'pre_close': 10.0, 'open': 10.1, 'high': 11.5,
                 'low': 10.0, 'close': 11.5})
    assert row['limit_basis'] == 'g_share_unresolved'
    assert row['can_buy'] is False
    assert row['can_sell'] is True


def test_unresolved_not_in_suspected_list_keeps_tradable():
    """同一形态但不在名单内的 unresolved 行保持原行为，证明本单只动 8 行。"""
    row = _mark({'ts_code': '002975.SZ', 'date': date(2026, 5, 12),
                 'pre_close': 10.0, 'open': 10.1, 'high': 11.5,
                 'low': 10.0, 'close': 11.5})
    assert row['limit_basis'] == 'g_share_unresolved'
    assert row['can_buy'] is True and row['can_sell'] is True


def test_suspected_limit_up_list_scope_is_eight_and_excludes_600691():
    from src.data.limit_board import SUSPECTED_LIMIT_UP_UNRESOLVED

    assert len(SUSPECTED_LIMIT_UP_UNRESOLVED) == 8
    assert ('2015-07-09', '600691.SH') not in SUSPECTED_LIMIT_UP_UNRESOLVED


def test_release_error_limit_up_blocks_buy_only():
    """已登记除权、当日封涨停的放行错误行：只禁买、保留 basis。"""
    row = _mark({'ts_code': '002099.SZ', 'date': date(2019, 4, 10),
                 'pre_close': 9.71, 'open': 10.0, 'high': 10.69,
                 'low': 9.9, 'close': 10.69})
    assert row['limit_basis'] == 'g_share_unresolved'
    assert row['can_buy'] is False
    assert row['can_sell'] is True


def test_release_error_list_scope_is_five_and_excludes_pending_rows():
    from src.data.limit_board import RELEASE_ERROR_LIMIT_UP_UNRESOLVED

    assert len(RELEASE_ERROR_LIMIT_UP_UNRESOLVED) == 5
    assert {code for _, code in RELEASE_ERROR_LIMIT_UP_UNRESOLVED} == {
        '002099.SZ', '002970.SZ', '001228.SZ', '300577.SZ', '002407.SZ'}
    # 跌停侧依据不足 2 行只登记待证，不改数值
    assert ('2010-05-07', '000776.SZ') not in RELEASE_ERROR_LIMIT_UP_UNRESOLVED
    assert ('2014-09-25', '000536.SZ') not in RELEASE_ERROR_LIMIT_UP_UNRESOLVED


def test_missing_reference_rows_cannot_sell():
    """缺参考价、涨跌停价不可计算且当日触界/临界：只禁卖，basis 与空价格保留。"""
    cases = [
        # 2021-12-15 *ST康美 复牌一字（resume_reference_reset）
        {'ts_code': '600518.SH', 'date': date(2021, 12, 15),
         'board': '沪市主板', 'st_status': 'st', 'st_rank': 1,
         'pre_close': 4.58, 'is_resume': True, 'open': 4.09,
         'high': 4.09, 'low': 4.09, 'close': 4.09},
        # 2006-05-08 ST天仪 股改复牌收在最高（g_share_unresolved）
        {'ts_code': '000710.SZ', 'date': date(2006, 5, 8), 'era': 0,
         'board': '深市主板', 'st_status': 'st', 'st_rank': 1,
         'pre_close': 2.56, 'open': 2.56, 'high': 2.70,
         'low': 2.56, 'close': 2.70},
    ]
    for override in cases:
        row = _mark(override)
        assert row['limit_up_price'] is None and row['limit_down_price'] is None
        assert row['can_sell'] is False
        assert row['can_buy'] is True


def test_missing_reference_row_basis_and_prices_unchanged():
    """禁卖不臆造参考价：basis 保留原值，涨跌停价仍为空。"""
    row = _mark({'ts_code': '600518.SH', 'date': date(2021, 12, 15),
                 'board': '沪市主板', 'st_status': 'st', 'st_rank': 1,
                 'pre_close': 4.58, 'is_resume': True, 'open': 4.09,
                 'high': 4.09, 'low': 4.09, 'close': 4.09})
    assert row['limit_basis'] == 'resume_reference_reset'
    assert row['limit_pct'] is None
    assert row['limit_up_price'] is None and row['limit_down_price'] is None


def test_announced_no_limit_rows_stay_sellable():
    """确有公告依据的不设限日不改：不在禁卖名单，仍可买卖。"""
    from src.data.limit_board import MISSING_REFERENCE_LIMIT_UNSELLABLE

    assert ('2010-10-15', '000738.SZ') not in MISSING_REFERENCE_LIMIT_UNSELLABLE
    assert ('2010-07-16', '600225.SH') not in MISSING_REFERENCE_LIMIT_UNSELLABLE
    row = _mark({'ts_code': '000738.SZ', 'date': date(2010, 10, 15),
                 'era': 1, 'pre_close': 13.58, 'is_resume': True, 'open': 15.0,
                 'high': 18.0, 'low': 14.5, 'close': 17.69})
    assert row['limit_basis'] == 'no_limit_new_share_listing'
    assert row['can_buy'] is True and row['can_sell'] is True


def test_normal_rows_unaffected_by_missing_reference_sell():
    """正常设限行不受影响：价格落地且可卖。"""
    row = _mark({})
    assert row['limit_basis'] == 'board'
    assert row['limit_up_price'] == pytest.approx(11.00)
    assert row['can_sell'] is True


def test_missing_reference_sell_list_scope_is_21_and_excludes_buy_lists():
    from src.data.limit_board import (
        MISSING_REFERENCE_LIMIT_UNSELLABLE,
        RELEASE_ERROR_LIMIT_UP_UNRESOLVED,
        SUSPECTED_LIMIT_UP_UNRESOLVED,
    )

    assert len(MISSING_REFERENCE_LIMIT_UNSELLABLE) == 21
    one_word = {
        ('2021-12-15', '600518.SH'), ('2021-12-22', '600515.SH'),
        ('2022-06-23', '002219.SZ'), ('2022-12-21', '002076.SZ'),
        ('2022-12-23', '600601.SH'), ('2023-12-29', '002021.SZ'),
        ('2023-12-29', '600589.SH'), ('2024-12-26', '603007.SH'),
        ('2024-12-26', '603559.SH'), ('2025-03-13', '002647.SZ'),
        ('2025-12-11', '600165.SH'), ('2025-12-12', '002200.SZ'),
        ('2026-03-11', '000908.SZ'),
    }
    assert one_word <= MISSING_REFERENCE_LIMIT_UNSELLABLE
    assert not (MISSING_REFERENCE_LIMIT_UNSELLABLE
                & SUSPECTED_LIMIT_UP_UNRESOLVED)
    assert not (MISSING_REFERENCE_LIMIT_UNSELLABLE
                & RELEASE_ERROR_LIMIT_UP_UNRESOLVED)


def test_share_change_derived_reference_fixes_000536_down_limit():
    """000536.SZ 2014-09-25 定向转增除权：按交易所参考价 30.16 复算一字跌停。"""
    row = _mark({'ts_code': '000536.SZ', 'date': date(2014, 9, 25), 'era': 0,
                 'pre_close': 33.55, 'open': 27.14, 'high': 27.14,
                 'low': 27.14, 'close': 27.14})
    assert row['prev_close'] == pytest.approx(30.16)
    assert row['prev_close_source'] == 'ex_rights_reference'
    assert row['limit_basis'] == 'share_change_derived'
    assert row['limit_down_price'] == pytest.approx(27.14)
    assert row['limit_up_price'] == pytest.approx(33.18)
    assert row['one_word_down'] is True and row['close_at_down'] is True
    assert row['can_sell'] is False and row['can_buy'] is True


def test_cash_div_ex_reference_fixes_000776_band_not_blocked():
    """000776.SZ 2010-05-07 每 10 股派 20 元：参考价减 2 元后仍在带内。"""
    row = _mark({'ts_code': '000776.SZ', 'date': date(2010, 5, 7), 'era': 0,
                 'pre_close': 43.58, 'open': 40.08, 'high': 40.50,
                 'low': 38.40, 'close': 38.40})
    assert row['prev_close'] == pytest.approx(41.58)
    assert row['prev_close_source'] == 'ex_rights_reference'
    assert row['limit_basis'] == 'cash_div_ex_reference'
    assert row['limit_down_price'] == pytest.approx(37.42)
    assert row['limit_up_price'] == pytest.approx(45.74)
    assert row['can_buy'] is True and row['can_sell'] is True


def test_reorg_share_reference_000972_resume_keeps_st_limit():
    """000972.SZ 2026-12-14 重整转增复牌：按公告参考价 3.41 设主板 ST 10% 限制。"""
    row = _mark({'ts_code': '000972.SZ', 'date': date(2026, 12, 14),
                 'board': '深市主板', 'st_status': 'st', 'st_rank': 1, 'era': 2,
                 'pre_close': 3.58, 'open': 3.41, 'high': 3.50,
                 'low': 3.30, 'close': 3.45})
    assert row['prev_close'] == pytest.approx(3.41)
    assert row['prev_close_source'] == 'ex_rights_reference'
    assert row['limit_basis'] == 'share_change_derived'
    assert row['limit_pct'] == pytest.approx(0.10)
    assert row['limit_up_price'] == pytest.approx(3.75)
    assert row['limit_down_price'] == pytest.approx(3.07)
    assert row['can_buy'] is True and row['can_sell'] is True


def test_ex_rights_reference_overrides_resume_no_limit():
    """复牌首日本身不设限，但交易所已公布参考价时按参考价恢复涨跌停。"""
    row = _mark({'ts_code': '000972.SZ', 'date': date(2026, 12, 14),
                 'board': '深市主板', 'st_status': 'st', 'st_rank': 1, 'era': 2,
                 'pre_close': 3.58, 'is_resume': True, 'open': 3.41,
                 'high': 3.50, 'low': 3.30, 'close': 3.45})
    assert row['limit_basis'] == 'share_change_derived'
    assert row['limit_pct'] == pytest.approx(0.10)
    assert row['limit_up_price'] == pytest.approx(3.75)
    assert row['limit_down_price'] == pytest.approx(3.07)


def test_announced_no_limit_new_share_listing_overrides_resume():
    """交易所公告明确新增股份上市日不设涨跌幅：盖过复牌判定并单独留 basis。"""
    row = _mark({'ts_code': '000738.SZ', 'date': date(2010, 10, 15),
                 'era': 1, 'pre_close': 13.58, 'is_resume': True, 'open': 15.0,
                 'high': 18.0, 'low': 14.5, 'close': 17.69})
    assert row['limit_basis'] == 'no_limit_new_share_listing'
    assert row['limit_pct'] is None
    assert row['limit_up_price'] is None and row['limit_down_price'] is None
    assert row['can_buy'] is True and row['can_sell'] is True


def test_ex_rights_reference_raises_on_prev_close_drift():
    """注册行的原始前收与行情不一致时失败，避免输入漂移后静默复算。"""
    with pytest.raises(RuntimeError, match='除权参考价注册行与行情前收不一致'):
        _apply_marks(_frame({'ts_code': '000536.SZ', 'date': date(2014, 9, 25),
                             'era': 0, 'pre_close': 30.0, 'open': 27.14,
                             'high': 27.14, 'low': 27.14, 'close': 27.14}), {})


def test_ex_rights_reference_accepts_raw_prev_close():
    """守卫接受「原始前收」形态：000776.SZ 行情仍为 43.58。"""
    row = _mark({'ts_code': '000776.SZ', 'date': date(2010, 5, 7), 'era': 0,
                 'pre_close': 43.58, 'open': 40.08, 'high': 40.50,
                 'low': 38.40, 'close': 38.40})
    assert row['prev_close'] == pytest.approx(41.58)
    assert row['prev_close_source'] == 'ex_rights_reference'
    assert row['limit_basis'] == 'cash_div_ex_reference'


def test_ex_rights_reference_accepts_factor_derived_ref_price():
    """守卫接受「除权参考价」形态：000536.SZ 行情已按因子重算为 30.1648954。"""
    row = _mark({'ts_code': '000536.SZ', 'date': date(2014, 9, 25), 'era': 0,
                 'pre_close': 30.16489543435651, 'open': 27.14, 'high': 27.14,
                 'low': 27.14, 'close': 27.14})
    assert row['prev_close'] == pytest.approx(30.16)
    assert row['prev_close_source'] == 'ex_rights_reference'
    assert row['limit_basis'] == 'share_change_derived'
    assert row['limit_down_price'] == pytest.approx(27.14)


def test_share_change_derived_reference_fixes_600691_st_band():
    """600691.SH 2015-07-09 定向转增：公告参考价 4.08，*ST 5% 带 [3.88, 4.28]。"""
    row = _mark({'ts_code': '600691.SH', 'date': date(2015, 7, 9), 'era': 0,
                 'board': '沪市主板', 'st_status': 'st', 'st_rank': 1,
                 'pre_close': 3.69697, 'open': 3.88, 'high': 4.26,
                 'low': 3.88, 'close': 4.09})
    assert row['prev_close'] == pytest.approx(4.08)
    assert row['prev_close_source'] == 'ex_rights_reference'
    assert row['limit_basis'] == 'share_change_derived'
    assert row['limit_pct'] == pytest.approx(0.05)
    assert row['limit_up_price'] == pytest.approx(4.28)
    assert row['limit_down_price'] == pytest.approx(3.88)
    assert row['touch_down'] is True and row['touch_up'] is False
    assert row['close_at_up'] is False and row['close_at_down'] is False
    # 开盘 3.88 即跌停：按既有「开盘价触板」规则买方不受限、卖方不可成交
    assert row['can_buy'] is True and row['can_sell'] is False


def test_ex_rights_reference_raises_on_600691_prev_close_drift():
    """600691 注册行的上游前收漂移（非 3.69697 / 4.88 / 4.08）时失败。"""
    with pytest.raises(RuntimeError, match='均不符'):
        _apply_marks(_frame({'ts_code': '600691.SH', 'date': date(2015, 7, 9),
                             'era': 0, 'board': '沪市主板', 'st_status': 'st',
                             'st_rank': 1, 'pre_close': 3.80, 'open': 3.88,
                             'high': 4.26, 'low': 3.88, 'close': 4.09}), {})


def test_ex_rights_reference_raises_when_raw_and_ref_both_mismatch():
    """原始前收与除权参考价都不符时仍失败。"""
    with pytest.raises(RuntimeError, match='均不符'):
        _apply_marks(_frame({'ts_code': '000776.SZ', 'date': date(2010, 5, 7),
                             'era': 0, 'pre_close': 40.00, 'open': 40.08,
                             'high': 40.50, 'low': 38.40, 'close': 38.40}), {})




def test_star_board_listing_exempt_leaves_prices_empty():
    row = _mark({'ts_code': '688001.SH', 'board': '科创板',
                 'list_date': date(2024, 1, 2), 'date': date(2024, 1, 4),
                 'listing_days': 3, 'pre_close': None})
    assert row['listing_phase'] == 'exempt'
    assert row['limit_basis'] == 'new_stock_exempt'
    assert row['limit_up_price'] is None and row['limit_down_price'] is None
    assert row['touch_up'] is None and row['close_at_up'] is None
    assert row['can_buy'] is True and row['can_sell'] is True


def test_legacy_first_day_before_2014_has_no_band():
    row = _mark({'date': date(2010, 1, 4), 'list_date': date(2010, 1, 4),
                 'listing_days': 1, 'pre_close': None, 'open': 5.0,
                 'high': 7.0, 'low': 4.0, 'close': 6.0})
    assert row['listing_phase'] == 'legacy'
    assert row['limit_basis'] == 'new_stock_legacy_no_limit'
    assert row['limit_up_price'] is None
    assert row['can_buy'] is True and row['can_sell'] is True


def test_legacy_first_day_with_issue_price_uses_44_36_band():
    row = _mark({'ts_code': '600003.SH', 'date': date(2016, 6, 1),
                 'list_date': date(2016, 6, 1), 'listing_days': 1,
                 'issue_price': 5.0, 'issue_price_is_zero': False,
                 'pre_close': None, 'open': 6.0, 'high': 7.2, 'low': 4.0,
                 'close': 7.2})
    assert row['listing_phase'] == 'legacy'
    assert row['limit_basis'] == 'new_stock_legacy_44_36'
    assert row['limit_pct'] is None            # 上下不对称，幅度列留空
    assert row['limit_up_price'] == pytest.approx(7.20)
    assert row['limit_down_price'] == pytest.approx(3.20)
    assert row['close_at_up'] is True
    assert row['can_buy'] is True              # 开盘 6.0 未触板，仍可买入


def test_legacy_first_day_missing_issue_price_falls_back_to_open():
    """issue_price 为空时「首日开盘代前收」兜底仍命中（此前被空值传播吞掉）。"""
    row = _mark({'ts_code': '600004.SH', 'date': date(2016, 6, 1),
                 'list_date': date(2016, 6, 1), 'listing_days': 1, 'era': 0,
                 'issue_price': None, 'issue_price_is_zero': None,
                 'pre_close': None, 'open': 6.0, 'high': 6.6, 'low': 5.4,
                 'close': 6.3})
    assert row['listing_phase'] == 'legacy'
    assert row['prev_close'] == pytest.approx(6.0)
    assert row['prev_close_source'] == 'first_day_open'
    assert row['limit_basis'] == 'new_stock_legacy_first_day_open'
    assert row['limit_pct'] == pytest.approx(0.10)
    assert row['limit_up_price'] == pytest.approx(6.60)
    assert row['limit_down_price'] == pytest.approx(5.40)
    assert row['touch_up'] is True
    assert row['can_buy'] is True


def test_legacy_first_day_known_missing_price_rows_stay_blank():
    """13 行缺参考价首日不得被新兜底填值：basis 保留 board/st，价格仍为空。"""
    from src.data.quality.limit_residual import PRICE_MISSING_LISTING_DAY_KEYS

    assert len(PRICE_MISSING_LISTING_DAY_KEYS) == 13
    st_codes = {'601975.SH', '601399.SH'}
    for day, code in sorted(PRICE_MISSING_LISTING_DAY_KEYS):
        board = ('创业板' if code.startswith('300')
                 else '深市主板' if code.startswith(('000', '001'))
                 else '沪市主板')
        st = code in st_codes
        row = _mark({'ts_code': code, 'date': day, 'board': board,
                     'list_date': day, 'listing_days': 1,
                     'era': 0 if day < date(2020, 8, 24) else 1,
                     'issue_price': None, 'issue_price_is_zero': None,
                     'pre_close': None, 'open': 10.0, 'high': 10.5,
                     'low': 9.5, 'close': 10.2,
                     'st_status': 'st' if st else 'non_st',
                     'st_rank': 1 if st else 0})
        assert row['limit_basis'] == ('st' if st else 'board'), (day, code)
        assert row['limit_pct'] == pytest.approx(0.05 if st else 0.10)
        assert row['limit_up_price'] is None and row['limit_down_price'] is None
        assert row['can_buy'] is False and row['can_sell'] is False


def test_legacy_missing_price_without_open_stays_unpriced():
    """名单外、且无开盘价可代前收的行：仍走 unpriced 双禁，不落到 board 静默放行。"""
    row = _mark({'ts_code': '600005.SH', 'date': date(2016, 6, 1),
                 'list_date': date(2016, 6, 1), 'listing_days': 1, 'era': 0,
                 'issue_price': None, 'issue_price_is_zero': None,
                 'pre_close': None, 'open': None, 'high': 10.5, 'low': 9.5,
                 'close': 10.2})
    assert row['prev_close_source'] == 'none'
    assert row['limit_basis'] == 'new_stock_legacy_unpriced'
    assert row['limit_up_price'] is None and row['limit_down_price'] is None
    assert row['can_buy'] is False and row['can_sell'] is False


def _write_store(root: Path, *, with_new_share: bool) -> None:
    """最小列存：两日行情 + 交易日历 + 上市信息 + 逐日 ST 面板。"""
    (root / 'quotes' / 'stock').mkdir(parents=True)
    quotes = pl.DataFrame({
        'date': [date(2024, 6, 3), date(2024, 6, 4)] * 2,
        'ts_code': ['600000.SH'] * 2 + ['688001.SH'] * 2,
        'open': [10.0, 10.1, 20.0, 20.2],
        'high': [10.3, 10.4, 20.5, 20.8],
        'low': [9.9, 10.0, 19.8, 20.1],
        'close': [10.2, 10.3, 20.4, 20.6],
        'pre_close': [10.0, 10.2, 20.0, 20.4],
        'volume': [1e6, 1.1e6, 2e5, 2.1e5],
    }, schema_overrides={'date': pl.Date})
    quotes.write_parquet(root / 'quotes' / 'stock' / 'shard_202406.parquet')

    (root / 'meta' / 'breadth').mkdir(parents=True)
    pl.DataFrame({'trade_date': [date(2024, 6, 3), date(2024, 6, 4)]}
                 ).write_parquet(root / 'meta' / 'breadth' / 'breadth_daily.parquet')

    pl.DataFrame({
        'ts_code': ['600000.SH', '688001.SH'],
        'list_date': [date(2000, 1, 4), date(2024, 6, 3)],
        'board': ['沪市主板', '科创板'],
    }).write_parquet(root / 'meta' / 'stock_basic.parquet')

    (root / 'meta' / 'st' / 'daily').mkdir(parents=True)
    pl.DataFrame({
        'trade_date': [date(2024, 6, 4)],
        'ts_code': ['600000.SH'],
        'status': ['st'],
    }, schema_overrides={'trade_date': pl.Date}
    ).write_parquet(root / 'meta' / 'st' / 'daily' / 'st_daily_202406.parquet')

    if with_new_share:
        pl.DataFrame({
            'ts_code': ['688001.SH'],
            'issue_date': [date(2024, 6, 3)],
            'price': [20.0],
            'price_is_zero': [False],
        }, schema_overrides={'issue_date': pl.Date}
        ).write_parquet(root / 'meta' / 'new_share.parquet')


def test_prepare_maps_listing_days_st_status_and_new_share(tmp_path):
    _write_store(tmp_path, with_new_share=True)
    frame, counters = _prepare(tmp_path, date(2024, 6, 1), date(2024, 6, 30))

    rows = {(r['ts_code'], r['date']): r for r in frame.iter_rows(named=True)}
    # 上市日之前的日历索引 → 上市第 1/2 个交易日
    assert rows[('688001.SH', date(2024, 6, 3))]['listing_days'] == 1
    assert rows[('688001.SH', date(2024, 6, 4))]['listing_days'] == 2
    # 上市日不在交易日历覆盖范围内时 listing_days 留空（不猜）
    assert rows[('600000.SH', date(2024, 6, 4))]['listing_days'] is None
    assert counters['listing_days_missing'] == 2
    # ST 面板缺行的日期记 unknown（rank 2），有行且为 st 的记 st（rank 1）
    assert rows[('600000.SH', date(2024, 6, 3))]['st_status'] == 'unknown'
    assert rows[('600000.SH', date(2024, 6, 4))]['st_status'] == 'st'
    assert rows[('688001.SH', date(2024, 6, 4))]['st_status'] == 'unknown'
    # 2024 年属注册制后（era=1），发行价随 new_share 落进中间列
    assert {r['era'] for r in rows.values()} == {1}
    assert rows[('688001.SH', date(2024, 6, 3))]['issue_price'] == pytest.approx(20.0)
    assert counters['quote_rows'] == 4 and counters['quote_codes'] == 2
    assert counters['new_share_rows'] == 1
    assert counters['st_panel_missing'] == 3


def test_prepare_without_new_share_fills_null_issue_price(tmp_path):
    _write_store(tmp_path, with_new_share=False)
    frame, counters = _prepare(tmp_path, date(2024, 6, 1), date(2024, 6, 30))

    assert frame['issue_price'].null_count() == frame.height
    assert counters['new_share_rows'] == 0
    assert frame['listing_days'].null_count() == counters['listing_days_missing'] == 2


def test_apply_marks_delegates_to_extracted_helpers(monkeypatch):
    """B-11：_apply_marks 只做编排，前段职责必须委派给已抽取的纯函数。"""
    import src.data.limit_board as lb

    calls: list[str] = []
    for name in ('_ensure_mark_columns', '_attach_board_pct',
                 '_mark_corporate_actions', '_attach_prev_close',
                 '_mark_listing_phase'):
        original = getattr(lb, name)

        def wrapper(frame, *args, _orig=original, _name=name, **kwargs):
            calls.append(_name)
            return _orig(frame, *args, **kwargs)

        monkeypatch.setattr(lb, name, wrapper)
    lb._apply_marks(_frame({}), {})
    assert calls == ['_ensure_mark_columns', '_attach_board_pct',
                     '_mark_corporate_actions', '_attach_prev_close',
                     '_mark_listing_phase']


def test_limit_board_functions_within_size_budget():
    """B-11：巨函数拆分后单函数不得超过 250 行，防止再次内联膨胀。"""
    import ast
    import inspect

    import src.data.limit_board as lb

    tree = ast.parse(inspect.getsource(lb))
    longest = max(node.end_lineno - node.lineno + 1
                  for node in ast.walk(tree)
                  if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)))
    assert longest <= 250

