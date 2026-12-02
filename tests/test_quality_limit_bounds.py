"""涨跌停价契约：涨跌停价必须等于 round_half_up(前收×(1±limit_pct), 2)。

覆盖生产口径的两条路径（整数分批量 + 前收带 3 位小数的 Decimal 精确算），
并对真实 ``meta/limit/daily`` 全量断言 0 违规（数据缺失时跳过）。
"""
from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl
import pytest

from src.data.quality.limit_bounds import (
    LIMIT_PRICE_TOLERANCE,
    evaluate_close_bounds,
    evaluate_limit_bounds,
    expected_limit_prices,
    scan_limit_bounds,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
LIMIT_DIR = REPO_ROOT / 'data' / 'local_store' / 'meta' / 'limit' / 'daily'

_SCHEMA = {
    'trade_date': pl.Date, 'ts_code': pl.Utf8, 'prev_close': pl.Float64,
    'limit_pct': pl.Float64, 'limit_up_price': pl.Float64,
    'limit_down_price': pl.Float64,
}


def _frame(rows: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema=_SCHEMA)


def test_tolerance_is_half_a_cent():
    """阈值必须能区分浮点噪声与「错一分」，半分是唯一合理刻度。"""
    assert LIMIT_PRICE_TOLERANCE == 0.005


def test_consistent_rows_pass():
    rows = [
        {'trade_date': date(2026, 11, 2), 'ts_code': '600000.SH',
         'prev_close': 10.0, 'limit_pct': 0.10,
         'limit_up_price': 11.0, 'limit_down_price': 9.0},
        # 10.03 × 1.1 = 11.033 -> 11.03；× 0.9 = 9.027 -> 9.03
        {'trade_date': date(2026, 11, 2), 'ts_code': '000001.SZ',
         'prev_close': 10.03, 'limit_pct': 0.10,
         'limit_up_price': 11.03, 'limit_down_price': 9.03},
    ]
    checked, violations = evaluate_limit_bounds(_frame(rows))
    assert checked == 2
    assert violations.is_empty()


def test_one_cent_off_is_flagged():
    rows = [{'trade_date': date(2026, 11, 2), 'ts_code': '600000.SH',
             'prev_close': 10.0, 'limit_pct': 0.10,
             'limit_up_price': 11.01, 'limit_down_price': 9.0}]
    _, violations = evaluate_limit_bounds(_frame(rows))
    assert violations.height == 1
    assert violations['field'][0] == 'limit_up_price'


def test_swapped_up_down_hits_order_rule():
    rows = [{'trade_date': date(2026, 11, 2), 'ts_code': '600000.SH',
             'prev_close': 10.0, 'limit_pct': 0.10,
             'limit_up_price': 9.0, 'limit_down_price': 11.0}]
    _, violations = evaluate_limit_bounds(_frame(rows))
    assert set(violations['field'].to_list()) == {'limit_up_price',
                                                 'limit_down_price',
                                                 'limit_order'}


def test_null_limit_pct_rows_are_skipped():
    """新股首日 44%/36% 口径 limit_pct 留空，不适用本式，必须跳过而非误报。"""
    rows = [{'trade_date': date(2026, 11, 2), 'ts_code': '301001.SZ',
             'prev_close': 20.0, 'limit_pct': None,
             'limit_up_price': 28.8, 'limit_down_price': 12.8}]
    checked, violations = evaluate_limit_bounds(_frame(rows))
    assert checked == 0
    assert violations.is_empty()


def test_odd_prev_close_uses_reference_cent_rounding():
    """前收带 3 位以上小数时，先按交易所分位参考价归一到分再乘幅度。

    5.275385→5.28（四舍五入到分），5.28×1.1=5.808→5.81，5.28×0.9=4.752→4.75。
    不能拿全精度直接乘（5.275385×1.1=5.8029→5.80），会与交易所差一分。
    """
    frame = _frame([{'trade_date': date(2005, 1, 5), 'ts_code': '600302.SH',
                     'prev_close': 5.275385, 'limit_pct': 0.10,
                     'limit_up_price': 5.81, 'limit_down_price': 4.75}])
    priced = expected_limit_prices(frame)
    assert priced['_expected_up'][0] == pytest.approx(5.81)
    assert priced['_expected_down'][0] == pytest.approx(4.75)
    _, violations = evaluate_limit_bounds(frame)
    assert violations.is_empty()


@pytest.mark.skipif(
    not LIMIT_DIR.is_dir() or not list(LIMIT_DIR.glob('limit_daily_[0-9]*.parquet')),
    reason='本地无涨跌停月分区（data/local_store/meta/limit/daily）')
def test_real_limit_table_has_zero_violations():
    """全量基线：真实涨跌停表必须 0 违规（不接受抽样）。"""
    report = scan_limit_bounds(REPO_ROOT / 'data' / 'local_store')
    assert report.checked_rows > 1_000_000, report.summary()
    assert report.total_violations == 0, report.summary()


def _close_frame(rows: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema={
        'trade_date': pl.Date, 'ts_code': pl.Utf8, 'close': pl.Float64,
        'limit_up_price': pl.Float64, 'limit_down_price': pl.Float64,
        'exempt_reason': pl.Utf8, 'suspended': pl.Boolean})


def test_close_bounds_flags_out_of_band_close():
    """收盘越过涨跌停带且无白名单原因，必须计为违规。"""
    frame = _close_frame([
        {'trade_date': date(2026, 11, 2), 'ts_code': '600000.SH', 'close': 11.1,
         'limit_up_price': 11.0, 'limit_down_price': 9.0,
         'exempt_reason': '', 'suspended': False},
        {'trade_date': date(2026, 11, 2), 'ts_code': '600001.SH', 'close': 10.5,
         'limit_up_price': 11.0, 'limit_down_price': 9.0,
         'exempt_reason': '', 'suspended': False},
    ])
    checked, violations, exempt = evaluate_close_bounds(frame)
    assert checked == 2
    assert violations.height == 1
    assert violations['ts_code'][0] == '600000.SH'
    assert exempt.is_empty()


def test_close_bounds_whitelist_is_exempt():
    """复牌首日等白名单原因不得计入违规，只进豁免明细。"""
    frame = _close_frame([
        {'trade_date': date(2026, 11, 2), 'ts_code': '600002.SH', 'close': 13.0,
         'limit_up_price': 11.0, 'limit_down_price': 9.0,
         'exempt_reason': 'resume_after_long_suspension', 'suspended': False},
        {'trade_date': date(2026, 11, 2), 'ts_code': '600003.SH', 'close': 11.2,
         'limit_up_price': 11.0, 'limit_down_price': 9.0,
         'exempt_reason': '', 'suspended': True},
    ])
    checked, violations, exempt = evaluate_close_bounds(frame)
    assert checked == 1
    assert violations.is_empty()
    assert exempt.height == 1
    assert exempt['exempt_reason'][0] == 'resume_after_long_suspension'
