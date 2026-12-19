#!/usr/bin/env python3

"""建议层可交易性适配器：缓存键必须覆盖交易日、股票池、成交额/换手与数据版本。

回归重点：键漏掉 ``amount`` 时，同一交易日同一股票池换一批成交额仍会命中
上一批成交额算出的剔除名单（同键不同数据互相串结果）。
"""

from __future__ import annotations

from datetime import date

import polars as pl

from src.advice.config import TradabilityFilterConfig
from src.advice.tradability import TradabilityLayer

DAY = date(2026, 6, 30)
NEXT = date(2026, 7, 1)
CODES = [f'6000{index:02d}.SH' for index in range(5)]
SUSPENDED = '600000.SH'

_LIMIT_SCHEMA = {
    'trade_date': pl.Date,
    'ts_code': pl.Utf8,
    'st_status': pl.Utf8,
    'listing_days': pl.Int32,
    'one_word_up': pl.Boolean,
    'close_at_up': pl.Boolean,
    'one_word_down': pl.Boolean,
    'close_at_down': pl.Boolean,
    'suspended': pl.Boolean,
}


def _write_limit(root, day: date, suspended: tuple[str, ...] = (),
                 st: tuple[str, ...] = (), note: str = '') -> None:
    """写当日涨跌停/停牌表；``note`` 用于让重写后的文件大小也发生变化。"""
    path = root / 'meta' / 'limit' / 'daily' / f'limit_daily_{day:%Y%m}.parquet'
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = pl.DataFrame(
        [{'trade_date': day, 'ts_code': code,
          'st_status': 'st' if code in st else 'non_st',
          'listing_days': 500,
          'one_word_up': False, 'close_at_up': False,
          'one_word_down': False, 'close_at_down': False,
          'suspended': code in suspended}
         for code in CODES],
        schema=_LIMIT_SCHEMA)
    if note:
        frame = frame.with_columns(pl.lit(note).alias('note'))
    frame.write_parquet(path)


def test_same_key_different_amount_yields_different_result(tmp_path):
    """同交易日、同股票池，成交额不同必须得到不同剔除结果。"""
    _write_limit(tmp_path, DAY)
    layer = TradabilityLayer(
        TradabilityFilterConfig(min_amount=1.0e7, min_universe=1), tmp_path)
    thin = dict.fromkeys(CODES, 5000000.0)
    thick = dict.fromkeys(CODES, 50000000.0)

    assert layer.status_for(DAY, CODES, thin).codes == frozenset(CODES)
    assert layer.status_for(DAY, CODES, thick).codes == frozenset()


def test_repeated_identical_call_hits_cache(tmp_path):
    _write_limit(tmp_path, DAY)
    layer = TradabilityLayer(
        TradabilityFilterConfig(min_amount=1.0e7, min_universe=1), tmp_path)
    amounts = dict.fromkeys(CODES, 5000000.0)

    first = layer.status_for(DAY, CODES, amounts)
    assert layer.status_for(DAY, list(CODES), dict(amounts)) is first


def test_turnover_mapping_is_part_of_key(tmp_path):
    _write_limit(tmp_path, DAY)
    layer = TradabilityLayer(
        TradabilityFilterConfig(min_turnover=0.005, min_universe=1), tmp_path)
    low = dict.fromkeys(CODES, 0.001)
    high = dict.fromkeys(CODES, 0.05)

    assert layer.status_for(DAY, CODES, turnover=low).codes == frozenset(CODES)
    assert layer.status_for(DAY, CODES, turnover=high).codes == frozenset()


def test_universe_pool_is_part_of_key(tmp_path):
    """截面过小的池子返回空集，不得把这个空集复用给大池子。"""
    _write_limit(tmp_path, DAY, suspended=(SUSPENDED,))
    layer = TradabilityLayer(TradabilityFilterConfig(min_universe=3), tmp_path)

    assert layer.status_for(DAY, CODES[:2]).codes == frozenset()
    assert layer.status_for(DAY, CODES).codes == frozenset({SUSPENDED})


def test_trade_day_is_part_of_key(tmp_path):
    """同一股票池跨交易日不得复用结果。"""
    _write_limit(tmp_path, DAY)
    _write_limit(tmp_path, NEXT, suspended=(SUSPENDED,))
    layer = TradabilityLayer(TradabilityFilterConfig(min_universe=1), tmp_path)

    assert layer.status_for(DAY, CODES).codes == frozenset()
    assert layer.status_for(NEXT, CODES).codes == frozenset({SUSPENDED})


def test_data_file_update_invalidates_cache(tmp_path):
    """底层表被重写后，同键同池也必须重新判定，不得命中旧结果。"""
    _write_limit(tmp_path, DAY, note='v1')
    layer = TradabilityLayer(TradabilityFilterConfig(min_universe=1), tmp_path)
    assert layer.status_for(DAY, CODES).codes == frozenset()

    _write_limit(tmp_path, DAY, suspended=(SUSPENDED,), note='v2-rewritten')
    assert layer.status_for(DAY, CODES).codes == frozenset({SUSPENDED})
