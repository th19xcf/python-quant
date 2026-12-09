#!/usr/bin/env python3

"""大势型指标（ABI/ADL/ADR/OBOS）依赖注入测试。

计算层不再自行构造 DatabaseManager，也不从数据库取数：调用方必须直接传入
market_breadth 数据；缺依赖时显式失败/返回 None，禁止用全 0 补齐。
"""

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from src.data.quality.code_migration import EntityIndex
from src.data.services.breadth_service import _daily_from_quotes
from src.tech_analysis.indicators.market_breadth import (
    MarketBreadthUnavailableError,
    calculate_abi,
    calculate_adl,
    calculate_adr,
    calculate_market_breadth_indicators,
    calculate_obos,
)


def _ohlcv(n: int = 40) -> pl.DataFrame:
    """构造带日期的 OHLCV 主帧。"""
    dates = pl.date_range(
        pl.date(2024, 1, 1), pl.date(2024, 12, 31), interval='1d', eager=True
    ).head(n)
    close = 100.0 + np.arange(n, dtype=np.float64)
    return pl.DataFrame(
        {
            'date': dates,
            'open': close,
            'high': close + 1.0,
            'low': close - 1.0,
            'close': close,
            'volume': np.full(n, 100_000.0),
        }
    )


def _breadth_frame(n: int = 40) -> pl.DataFrame:
    """构造可直接注入的涨跌家数 DataFrame。"""
    dates = pl.date_range(
        pl.date(2024, 1, 1), pl.date(2024, 12, 31), interval='1d', eager=True
    ).head(n)
    idx = np.arange(n, dtype=np.int64)
    return pl.DataFrame(
        {
            'trade_date': dates,
            'up_count': idx + 10,
            'down_count': idx + 5,
            'flat_count': np.zeros(n, dtype=np.int64),
            'total_count': idx * 2 + 15,
        }
    )


# ----------------------------------------------------------------------
# 计算层：缺依赖显式失败，禁止全 0 补齐
# ----------------------------------------------------------------------


def test_calculate_abi_without_dependency_raises():
    """单指标计算缺涨跌家数且无 market_breadth 时显式报错。"""
    with pytest.raises(MarketBreadthUnavailableError):
        calculate_abi(_ohlcv().lazy())


def test_calculate_breadth_indicators_without_dependency_return_none():
    """批量聚合缺依赖时返回 None，不产生全 0 指标列。"""
    assert calculate_market_breadth_indicators(_ohlcv().lazy(), ['abi', 'adl']) is None


@pytest.mark.parametrize(
    ('func', 'column', 'expected_nulls'),
    [
        (calculate_abi, 'abi10', 0),
        (calculate_adl, 'adl', 0),
        (calculate_adr, 'adr10', 9),
        (calculate_obos, 'obos10', 9),
    ],
)
def test_breadth_functions_with_injected_frame(func, column, expected_nulls):
    """直接注入 market_breadth 后产出对应指标列，且值来自真实涨跌家数。"""
    result = func(_ohlcv().lazy(), market_breadth=_breadth_frame()).collect()

    assert column in result.columns
    # ADR/OBOS 为 10 日滚动均值，前 9 行无完整窗口属预期
    assert result[column].null_count() == expected_nulls
    assert result['up_count'].to_list() == _breadth_frame()['up_count'].to_list()


def test_calculate_abi_value_matches_manual_formula():
    """ABI = |up-down|/(up+down)*100，逐行与手算一致。"""
    breadth = _breadth_frame()
    result = calculate_abi(_ohlcv().lazy(), market_breadth=breadth).collect()

    expected = (
        (breadth['up_count'] - breadth['down_count']).abs()
        / (breadth['up_count'] + breadth['down_count'])
        * 100
    )
    np.testing.assert_allclose(
        result['abi10'].to_numpy(), expected.to_numpy(), rtol=1e-5, atol=1e-5
    )


def test_calculate_abi_ignores_db_manager_without_breadth():
    """db_manager 已不再是取数来源：只注入它而不传 market_breadth 时显式失败。"""
    with pytest.raises(MarketBreadthUnavailableError):
        calculate_abi(_ohlcv().lazy(), db_manager=object())


def test_ensure_columns_passthrough_when_present():
    """主帧已有 up_count/down_count 时直接复用，不触发取数。"""
    frame = _ohlcv().with_columns(
        pl.Series('up_count', np.arange(40, dtype=np.int64)),
        pl.Series('down_count', np.arange(40, dtype=np.int64)),
    )
    result = calculate_abi(frame.lazy()).collect()

    assert 'abi10' in result.columns
    assert result['up_count'].to_list() == frame['up_count'].to_list()


def test_multiple_polars_skips_breadth_without_dependency():
    """默认批量入口缺依赖时跳过大势型指标，其他指标照常计算。"""
    from src.tech_analysis.indicator_calculator import (
        calculate_multiple_indicators_polars,
    )

    result = calculate_multiple_indicators_polars(_ohlcv(), ['ma', 'abi'])

    assert 'ma5' in result.columns
    assert 'abi10' not in result.columns


def test_ensure_market_breadth_accepts_trade_date_and_date():
    """rename 兼容：trade_date 与 date 两种入参都能产出相同指标。"""
    primary = calculate_abi(_ohlcv().lazy(), market_breadth=_breadth_frame()).collect()
    renamed = calculate_abi(
        _ohlcv().lazy(), market_breadth=_breadth_frame().rename({'trade_date': 'date'})
    ).collect()

    np.testing.assert_allclose(
        primary['abi10'].to_numpy(), renamed['abi10'].to_numpy(), rtol=1e-6, atol=1e-6
    )


def test_breadth_join_keeps_date_order_for_rolling_indicators():
    """乱序注入后按 date 排序，ADR/OBOS 的滚动窗口仍按交易日顺序计算。"""
    breadth = _breadth_frame().sample(fraction=1.0, shuffle=True, seed=7)
    result = calculate_adr(_ohlcv().lazy(), market_breadth=breadth).collect()

    dates = result['date'].to_list()
    assert dates == sorted(dates)

    ordered = _breadth_frame().sort('trade_date')
    expected = (
        ordered['up_count'].rolling_mean(10) / ordered['down_count'].rolling_mean(10) * 100
    )
    np.testing.assert_allclose(
        result['adr10'].to_numpy(), expected.to_numpy(), rtol=1e-5, atol=1e-5, equal_nan=True
    )


def test_breadth_uint32_counts_do_not_underflow_in_adl():
    """UInt32 的 up/down 相减前必须转 Int64，避免 ADL 下溢成 4.29e9。"""
    dates = pl.date_range(
        pl.date(2024, 1, 1), pl.date(2024, 1, 20), interval='1d', eager=True
    )
    breadth = pl.DataFrame(
        {
            'trade_date': dates,
            'up_count': pl.Series('up_count', [1] * len(dates), dtype=pl.UInt32),
            'down_count': pl.Series('down_count', [5] * len(dates), dtype=pl.UInt32),
            'flat_count': pl.Series('flat_count', [0] * len(dates), dtype=pl.UInt32),
            'total_count': pl.Series('total_count', [6] * len(dates), dtype=pl.UInt32),
        }
    )
    result = calculate_adl(_ohlcv(20).lazy(), market_breadth=breadth).collect()

    adl = result['adl'].to_numpy()
    assert np.nanmax(adl) < 1_000_000
    np.testing.assert_allclose(adl, np.arange(1, 21) * -4, rtol=1e-5, atol=1e-5)


def test_multiple_polars_uses_injected_market_breadth():
    """默认批量入口注入涨跌家数后正常产出大势型指标。"""
    from src.tech_analysis.indicator_calculator import (
        calculate_multiple_indicators_polars,
    )

    result = calculate_multiple_indicators_polars(
        _ohlcv(), ['ma', 'abi'], market_breadth=_breadth_frame()
    )

    assert 'ma5' in result.columns
    assert 'abi10' in result.columns


def test_indicator_manager_forwards_injected_market_breadth():
    """IndicatorManager 单指标入口把 market_breadth 透传给大势型指标。"""
    from src.tech_analysis.indicator_manager import IndicatorManager

    manager = IndicatorManager(cache_enabled=False)
    result = manager.calculate_indicator(
        _ohlcv(), 'abi', market_breadth=_breadth_frame()
    )

    assert 'abi10' in result.columns


PROJECT_ROOT = Path(__file__).resolve().parents[1]
REAL_STORE = PROJECT_ROOT / 'data' / 'local_store'


@pytest.mark.skipif(not (REAL_STORE / 'quotes' / 'stock').is_dir(),
                    reason='本地行情未就绪')
def test_breadth_dedup_removes_superseded_old_code(monkeypatch):
    """同一实体旧码（000043.SZ）被剔除后，2015-06-30 只减少 1 只重复样本。"""
    import src.data.services.breadth_service as bs

    glob = str(REAL_STORE / 'quotes' / 'stock' / '*' / '*.parquet')
    hist = pl.scan_parquet(glob).select(
        ['date', 'ts_code', 'close', 'pre_close', 'volume', 'qfq_factor']
    ).filter(pl.col('date') == pl.date(2015, 6, 30)).collect()
    assert hist.height > 2000

    real_index = bs.load_entity_index(REAL_STORE)
    monkeypatch.setattr(bs, 'load_entity_index',
                        lambda *args, **kwargs: EntityIndex({}, frozenset()))
    before = _daily_from_quotes(hist, REAL_STORE, with_rolling=False)
    monkeypatch.setattr(bs, 'load_entity_index',
                        lambda *args, **kwargs: real_index)
    after = _daily_from_quotes(hist, REAL_STORE, with_rolling=False)

    b = before.to_dicts()[0]
    a = after.to_dicts()[0]
    # 2026-11-05 回补后 302132.SZ 已覆盖 300114.SZ 全历史，2015-06-30 当日
    # 同时存在 000043.SZ / 300114.SZ 两个被收敛旧码；按当日实际命中数动态核对。
    present = sorted(set(hist['ts_code'].unique().to_list()) & real_index.superseded)
    assert present == ['000043.SZ', '300114.SZ']
    required = len(present)
    assert b['total_count'] - a['total_count'] == required
    diff = {key: int(b[key]) - int(a[key])
            for key in ('up_count', 'down_count', 'flat_count')}
    # 剔除的旧码全部落在同一方向桶：涨/跌/平中恰好一列减少 required
    assert sum(diff.values()) == required
    assert sum(1 for value in diff.values() if value != 0) == 1
