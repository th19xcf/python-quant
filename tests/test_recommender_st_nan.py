"""推荐/选股消费侧的 P1 回归：NaN 评分与 ST 三态。

问题背景（消费侧，不含数据层）：
- 评分出现 NaN/inf 时，旧写法 ``max(0, min(1, score))`` 会把 NaN 夹成 1.0、
  ``min(100, NaN)`` 夹成 100，产出「满分 + 最高风险」的假推荐；
- ST 状态未知（``is_st`` 缺失 / None）时旧实现静默当作非 ST 放行，无任何标记。

本文件只用合成数据，不读本地数据、不改数据口径。
"""

from __future__ import annotations

from datetime import date, timedelta

import polars as pl
import pytest

from src.recommendation.stock_recommender import StockRecommender
from src.usecases.screen_stocks import _hard_filter_universe


def _dates(count: int) -> list[date]:
    return [date(2024, 1, 2) + timedelta(days=index) for index in range(count)]


def _code_of(record: dict) -> str:
    """``group_by('stock_code')`` 单键分组返回元组键，这里统一取出代码。"""
    code = record['stock_code']
    return code[0] if isinstance(code, tuple) else code


def _panel(codes: list[str], closes: dict[str, list[float]],
           st_flags: dict[str, bool | None] | None = None) -> pl.DataFrame:
    """构造推荐器输入面板（每只股票 25 个交易日）。"""
    rows: list[dict[str, object]] = []
    days = _dates(25)
    for code in codes:
        for day, close in zip(days, closes[code], strict=True):
            row: dict[str, object] = {
                'stock_code': code,
                'date': day,
                'close': close,
                'volume': 10_000.0,
                'stock_name': f'股票{code}',
                'industry': '测试行业',
            }
            if st_flags is not None:
                row['is_st'] = st_flags.get(code)
            rows.append(row)
    return pl.DataFrame(rows)


def test_nan_score_is_dropped_not_clamped_to_full_marks() -> None:
    """全零价格导致动量/波动率非有限 → 该股应被剔除，而不是满分+最高风险。"""
    zero = [0.0] * 25
    panel = _panel(['600000.SH'], {'600000.SH': zero})

    result = StockRecommender().recommend_stocks(panel, top_n=5)

    assert result == []


def test_st_true_excluded_and_unknown_is_flagged() -> None:
    """is_st=True 不入推荐；is_st 缺失/None 返回 st_unknown 标记。"""
    codes = ['600001.SH', '600002.SH', '600003.SH']
    closes = {code: [10.0 + index * 0.5 for index in range(25)] for code in codes}

    st_panel = _panel(codes, closes,
                      {'600001.SH': True, '600002.SH': None, '600003.SH': False})
    records = {_code_of(item): item
               for item in StockRecommender().recommend_stocks(st_panel, top_n=5)}

    assert '600001.SH' not in records
    assert records['600002.SH']['st_unknown'] is True
    assert records['600002.SH']['st_status'] == 'unknown'
    assert records['600003.SH']['st_unknown'] is False
    assert records['600003.SH']['st_status'] == 'normal'

    # 面板完全没有 is_st 列时同样按未知标记，而不是当作非 ST
    no_st_panel = _panel(['600004.SH'], {'600004.SH': closes['600003.SH']})
    record = StockRecommender().recommend_stocks(no_st_panel, top_n=1)[0]
    assert record['st_unknown'] is True


def test_screen_st_unknown_is_surfaced(monkeypatch: pytest.MonkeyPatch) -> None:
    """选池侧 ST 未知数量必须显式告警，且不改变保留判定。"""
    from src.data import universe_filter

    class _Result:
        kept = ['600001.SH']
        dropped: dict[str, list[str]] = {}
        unknowns = {'st': 2, 'listing': 0}

    messages: list[str] = []
    sink_id = None
    from loguru import logger

    sink_id = logger.add(lambda message: messages.append(str(message)),
                         level='WARNING')
    try:
        monkeypatch.setattr(universe_filter, 'filter_selection_universe',
                            lambda as_of, codes: _Result())
        kept = _hard_filter_universe(date(2024, 1, 2), ['600001.SH', '600002.SH'])
    finally:
        if sink_id is not None:
            logger.remove(sink_id)

    assert kept == ['600001.SH']
    assert any('ST 状态未知' in text for text in messages)
