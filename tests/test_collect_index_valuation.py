"""指数估值表（meta/index_valuation）口径回归：同交易日对齐、无跨期前视、指数覆盖。"""
from __future__ import annotations

from datetime import date

import numpy as np
import polars as pl
import pytest

from tools.collect_index_valuation import INDEXES, CollectError, build

DAY = date(2024, 6, 28)
CODES = [f'{i:06d}.SZ' for i in range(1, 13)]
PE_TTM = [9.0, 11.0, 13.0, 15.0, 17.0, 19.0, 21.0, 23.0, 25.0, 27.0, 29.0, 31.0]
WEIGHT = [0.05, 0.06, 0.07, 0.08, 0.09, 0.10, 0.11, 0.12, 0.13, 0.08, 0.06, 0.05]


def _weights(day: date) -> pl.DataFrame:
    return pl.DataFrame(
        {'index_code': ['000905.SH'] * len(CODES), 'con_code': CODES,
         'trade_date': [day] * len(CODES), 'weight': WEIGHT},
        schema_overrides={'trade_date': pl.Date},
    )


def _daily(day: date) -> pl.DataFrame:
    return pl.DataFrame(
        {'ts_code': CODES, 'trade_date': [day] * len(CODES),
         'pe': PE_TTM, 'pe_ttm': PE_TTM, 'pb': [x / 10 for x in PE_TTM],
         'dv_ratio': [1.0] * len(CODES)},
        schema_overrides={'trade_date': pl.Date},
    )


def test_indexes_cover_csi500_and_csi1000() -> None:
    assert INDEXES['000905.SH'] == ('000905.SH', 2007)
    assert INDEXES['000852.SH'] == ('000852.SH', 2014)


def test_build_uses_same_day_weight_and_valuation() -> None:
    frame = build('000905.SH', _weights(DAY), _daily(DAY))
    assert frame.height == 1
    row = frame.row(0, named=True)
    w = np.asarray(WEIGHT, dtype=float)
    values = np.asarray(PE_TTM, dtype=float)
    expected = w.sum() / (w / values).sum()
    assert row['trade_date'] == DAY
    assert row['pe_ttm'] == pytest.approx(expected, rel=1e-12)
    assert row['pe'] == pytest.approx(expected, rel=1e-12)
    assert row['n'] == len(CODES)
    assert row['source'] == 'tushare.index_weight+daily_basic'
    assert row['pe_cov'] == pytest.approx(1.0)


def test_build_rejects_valuation_from_other_date() -> None:
    # 权重为月末快照，估值只有未来交易日 -> 不得跨期对齐，重建应 0 行并抛错。
    with pytest.raises(CollectError):
        build('000905.SH', _weights(DAY), _daily(date(2024, 7, 31)))
