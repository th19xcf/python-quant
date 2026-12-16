"""2026-11-30 回填的 26 条公司行为：复权后事件日不得再有 ±50% 跳空。

回填行以 ``source='baostock_backfill_20261130'`` 标识（见
``docs/evidence/跳空73条归因_2026-11-30.md``）。本测试直接对本地快照做断言，
快照不在或缺回填行时跳过，不伪造数据。
"""
from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

ROOT = Path(__file__).resolve().parents[1]
FACTOR_DIR = ROOT / 'data' / 'local_store' / 'factors'
QUOTE_DIR = ROOT / 'data' / 'local_store' / 'quotes' / 'stock'
DIV_PATH = FACTOR_DIR / 'stock_dividend.parquet'
ADJ_PATH = FACTOR_DIR / 'stock_adj_factor.parquet'
SOURCE = 'baostock_backfill_20261130'
THRESHOLD = 0.15  # 复权后残留单日幅度上限（真实盘中波动仍允许 ±10% 上下）


def _backfilled() -> list[dict]:
    if not DIV_PATH.exists():
        pytest.skip('本地分红快照不存在')
    div = pl.read_parquet(DIV_PATH)
    rows = div.filter(pl.col('source') == SOURCE)
    if rows.is_empty():
        pytest.skip('快照中无本次回填行')
    return rows.select(['ts_code', 'ex_date']).to_dicts()


def _quote_path(code: str) -> Path:
    return QUOTE_DIR / code.split('.')[1].lower() / f'{code}.parquet'


def test_backfill_count_is_26():
    assert len(_backfilled()) == 26


def test_adjusted_close_is_continuous_on_event_days():
    if not ADJ_PATH.exists():
        pytest.skip('本地复权因子快照不存在')
    adj = pl.read_parquet(ADJ_PATH)
    failures = []
    for row in _backfilled():
        code, ex_date = row['ts_code'], row['ex_date']
        qpath = _quote_path(code)
        if not qpath.exists():
            failures.append((code, str(ex_date), 'quote missing'))
            continue
        quotes = pl.read_parquet(qpath)
        joined = (
            quotes.join(
                adj.filter(pl.col('ts_code') == code).select(['trade_date', 'qfq_factor']),
                left_on='date', right_on='trade_date', how='left')
            .sort('date').to_pandas().reset_index(drop=True))
        hit = joined.index[joined['date'].astype(str) == str(ex_date)]
        if len(hit) == 0:
            failures.append((code, str(ex_date), 'ex_date missing in quotes'))
            continue
        i = int(hit[0])
        if i == 0:
            continue
        prev_close = float(joined.loc[i - 1, 'close']) * float(joined.loc[i - 1, 'qfq_factor'])
        close = float(joined.loc[i, 'close']) * float(joined.loc[i, 'qfq_factor'])
        ret = close / prev_close - 1
        if abs(ret) > THRESHOLD:
            failures.append((code, str(ex_date), round(ret, 4)))
    assert not failures, f'复权后仍存在跳空: {failures}'
