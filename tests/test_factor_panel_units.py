"""``tools/factor_panel.py`` 量纲回归：``b_ocf_ttm`` 必须是「元 / 元」的无量纲比率。

TODO-0077：原公式 ``operating_cf_ttm / (total_mv * 1e4)`` 误把 ``total_mv``（元）
当万元再折一次，整列小 1e4（实测中位 3e-6）。这里用最小临时 store 复现口径，
断言 ``b_ocf_ttm == operating_cf_ttm / total_mv``，与
``src/alpha/factors/research_candidates.py::v_cfp`` 同一口径。
"""
from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl

from tools.factor_panel import build_panel

SIGNAL_DATE = date(2026, 3, 25)
#: 单季 250 元 × 4 期 = TTM 1,000 元；总市值 10,000 元 → 比率 0.1
QUARTERLY_OCF = 250.0
TOTAL_MV = 1.0e4


def _write_store(root: Path) -> Path:
    fin = root / 'meta' / 'financials'
    fin.mkdir(parents=True)
    periods = [
        (date(2025, 3, 31), date(2025, 4, 25)),
        (date(2025, 6, 30), date(2025, 8, 25)),
        (date(2025, 9, 30), date(2025, 10, 25)),
        (date(2025, 12, 31), date(2026, 3, 20)),
    ]
    n = len(periods)
    end_dates = [p[0] for p in periods]
    ann_dates = [p[1] for p in periods]
    pl.DataFrame({
        'ts_code': ['000001.SZ'] * n,
        'end_date': end_dates,
        'ann_date': ann_dates,
        'parent_net_profit': [QUARTERLY_OCF * (i + 1) for i in range(n)],
        'net_profit': [QUARTERLY_OCF * (i + 1) for i in range(n)],
        'revenue': [1_000.0 * (i + 1) for i in range(n)],
        'gross_profit': [500.0 * (i + 1) for i in range(n)],
    }).write_parquet(fin / 'income.parquet')
    pl.DataFrame({
        'ts_code': ['000001.SZ'] * n,
        'end_date': end_dates,
        'ann_date': ann_dates,
        'operating_cf': [QUARTERLY_OCF * (i + 1) for i in range(n)],
    }).write_parquet(fin / 'cashflow.parquet')
    pl.DataFrame({
        'ts_code': ['000001.SZ'] * n,
        'end_date': end_dates,
        'ann_date': ann_dates,
        'total_assets': [1.0e6] * n,
        'total_equity': [5.0e5] * n,
    }).write_parquet(fin / 'balance.parquet')
    pl.DataFrame({
        'ts_code': ['000001.SZ'],
        'trade_date': [SIGNAL_DATE],
        'pe': [10.0],
        'pb': [1.0],
        'dv_ratio': [2.0],
        'total_mv': [TOTAL_MV],
    }).write_parquet(fin / 'valuation_daily.parquet')
    ind = root / 'meta' / 'industry_pit'
    ind.mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ'],
        'industry_l1': ['银行'],
        'in_date': [date(1991, 4, 3)],
        'out_date': [None],
    }).write_parquet(ind / 'industry_pit_sw.parquet')
    return root


def test_b_ocf_ttm_is_yuan_over_yuan_ratio(tmp_path) -> None:
    """operating_cf 与 total_mv 同为元：比率 = 1,000 / 10,000 = 0.1，不许小 1e4。"""
    root = _write_store(tmp_path)
    panel = build_panel([SIGNAL_DATE], root=root)
    row = panel.filter(pl.col('signal_date') == SIGNAL_DATE).row(0, named=True)
    expected = (QUARTERLY_OCF * 4) / TOTAL_MV
    assert row['b_ocf_ttm'] == expected
    # 旧口径（除 total_mv * 1e4）会落到 1e-5 量级，量级守卫确保回归可被发现
    assert 0.01 < row['b_ocf_ttm'] < 10
