"""台账规则：股本表区间内「送股/转增上市」且总股本增加 → local_dividend_missing。"""
from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl

from tools.build_no_dividend_ledger import share_split_codes


def _write_quotes(root: Path, code: str, first: date, last: date) -> None:
    market = code.rsplit('.', 1)[-1].lower()
    folder = root / market
    folder.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({'date': [first, last]}).write_parquet(folder / f'{code}.parquet')


def test_share_split_codes_only_counts_events_inside_quote_window(tmp_path: Path) -> None:
    quote_root = tmp_path / 'quotes' / 'stock'
    _write_quotes(quote_root, '000001.SZ', date(1993, 1, 1), date(2000, 12, 31))
    shares = tmp_path / 'stock_shares.parquet'
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000001.SZ', '000001.SZ', '000002.SZ', '000002.SZ'],
        'effective_date': [date(1990, 1, 1), date(1995, 6, 1), date(2001, 1, 1),
                           date(1990, 1, 1), date(1998, 1, 1)],
        'total_share': [500.0, 1000.0, 1400.0, 500.0, 1000.0],
        'change_reason': ['送股上市', '送股上市', '转增股上市', '送股上市', '送股上市'],
    }).write_parquet(shares)

    got = share_split_codes(shares, quote_root)

    # 2001-01-01 在行情终点之后，不算「期内」；000002.SZ 无行情文件也不算
    assert got == {'000001.SZ': ['1995-06-01']}


def test_share_split_codes_ignores_zero_ratio_and_other_reasons(tmp_path: Path) -> None:
    quote_root = tmp_path / 'quotes' / 'stock'
    _write_quotes(quote_root, '600001.SH', date(1993, 1, 1), date(2020, 12, 31))
    _write_quotes(quote_root, '600002.SH', date(1993, 1, 1), date(2020, 12, 31))
    shares = tmp_path / 'stock_shares.parquet'
    pl.DataFrame({
        'ts_code': ['600001.SH', '600001.SH', '600001.SH', '600002.SH'],
        'effective_date': [date(1998, 5, 1), date(1999, 5, 1), date(2000, 5, 1),
                           date(1998, 5, 1)],
        # 600001 第一条 ratio=0（股改送股，总股本不变）；第二条 ratio=0.3；第三条增发
        'total_share': [1000.0, 1000.0, 1300.0, 1000.0],
        'change_reason': ['增发A股上市', '送股上市', '送股上市', '送股上市'],
    }).write_parquet(shares)

    got = share_split_codes(shares, quote_root)

    # 1999-05-01 ratio=0 不判；2000-05-01 ratio=0.3 判；600002 无行情不看
    assert got == {'600001.SH': ['2000-05-01']}
    assert share_split_codes(
        shares, quote_root, codes={'600002.SH'}) == {}
