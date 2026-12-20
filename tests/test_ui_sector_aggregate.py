"""板块六列聚合与个股 K 线数据：合成数据验算、剔除规则、缺数据降级。

本文件不依赖 Qt：只测装配层与聚合模块，可在没有 PySide6 运行库的离线环境跑。
弹窗双击与图表对话框的离屏用例见 ``test_ui_sector_chart_dialog.py``。
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pytest

from src.ui.sector.aggregate import (
    AGGREGATE_HEADERS,
    clear_snapshot_cache,
    load_market_snapshot,
    load_stock_chart,
)
from src.ui.sector.assembly import CONCEPT_HEADERS, load_concept_panel

#: 最后一个交易日：快照按行情实际最大日取值，不用 date.today()
_LAST = date(2026, 12, 18)
_DATES = [_LAST - timedelta(days=offset) for offset in range(24, -1, -1)]


def _write_quote(root: Path, code: str, *, pct: float | None, amount: float | None,
                 last_date: date = _LAST, qfq: float = 1.0) -> None:
    """单只个股 25 根日线；``last_date`` 可回拨以模拟停牌。"""
    from src.data.local_store.store import market_of

    dates = [day if day <= last_date else last_date for day in _DATES]
    target = root / 'quotes' / 'stock' / market_of(code)
    target.mkdir(parents=True, exist_ok=True)
    closes = [10.0] * len(dates)
    pl.DataFrame({
        'date': dates,
        'ts_code': [code] * len(dates),
        'open': closes,
        'high': closes,
        'low': closes,
        'close': closes,
        'pre_close': closes,
        'volume': [1e5] * len(dates),
        'amount': [amount] * len(dates),
        'pct_chg': [pct] * len(dates),
        'change': [0.0] * len(dates),
        'qfq_factor': [qfq] * len(dates),
        'hfq_factor': [1.0] * len(dates),
    }).write_parquet(target / f'{code}.parquet')


def _write_store(root: Path, *, with_valuation: bool = True) -> None:
    """概念「甲」3 只有效 + 「乙」1 只停牌 + 1 只当日 pct 为空。"""
    (root / 'meta' / 'financials').mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000002.SZ', '600000.SH', '600001.SH', '600002.SH'],
        'name': ['平安银行', '万科A', '浦发银行', '停牌股', '无行情股'],
        'delist_date': [None] * 5,
    }).write_parquet(root / 'meta' / 'stock_basic.parquet')
    pl.DataFrame({
        'sector_type': ['concept'] * 5,
        'sector_id': ['concept:甲', 'concept:甲', 'concept:甲',
                      'concept:乙', 'concept:乙'],
        'sector_name': ['甲', '甲', '甲', '乙', '乙'],
        'ts_code': ['000001.SZ', '000002.SZ', '600000.SH',
                    '600001.SH', '600002.SH'],
        'in_date': [date(2026, 1, 1)] * 5,
        'out_date': [None] * 5,
    }).write_parquet(root / 'meta' / 'concept_members.parquet')
    if with_valuation:
        pl.DataFrame({
            'ts_code': ['000001.SZ', '000002.SZ', '600000.SH',
                        '600001.SH', '600002.SH'],
            'trade_date': [_LAST] * 5,
            # 源表单位万元；流通市值是加权与换手率的分母
            'total_mv': [200_000.0, 400_000.0, 800_000.0, 50_000.0, 60_000.0],
            'circ_mv': [100_000.0, 300_000.0, 600_000.0, 50_000.0, 60_000.0],
        }).write_parquet(root / 'meta' / 'financials' / 'valuation_daily.parquet')
    _write_quote(root, '000001.SZ', pct=10.0, amount=1e8)
    _write_quote(root, '000002.SZ', pct=-5.0, amount=2e8)
    _write_quote(root, '600000.SH', pct=2.0, amount=3e8)
    # 乙组：一只最后行情停在 12-17（停牌），一只当日 pct_chg 为空
    _write_quote(root, '600001.SH', pct=1.0, amount=1e8,
                 last_date=_LAST - timedelta(days=1))
    _write_quote(root, '600002.SH', pct=None, amount=1e8)


@pytest.fixture(autouse=True)
def _fresh_cache():
    clear_snapshot_cache()
    yield
    clear_snapshot_cache()


def _row(panel, name: str) -> tuple[str, ...]:
    for row in panel.rows:
        if row[0] == name:
            return row
    raise AssertionError(f'板块行不存在: {name}')


# ------------------------------------------------------------------ 六列聚合
def test_six_columns_use_float_mv_weight_and_drop_suspended(tmp_path):
    _write_store(tmp_path)

    panel = load_concept_panel(tmp_path, as_of=_LAST)

    assert panel.headers == CONCEPT_HEADERS
    assert len(panel.headers) == 2 + len(AGGREGATE_HEADERS) + 1
    # 甲：(10×10亿 + (-5)×30亿 + 2×60亿) / 100亿 = 0.70%
    assert _row(panel, '甲') == (
        '甲', '3', '0.70%', '6.00', '6.00%', '140.00', '2/1', '平安银行 +10.00%', '0.00%')
    # 乙：一只停牌、一只当日无行情 → 六列整行 —，家数仍为 2
    assert _row(panel, '乙') == ('乙', '2') + ('—',) * 6 + ('—',)
    assert panel.as_of == str(_LAST)


def test_turnover_is_amount_over_circ_mv_not_volume(tmp_path):
    _write_store(tmp_path)
    panel = load_concept_panel(tmp_path, as_of=_LAST)

    # 6 亿成交额 / 100 亿流通市值 = 6%（换成 Σ成交量÷Σ流通股本不会是这个数）
    assert _row(panel, '甲')[4] == '6.00%'


def test_missing_valuation_keeps_amount_and_counts(tmp_path):
    _write_store(tmp_path, with_valuation=False)

    panel = load_concept_panel(tmp_path, as_of=_LAST)

    row = _row(panel, '甲')
    assert row[2] == '—'      # 流通市值加权涨跌幅
    assert row[3] == '6.00'    # 成交额求和仍可算
    assert row[4] == '—' and row[5] == '—'
    assert row[6] == '2/1'
    assert any('meta/financials/valuation_daily.parquet' in table
               for table in panel.requires_data)


def test_snapshot_cached_by_trade_date(tmp_path):
    _write_store(tmp_path)

    first = load_market_snapshot(tmp_path, _LAST)
    second = load_market_snapshot(tmp_path, _LAST)
    assert first is second

    panel = load_concept_panel(tmp_path, as_of=_LAST)
    third = load_market_snapshot(tmp_path, _LAST)
    assert third is first and panel.rows

    clear_snapshot_cache()
    assert load_market_snapshot(tmp_path, _LAST) is not first


def test_snapshot_uses_latest_quote_date_not_calendar_today(tmp_path):
    _write_store(tmp_path)

    snapshot = load_market_snapshot(tmp_path, date(2026, 12, 20))

    assert snapshot.trade_date == _LAST
    # 停牌股不在当日快照里
    assert '600001.SH' not in snapshot.rows['ts_code'].to_list()


# --------------------------------------------------------------- K 线 / 分时
def test_chart_degrades_without_minute_data(tmp_path):
    _write_store(tmp_path)

    data = load_stock_chart('000001.SZ', tmp_path, as_of=_LAST)

    assert data.has_daily and len(data.dates) == 25 and len(data.close) == 25
    assert data.minute_available is False and data.minute_prices == ()
    assert any('quotes/minute' in table for table in data.required_tables)
    assert any('不用日线插值' in note for note in data.notes)
    assert data.as_of == str(_LAST)


def test_chart_reads_local_minute_data_when_present(tmp_path):
    _write_store(tmp_path)
    minute_dir = tmp_path / 'quotes' / 'minute' / 'sz'
    minute_dir.mkdir(parents=True)
    pl.DataFrame({
        'datetime': ['2026-12-18 09:30', '2026-12-18 09:35', '2026-12-18 09:40'],
        'close': [10.1, 10.2, 10.3],
    }).write_parquet(minute_dir / '000001.SZ.parquet')

    data = load_stock_chart('000001.SZ', tmp_path, as_of=_LAST)

    assert data.minute_available is True
    assert data.minute_prices == (10.1, 10.2, 10.3)
    assert data.minute_times[0].startswith('2026-12-18')


def test_chart_normalises_qfq_to_latest_price(tmp_path):
    _write_store(tmp_path)
    # 前 20 根 qfq=2、末 5 根 qfq=1：早期价格按比例放大，末点等于原始价
    from src.data.local_store.store import market_of

    path = tmp_path / 'quotes' / 'stock' / market_of('000001.SZ') / '000001.SZ.parquet'
    frame = pl.read_parquet(path)
    frame = frame.with_columns(pl.Series('qfq_factor', [2.0] * 20 + [1.0] * 5))
    frame.write_parquet(path)

    data = load_stock_chart('000001.SZ', tmp_path, as_of=_LAST)

    assert data.close[0] == pytest.approx(20.0)
    assert data.close[-1] == pytest.approx(10.0)
