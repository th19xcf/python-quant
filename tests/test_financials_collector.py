#!/usr/bin/env python3

"""采集器规范化纯函数与估值增量模式（不发起网络请求）。"""

from __future__ import annotations

import inspect
import json
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import polars as pl
import pytest

from src.data import rate_limit
from src.data.financials import collector, store
from src.data.financials.collector import (
    FinancialsCollector,
    infer_ts_code,
    normalize_bulk_statement,
    normalize_valuation,
    periods_between,
    statutory_deadline,
)


def test_collector_shares_single_rate_limiter_implementation() -> None:
    """财务采集不得再自带限流实现；间隔默认值（0.15 / 0.25 秒）保持不变。"""
    assert collector.RateLimiter is rate_limit.RateLimiter
    params = inspect.signature(FinancialsCollector.__init__).parameters
    assert params['valuation_interval'].default == 0.15
    assert params['request_interval'].default == 0.25


# ----------------------------------------------------------------------
# 公告日映射：单表 + 逐期 upsert
# ----------------------------------------------------------------------
class _FakeResponse:
    def __init__(self, rows: list[dict[str, object]]) -> None:
        self._rows = rows

    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict[str, object]:
        return {'success': True, 'result': {'pages': 1, 'data': self._rows}}


def _ann_row(code: str, notice: str, profit: float = 1.0e8) -> dict[str, object]:
    return {'SECURITY_CODE': code, 'NOTICE_DATE': notice,
            'UPDATE_DATE': '2026-10-31', 'PARENT_NETPROFIT': profit}


def test_ann_date_map_upsert_keeps_other_periods(tmp_path) -> None:
    first = pl.DataFrame({
        'period': [date(2025, 3, 31), date(2025, 3, 31)],
        'symbol': ['600519', '000001'],
        'ann_date': [date(2025, 4, 29), date(2025, 4, 28)],
        'update_date': [date(2026, 4, 30), date(2026, 4, 30)],
        'parent_net_profit': [1.0, 2.0],
    })
    assert store.upsert_ann_date_map(first, tmp_path) == 2

    second = pl.DataFrame({
        'period': [date(2025, 6, 30)],
        'symbol': ['600519'],
        'ann_date': [date(2025, 8, 29)],
        'update_date': [date(2026, 8, 30)],
        'parent_net_profit': [3.0],
    })
    assert store.upsert_ann_date_map(second, tmp_path) == 3

    table = pl.read_parquet(store.ann_date_map_path(tmp_path))
    assert table.columns == list(store.ANN_DATE_MAP_SCHEMA)
    assert table.height == 3
    assert table.select('period', 'symbol').is_duplicated().sum() == 0

    # 同 (period, symbol) 重写为最新值，其余期次不动
    replaced = second.with_columns(pl.lit(9.0).alias('parent_net_profit'))
    assert store.upsert_ann_date_map(replaced, tmp_path) == 3
    table = pl.read_parquet(store.ann_date_map_path(tmp_path))
    hit = table.filter(pl.col('period') == date(2025, 6, 30))
    assert hit['parent_net_profit'].to_list() == [9.0]
    assert table.filter(pl.col('period') == date(2025, 3, 31)).height == 2


def test_fetch_ann_date_map_writes_single_table_and_reuses_cache(
        tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    payload = [_ann_row('600519', '2025-10-30'), _ann_row('000001', '2025-10-28')]
    calls: list[dict[str, object]] = []

    def fake_get(_url: str, params: dict[str, object] | None = None, **_):
        calls.append(dict(params or {}))
        return _FakeResponse(payload)

    monkeypatch.setattr(collector.requests, 'get', fake_get)
    c = FinancialsCollector(tmp_path, workers=1, request_interval=0.0)
    mapped = c.fetch_ann_date_map(date(2025, 9, 30))

    assert mapped['600519'][0] == date(2025, 10, 30)
    assert mapped['000001'][2] == 1.0e8
    assert len(calls) == 1
    path = store.ann_date_map_path(tmp_path)
    table = pl.read_parquet(path)
    assert table.height == 2
    assert table['period'].unique().to_list() == [date(2025, 9, 30)]

    # 合并表命中后不再联网
    def boom(*_args, **_kwargs):
        raise AssertionError('命中合并表不应发起网络请求')

    monkeypatch.setattr(collector.requests, 'get', boom)
    again = FinancialsCollector(tmp_path, workers=1, request_interval=0.0)
    assert again.fetch_ann_date_map(date(2025, 9, 30))['600519'][0] == date(2025, 10, 30)


def test_ann_date_cache_refreshed_inside_disclosure_window(
        tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    """披露期内的非空缓存不得直接复用，否则后披露公司永久缺公告日。"""
    monkeypatch.setattr(collector.requests, 'get',
                        lambda *_a, **_k: _FakeResponse([_ann_row('600519', '2025-10-30')]))
    FinancialsCollector(tmp_path, workers=1,
                        request_interval=0.0).fetch_ann_date_map(date(2025, 9, 30))

    monkeypatch.setattr(collector, 'ann_date_cache_settled', lambda *_a, **_k: False)
    calls: list[dict[str, object]] = []
    later = [_ann_row('600519', '2025-10-30'), _ann_row('000001', '2025-10-31')]

    def fake_get(_url: str, params: dict[str, object] | None = None, **_):
        calls.append(dict(params or {}))
        return _FakeResponse(later)

    monkeypatch.setattr(collector.requests, 'get', fake_get)
    mapped = FinancialsCollector(tmp_path, workers=1, request_interval=0.0) \
        .fetch_ann_date_map(date(2025, 9, 30))
    assert calls, '披露期内必须重新向源端确认'
    assert mapped['000001'][0] == date(2025, 10, 31)


def test_ann_date_cache_settled_boundary() -> None:
    assert not collector.ann_date_cache_settled(date(2025, 9, 30), date(2025, 11, 14))
    assert collector.ann_date_cache_settled(date(2025, 9, 30), date(2025, 11, 16))
    assert not collector.ann_date_cache_settled(date(2025, 12, 31), date(2026, 5, 10))
    assert collector.ann_date_cache_settled(date(2025, 12, 31), date(2026, 5, 16))


def test_fetch_ann_date_map_progress_in_staging(
        tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    payload = [_ann_row('600519', '2025-10-30')]
    monkeypatch.setattr(collector.requests, 'get',
                        lambda *_a, **_k: _FakeResponse(payload))
    FinancialsCollector(tmp_path, workers=1,
                        request_interval=0.0).fetch_ann_date_map(date(2025, 9, 30))

    progress = json.loads(
        (store.parts_root(tmp_path) / 'progress.json').read_text(encoding='utf-8'))
    assert progress['ann_dates'] == ['20250930']
    assert not (tmp_path / 'meta' / 'financials' / 'progress.json').exists()


def test_statutory_deadline() -> None:
    assert statutory_deadline(date(2025, 3, 31)) == date(2025, 4, 30)
    assert statutory_deadline(date(2025, 6, 30)) == date(2025, 8, 31)
    assert statutory_deadline(date(2025, 9, 30)) == date(2025, 10, 31)
    assert statutory_deadline(date(2025, 12, 31)) == date(2026, 4, 30)


def test_periods_between_quarters() -> None:
    periods = periods_between(date(2016, 1, 1), date(2016, 12, 31))
    assert periods == [date(2016, 3, 31), date(2016, 6, 30),
                       date(2016, 9, 30), date(2016, 12, 31)]
    assert len(periods_between(date(2016, 1, 1), date(2026, 9, 30))) == 43


def test_infer_ts_code_by_market() -> None:
    assert infer_ts_code('600519') == '600519.SH'
    assert infer_ts_code('300750') == '300750.SZ'
    assert infer_ts_code('688981') == '688981.SH'
    assert infer_ts_code('920158') == '920158.BJ'
    assert infer_ts_code('830799') == '830799.BJ'


def test_normalize_bulk_income_uses_notice_date() -> None:
    df = pd.DataFrame({
        '股票代码': ['600519', '300750'],
        '公告日期': ['2026-11-01', '2026-11-01'],
        '营业总收入': [1000.0, 800.0],
        '营业总支出-营业支出': [300.0, 500.0],
        '净利润': [200.0, 100.0],
    })
    symbols = {'600519': '600519.SH', '300750': '300750.SZ'}
    ann_map = {'600519': (date(2025, 10, 30), date(2026, 10, 31), 200.0),
               '300750': (date(2025, 10, 29), date(2026, 10, 31), 100.0)}
    frame = normalize_bulk_statement('income', df, date(2025, 9, 30),
                                     ann_map, symbols, source='test')
    assert frame.height == 2
    rows = {r['ts_code']: r for r in frame.to_dicts()}
    assert rows['600519.SH']['ann_date'] == date(2025, 10, 30)
    assert rows['600519.SH']['ann_date_source'] == 'em_notice'
    assert rows['600519.SH']['gross_profit'] == 700.0
    # 批量接口的「公告日期」是更新日，不得作为 ann_date
    assert rows['600519.SH']['ann_date'] != date(2026, 11, 1)


def test_normalize_bulk_falls_back_to_deadline() -> None:
    df = pd.DataFrame({'股票代码': ['600519'], '营业总收入': [1000.0],
                       '营业总支出-营业支出': [300.0], '净利润': [200.0]})
    frame = normalize_bulk_statement('income', df, date(2025, 9, 30),
                                     {}, {'600519': '600519.SH'}, source='test')
    row = frame.to_dicts()[0]
    assert row['ann_date'] == date(2025, 10, 31)
    assert row['ann_date_source'] == 'statutory_deadline'


def test_normalize_bulk_rejects_pre_period_notice() -> None:
    """公告日早于报告期视为脏数据，退化为法定截止日。"""
    df = pd.DataFrame({'股票代码': ['600519'], '营业总收入': [1000.0],
                       '营业总支出-营业支出': [300.0], '净利润': [200.0]})
    ann_map = {'600519': (date(2025, 9, 1), None, 200.0)}
    frame = normalize_bulk_statement('income', df, date(2025, 9, 30),
                                     ann_map, {'600519': '600519.SH'}, source='test')
    row = frame.to_dicts()[0]
    assert row['ann_date'] == date(2025, 10, 31)
    assert row['ann_date_source'] == 'statutory_deadline'


def test_normalize_valuation_and_dividend_yield() -> None:
    df = pd.DataFrame({
        '数据日期': ['2026-11-03', '2026-11-04'],
        '当日收盘价': [100.0, 101.0],
        'PE(TTM)': [20.0, 20.2],
        'PE(静)': [21.0, 21.2],
        '市净率': [8.0, 8.08],
        '市销率': [7.0, 7.07],
        '总市值': [1.0e8, 1.01e8],
        '流通市值': [9.0e7, 9.09e7],
    })
    divs = pl.DataFrame({
        'ts_code': ['600519.SH', '600519.SH'],
        'ex_date': [date(2026, 6, 20), date(2025, 6, 20)],
        'cash_div': [2.0, 1.0],
    })
    frame = normalize_valuation(df, '600519.SH', {'600519.SH': divs})
    rows = frame.to_dicts()
    assert frame.height == 2
    assert rows[0]['pe'] == 20.0
    assert rows[0]['total_mv'] == 1.0e8
    # 过去 365 天只有 2026-06-20 的 2 元，按收盘价 100 计算股息率 2%
    assert rows[0]['dv_ratio'] == 2.0
    assert rows[1]['dv_ratio'] == pytest.approx(2.0 / 101.0 * 100)
    assert 'dv_ratio' in frame.columns


def test_normalize_valuation_without_dividends_is_null() -> None:
    df = pd.DataFrame({'数据日期': ['2026-11-04'], '当日收盘价': [100.0],
                       'PE(TTM)': [20.0], '市净率': [8.0], '市销率': [7.0],
                       '总市值': [1.0e8], '流通市值': [9.0e7]})
    frame = normalize_valuation(df, '600519.SH', None)
    assert frame.to_dicts()[0]['dv_ratio'] is None


def test_normalize_valuation_no_dividend_record_is_zero() -> None:
    """分红快照可用但该标的无记录 / 窗口内无分红时，股息率应为 0。"""
    df = pd.DataFrame({'数据日期': ['2026-11-04'], '当日收盘价': [100.0],
                       'PE(TTM)': [20.0], '市净率': [8.0], '市销率': [7.0],
                       '总市值': [1.0e8], '流通市值': [9.0e7]})
    absent = normalize_valuation(df, '600519.SH', {})
    assert absent.to_dicts()[0]['dv_ratio'] == 0.0

    empty = pl.DataFrame(schema={'ex_date': pl.Date, 'cash_div': pl.Float64})
    empty_frame = normalize_valuation(df, '600519.SH', {'600519.SH': empty})
    assert empty_frame.to_dicts()[0]['dv_ratio'] == 0.0

    future_div = pl.DataFrame({
        'ts_code': ['600519.SH'],
        'ex_date': [date(2026, 12, 20)],
        'cash_div': [2.0],
    })
    future = normalize_valuation(df, '600519.SH', {'600519.SH': future_div})
    assert future.to_dicts()[0]['dv_ratio'] == 0.0


def test_bulk_mapping_covers_schema_columns() -> None:
    """收入/资产/现金流映射的目标列必须存在于 schema 中。"""
    for table, mapping in collector._BULK_MAPPINGS.items():  # noqa: SLF001
        assert set(mapping.values()) <= set(
            __import__('src.data.financials.store', fromlist=['SCHEMAS'])
            .SCHEMAS[table]), table


# ----------------------------------------------------------------------
# 估值区间增量（--since / --until）
# ----------------------------------------------------------------------
def _fake_value_frame(dates: list[date]) -> pd.DataFrame:
    return pd.DataFrame({
        '数据日期': [d.isoformat() for d in dates],
        '当日收盘价': [10.0] * len(dates),
        'PE(TTM)': [20.0] * len(dates),
        'PE(静)': [21.0] * len(dates),
        '市净率': [2.0] * len(dates),
        '市销率': [1.0] * len(dates),
        '总市值': [1.0e8] * len(dates),
        '流通市值': [9.0e7] * len(dates),
    })


def _patch_value_em(monkeypatch: pytest.MonkeyPatch, dates: list[date],
                    calls: list[str]) -> None:
    def fake(symbol: str) -> pd.DataFrame:
        calls.append(symbol)
        return _fake_value_frame(dates)

    monkeypatch.setattr(
        collector, '_akshare',
        lambda: SimpleNamespace(stock_value_em=fake))


def _seed_valuation_table(root, rows: list[tuple[str, date]]) -> None:
    """预置合并后的估值表（只含跳过判据需要的两列）。"""
    frame = pl.DataFrame({'ts_code': [c for c, _ in rows],
                          'trade_date': [d for _, d in rows]})
    path = store.table_path('valuation', root)
    path.parent.mkdir(parents=True, exist_ok=True)
    store.write_parquet_atomic(frame, path)


def test_fetch_valuation_frame_passes_plain_symbol_only(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """akshare 1.20.x 的 stock_value_em 只接受 symbol；多传关键字即 TypeError。"""
    seen: list[str] = []

    def fake(symbol: str) -> pd.DataFrame:
        seen.append(symbol)
        return _fake_value_frame([date(2026, 11, 13)])

    monkeypatch.setattr(
        collector, '_akshare',
        lambda: SimpleNamespace(stock_value_em=fake))
    frame = collector.fetch_valuation_frame('600519.SH')

    assert seen == ['600519']
    assert len(frame) == 1


def test_collect_valuation_since_only_writes_rows_in_range(
        tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    _patch_value_em(monkeypatch, [date(2026, 11, 6), date(2026, 11, 9)], calls)
    c = FinancialsCollector(tmp_path, workers=1, valuation_interval=0.0)

    result = c.collect_valuation(['600519.SH', '000001.SZ'],
                                 since=date(2026, 11, 7), until=date(2026, 11, 9))

    assert result.rows == 2
    assert sorted(calls) == ['000001', '600519']
    files = sorted(store.parts_dir('valuation', tmp_path).glob('incr_20261107_*.parquet'))
    assert len(files) == 1
    batch = pl.read_parquet(files[0])
    assert batch.height == 2
    assert batch['trade_date'].unique().to_list() == [date(2026, 11, 9)]


def test_collect_valuation_since_skips_completed_codes(
        tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    _patch_value_em(monkeypatch, [date(2026, 11, 6), date(2026, 11, 9)], calls)
    codes = ['600519.SH', '000001.SZ']

    first = FinancialsCollector(tmp_path, workers=1, valuation_interval=0.0)
    first.collect_valuation(codes, since=date(2026, 11, 7), until=date(2026, 11, 9))
    assert len(calls) == 2

    calls.clear()
    again = FinancialsCollector(tmp_path, workers=1, valuation_interval=0.0)
    result = again.collect_valuation(codes, since=date(2026, 11, 7),
                                     until=date(2026, 11, 9))
    assert result.units == 0
    assert calls == []
    assert result.rows == 0

    progress = json.loads(
        (store.parts_root(tmp_path) / 'progress.json').read_text(encoding='utf-8'))
    assert set(progress['valuation_ranges']['2026-11-07_2026-11-09']) == set(codes)


def test_collect_valuation_since_resumes_from_parts(
        tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    """progress.json 丢失时，靠已有区间分片恢复断点，不重复写。"""
    calls: list[str] = []
    _patch_value_em(monkeypatch, [date(2026, 11, 6), date(2026, 11, 9)], calls)
    codes = ['600519.SH', '000001.SZ']

    FinancialsCollector(tmp_path, workers=1, valuation_interval=0.0).collect_valuation(
        codes, since=date(2026, 11, 7), until=date(2026, 11, 9))
    progress_path = store.parts_root(tmp_path) / 'progress.json'
    progress_path.unlink()

    calls.clear()
    resume = FinancialsCollector(tmp_path, workers=1, valuation_interval=0.0)
    result = resume.collect_valuation([*codes, '300750.SZ'], since=date(2026, 11, 7),
                                      until=date(2026, 11, 9))

    assert calls == ['300750']
    assert result.units == 1
    assert result.rows == 1
    merged = store.merge_parts('valuation', tmp_path)
    table = pl.read_parquet(store.table_path('valuation', tmp_path))
    assert merged == 3
    assert table.filter(pl.col('ts_code') == '300750.SZ').height == 1
    assert table.select('ts_code', 'trade_date').is_duplicated().sum() == 0


def test_collect_valuation_skips_only_codes_at_target_date(
        tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    """跳过判据严格按末日：末根 == 目标日才跳，落后一天/无记录都照常抓。"""
    calls: list[str] = []
    _patch_value_em(monkeypatch, [date(2026, 11, 9)], calls)
    _seed_valuation_table(tmp_path, [
        ('600519.SH', date(2026, 11, 9)),   # 末根 == 目标日 → 跳过
        ('000001.SZ', date(2026, 11, 8)),   # 落后一天 → 照常抓（不按「最近 N 天」）
    ])

    result = FinancialsCollector(tmp_path, workers=1, valuation_interval=0.0).collect_valuation(
        ['600519.SH', '000001.SZ', '300750.SZ'], since=date(2026, 11, 9),
        until=date(2026, 11, 9))

    assert sorted(calls) == ['000001', '300750']
    assert result.units == 2
    assert result.rows == 2
    assert result.details['skipped_current'] == 1
    assert result.details['codes'] == 2


def test_collect_valuation_all_current_makes_zero_requests(
        tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    """全部码末根已到目标日时零请求、零分片，仅报跳过数量。"""
    calls: list[str] = []
    _patch_value_em(monkeypatch, [date(2026, 11, 9)], calls)
    codes = ['600519.SH', '000001.SZ']
    _seed_valuation_table(tmp_path, [(c, date(2026, 11, 9)) for c in codes])

    result = FinancialsCollector(tmp_path, workers=1, valuation_interval=0.0).collect_valuation(
        codes, since=date(2026, 11, 9), until=date(2026, 11, 9))

    assert calls == []
    assert result.units == 0
    assert result.rows == 0
    assert result.details['skipped_current'] == 2
    assert not list(store.parts_dir('valuation', tmp_path).glob('*.parquet'))


def test_collect_valuation_force_rewrites_history(
        tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    _patch_value_em(monkeypatch, [date(2026, 11, 6), date(2026, 11, 9)], calls)

    first = FinancialsCollector(tmp_path, workers=1, valuation_interval=0.0)
    first.collect_valuation(['600519.SH'], since=date(2026, 11, 7),
                            until=date(2026, 11, 9))
    with pytest.raises(ValueError, match='互斥'):
        first.collect_valuation(['600519.SH'], force=True, since=date(2026, 11, 7))

    forced = FinancialsCollector(tmp_path, workers=1, valuation_interval=0.0)
    result = forced.collect_valuation(['600519.SH'], force=True)
    assert result.rows == 2  # force 落全历史
    files = sorted(store.parts_dir('valuation', tmp_path).glob('batch_*.parquet'))
    assert len(files) == 1
    assert pl.read_parquet(files[0])['trade_date'].n_unique() == 2


# ----------------------------------------------------------------------
# 按交易日批量估值（东财 RPT_VALUEANALYSIS_DET，录制响应 fixture）
# ----------------------------------------------------------------------
_VALUE_FIXTURE = (Path(__file__).parent / 'fixtures' / 'valuation'
                  / 'rpt_valueanalysis_det.json')


def _value_rows() -> list[dict[str, object]]:
    return json.loads(_VALUE_FIXTURE.read_text(encoding='utf-8'))['result']['data']


class _PageResponse:
    def __init__(self, payload: dict[str, object]) -> None:
        self._payload = payload

    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict[str, object]:
        return self._payload


def test_normalize_valuation_batch_maps_fields_and_clips_datetime() -> None:
    """单日批量解析：英文字段映射、``YYYY-MM-DD HH:MM:SS`` 裁到日期、北交所代码保留。"""
    frame = collector.normalize_valuation_batch(
        _value_rows(), None, fetched_at=datetime(2026, 12, 9, 20, 0, 0))

    assert frame.columns == list(store.SCHEMAS['valuation'])
    assert frame['trade_date'].unique().to_list() == [date(2026, 12, 9)]
    assert set(frame['ts_code'].to_list()) == {'000726.SZ', '600519.SH', '920857.BJ'}
    assert set(frame['source'].unique().to_list()) == {collector.VALUE_BATCH_SOURCE}
    assert frame['dv_ratio'].null_count() == frame.height  # 无分红快照时保持为空

    row = frame.filter(pl.col('ts_code') == '600519.SH').row(0, named=True)
    assert row['close'] == 1500.0
    assert row['pe'] == 22.5
    assert row['pe_static'] == 21.0
    assert row['pb'] == 8.1
    assert row['ps'] == 10.2
    assert row['total_mv'] == 1880000000000.0
    assert row['circ_mv'] == 1880000000000.0


def _patch_value_pages(monkeypatch: pytest.MonkeyPatch, rows: list[dict[str, object]],
                       *, pages: int = 1) -> list[dict[str, object]]:
    calls: list[dict[str, object]] = []

    def fake_get(_url: str, params: dict[str, object] | None = None, **_):
        calls.append(dict(params or {}))
        return _PageResponse({'success': True,
                              'result': {'pages': pages, 'data': rows}})

    monkeypatch.setattr(collector.requests, 'get', fake_get)
    return calls


def test_collect_valuation_by_date_writes_one_day_part(
        tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _patch_value_pages(monkeypatch, _value_rows())
    result = FinancialsCollector(
        tmp_path, workers=1, valuation_interval=0.0).collect_valuation_by_date(
        since=date(2026, 12, 9), until=date(2026, 12, 9),
        codes=['000726.SZ', '600519.SH', '920857.BJ'])

    assert result.rows == 3
    assert result.failed == 0
    assert result.details['days'] == 1
    assert len(calls) == 1  # 单页 10,000 行取完全市场
    assert calls[0]['filter'] == "(TRADE_DATE='2026-12-09')"
    parts = sorted(store.parts_dir('valuation', tmp_path).glob('valdate_*.parquet'))
    assert [p.name for p in parts] == ['valdate_20261209_20261209_d20261209.parquet']
    batch = pl.read_parquet(parts[0])
    assert batch.height == 3
    assert batch['trade_date'].unique().to_list() == [date(2026, 12, 9)]

    progress = json.loads(
        (store.parts_root(tmp_path) / 'progress.json').read_text(encoding='utf-8'))
    assert progress['valuation_batch_days']['2026-12-09_2026-12-09'] == ['2026-12-09']


def test_collect_valuation_by_date_empty_day_is_not_marked_done(
        tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    """非交易日/源端未发布：按空日处理，不落分片、记 0 行、下次仍重试。"""

    def fake_get(_url: str, params: dict[str, object] | None = None, **_):
        return _PageResponse({'success': False, 'message': '返回数据为空'})

    monkeypatch.setattr(collector.requests, 'get', fake_get)
    result = FinancialsCollector(
        tmp_path, workers=1, valuation_interval=0.0).collect_valuation_by_date(
        since=date(2026, 12, 8), until=date(2026, 12, 8))

    assert result.rows == 0
    assert result.failed == 0
    assert result.details['empty_days'] == 1
    assert not list(store.parts_dir('valuation', tmp_path).glob('*.parquet'))
    progress = json.loads(
        (store.parts_root(tmp_path) / 'progress.json').read_text(encoding='utf-8'))
    assert progress['valuation_batch_days']['2026-12-08_2026-12-08'] == []


def test_collect_valuation_by_date_paginates(
        tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    rows = _value_rows()
    calls: list[dict[str, object]] = []

    def fake_get(_url: str, params: dict[str, object] | None = None, **_):
        calls.append(dict(params or {}))
        page = int((params or {}).get('pageNumber', 1))
        data = rows[:2] if page == 1 else rows[2:]
        return _PageResponse({'success': True,
                              'result': {'pages': 2, 'data': data}})

    monkeypatch.setattr(collector.requests, 'get', fake_get)
    result = FinancialsCollector(
        tmp_path, workers=1, valuation_interval=0.0).collect_valuation_by_date(
        since=date(2026, 12, 9), until=date(2026, 12, 9))

    assert result.rows == 3
    assert [c['pageNumber'] for c in calls] == ['1', '2']
    parts = list(store.parts_dir('valuation', tmp_path).glob('valdate_*.parquet'))
    assert len(parts) == 1
    assert pl.read_parquet(parts[0]).height == 3


def test_collect_valuation_by_date_survives_one_failed_day(
        tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    """单日（含分页）失败只记该日，不整轮报废；其余交易日照常落库。"""

    def fake_get(_url: str, params: dict[str, object] | None = None, **_):
        if '2026-12-08' in str((params or {}).get('filter', '')):
            raise collector.requests.exceptions.ConnectionError('boom')
        return _PageResponse({'success': True,
                              'result': {'pages': 1, 'data': _value_rows()}})

    monkeypatch.setattr(collector.requests, 'get', fake_get)
    retry = collector.RetryPolicy(max_retries=2, delay=0.0,
                                  backoff_factor=1.0, max_delay=0.0)
    result = FinancialsCollector(
        tmp_path, workers=1, valuation_interval=0.0,
        retry=retry).collect_valuation_by_date(
        since=date(2026, 12, 8), until=date(2026, 12, 9))

    assert result.rows == 3
    assert result.failed == 1
    assert result.details['failed_days'] == 1
    parts = sorted(store.parts_dir('valuation', tmp_path).glob('valdate_*.parquet'))
    assert [p.name for p in parts] == ['valdate_20261208_20261209_d20261209.parquet']


def test_batch_and_per_code_valuation_agree(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """同一行数据：逐票 normalize 与批量 normalize 的指标、股息率完全一致。"""
    rows = _value_rows()
    target = next(r for r in rows if r['SECUCODE'] == '600519.SH')
    per_code_frame = pd.DataFrame({
        '数据日期': ['2026-12-09 00:00:00'],
        '当日收盘价': [1500.0],
        'PE(TTM)': [22.5],
        'PE(静)': [21.0],
        '市净率': [8.1],
        '市销率': [10.2],
        '总市值': [1880000000000.0],
        '流通市值': [1880000000000.0],
    })
    dividends = {'600519.SH': pl.DataFrame({
        'ts_code': ['600519.SH'],
        'ex_date': [date(2026, 6, 1)],
        'cash_div': [10.0],
    })}
    per_code = normalize_valuation(per_code_frame, '600519.SH', dividends)
    batch = collector.normalize_valuation_batch(
        [target], collector.dividend_snapshot_long(dividends))

    cols = ['trade_date', 'close', 'pe', 'pe_static', 'pb', 'ps',
            'total_mv', 'circ_mv', 'dv_ratio']
    left = per_code.select(cols).row(0, named=True)
    right = batch.select(cols).row(0, named=True)
    assert left == right
    assert left['dv_ratio'] == pytest.approx(10.0 / 1500.0 * 100)
