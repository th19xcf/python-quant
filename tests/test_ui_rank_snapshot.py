"""排行榜冷启动快照（``src.ui.market_lists.rank_snapshot``）测试。

覆盖四件事：快照生成（字段/行数/签名）、失效自动重建（不返回过期数据）、
与实时路径逐值一致（含前 50 名）、重建失败时回落实时而非报错。
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pytest

from src.ui.market_lists import assembly, rank_snapshot
from src.ui.market_lists.assembly import load_hot_rank_panel, load_watchlist_panel
from src.ui.sector import aggregate

_LAST = date(2026, 12, 22)
_PREV = date(2026, 12, 19)
_STOCKS = 60


def _code(index: int) -> str:
    return f'{index:06d}.SZ'


def _write_store(root: Path, *, total_mv_scale: float = 1.0,
                 last_close_bump: float = 0.0) -> None:
    """60 只票的夹具：末根 + 前一根，含 2 只停牌（pct 空）与 1 只缺市值。"""
    (root / 'meta' / 'financials').mkdir(parents=True, exist_ok=True)
    codes = [_code(index) for index in range(_STOCKS)]
    pl.DataFrame({
        'ts_code': codes,
        'name': [f'票{index}' for index in range(_STOCKS)],
        'list_date': [date(2020, 1, 2)] * _STOCKS,
        'delist_date': [None] * _STOCKS,
    }).write_parquet(root / 'meta' / 'stock_basic.parquet')
    pl.DataFrame({
        'ts_code': codes,
        'trade_date': [_LAST] * _STOCKS,
        'total_mv': [None if index == 0 else (1e9 + index * 1e8) * total_mv_scale
                     for index in range(_STOCKS)],
        'circ_mv': [(5e8 + index * 1e8) for index in range(_STOCKS)],
    }).write_parquet(root / 'meta' / 'financials' / 'valuation_daily.parquet')
    folder = root / 'quotes' / 'stock' / 'sz'
    folder.mkdir(parents=True, exist_ok=True)
    for index, code in enumerate(codes):
        suspended = index in (3, 7)
        last_pct = None if suspended else round(0.37 * index - 5.0, 2)
        pl.DataFrame({
            'date': [_PREV, _LAST],
            'ts_code': [code, code],
            'open': [10.0, 10.0],
            'close': [10.0 + index * 0.01, 10.0 + index * 0.01 + last_close_bump],
            'pct_chg': [0.0, last_pct],
            'amount': [1e8, 1e8 * (index + 1)],
            'hfq_factor': [1.0, 1.0],
        }).write_parquet(folder / f'{code}.parquet')


@pytest.fixture()
def store(tmp_path: Path) -> Path:
    root = tmp_path / 'store'
    _write_store(root)
    rank_snapshot.set_cache_root(tmp_path / 'cache')
    assembly.clear_panel_cache()
    aggregate.clear_snapshot_cache()
    yield root
    assembly.clear_panel_cache()
    aggregate.clear_snapshot_cache()
    rank_snapshot.set_cache_root(None)


def _live_panel(store: Path, key: str = 'pct', limit: int = 100):
    """实时路径（不经快照）的同一份装配结果，用于逐值对拍。"""
    aggregate.clear_snapshot_cache()
    snapshot = aggregate.load_market_snapshot(store, _LAST, refresh=True)
    return assembly._snapshot_panel(snapshot, key, limit)


# --------------------------------------------------------------- 快照生成
def test_build_writes_snapshot_with_signature_and_rows(store):
    snap = rank_snapshot.build(store, as_of=_LAST, source='test')

    assert snap.state == rank_snapshot.STATE_REBUILT
    assert snap.trade_date == _LAST
    target = rank_snapshot.cache_dir(store)
    frame = pl.read_parquet(target / rank_snapshot.SNAPSHOT_PARQUET)
    meta = json.loads((target / rank_snapshot.SNAPSHOT_META).read_text(encoding='utf-8'))
    # 只存榜单所需字段，且不含 ret20
    assert tuple(frame.columns) == rank_snapshot.SNAPSHOT_COLUMNS
    assert 'ret20' not in frame.columns
    assert meta['schema'] == rank_snapshot.SNAPSHOT_SCHEMA
    assert meta['rows'] == frame.height == snap.rows.height
    assert meta['trade_date'] == _LAST.isoformat()
    # 签名四个判据里 stock_basic / valuation 存在（夹具无 daily_index / data_version）
    assert meta['signature']['meta/stock_basic.parquet'] is not None
    assert meta['signature']['meta/daily_index.parquet'] is None


def test_read_hits_snapshot_without_rescanning_shards(store, monkeypatch):
    rank_snapshot.build(store, as_of=_LAST)
    monkeypatch.setattr(aggregate, '_build_snapshot',
                        lambda *a, **k: pytest.fail('命中快照时不应重扫分片'))

    snap = rank_snapshot.read(store)

    assert snap.state == rank_snapshot.STATE_HIT
    assert snap.trade_date == _LAST
    assert snap.is_empty is False


def test_snapshot_rows_equal_live_snapshot_rows(store):
    snap = rank_snapshot.build(store, as_of=_LAST)

    live = aggregate.load_market_snapshot(store, _LAST, refresh=True)
    assert snap.rows.height == live.rows.height
    assert snap.rows.select(rank_snapshot.SNAPSHOT_COLUMNS).equals(
        live.rows.select(rank_snapshot.SNAPSHOT_COLUMNS))


# --------------------------------------------------------------- 失效重建
def test_snapshot_rebuilt_when_valuation_changes(store):
    rank_snapshot.build(store, as_of=_LAST)
    assert rank_snapshot.read(store).state == rank_snapshot.STATE_HIT
    # 数据侧改动：市值翻倍（文件 size/mtime 都会变，签名失配）
    _write_store(store, total_mv_scale=2.0)
    aggregate.clear_snapshot_cache()

    snap = rank_snapshot.read(store)

    assert snap.state == rank_snapshot.STATE_REBUILT
    meta = json.loads((rank_snapshot.cache_dir(store) / rank_snapshot.SNAPSHOT_META)
                      .read_text(encoding='utf-8'))
    assert meta['signature'] == rank_snapshot.signature(store)


def test_panel_does_not_return_stale_rows_after_data_change(store):
    first = load_hot_rank_panel(store, as_of=_LAST, key='pct')
    _write_store(store, total_mv_scale=2.0)
    aggregate.clear_snapshot_cache()

    second = load_hot_rank_panel(store, as_of=_LAST, key='pct')

    # 面板缓存键带数据版本令牌：数据一变即重算，不得复用旧截面
    assert [row[6] for row in second.rows] != [row[6] for row in first.rows]


def test_missing_parquet_triggers_rebuild(store):
    rank_snapshot.build(store, as_of=_LAST)
    (rank_snapshot.cache_dir(store) / rank_snapshot.SNAPSHOT_PARQUET).unlink()

    snap = rank_snapshot.read(store)

    assert snap.state == rank_snapshot.STATE_REBUILT
    assert snap.rows.height > 0


def test_corrupt_meta_is_treated_as_invalid(store):
    rank_snapshot.build(store, as_of=_LAST)
    (rank_snapshot.cache_dir(store) / rank_snapshot.SNAPSHOT_META).write_text(
        '{not json', encoding='utf-8')

    assert rank_snapshot.read(store).state == rank_snapshot.STATE_REBUILT


def test_parquet_tampered_without_meta_update_is_invalid(store):
    rank_snapshot.build(store, as_of=_LAST)
    path = rank_snapshot.cache_dir(store) / rank_snapshot.SNAPSHOT_PARQUET
    # 行数不变、meta 不动，只改内容：内容摘要必须能识别出「文件与登记不符」
    pl.read_parquet(path).with_columns(pl.col('close') + 1.0).write_parquet(path)

    assert rank_snapshot.read(store).state == rank_snapshot.STATE_REBUILT


def test_as_of_before_snapshot_trade_date_uses_live_path(store):
    rank_snapshot.build(store, as_of=_LAST)

    snap = rank_snapshot.read(store, as_of=_PREV)

    # 快照是 12-22 截面，请求 12-19 必须走实时，不能把「未来」行情当历史
    assert snap.state == rank_snapshot.STATE_LIVE
    assert snap.trade_date == _PREV


def test_build_failure_falls_back_to_live(store, monkeypatch):
    def boom(*_args, **_kwargs):
        raise RuntimeError('模拟快照写入失败')

    monkeypatch.setattr(rank_snapshot, 'build', boom)

    snap = rank_snapshot.read(store)

    assert snap.state == rank_snapshot.STATE_LIVE
    assert snap.trade_date == _LAST
    assert snap.rows.height > 0


# ------------------------------------------------------------- 逐值一致性
def test_rank_panel_matches_live_computation_value_by_value(store):
    expected = _live_panel(store, key='pct')
    rank_snapshot.build(store, as_of=_LAST)

    panel = load_hot_rank_panel(store, as_of=_LAST, key='pct')

    assert any('命中快照' in note for note in panel.notes)
    assert len(panel.rows) == len(expected.rows) == _STOCKS - 2  # 2 只停牌剔除
    assert panel.rows == expected.rows
    assert len(panel.rows[:50]) == 50
    assert panel.rows[:50] == expected.rows[:50]


def test_amount_panel_matches_live_computation(store):
    expected = _live_panel(store, key='amount')
    rank_snapshot.build(store, as_of=_LAST)

    panel = load_hot_rank_panel(store, as_of=_LAST, key='amount')

    assert any('命中快照' in note for note in panel.notes)
    assert panel.rows == expected.rows


def test_watchlist_panel_matches_live_computation(store):
    codes = [_code(5), _code(1), _code(3)]  # 第 3 只当日停牌（pct 空）
    rank_snapshot.build(store, as_of=_LAST)

    panel = load_watchlist_panel(store, as_of=_LAST, codes=codes)

    live = aggregate.load_market_snapshot(store, _LAST, refresh=True)
    indexed = {str(record['ts_code']): record
               for record in live.rows.iter_rows(named=True)}
    assert [row[0] for row in panel.rows] == codes
    assert panel.rows[0] == assembly._snapshot_row(indexed[_code(5)])
    assert panel.rows[1] == assembly._snapshot_row(indexed[_code(1)])
    assert any('排行榜快照' in note for note in panel.notes)


def test_snapshot_note_marks_source_and_rebuild_state(store):
    # 生产路径 as_of=None：首次加载建快照，二次加载命中
    panel = load_hot_rank_panel(store, key='pct')
    assert panel.as_of == str(_LAST)
    assert any('已按新数据版本重建快照' in note for note in panel.notes)

    assembly.clear_panel_cache()
    hit = load_hot_rank_panel(store, key='pct')
    assert any('命中快照' in note for note in hit.notes)
    assert hit.rows == panel.rows


def test_cache_token_changes_with_data_version(store):
    before = rank_snapshot.cache_token(store)
    _write_store(store, last_close_bump=0.5)
    assert rank_snapshot.cache_token(store) != before


def test_hot_load_reuses_snapshot_without_rescan(store, monkeypatch):
    rank_snapshot.build(store, as_of=_LAST)
    load_hot_rank_panel(store, as_of=_LAST, key='pct')
    assembly.clear_panel_cache()
    monkeypatch.setattr(aggregate, '_build_snapshot',
                        lambda *a, **k: pytest.fail('热加载不应重扫分片'))

    again = load_hot_rank_panel(store, as_of=_LAST, key='pct')

    assert len(again.rows) == _STOCKS - 2


def test_trade_date_recorded_for_weekend_request(store):
    # 周末/节假日请求：快照按「不晚于请求日的最后交易日」记录交易日
    snap = rank_snapshot.build(store, as_of=_LAST + timedelta(days=2))

    assert snap.trade_date == _LAST
