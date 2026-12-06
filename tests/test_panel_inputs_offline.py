"""回测数据入口：分红快照与 ST 维表加载的分支与降级测试。"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl
import pytest

import src.data.local_store as local_store
import src.data.local_store.store as store_module
import src.data.st_history as st_history
import src.utils.config as config_module
from src.data.local_store.expectation import MissingLocalDataError
from src.data.services import panel_inputs

DIVIDEND_COLUMNS = {'ex_date': pl.Date, 'cash_div': pl.Float64}


class _FakeStore:
    def __init__(self, *, enabled: bool = True, has_snapshot: bool = True,
                 frames: dict | None = None, errors: dict | None = None) -> None:
        self.enabled = enabled
        self._has_snapshot = has_snapshot
        self._frames = frames or {}
        self._errors = errors or {}
        self.dividend_path = Path('dividends.parquet')

    def has_dividend_snapshot(self) -> bool:
        return self._has_snapshot

    def dividends(self, code: str):
        if code in self._errors:
            raise self._errors[code]
        return self._frames.get(code)


def _patch_store(monkeypatch, store) -> None:
    monkeypatch.setattr(
        local_store, 'get_local_factor_store', lambda config: store)


def test_dividend_frames_returns_empty_when_store_unavailable(monkeypatch):
    def _raise(_config):
        raise ValueError('未配置')

    monkeypatch.setattr(local_store, 'get_local_factor_store', _raise)
    assert panel_inputs.load_local_dividend_frames(['600000.SH']) == {}


def test_dividend_frames_raises_when_snapshot_missing(monkeypatch):
    _patch_store(monkeypatch, _FakeStore(enabled=True, has_snapshot=False))
    with pytest.raises(MissingLocalDataError, match='本地分红快照不存在'):
        panel_inputs.load_local_dividend_frames(['600000.SH'])


def test_dividend_frames_skips_index_and_broken_codes(monkeypatch):
    frame = pl.DataFrame(
        {'ex_date': [date(2024, 1, 2)], 'cash_div': [0.5]},
        schema=DIVIDEND_COLUMNS)
    store = _FakeStore(
        frames={'600000.SH': frame, '600002.SZ': pl.DataFrame()},
        errors={'600001.SH': OSError('坏文件')})
    _patch_store(monkeypatch, store)

    frames = panel_inputs.load_local_dividend_frames(
        ['', '000001.SH', '600000.SH', '600001.SH', '600002.SZ'],
        config=object())
    assert set(frames) == {'600000.SH'}
    assert frames['600000.SH'].equals(frame)


def test_dividend_frames_disabled_store_does_not_raise(monkeypatch):
    _patch_store(monkeypatch, _FakeStore(enabled=False, has_snapshot=False))
    assert panel_inputs.load_local_dividend_frames(['600000.SH']) == {}


def test_load_st_status_short_circuits():
    sentinel = {'600000.SH': [{'start_date': date(2024, 1, 1), 'end_date': None,
                               'is_st': True}]}
    assert panel_inputs.load_st_status(
        sentinel, None, None, None, None, None, None) is sentinel
    assert panel_inputs.load_st_status(
        None, None, None, None, None, None, None) is None
    assert panel_inputs.load_st_status(
        None, pl.DataFrame({'a': [1]}), None, None, None, None, None) is None


def test_load_st_status_prefers_local_intervals(monkeypatch):
    expected = {'600000.SH': [{'start_date': date(2024, 1, 1),
                               'end_date': None, 'is_st': True}]}
    monkeypatch.setattr(
        st_history, 'intervals_for_backtest',
        lambda root, codes, start, end: expected)
    monkeypatch.setattr(store_module, 'resolve_store_root', lambda config: Path('store'))
    monkeypatch.setattr(config_module, 'get_config', lambda: object())

    result = panel_inputs.load_st_status(
        None, {'600000.SH': pl.DataFrame()}, '600000.SH', None, None, None, None)
    assert result == expected


def test_load_st_status_falls_back_to_database(monkeypatch):
    def _boom(root, codes, start, end):
        raise OSError('本地区间表损坏')

    monkeypatch.setattr(st_history, 'intervals_for_backtest', _boom)
    monkeypatch.setattr(store_module, 'resolve_store_root', lambda config: Path('store'))
    monkeypatch.setattr(config_module, 'get_config', lambda: object())
    expected = {'600000.SH': [{'start_date': date(2024, 1, 1),
                               'end_date': None, 'is_st': True}]}

    class _FakeService:
        def __init__(self, db_manager=None) -> None:
            self.db_manager = db_manager

        def get_status_intervals(self, codes, start, end):
            return expected

    import src.data.services.st_status_service as service_module

    monkeypatch.setattr(service_module, 'StStatusService', _FakeService)
    warnings_out: list[dict] = []
    result = panel_inputs.load_st_status(
        None, {'600000.SH': pl.DataFrame()}, '600000.SH', None, None,
        object(), None, warnings_out)
    assert result == expected
    assert warnings_out[0]['stage'] == 'st_local_history'
    assert warnings_out[0]['severity'] == 'fallback'


def test_load_st_status_degrades_when_database_unavailable(monkeypatch):
    def _boom(root, codes, start, end):
        raise OSError('本地区间表损坏')

    monkeypatch.setattr(st_history, 'intervals_for_backtest', _boom)
    monkeypatch.setattr(store_module, 'resolve_store_root', lambda config: Path('store'))
    monkeypatch.setattr(config_module, 'get_config', lambda: object())
    warnings_out: list[dict] = []
    result = panel_inputs.load_st_status(
        None, {'600000.SH': pl.DataFrame()}, '600000.SH', None, None,
        None, None, warnings_out)
    assert result is None
    assert warnings_out[0]['stage'] == 'st_local_history'

    class _BoomService:
        def __init__(self, db_manager=None) -> None:
            raise RuntimeError('连接失败')

    import src.data.services.st_status_service as service_module

    monkeypatch.setattr(service_module, 'StStatusService', _BoomService)
    warnings_out = []
    result = panel_inputs.load_st_status(
        None, {'600000.SH': pl.DataFrame()}, '600000.SH', None, None,
        object(), None, warnings_out)
    assert result is None
    assert warnings_out[-1]['stage'] == 'st_database_dimension'
    assert warnings_out[-1]['severity'] == 'degraded'


def test_load_local_dividends_empty_codes():
    assert panel_inputs.load_local_dividends([], None, None) == {}


def test_load_local_dividends_uses_db_config_and_marks_empty(monkeypatch):
    monkeypatch.setattr(
        panel_inputs, 'load_local_dividend_frames',
        lambda codes, config: {})

    class _Db:
        config = object()

    warnings_out: list[dict] = []
    assert panel_inputs.load_local_dividends(
        ['600000.SH'], _Db(), None, warnings_out) == {}
    assert warnings_out[0]['stage'] == 'dividend_local_snapshot'
    assert '分红快照未命中' in warnings_out[0]['error']


def test_load_local_dividends_builds_config_when_missing(monkeypatch):
    frame = pl.DataFrame(
        {'ex_date': [date(2024, 1, 2)], 'cash_div': [0.5]},
        schema=DIVIDEND_COLUMNS)
    monkeypatch.setattr(config_module, 'Config', lambda: object())
    monkeypatch.setattr(
        panel_inputs, 'load_local_dividend_frames',
        lambda codes, config: {'600000.SH': frame})
    warnings_out: list[dict] = []
    result = panel_inputs.load_local_dividends(
        ['600000.SH'], None, None, warnings_out)
    assert set(result) == {'600000.SH'}
    assert warnings_out == []


def test_load_local_dividends_degrades_on_config_failure(monkeypatch):
    def _boom():
        raise RuntimeError('配置损坏')

    monkeypatch.setattr(config_module, 'Config', _boom)
    warnings_out: list[dict] = []
    assert panel_inputs.load_local_dividends(
        ['600000.SH'], None, None, warnings_out) == {}
    assert warnings_out[0]['stage'] == 'dividend_config'


def test_load_local_dividends_degrades_on_snapshot_error(monkeypatch):
    def _boom(codes, config):
        raise OSError('快照损坏')

    monkeypatch.setattr(panel_inputs, 'load_local_dividend_frames', _boom)

    class _Db:
        config = object()

    warnings_out: list[dict] = []
    assert panel_inputs.load_local_dividends(
        ['600000.SH'], _Db(), None, warnings_out) == {}
    assert warnings_out[-1]['stage'] == 'dividend_local_snapshot'
    assert warnings_out[-1]['severity'] == 'degraded'
