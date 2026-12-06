"""ST 时间维表服务：代码归一、写入、查询与降级路径（不连真实数据库/网络）。"""

from __future__ import annotations

import sys
from datetime import date
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from src.data.services.st_status_service import StStatusService, normalize_ts_code
from src.database.models.stock import StockStatusHistory


@pytest.fixture
def service(tmp_path):
    engine = create_engine(f'sqlite:///{tmp_path / "st.db"}')
    StockStatusHistory.__table__.create(engine)
    session = sessionmaker(bind=engine)()
    yield StStatusService(session=session)
    session.close()
    engine.dispose()


class _FakeSeries:
    def __init__(self, values: list) -> None:
        self._values = values

    def tolist(self) -> list:
        return self._values


class _FakeFrame:
    def __init__(self, values: dict[str, list]) -> None:
        self._values = values
        self.columns = list(values)

    def __getitem__(self, key: str) -> _FakeSeries:
        return _FakeSeries(self._values[key])


def test_normalize_ts_code_all_formats():
    assert normalize_ts_code('sz.000001') == '000001.SZ'
    assert normalize_ts_code('bj.430001') == '430001.BJ'
    assert normalize_ts_code('sh.') is None
    assert normalize_ts_code('900001') == '900001.SH'
    assert normalize_ts_code('430001') == '430001.BJ'
    assert normalize_ts_code('800001') == '800001.BJ'
    assert normalize_ts_code(' 600000.sh ') == '600000.SH'
    assert normalize_ts_code('60000') is None
    assert normalize_ts_code('abcdef') is None


def test_fetch_current_st_codes_normalizes_and_validates(monkeypatch):
    frame = _FakeFrame({'代码': ['600000', 'sz.000001', 'bad', '']})
    monkeypatch.setitem(
        sys.modules, 'akshare',
        SimpleNamespace(stock_zh_a_st_em=lambda: frame))
    assert StStatusService._fetch_current_st_codes() == ['600000.SH', '000001.SZ']

    empty = _FakeFrame({'其它': []})
    monkeypatch.setitem(
        sys.modules, 'akshare',
        SimpleNamespace(stock_zh_a_st_em=lambda: empty))
    with pytest.raises(ValueError, match='缺少代码列'):
        StStatusService._fetch_current_st_codes()


def test_session_property_degrades_when_db_manager_fails():
    class _BrokenManager:
        def get_session(self):
            raise RuntimeError('数据库离线')

    assert StStatusService(db_manager=_BrokenManager()).session is None
    assert StStatusService().session is None


def test_refresh_current_without_session_reports_unavailable(monkeypatch):
    monkeypatch.setattr(
        StStatusService, '_fetch_current_st_codes',
        staticmethod(lambda: ['600000.SH']))
    stats = StStatusService().refresh_current(as_of=date(2024, 1, 2))
    assert stats['ok'] is False
    assert stats['error'] == '数据库不可用'
    assert stats['st_count'] == 1


def test_refresh_current_keeps_table_when_source_unavailable(service, monkeypatch):
    def _boom() -> list[str]:
        raise RuntimeError('限流')

    monkeypatch.setattr(
        StStatusService, '_fetch_current_st_codes', staticmethod(_boom))
    stats = service.refresh_current(as_of=date(2024, 1, 2))
    assert stats['ok'] is False and '限流' in stats['error']


def test_apply_current_st_rows_rolls_back_on_error():
    class _BrokenSession:
        rolled = False

        def query(self, *args, **kwargs):
            raise RuntimeError('db down')

        def rollback(self) -> None:
            self.rolled = True

    session = _BrokenSession()
    ok, opened, closed, error = StStatusService()._apply_current_st_rows(
        session, ['600000.SH'], date(2024, 1, 1), date(2024, 1, 2))
    assert (ok, opened, closed) == (False, 0, 0)
    assert error == 'db down'
    assert session.rolled is True


def test_get_status_intervals_degrades_and_handles_empty(service):
    class _BrokenSession:
        def query(self, *args, **kwargs):
            raise RuntimeError('query failed')

    broken = StStatusService(session=_BrokenSession())
    assert broken.get_status_intervals(['600000.SH']) == {}
    assert service.get_status_intervals([]) == {}


def test_get_status_intervals_filters_single_sided_ranges(service, monkeypatch):
    monkeypatch.setattr(
        StStatusService, '_fetch_current_st_codes',
        staticmethod(lambda: ['600000.SH']))
    service.refresh_current(
        as_of=date(2024, 6, 1), coverage_start=date(2024, 1, 1))

    assert '600000.SH' in service.get_status_intervals(
        ['600000.SH'], start_date=date(2024, 5, 1))
    assert '600000.SH' in service.get_status_intervals(
        ['600000.SH'], end_date=date(2024, 5, 1))
    assert service.get_status_intervals(
        ['600000.SH'], end_date=date(2023, 12, 31)) == {}
