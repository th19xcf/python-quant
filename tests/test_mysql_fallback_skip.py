#!/usr/bin/env python3

"""本地快照缺失时的 MySQL 兜底：脱库开关、短超时与失败降级。"""

from __future__ import annotations

from types import SimpleNamespace

import polars as pl
import sqlalchemy

import src.database.db_manager as db_manager_module
from src.data import risk_flags
from src.data.quality import clean_set, code_migration
from src.database.db_manager import DatabaseManager
from src.utils.config import DatabaseSettings


class _LogSpy:
    def __init__(self) -> None:
        self.warnings: list[str] = []

    def warning(self, message: str, *args, **_kwargs) -> None:
        self.warnings.append(message.format(*args) if args else message)

    def info(self, *_args, **_kwargs) -> None:
        pass


def _write_stock_basic(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            'ts_code': [r[0] for r in rows],
            'name': [r[1] for r in rows],
            'list_date': [r[2] for r in rows],
            'delist_date': [r[3] for r in rows],
            'status': [r[4] for r in rows],
        },
        schema={
            'ts_code': pl.Utf8, 'name': pl.Utf8,
            'list_date': pl.Date, 'delist_date': pl.Date,
            'status': pl.Utf8,
        },
    ).write_parquet(path)


def _boom_db(*_args, **_kwargs):
    raise AssertionError('本地快照可用时不得创建数据库连接')


# ----------------------------------------------------------------------
# DatabaseManager：建连短超时可选，默认实参不变
# ----------------------------------------------------------------------
def test_database_manager_passes_connect_timeout(monkeypatch):
    captured: dict = {}

    def fake_create_engine(_url, **kwargs):
        captured.update(kwargs)
        return sqlalchemy.create_engine('sqlite://')

    monkeypatch.setattr(db_manager_module, 'create_engine', fake_create_engine)
    manager = DatabaseManager(
        SimpleNamespace(database=DatabaseSettings()), connect_timeout=5)
    manager.connect()
    try:
        assert captured['connect_args'] == {'connect_timeout': 5}
    finally:
        manager.disconnect()


# ----------------------------------------------------------------------
# clean_set：fund_basic.parquet 优先
# ----------------------------------------------------------------------
def test_clean_set_local_snapshot_never_touches_mysql(tmp_path, monkeypatch):
    snapshot = tmp_path / 'fund_basic.parquet'
    pl.DataFrame(
        {'ts_code': ['510300.SH', '159915.SZ'],
         'fund_type': ['ETF', 'ETF']},
        schema={'ts_code': pl.Utf8, 'fund_type': pl.Utf8},
    ).write_parquet(snapshot)
    monkeypatch.setattr(clean_set, 'FUND_BASIC_SNAPSHOT', snapshot)
    monkeypatch.setattr(clean_set, '_fund_etf_codes_from_db', _boom_db)

    assert clean_set._load_fund_etf_codes() == {'510300.SH', '159915.SZ'}


def test_clean_set_skip_mysql_never_connects_and_warns(tmp_path, monkeypatch):
    monkeypatch.setenv('QUANT_SKIP_MYSQL', '1')
    monkeypatch.setattr(
        clean_set, 'FUND_BASIC_SNAPSHOT', tmp_path / 'fund_basic.parquet')
    monkeypatch.setattr(
        clean_set, 'FUND_ETF_CODES_CACHE', tmp_path / 'fund_etf_codes.txt')
    spy = _LogSpy()
    monkeypatch.setattr(clean_set, 'logger', spy)
    monkeypatch.setattr(clean_set, '_fund_etf_codes_from_db', _boom_db)

    assert clean_set._load_fund_etf_codes() is None
    assert any('QUANT_SKIP_MYSQL' in item and 'fund_basic.parquet' in item
               for item in spy.warnings)


def test_clean_set_db_error_degrades_to_warning(tmp_path, monkeypatch):
    monkeypatch.delenv('QUANT_SKIP_MYSQL', raising=False)
    monkeypatch.setattr(
        clean_set, 'FUND_BASIC_SNAPSHOT', tmp_path / 'fund_basic.parquet')
    monkeypatch.setattr(
        clean_set, 'FUND_ETF_CODES_CACHE', tmp_path / 'fund_etf_codes.txt')
    spy = _LogSpy()
    monkeypatch.setattr(clean_set, 'logger', spy)

    def _raise():
        raise RuntimeError('3306 unreachable')

    monkeypatch.setattr(clean_set, '_fund_etf_codes_from_db', _raise)

    assert clean_set._load_fund_etf_codes() is None
    assert any('fund_basic 不可用' in item for item in spy.warnings)


# ----------------------------------------------------------------------
# risk_flags：stock_basic.parquet 优先
# ----------------------------------------------------------------------
def test_risk_flags_local_snapshot_never_touches_mysql(tmp_path, monkeypatch):
    _write_stock_basic(
        tmp_path / 'meta' / 'stock_basic.parquet',
        [('600000.SH', '浦发银行', None, None, 'L')],
    )
    monkeypatch.setattr(
        'src.database.db_manager.DatabaseManager', _boom_db)

    got = risk_flags._db_basic(tmp_path)
    assert got == {'600000.SH': ('浦发银行', 'L')}


def test_risk_flags_skip_mysql_never_connects_and_warns(tmp_path, monkeypatch):
    monkeypatch.setenv('QUANT_SKIP_MYSQL', '1')
    spy = _LogSpy()
    monkeypatch.setattr(risk_flags, 'logger', spy)
    monkeypatch.setattr(
        'src.database.db_manager.DatabaseManager', _boom_db)

    assert risk_flags._db_basic(tmp_path) == {}
    assert any('QUANT_SKIP_MYSQL' in item and 'stock_basic.parquet' in item
               for item in spy.warnings)


def test_risk_flags_db_error_degrades_to_warning(tmp_path, monkeypatch):
    monkeypatch.delenv('QUANT_SKIP_MYSQL', raising=False)
    spy = _LogSpy()
    monkeypatch.setattr(risk_flags, 'logger', spy)

    def _raise(*_args, **_kwargs):
        raise RuntimeError('3306 unreachable')

    monkeypatch.setattr(
        'src.database.db_manager.DatabaseManager', _raise)

    assert risk_flags._db_basic(tmp_path) == {}
    assert any('stock_basic 不可用' in item for item in spy.warnings)


# ----------------------------------------------------------------------
# code_migration：stock_basic.parquet 优先
# ----------------------------------------------------------------------
def test_code_migration_local_snapshot_never_touches_mysql(tmp_path, monkeypatch):
    _write_stock_basic(
        tmp_path / 'meta' / 'stock_basic.parquet',
        [('600000.SH', '浦发银行', None, None, 'L')],
    )
    monkeypatch.setattr(
        'src.database.db_manager.DatabaseManager', _boom_db)

    frame = code_migration.load_stock_basic(tmp_path)
    assert frame.height == 1
    assert frame['ts_code'].to_list() == ['600000.SH']


def test_code_migration_skip_mysql_never_connects_and_warns(tmp_path, monkeypatch):
    monkeypatch.setenv('QUANT_SKIP_MYSQL', '1')
    spy = _LogSpy()
    monkeypatch.setattr(code_migration, 'logger', spy)
    monkeypatch.setattr(
        'src.database.db_manager.DatabaseManager', _boom_db)

    frame = code_migration.load_stock_basic(tmp_path)
    assert frame.height == 0
    assert frame.columns == [
        'ts_code', 'name', 'list_date', 'delist_date', 'status']
    assert any('QUANT_SKIP_MYSQL' in item and 'stock_basic.parquet' in item
               for item in spy.warnings)


def test_code_migration_db_error_degrades_to_warning(tmp_path, monkeypatch):
    monkeypatch.delenv('QUANT_SKIP_MYSQL', raising=False)
    spy = _LogSpy()
    monkeypatch.setattr(code_migration, 'logger', spy)

    def _raise(*_args, **_kwargs):
        raise RuntimeError('3306 unreachable')

    monkeypatch.setattr(
        'src.database.db_manager.DatabaseManager', _raise)

    frame = code_migration.load_stock_basic(tmp_path)
    assert frame.height == 0
    assert any('按无数据处理' in item for item in spy.warnings)
