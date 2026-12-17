"""A3：质量链（洁净集 / 代码迁移）默认离线，不主动连远程 MySQL。"""

from __future__ import annotations

from types import SimpleNamespace

import polars as pl

from src.data.quality import clean_set, code_migration
from src.data.quality.offline import remote_quality_db_enabled


def test_remote_quality_db_defaults_off():
    assert remote_quality_db_enabled(SimpleNamespace(data=SimpleNamespace())) is False
    enabled = SimpleNamespace(data=SimpleNamespace(remote_database_fallback=True))
    assert remote_quality_db_enabled(enabled) is True


def test_skip_mysql_overrides_explicit_enable(monkeypatch):
    monkeypatch.setattr('src.data.quality.offline.skip_mysql_enabled', lambda: True)
    enabled = SimpleNamespace(data=SimpleNamespace(remote_database_fallback=True))
    assert remote_quality_db_enabled(enabled) is False


def test_clean_set_etf_codes_does_not_connect_by_default(monkeypatch, tmp_path):
    monkeypatch.setattr(clean_set, 'FUND_BASIC_SNAPSHOT', tmp_path / 'missing.parquet')
    monkeypatch.setattr(clean_set, '_read_fund_etf_cache', lambda path=None: None)
    monkeypatch.setattr('src.data.quality.offline.skip_mysql_enabled', lambda: False)
    monkeypatch.setattr(clean_set, 'remote_quality_db_enabled', lambda config=None: False)

    def _boom():
        raise AssertionError('默认离线不得建立远程 MySQL 连接')

    monkeypatch.setattr(clean_set, '_fund_etf_codes_from_db', _boom)
    assert clean_set._load_fund_etf_codes() is None


def test_code_migration_stock_basic_does_not_connect_by_default(monkeypatch, tmp_path):
    monkeypatch.setattr('src.data.quality.offline.skip_mysql_enabled', lambda: False)
    monkeypatch.setattr(
        code_migration, 'remote_quality_db_enabled', lambda config=None: False)

    out = code_migration.load_stock_basic(tmp_path)
    assert isinstance(out, pl.DataFrame)
    assert out.is_empty()
    assert 'ts_code' in out.columns
