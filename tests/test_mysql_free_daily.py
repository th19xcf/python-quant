#!/usr/bin/env python3

"""日更脱库：基础表本地优先、index_basic 本地同步与 --skip-mysql 开关。"""

from __future__ import annotations

import json
from datetime import date, datetime
from types import SimpleNamespace

import polars as pl

import tools.build_universe_exclusions as bue
from src.data.services import local_first_basic as lfb

BASIC_SCHEMA = {'ts_code': pl.String}
INDEX_SCHEMA = {
    'id': pl.Int64, 'ts_code': pl.String, 'name': pl.String, 'market': pl.String,
    'publisher': pl.String, 'index_type': pl.String, 'category': pl.String,
    'base_date': pl.Date, 'base_point': pl.Null, 'list_date': pl.Date,
    'weight_rule': pl.String, 'desc': pl.String,
    'created_at': pl.Datetime('us'), 'updated_at': pl.Datetime('us'),
}


class _LogSpy:
    def __init__(self) -> None:
        self.warnings: list[str] = []

    def warning(self, message: str, *args, **_kwargs) -> None:
        self.warnings.append(message.format(*args) if args else message)

    def info(self, *_args, **_kwargs) -> None:
        pass


def _write_basics(root, *, stock=('600000.SH',), index=('000001.SH',),
                  fund=('510300.SH',), skip: tuple[str, ...] = ()) -> None:
    meta = root / 'meta'
    meta.mkdir(parents=True, exist_ok=True)
    for asset_class, codes in {'stock': stock, 'index': index, 'fund': fund}.items():
        if asset_class in skip:
            continue
        pl.DataFrame(
            [{'ts_code': code} for code in codes], schema=BASIC_SCHEMA,
        ).write_parquet(meta / f'{asset_class}_basic.parquet')


def _write_index_basic(root, rows: list[dict]) -> None:
    meta = root / 'meta'
    meta.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows, schema=INDEX_SCHEMA).write_parquet(meta / 'index_basic.parquet')


def _index_row(code: str, name: str | None = '上证指数') -> dict:
    return {
        'id': 1, 'ts_code': code, 'name': name, 'market': code.split('.')[-1],
        'publisher': '上交所', 'index_type': '综合指数', 'category': '宽基',
        'base_date': date(1990, 12, 19), 'base_point': None,
        'list_date': date(1991, 7, 15), 'weight_rule': '市值加权',
        'desc': f'本地描述({code})', 'created_at': datetime(2026, 1, 1),
        'updated_at': datetime(2026, 1, 1),
    }


def _config(root) -> SimpleNamespace:
    return SimpleNamespace(data=SimpleNamespace(tdx_data_path=str(root / 'tdx')))


class _FakeTdx:
    codes: list[str] = []

    def __init__(self, config, db_manager):
        assert db_manager is None, '本地同步不得注入数据库管理器'

    def get_index_list(self):
        return list(self.codes)


def _patch_tdx(monkeypatch, codes: list[str]) -> None:
    class _Tdx(_FakeTdx):
        pass

    _Tdx.codes = codes
    monkeypatch.setattr('src.data.tdx_handler.TdxHandler', _Tdx)


# ----------------------------------------------------------------------
# build_universe_exclusions：本地优先
# ----------------------------------------------------------------------
def test_basic_tables_local_hit_never_touches_mysql(tmp_path, monkeypatch):
    _write_basics(tmp_path, stock=('600000.SH',), index=('000001.SH',),
                  fund=('510300.SH',))

    def _boom(*_args, **_kwargs):
        raise AssertionError('本地基础表已齐全，不应回退 MySQL')

    monkeypatch.setattr(bue, 'DatabaseManager', _boom)
    monkeypatch.setattr(bue, '_load_basic_tables_from_db', _boom)

    got = bue._load_basic_tables(tmp_path)

    assert got == {'stock': ['600000.SH'], 'index': ['000001.SH'],
                   'fund': ['510300.SH']}


def test_basic_tables_fallback_warns_when_local_missing(tmp_path, monkeypatch):
    _write_basics(tmp_path, skip=('index',))
    spy = _LogSpy()
    monkeypatch.setattr(bue, 'logger', spy)
    monkeypatch.setattr(
        bue, '_load_basic_tables_from_db',
        lambda: {'stock': ['600000.SH'], 'index': ['000300.SH'], 'fund': ['510300.SH']})

    got = bue._load_basic_tables(tmp_path)

    assert got['index'] == ['000300.SH']
    assert any('回退 MySQL' in item for item in spy.warnings)


def test_basic_tables_skip_mysql_never_falls_back(tmp_path, monkeypatch):
    _write_basics(tmp_path, skip=('index',))
    spy = _LogSpy()
    monkeypatch.setattr(bue, 'logger', spy)

    def _boom(*_args, **_kwargs):
        raise AssertionError('--skip-mysql 下不得连接 MySQL')

    monkeypatch.setattr(bue, 'DatabaseManager', _boom)
    monkeypatch.setattr(bue, '_load_basic_tables_from_db', _boom)

    got = bue._load_basic_tables(tmp_path, allow_mysql=False)

    assert got['index'] == []
    assert any('skip-mysql' in item for item in spy.warnings)


def test_skip_mysql_env_switch(monkeypatch):
    monkeypatch.setenv('QUANT_SKIP_MYSQL', '1')
    assert bue._env_skip_mysql() is True
    monkeypatch.delenv('QUANT_SKIP_MYSQL')
    assert bue._env_skip_mysql() is False


# ----------------------------------------------------------------------
# index_basic 本地同步
# ----------------------------------------------------------------------
def test_index_local_sync_no_new_codes_skips_external_source(tmp_path, monkeypatch):
    _write_index_basic(tmp_path, [_index_row('000001.SH')])
    _patch_tdx(monkeypatch, ['000001.SH'])

    def _boom(_config):
        raise AssertionError('没有新增代码时不应访问外部名称源')

    monkeypatch.setattr('src.data.services.sync_index._collect_external_index_name_map', _boom)

    result = lfb.sync_index_basic_local(_config(tmp_path), store_root=tmp_path, write=True)

    assert result['changed'] is False
    assert result['appended'] == 0
    manifest = json.loads(
        (tmp_path / 'meta' / 'index_basic.manifest.json').read_text(encoding='utf-8'))
    assert manifest['last_check']['mode'] == 'local_tdx_no_diff'
    assert manifest['last_checked_at'][:10] == date.today().isoformat()


def test_index_local_sync_appends_new_tdx_code(tmp_path, monkeypatch):
    _write_index_basic(tmp_path, [_index_row('000001.SH')])
    _patch_tdx(monkeypatch, ['000001.SH', '000300.SH'])
    monkeypatch.setattr(
        'src.data.services.sync_index._collect_external_index_name_map',
        lambda _config: {'000300.SH': {
            'name': '沪深300', 'list_date': date(2005, 4, 8), 'base_date': None}})

    result = lfb.sync_index_basic_local(_config(tmp_path), store_root=tmp_path, write=True)

    assert result['appended'] == 1
    frame = pl.read_parquet(tmp_path / 'meta' / 'index_basic.parquet')
    assert frame.height == 2
    row = frame.filter(pl.col('ts_code') == '000300.SH').to_dicts()[0]
    assert row['name'] == '沪深300'
    assert row['market'] == 'SH'
    assert row['publisher'] == '上交所'
    assert row['index_type'] == '综合指数'
    assert row['category'] == '宽基'
    assert row['list_date'] == date(2005, 4, 8)
    assert row['base_point'] is None
    manifest = json.loads(
        (tmp_path / 'meta' / 'index_basic.manifest.json').read_text(encoding='utf-8'))
    assert manifest['last_check']['mode'] == 'local_tdx_appended'
    assert (tmp_path / '_backup').is_dir()


def test_index_local_sync_skips_new_code_without_name(tmp_path, monkeypatch):
    _write_index_basic(tmp_path, [_index_row('000001.SH')])
    _patch_tdx(monkeypatch, ['000001.SH', '000300.SH'])
    spy = _LogSpy()
    monkeypatch.setattr(lfb, 'logger', spy)
    monkeypatch.setattr(
        'src.data.services.sync_index._collect_external_index_name_map', lambda _config: {})

    result = lfb.sync_index_basic_local(_config(tmp_path), store_root=tmp_path, write=True)

    assert result['changed'] is False
    assert result['skipped_no_name'] == 1
    assert pl.read_parquet(tmp_path / 'meta' / 'index_basic.parquet').height == 1
    assert any('无法补名' in item for item in spy.warnings)


# ----------------------------------------------------------------------
# src.main --update-index 默认本地、不建数据库连接
# ----------------------------------------------------------------------
def test_update_index_defaults_to_local_path(monkeypatch):
    import src.main as main_module

    calls: list[bool] = []
    monkeypatch.setattr(
        'src.data.services.local_first_basic.sync_index_basic_local',
        lambda _config, write=True: calls.append(write) or {
            'changed': False, 'appended': 0, 'skipped_no_name': 0})
    monkeypatch.setattr(main_module, 'DatabaseManager', lambda *_a, **_k: (_ for _ in ()).throw(
        AssertionError('默认本地模式不得创建数据库连接')))
    args = SimpleNamespace(skip_mysql=False, write_mysql=False, dry_run=True)

    assert main_module._handle_update_index_arg(SimpleNamespace(), args) is True
    assert calls == [False]


def test_update_index_skip_mysql_overrides_write_mysql(monkeypatch):
    import src.main as main_module

    calls: list[bool] = []
    monkeypatch.setattr(
        'src.data.services.local_first_basic.sync_index_basic_local',
        lambda _config, write=True: calls.append(write) or {
            'changed': False, 'appended': 0, 'skipped_no_name': 0})
    monkeypatch.setattr(main_module, 'DatabaseManager', lambda *_a, **_k: (_ for _ in ()).throw(
        AssertionError('--skip-mysql 必须压过 --write-mysql')))
    args = SimpleNamespace(skip_mysql=True, write_mysql=True, dry_run=False)

    assert main_module._handle_update_index_arg(SimpleNamespace(), args) is True
    assert calls == [True]
