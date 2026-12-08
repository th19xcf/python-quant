"""桌面端三处 MySQL 硬依赖「本地优先、库为回退」的验收用例。

覆盖：
1. 名录查询（get_stock_basic / list_stock_ts_codes / get_stock_name /
   list_stock_records）本地命中时不连库；
2. 本地名录缺失时回退 MySQL 并留 warning；
3. 选股最新交易日优先取本地 daily_index，本地缺失再查库；
4. 回测启动在 remote_database_fallback=false 时不建库连接。
"""

import datetime as dt
import importlib
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest
from loguru import logger

from src.data.data_manager import DataManager
from src.usecases.screen_stocks import _latest_trade_date

rb = importlib.import_module('src.usecases.run_backtest')


def _config(store_root: Path, enabled: bool = True) -> SimpleNamespace:
    return SimpleNamespace(data=SimpleNamespace(
        local_store_enabled=enabled,
        local_store_path=str(store_root),
        tdx_data_path=str(store_root / 'tdx'),
    ))


def _write_stock_basic(root: Path) -> None:
    meta = root / 'meta'
    meta.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': ['600000.SH', '000001.SZ', '430047.BJ'],
        'name': ['浦发银行', '平安银行', '诺思兰德'],
        'board': ['沪市主板', '深市主板', '北交所'],
    }).write_parquet(meta / 'stock_basic.parquet')


def _write_industry(root: Path) -> None:
    path = root / 'meta' / 'industry'
    path.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'code': ['600000.SH', '000001.SZ'],
        'industry_l1': ['TDX 金融', 'TDX 金融'],
        'industry_l2': ['银行', '银行'],
        'as_of': [dt.date(2026, 11, 3)] * 2,
    }).write_parquet(path / 'industry_history.parquet')


def _write_daily_index(root: Path) -> None:
    meta = root / 'meta'
    meta.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': ['600000.SH', '000001.SZ'],
        'data_type': ['stock', 'stock'],
        'end': [dt.date(2026, 12, 4), dt.date(2026, 12, 8)],
    }).write_parquet(meta / 'daily_index.parquet')


class _ExplodingDB:
    """任何访问都说明误连了数据库。"""

    def get_session(self, *args, **kwargs):
        raise AssertionError('本地命中时不应访问数据库')


class _Row:
    def __init__(self, ts_code, symbol, name, market, industry):
        self.ts_code = ts_code
        self.symbol = symbol
        self.name = name
        self.market = market
        self.industry = industry


class _Query:
    def __init__(self, rows):
        self._rows = rows

    def all(self):
        return self._rows

    def filter(self, *args, **kwargs):
        return self

    def first(self):
        return self._rows[0] if self._rows else None


class _Session:
    def __init__(self, rows):
        self._rows = rows

    def query(self, *args, **kwargs):
        return _Query(self._rows)


class _FakeDB:
    def __init__(self, rows):
        self.rows = rows

    def get_session(self, *args, **kwargs):
        return _Session(self.rows)

    def _cleanup_session(self):
        return None


def _manager(config, db):
    instance = DataManager.__new__(DataManager)
    instance.config = config
    instance.db_manager = db
    instance.async_data_manager = None
    return instance


@pytest.fixture
def local_store(tmp_path):
    _write_stock_basic(tmp_path)
    _write_industry(tmp_path)
    _write_daily_index(tmp_path)
    return tmp_path


def _capture_warnings():
    messages: list[str] = []
    handler_id = logger.add(lambda m: messages.append(m.record['message']),
                            level='WARNING')
    return messages, handler_id


def test_name_queries_hit_local_without_db(local_store):
    manager = _manager(_config(local_store), _ExplodingDB())

    basic = manager.get_stock_basic()
    assert basic.columns == ['ts_code', 'name']
    assert basic.height == 3
    assert manager.get_stock_basic('sh')['ts_code'].to_list() == ['600000.SH']
    assert manager.get_stock_basic('bj')['ts_code'].to_list() == ['430047.BJ']
    assert manager.list_stock_ts_codes() == [
        '600000.SH', '000001.SZ', '430047.BJ']
    assert manager.get_stock_name('000001.SZ') == '平安银行'
    assert manager.get_stock_name('') is None
    assert manager.get_stock_name('999999.SZ') is None

    records = manager.list_stock_records()
    assert records[0] == {
        'ts_code': '600000.SH', 'symbol': '600000', 'name': '浦发银行',
        'market': '主板', 'industry': '银行',
    }
    assert records[2]['market'] == '北交所'
    assert records[2]['industry'] == ''


def test_name_queries_fall_back_to_db_with_warning(tmp_path):
    config = _config(tmp_path)
    db = _FakeDB([_Row('600000.SH', '600000', '浦发银行', '主板', '银行')])
    manager = _manager(config, db)

    messages, handler_id = _capture_warnings()
    try:
        basic = manager.get_stock_basic()
        codes = manager.list_stock_ts_codes()
        name = manager.get_stock_name('600000.SH')
        records = manager.list_stock_records()
    finally:
        logger.remove(handler_id)

    assert basic.to_dicts() == [{'ts_code': '600000.SH', 'name': '浦发银行'}]
    assert codes == ['600000.SH']
    assert name == '浦发银行'
    assert records == [{'ts_code': '600000.SH', 'symbol': '600000',
                        'name': '浦发银行', 'market': '主板',
                        'industry': '银行'}]
    assert any('本地股票名录缺失' in message for message in messages)


def test_latest_trade_date_prefers_local_index(local_store):
    assert _latest_trade_date(None, _config(local_store)) == dt.date(2026, 12, 8)


def test_latest_trade_date_falls_back_when_local_missing(tmp_path):
    messages, handler_id = _capture_warnings()
    try:
        result = _latest_trade_date(None, _config(tmp_path))
    finally:
        logger.remove(handler_id)

    assert result == dt.date.today()
    assert any('本地行情索引缺失' in message for message in messages)


def test_shared_fetcher_skips_db_when_fallback_disabled(monkeypatch):
    import src.database.db_manager as db_module

    monkeypatch.setenv('DATA__REMOTE_DATABASE_FALLBACK', 'false')
    monkeypatch.setattr(rb, '_shared_fetcher', None)
    monkeypatch.setattr(rb, '_shared_db_manager', None)

    def _explode(*args, **kwargs):
        raise AssertionError('remote_database_fallback=false 不应建库连接')

    monkeypatch.setattr(db_module, 'DatabaseManager', _explode)
    try:
        fetcher, db = rb._get_shared_data_fetcher()
    finally:
        rb.close_shared_data_fetcher()

    assert fetcher is not None
    assert db is None


def test_run_backtest_starts_without_db(monkeypatch):
    """显式传入 data 时全程不取共享取数资源，回测可正常启动。"""

    def _explode():
        raise AssertionError('回测启动不应连接数据库')

    monkeypatch.setattr(rb, '_get_shared_data_fetcher', _explode)

    from src.backtest.strategies.base_strategy import BaseStrategy

    class _Noop(BaseStrategy):
        def __init__(self):
            super().__init__('noop')

        def generate_signal(self, row, index):
            return 'hold'

    dates = [dt.date(2024, 1, 1) + dt.timedelta(days=i) for i in range(40)]
    close = [10.0 + i * 0.05 for i in range(40)]
    frame = pl.DataFrame({
        'date': dates,
        'open': [c * 0.99 for c in close],
        'high': [c * 1.01 for c in close],
        'low': [c * 0.98 for c in close],
        'close': close,
        'volume': [1_000_000] * 40,
    })

    result = rb.run_backtest(
        data={'600000.SH': frame}, strategies={'600000.SH': _Noop()},
        oos_ratio=0, enable_default_risk=False,
    )
    assert result['final_equity'] == pytest.approx(1_000_000.0)
