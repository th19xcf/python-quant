"""数据读取入口收敛与缺数据可判定性回归（P0-2）。

固定四类缺数据场景：缺文件、文件损坏、空文件、批量全缺。目标是「失败或强告警」，
不允许静默返回空表后被回测当成正常空区间跑完。
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest
from loguru import logger

from src.data.data_cache import global_data_cache
from src.data.local_store import reset_local_stores
from src.data.local_store.expectation import MissingLocalDataError
from src.data.managers.data_fetcher import DataFetcher
from src.utils.exceptions import DataSourceException

CODE = '600000.SH'


def _config(store_root: Path) -> SimpleNamespace:
    return SimpleNamespace(data=SimpleNamespace(
        local_store_enabled=True,
        local_store_path=str(store_root),
        remote_database_fallback=False,
        tdx_data_path='',
        allow_remote_sources=False,
        max_workers=2,
        retry_max_retries=1,
        retry_delay=0.1,
        retry_backoff_factor=1.0,
        retry_max_delay=1.0,
    ))


def _write_meta(root: Path, *, rows: int = 2) -> None:
    """写覆盖度与上市信息：声明该标的在区间内理应存在。"""
    meta = root / 'meta'
    meta.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': [CODE],
        'data_type': ['stock'],
        'rows': [rows],
        'start': [date(2024, 1, 2)],
        'end': [date(2024, 1, 3)],
    }).write_parquet(meta / 'daily_index.parquet')
    pl.DataFrame({
        'ts_code': [CODE],
        'list_date': [date(2000, 1, 1)],
        'delist_date': [None],
    }, schema={'ts_code': pl.Utf8, 'list_date': pl.Date,
               'delist_date': pl.Date}).write_parquet(meta / 'stock_basic.parquet')


def _write_unbuilt_names(root: Path) -> None:
    """只写名录（无上市日期）且不写覆盖度：请求区间属于「尚未构建」，预期为空。"""
    meta = root / 'meta'
    meta.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': [CODE],
        'list_date': [None],
        'delist_date': [None],
    }, schema={'ts_code': pl.Utf8, 'list_date': pl.Date,
               'delist_date': pl.Date}).write_parquet(meta / 'stock_basic.parquet')


def _quote_path(root: Path) -> Path:
    return root / 'quotes' / 'stock' / 'sh' / f'{CODE}.parquet'


@pytest.fixture(autouse=True)
def _reset_stores():
    reset_local_stores()
    global_data_cache.clear()
    yield
    reset_local_stores()
    global_data_cache.clear()


def _capture_logs():
    records: list = []
    handler_id = logger.add(lambda message: records.append(message.record), level='DEBUG')
    return records, handler_id


def _fetcher(root: Path) -> DataFetcher:
    return DataFetcher(_config(root), db_manager=None)


def test_missing_file_that_should_exist_raises(tmp_path):
    """上市期内且 daily_index 声明有覆盖：文件缺失必须是故障，不是空区间。"""
    _write_meta(tmp_path)

    with pytest.raises(MissingLocalDataError, match='本地行情文件缺失'):
        _fetcher(tmp_path).get_stock_data(CODE, '2024-01-02', '2024-01-03')


def test_corrupt_quote_file_raises_read_failure(tmp_path):
    """文件在但内容损坏：读取失败必须上抛，不得当成无数据。"""
    _write_meta(tmp_path)
    path = _quote_path(tmp_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b'not a parquet file')

    with pytest.raises(pl.exceptions.PolarsError):
        _fetcher(tmp_path).get_stock_data(CODE, '2024-01-02', '2024-01-03')


def test_empty_quote_file_is_observable_not_silent(tmp_path):
    """空文件：先留「区间内无行情」告警，再因无兜底源显式失败。"""
    _write_meta(tmp_path)
    path = _quote_path(tmp_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(schema={
        'date': pl.Date, 'open': pl.Float64, 'high': pl.Float64,
        'low': pl.Float64, 'close': pl.Float64, 'volume': pl.Int64,
        'amount': pl.Float64,
    }).write_parquet(path)

    records, handler_id = _capture_logs()
    try:
        with pytest.raises(DataSourceException):
            _fetcher(tmp_path).get_stock_data(CODE, '2024-01-02', '2024-01-03')
    finally:
        logger.remove(handler_id)

    assert any('区间内无行情行' in record['message'] for record in records)


def test_batch_all_missing_warns_with_count(tmp_path):
    """批量全缺时保留逐只分级日志，并汇总一条带数量的强告警。"""
    _write_unbuilt_names(tmp_path)

    records, handler_id = _capture_logs()
    try:
        out = _fetcher(tmp_path).get_stock_batch(
            [CODE], '2024-01-02', '2024-01-03', '1d', 'hfq')
    finally:
        logger.remove(handler_id)

    assert out == {}
    assert any('只标的无可用行情' in record['message'] for record in records)


def test_run_backtest_rejects_empty_single_stock_frame():
    """回测用例层不得把空行情当正常输入：直接失败，不产出平净值结论。"""
    from src.usecases.run_backtest import run_backtest

    with pytest.raises(ValueError, match='回测行情为空'):
        run_backtest(
            ts_code=CODE,
            start_date='2024-01-02',
            end_date='2024-01-31',
            data=pl.DataFrame(),
            oos_ratio=0,
            enable_default_risk=False,
        )


def test_business_code_does_not_import_async_probe():
    """AsyncDataManager 仅探测适配；业务模块不得直接引用（只有装配处例外）。"""
    src = Path(__file__).resolve().parents[1] / 'src'
    allowed = {
        src / 'data' / 'async_data_manager.py',
        src / 'data' / 'data_manager.py',
    }
    offenders = [
        str(path.relative_to(src))
        for path in src.rglob('*.py')
        if path not in allowed and 'async_data_manager' in path.read_text(encoding='utf-8')
    ]
    assert offenders == []
