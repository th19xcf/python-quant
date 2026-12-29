"""基准日收益加载：不可读或样本有损时不得静默降级（TODO-0093）。"""

from datetime import date

import polars as pl
import pytest

from src.backtest.runner import pipeline


def _point(monkeypatch, path):
    monkeypatch.setattr(pipeline, 'BENCHMARK_DAILY_FILE', path)


def test_missing_file_returns_none(tmp_path, monkeypatch):
    """文件不存在＝未配置基准，仍由 _require_benchmark_returns 按开关判错。"""
    _point(monkeypatch, tmp_path / 'benchmark_daily.parquet')
    assert pipeline._load_benchmark_returns() is None


def test_unreadable_file_raises(tmp_path, monkeypatch):
    bad = tmp_path / 'benchmark_daily.parquet'
    bad.write_bytes(b'not a parquet')
    _point(monkeypatch, bad)
    with pytest.raises(pipeline.SpecError, match='基准日行情不可读'):
        pipeline._load_benchmark_returns()


def test_unusable_day_raises_instead_of_dropping(tmp_path, monkeypatch):
    """价格缺失/非正的交易日不得被静默跳过（会缩小 TE 样本）。"""
    path = tmp_path / 'benchmark_daily.parquet'
    pl.DataFrame({
        'trade_date': [date(2024, 1, 2), date(2024, 1, 3), date(2024, 1, 4)],
        'close': [100.0, 0.0, 101.0],
    }).write_parquet(path)
    _point(monkeypatch, path)
    with pytest.raises(pipeline.SpecError, match='不可用交易日'):
        pipeline._load_benchmark_returns()


def test_clean_file_keeps_same_numbers(tmp_path, monkeypatch):
    """正常输入逐值不变（回归）。"""
    path = tmp_path / 'benchmark_daily.parquet'
    pl.DataFrame({
        'trade_date': [date(2024, 1, 2), date(2024, 1, 3)],
        'close': [100.0, 110.0],
    }).write_parquet(path)
    _point(monkeypatch, path)
    assert pipeline._load_benchmark_returns() == {date(2024, 1, 3): pytest.approx(0.1)}
