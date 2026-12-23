"""风格归因 `--run-dir` 的持仓契约：缺文件 / 缺列必须显式报错，不得出空表。

约定来源：``src/backtest/runner/records.py::_write_positions`` 落盘
``positions.parquet``（date / code / weight / shares / close_raw），本用例锁住
读取侧对前三列的强校验，防止历史 run 缺件时静默降级成「无组合分解」还返回 0。
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from src.quant.analysis.attribution_local import (
    POSITION_REQUIRED_COLUMNS,
    require_positions,
)
from tools.style_attribution import main


def _run_dir(tmp_path: Path) -> Path:
    run_dir = tmp_path / 'run_contract'
    run_dir.mkdir()
    return run_dir


def test_missing_positions_file_names_file_and_columns(tmp_path: Path) -> None:
    run_dir = _run_dir(tmp_path)
    with pytest.raises(FileNotFoundError) as excinfo:
        require_positions(run_dir)
    message = str(excinfo.value)
    assert 'positions.parquet' in message
    for column in POSITION_REQUIRED_COLUMNS:
        assert column in message


def test_missing_weight_column_names_column(tmp_path: Path) -> None:
    run_dir = _run_dir(tmp_path)
    pl.DataFrame({'date': ['2024-01-02'], 'code': ['000001.SZ']}).write_parquet(
        run_dir / 'positions.parquet')
    with pytest.raises(ValueError) as excinfo:
        require_positions(run_dir)
    message = str(excinfo.value)
    assert 'positions.parquet' in message
    assert 'weight' in message


def test_all_null_weights_rejected(tmp_path: Path) -> None:
    run_dir = _run_dir(tmp_path)
    pl.DataFrame(
        {'date': ['2024-01-02'], 'code': ['000001.SZ'], 'weight': [None]},
        schema={'date': pl.Utf8, 'code': pl.Utf8, 'weight': pl.Float64},
    ).write_parquet(run_dir / 'positions.parquet')
    with pytest.raises(ValueError):
        require_positions(run_dir)


def test_cli_fails_without_writing_empty_factor_table(tmp_path: Path) -> None:
    run_dir = _run_dir(tmp_path)
    out_dir = tmp_path / 'out'
    code = main(['--run-dir', str(run_dir), '--start', '2024-01-02',
                 '--end', '2024-12-31', '--out-dir', str(out_dir)])
    assert code != 0
    assert not (out_dir / 'factor_returns_summary.csv').exists()
