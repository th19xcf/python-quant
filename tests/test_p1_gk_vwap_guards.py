"""P1 补修回归：GK 波动率负根号与 signal_sweep 零成交量 vwap。

两处都只用合成数据，不读 data/、不联网：
- ``src/alpha/factors/volatility.py``：O/H/L/C 不自洽时 GK 根号内为负，
  旧实现 ``sqrt`` 直接产 NaN，现按明确缺失（null）处理；
- ``tools/signal_sweep.py``：窗口成交量为 0 时 ``amount_sum / 0`` 产 inf，
  现与 ``factor_lib.data.add_vwap`` 同判据，返回 NaN（缺失）。
"""

from __future__ import annotations

import importlib.util
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl

from src.alpha.factors.volatility import VolatilityFactors

_REPO_ROOT = Path(__file__).resolve().parents[1]


def _gk_frame(n_days: int = 70) -> pl.DataFrame:
    """正常波动序列，第 30 根为 high==low 但 close>open 的脏 bar。"""
    rows: list[dict[str, object]] = []
    start = date(2024, 1, 2)
    for index in range(n_days):
        close = 10.0 + 0.02 * (index % 5)
        open_ = close * 0.999
        high = max(open_, close) * 1.01
        low = min(open_, close) * 0.99
        if index == 30:
            open_, high, low, close = 10.0, 10.0, 10.0, 10.5
        rows.append({
            'date': start + timedelta(days=index),
            'ts_code': '600000.SH',
            'open': open_, 'high': high, 'low': low, 'close': close,
            'volume': 10_000.0,
        })
    return pl.DataFrame(rows)


def test_gk_volatility_never_returns_nan_on_negative_radicand() -> None:
    """负根号 bar 记缺失，GK 列不得出现 NaN/inf。"""
    out = VolatilityFactors(_gk_frame()).calculate(fill_missing=False)

    for column in ('gk_volatility_20', 'gk_volatility_60'):
        series = out[column]
        assert series.is_nan().sum() == 0
        assert series.is_infinite().sum() == 0
    # 正常 bar 的窗口仍需算出值，不能把整列都变成缺失
    assert out['gk_volatility_20'].drop_nulls().len() > 0


def _load_signal_sweep(monkeypatch, tmp_path: Path):
    """在临时目录下导入 legacy 脚本：桩掉模块级 parquet 读取与输出建目录。"""
    monkeypatch.chdir(tmp_path)
    real_read_parquet = pl.read_parquet

    def _fake_read_parquet(path, *args, **kwargs):  # noqa: ANN001
        name = str(path)
        if '000300.SH' in name:
            return pl.DataFrame({'date': [date(2024, 1, 2)], 'close': [3000.0]})
        if 'st_intervals' in name:
            return pl.DataFrame({'ts_code': [], 'start_date': [], 'end_date': []})
        return pl.DataFrame({'ts_code': [], 'list_date': []})

    monkeypatch.setattr(pl, 'read_parquet', _fake_read_parquet)
    try:
        spec = importlib.util.spec_from_file_location(
            'signal_sweep_under_test', _REPO_ROOT / 'tools' / 'signal_sweep.py')
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)  # type: ignore[union-attr]
    finally:
        monkeypatch.setattr(pl, 'read_parquet', real_read_parquet)
    return module


def test_signal_sweep_vwap_is_missing_when_volume_zero(monkeypatch, tmp_path) -> None:
    """amount>0 但成交量合计为 0：vwap 记缺失，vwap_dev 不得出现 inf。"""
    module = _load_signal_sweep(monkeypatch, tmp_path)

    close = [10.0] * 25
    amount = [1.0e6] * 25
    volume = [0.0] * 25
    vwap = module.rolling_vwap(amount, volume)
    dev = (pd.Series(close) / vwap - 1) * 100

    assert vwap.isna().all()
    assert not np.isinf(vwap.to_numpy(dtype=float)).any()
    assert not np.isinf(dev.to_numpy(dtype=float)).any()


def test_signal_sweep_vwap_keeps_finite_for_traded_windows(monkeypatch, tmp_path) -> None:
    """有成交量的窗口逐值不变：1e6 元 / (1000 手 × 100 × 20 日) = 10 元。"""
    module = _load_signal_sweep(monkeypatch, tmp_path)

    vwap = module.rolling_vwap([1.0e6] * 25, [1000.0] * 25)

    # 前 19 行窗口不足（min_periods=window）属正常缺失，之后应全为有限值
    assert np.isfinite(vwap.to_numpy(dtype=float)[19:]).all()
    assert vwap.iloc[-1] == 10.0
