"""L3 因子面板桥接测试：冻结公式、窗口/停牌/缺字段三类边界与流水线接线。"""

from __future__ import annotations

from datetime import date, timedelta

import polars as pl
import pytest

from tools import l3_factor_panel as panel
from tools import l3_pipeline as pipeline

FLOAT_SHARE = 1_000_000_000
VOLUME = 1_000_000


def _days(count: int, start: str = "2020-01-01") -> list[date]:
    day = date.fromisoformat(start)
    out: list[date] = []
    while len(out) < count:
        if day.weekday() < 5:
            out.append(day)
        day += timedelta(days=1)
    return out


def _frame(volumes: list[float], shares: int = FLOAT_SHARE) -> pl.DataFrame:
    return pl.DataFrame({
        "date": _days(len(volumes)),
        "volume": [float(value) for value in volumes],
        "float_share": [shares] * len(volumes),
    })


def test_turnover_20_matches_frozen_formula():
    frame = panel.add_turnover_20(_frame([VOLUME] * 25), "000001.SZ")
    values = frame[panel.FACTOR_FIELD].to_list()
    expected = VOLUME * panel.VOLUME_TO_SHARES / FLOAT_SHARE
    assert values[:19] == [None] * 19
    assert all(value == pytest.approx(expected) for value in values[19:])


def test_window_shorter_than_min_periods_is_null():
    frame = panel.add_turnover_20(_frame([VOLUME] * 19), "000001.SZ")
    assert frame[panel.FACTOR_FIELD].null_count() == 19


def test_suspended_rows_count_as_zero_turnover():
    frame = panel.add_turnover_20(_frame([VOLUME] * 16 + [0.0] * 5), "000001.SZ")
    daily = VOLUME * panel.VOLUME_TO_SHARES / FLOAT_SHARE
    # 第 21 行（index 20）窗口为 index 1..20：15 个正常日 + 5 个停牌 0 换手。
    assert frame[panel.FACTOR_FIELD][20] == pytest.approx(daily * 15 / 20)


@pytest.mark.parametrize("drop", ["volume", "float_share"])
def test_missing_required_field_raises(drop):
    frame = _frame([VOLUME] * 25).drop(drop)
    with pytest.raises(panel.FactorPanelError, match="缺因子输入列"):
        panel.add_turnover_20(frame, "000001.SZ")


def test_attach_float_share_forward_fills_by_effective_date():
    frame = pl.DataFrame({
        "date": [date(2020, 1, 2), date(2020, 1, 3), date(2020, 1, 8)],
        "volume": [VOLUME] * 3,
    })
    shares = pl.DataFrame({
        "ts_code": ["000001.SZ"] * 2,
        "effective_date": [date(2020, 1, 1), date(2020, 1, 8)],
        "float_share": [100, 200],
    })
    aligned = panel.attach_float_share({"000001.SZ": frame}, shares)
    assert aligned["000001.SZ"]["float_share"].to_list() == [100, 100, 200]


def test_attach_float_share_without_effective_date_raises():
    frame = pl.DataFrame({
        "date": [date(2019, 12, 31), date(2020, 1, 2)],
        "volume": [VOLUME] * 2,
    })
    shares = pl.DataFrame({
        "ts_code": ["000001.SZ"],
        "effective_date": [date(2020, 1, 1)],
        "float_share": [100],
    })
    with pytest.raises(panel.FactorPanelError, match="as-of 后仍有"):
        panel.attach_float_share({"000001.SZ": frame}, shares)


def test_pipeline_provider_injects_float_share(monkeypatch):
    shares = pl.DataFrame({
        "ts_code": ["000001.SZ"],
        "effective_date": [date(2020, 1, 1)],
        "float_share": [FLOAT_SHARE],
    })
    monkeypatch.setattr(panel, "load_float_share", lambda *a, **k: shares)
    frame = _frame([VOLUME] * 25).drop("float_share")
    base = lambda *args: {"000001.SZ": frame}  # noqa: E731
    provider = pipeline._factor_provider(base)
    frames, degradation = provider(
        ["000001.SZ"], "2020-01-01", "2020-12-31", "1d", "qfq", "2020-12-31")
    assert degradation == []
    assert "float_share" in frames["000001.SZ"].columns
    assert frames["000001.SZ"]["float_share"].null_count() == 0


def test_needs_factor_reads_input_fields():
    factor_spec = {"signal_definition": {
        "input_fields": ["amount", "close", "float_share", "volume"]}}
    assert panel.needs_factor(factor_spec) is True
    assert panel.needs_factor(
        {"signal_definition": {"input_fields": ["close", "volume"]}}) is False
    assert panel.needs_factor({}) is False
