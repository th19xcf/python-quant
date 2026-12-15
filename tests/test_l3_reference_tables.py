"""L3 面板参考表取数层回归测试。

锁定两件事：

- ``src/data/local_store/reference_tables.py`` 的路径解析、缺文件语义与列裁剪；
- ``tools/l3_ep_panel.py`` / ``tools/l3_ivol_panel.py`` 必须经该入口取数，
  不得回到各自直读 parquet（另见 ``test_l3_frozen_sample.py`` 的直读守卫）。
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl
import pytest

from src.data.local_store import reference_tables as rt
from tools import l3_ep_panel as ep
from tools import l3_ivol_panel as ivol

INDUSTRY_COLUMNS = ['ts_code', 'industry_l1', 'in_date', 'out_date']


def _write_industry(root) -> None:
    path = rt.industry_pit_sw_path(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ'],
        'industry_l1': ['银行'],
        'in_date': [date(2010, 1, 1)],
        'out_date': [date(2020, 1, 1)],
        'extra': [1],
    }).write_parquet(path)


def test_reference_paths_use_store_root(tmp_path):
    assert rt.industry_pit_sw_path(tmp_path) == (
        tmp_path / 'meta' / 'industry_pit' / 'industry_pit_sw.parquet')
    assert rt.index_daily_path('000001.SH', tmp_path) == (
        tmp_path / 'quotes' / 'index' / 'sh' / '000001.SH.parquet')


def test_read_industry_pit_sw_missing_returns_none(tmp_path):
    assert rt.read_industry_pit_sw(tmp_path) is None


def test_read_industry_pit_sw_selects_columns(tmp_path):
    _write_industry(tmp_path)
    frame = rt.read_industry_pit_sw(tmp_path, columns=INDUSTRY_COLUMNS)
    assert frame is not None
    assert frame.columns == INDUSTRY_COLUMNS
    assert frame.height == 1


def test_read_index_daily_missing_returns_none(tmp_path):
    assert rt.read_index_daily(root=tmp_path) is None


def test_ep_panel_industry_uses_reference_tables(monkeypatch, tmp_path):
    seen: list[tuple[object, tuple[str, ...]]] = []

    def fake(root=None, columns=None):
        seen.append((root, tuple(columns or ())))
        return pl.DataFrame({
            'ts_code': ['000001.SZ'],
            'industry_l1': ['银行'],
            'in_date': [date(2010, 1, 1)],
            'out_date': [date(2020, 1, 1)],
        })

    monkeypatch.setattr(rt, 'read_industry_pit_sw', fake)
    ep._load_industry_cached.cache_clear()
    try:
        frame = ep.load_industry(tmp_path)
    finally:
        ep._load_industry_cached.cache_clear()
    assert seen == [(str(tmp_path), tuple(INDUSTRY_COLUMNS))]
    assert frame.columns == list(ep.INDUSTRY_COLUMNS)
    assert frame[ep.INDUSTRY_FIELD].to_list() == ['银行']


def test_ep_panel_missing_industry_reports_path(tmp_path):
    ep._load_industry_cached.cache_clear()
    try:
        with pytest.raises(ep.EpPanelError, match='行业 PIT 区间表缺失'):
            ep.load_industry(tmp_path)
    finally:
        ep._load_industry_cached.cache_clear()


def test_ivol_panel_market_uses_reference_tables(monkeypatch, tmp_path):
    seen: list[tuple[object, object, tuple[str, ...]]] = []

    def fake(code=rt.DEFAULT_MARKET_CODE, root=None, columns=None):
        seen.append((code, root, tuple(columns or ())))
        return pl.DataFrame({
            'date': [date(2020, 1, 2)],
            'close': [3000.0],
            'pre_close': [2990.0],
        })

    monkeypatch.setattr(rt, 'read_index_daily', fake)
    ivol._load_market_cached.cache_clear()
    try:
        frame = ivol.load_market_returns(tmp_path)
    finally:
        ivol._load_market_cached.cache_clear()
    assert seen == [(ivol.MARKET_CODE, str(tmp_path), tuple(ivol.MARKET_COLUMNS))]
    assert frame.columns == ['date', ivol.MARKET_RETURN_FIELD]
    assert frame[ivol.MARKET_RETURN_FIELD][0] == pytest.approx(3000.0 / 2990.0 - 1)


def test_ivol_panel_missing_market_reports_path(tmp_path):
    ivol._load_market_cached.cache_clear()
    try:
        with pytest.raises(ivol.IvolPanelError, match='上证指数日线缺失'):
            ivol.load_market_returns(tmp_path)
    finally:
        ivol._load_market_cached.cache_clear()


def test_panel_tools_are_wired_to_reference_tables():
    for module in (ep, ivol):
        text = Path(module.__file__).read_text(encoding='utf-8')
        assert 'reference_tables' in text, f'{module.__name__} 未走取数层'
        assert 'read_parquet' not in text, f'{module.__name__} 又出现直读'
