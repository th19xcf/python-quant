"""``src/core`` 用例层关键路径测试（补审计 A4 的低覆盖缺口）。

覆盖选股用例的参数解析 / 股票池解析 / 推荐器透传，以及因子分析用例的
参数校验与透传；重型分析与取数依赖用 fake 替换，保持 hermetic。
"""

from __future__ import annotations

import importlib
from datetime import date, timedelta

import polars as pl
import pytest

# 直接取模块而不是包 __init__ 里同名函数（包导出 `screen_stocks` / `analyze_factors` 函数）
analyze_mod = importlib.import_module('src.usecases.analyze_factors')
screen_mod = importlib.import_module('src.usecases.screen_stocks')


class _FakeEntityIndex:
    def is_superseded(self, code: str) -> bool:
        return False


class _FakeDataManager:
    def get_stock_basic(self) -> pl.DataFrame:
        return pl.DataFrame({
            'ts_code': ['600000.SH', '000001.SZ', '000300.SH', '510300.SH'],
            'name': ['浦发', '平安', '沪深300', '300ETF'],
            'industry': ['银行', '银行', '指数', '基金'],
        })


def test_months_before_clamps_month_end():
    assert screen_mod._months_before(date(2024, 3, 31), 1) == date(2024, 2, 29)
    assert screen_mod._months_before(date(2024, 1, 15), 1) == date(2023, 12, 15)


def test_period_range_falls_back_to_twelve_months():
    anchor = date(2024, 6, 30)
    assert screen_mod._period_range('不存在的周期', anchor) == (date(2023, 6, 30), anchor)
    assert screen_mod._period_range('3个月', anchor) == (date(2024, 3, 30), anchor)


def test_coerce_date_accepts_date_and_iso_string_and_rejects_bad():
    assert screen_mod._coerce_date(None) is None
    assert screen_mod._coerce_date(date(2024, 1, 2)) == date(2024, 1, 2)
    assert screen_mod._coerce_date('2024-01-02') == date(2024, 1, 2)
    assert screen_mod._coerce_date('not-a-date') is None


def test_resolve_universe_filters_index_and_fund(monkeypatch):
    monkeypatch.setattr(screen_mod, 'load_entity_index', lambda *a, **k: _FakeEntityIndex())
    monkeypatch.setattr(screen_mod, '_hard_filter_universe', lambda as_of, codes: list(codes))
    codes, basic = screen_mod._resolve_universe(_FakeDataManager(), top_n=2, stock_codes=None)
    assert codes == ['000001.SZ', '600000.SH']
    assert basic.height == 4


def test_resolve_universe_uses_explicit_codes_without_truncation(monkeypatch):
    monkeypatch.setattr(screen_mod, 'load_entity_index', lambda *a, **k: _FakeEntityIndex())
    codes, _ = screen_mod._resolve_universe(
        _FakeDataManager(), top_n=1, stock_codes=['600000.SH', '', '600000.SH', '000001.SZ'])
    assert codes == ['600000.SH', '000001.SZ']


def test_screen_stocks_without_data_returns_empty():
    assert screen_mod.screen_stocks(stocks_data=None, data_manager=None) == []


def test_screen_stocks_passes_panel_to_recommender(monkeypatch):
    captured: dict = {}

    class _FakeRecommender:
        def recommend_stocks(self, **kwargs):
            captured.update(kwargs)
            return [{'score': 1.0}]

    monkeypatch.setattr(screen_mod, 'StockRecommender', _FakeRecommender)
    panel = pl.DataFrame({'ts_code': ['600000.SH'], 'close': [10.0]})
    out = screen_mod.screen_stocks(stocks_data=panel, top_n=3, algorithm='动量策略')
    assert out == [{'score': 1.0}]
    assert captured['top_n'] == 3
    assert captured['algorithm'] == '动量策略'
    assert captured['stocks_data'] is panel


def test_analyze_factors_validates_required_args():
    with pytest.raises(ValueError):
        analyze_mod.analyze_factors('', '2024-01-01', '2024-02-01', ['MACD'], '因子有效性检验')
    with pytest.raises(ValueError):
        analyze_mod.analyze_factors('600000.SH', '2024-01-01', '2024-02-01', [], '因子有效性检验')


def test_analyze_factors_passes_arguments(monkeypatch):
    captured: dict = {}

    class _FakeAnalyzer:
        def run_analysis(self, **kwargs):
            captured.update(kwargs)
            return {'ok': True}

    monkeypatch.setattr(analyze_mod, 'FactorAnalyzer', _FakeAnalyzer)
    out = analyze_mod.analyze_factors(
        '600000.SH', '2024-01-01', '2024-02-01', ['MACD', 'RSI'], '因子相关性分析',
        window=30, kdj_window=9)
    assert out == {'ok': True}
    assert captured['window'] == 30
    assert captured['kdj_window'] == 9
    assert captured['factors'] == ['MACD', 'RSI']


def test_tradability_single_source_is_risk_layer():
    """可交易性只保留 src.risk.tradability 一个真源，core 不再承载兼容壳。"""
    import importlib.util

    from src.risk import tradability as impl

    assert hasattr(impl, 'TradabilityFilter')
    assert importlib.util.find_spec('src.core.tradability') is None


class _NamedBasicManager:
    def get_stock_basic(self) -> pl.DataFrame:
        return pl.DataFrame({
            'ts_code': ['000001.SZ', '000002.SZ', '000004.SZ', '600000.SH'],
            'name': ['平安银行', '*ST某某', '某某退', '浦发银行'],
            'industry': ['银行'] * 4,
        })


def test_resolve_universe_drops_st_and_delisting_names(monkeypatch):
    monkeypatch.setattr(screen_mod, 'load_entity_index', lambda *a, **k: _FakeEntityIndex())
    monkeypatch.setattr(screen_mod, '_hard_filter_universe', lambda as_of, codes: list(codes))
    codes, _ = screen_mod._resolve_universe(
        _NamedBasicManager(), top_n=1, stock_codes=None, as_of=date(2024, 1, 2))
    assert codes == ['000001.SZ', '600000.SH']


def test_resolve_universe_returns_empty_when_hard_filter_empties_pool(monkeypatch):
    monkeypatch.setattr(screen_mod, 'load_entity_index', lambda *a, **k: _FakeEntityIndex())
    monkeypatch.setattr(screen_mod, '_hard_filter_universe', lambda as_of, codes: [])
    codes, _ = screen_mod._resolve_universe(
        _FakeDataManager(), top_n=2, stock_codes=None, as_of=date(2024, 1, 2))
    assert codes == []


def test_resolve_universe_falls_back_when_hard_filter_unavailable(monkeypatch):
    monkeypatch.setattr(screen_mod, 'load_entity_index', lambda *a, **k: _FakeEntityIndex())

    def _boom(as_of, codes):
        raise RuntimeError('local store unavailable')

    monkeypatch.setattr(screen_mod, '_hard_filter_universe', _boom)
    codes, _ = screen_mod._resolve_universe(
        _FakeDataManager(), top_n=2, stock_codes=None, as_of=date(2024, 1, 2))
    assert codes == ['000001.SZ', '600000.SH']


def _panel(close: float, amount: float, rows: int = 20) -> pl.DataFrame:
    return pl.DataFrame({
        'date': [date(2024, 1, 1) + timedelta(days=i) for i in range(rows)],
        'close': [close] * rows,
        'amount': [amount] * rows,
    })


def _volume_panel(close: float, volume: float, rows: int = 20) -> pl.DataFrame:
    return pl.DataFrame({
        'date': [date(2024, 1, 1) + timedelta(days=i) for i in range(rows)],
        'close': [close] * rows,
        'volume': [volume] * rows,
    })


def test_passes_panel_constraints_price_amount_and_volume_fallback():
    assert screen_mod._passes_panel_constraints(_panel(10.0, 2e7))
    assert not screen_mod._passes_panel_constraints(_panel(1.0, 2e7))
    assert not screen_mod._passes_panel_constraints(_panel(10.0, 1e6))
    # 缺 amount 时按 volume（手）× close × 100 折算成交额
    assert screen_mod._passes_panel_constraints(_volume_panel(10.0, 2e4))
    assert not screen_mod._passes_panel_constraints(_volume_panel(10.0, 1e2))


class _PanelManager:
    def __init__(self, frames):
        self._frames = frames
        self.config = None
        self.db_manager = None

    def get_stock_basic(self) -> pl.DataFrame:
        return pl.DataFrame({
            'ts_code': list(self._frames),
            'name': ['甲', '乙', '丙'],
            'industry': ['银行'] * 3,
        })

    def get_stock_batch(self, codes, start, end, frequency='1d', adjustment_type='hfq'):
        return {code: self._frames[code] for code in codes if code in self._frames}


def test_fetch_panel_applies_price_and_liquidity_constraints(monkeypatch):
    monkeypatch.setattr(screen_mod, 'load_entity_index', lambda *a, **k: _FakeEntityIndex())
    monkeypatch.setattr(screen_mod, '_hard_filter_universe', lambda as_of, codes: list(codes))
    frames = {
        '600000.SH': _panel(10.0, 2e7),
        '600001.SH': _panel(1.0, 2e7),
        '600002.SH': _panel(10.0, 1e6),
    }
    out = screen_mod._fetch_panel(top_n=3, period='12个月', as_of=date(2024, 6, 30),
                                  data_manager=_PanelManager(frames))
    assert out is not None
    assert out['stock_code'].unique().to_list() == ['600000.SH']


def test_fetch_panel_returns_none_when_all_filtered(monkeypatch):
    monkeypatch.setattr(screen_mod, 'load_entity_index', lambda *a, **k: _FakeEntityIndex())
    monkeypatch.setattr(screen_mod, '_hard_filter_universe', lambda as_of, codes: list(codes))
    frames = {
        '600000.SH': _panel(1.0, 2e7),
        '600001.SH': _panel(10.0, 1e6),
        '600002.SH': _panel(10.0, 1e6),
    }
    out = screen_mod._fetch_panel(top_n=3, period='12个月', as_of=date(2024, 6, 30),
                                  data_manager=_PanelManager(frames))
    assert out is None
