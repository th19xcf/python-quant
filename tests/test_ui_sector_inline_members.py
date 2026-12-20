"""板块页上下分栏成分股：展开/折叠/替换与下方双击进技术分析（离屏 Qt）。"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import pytest

pytest.importorskip('PySide6.QtWidgets')

import polars as pl

from src.ui.sector.assembly import SectorPanel, load_sector_members

_TODAY = date.today()
_DATES = [_TODAY - timedelta(days=offset) for offset in range(4, -1, -1)]


def _write_store(root: Path, codes: dict[str, tuple[str, float, float]]) -> None:
    """名录 + 估值 + 日线；``codes`` 为 ``code -> (名称, 涨跌幅, 成交额)``。"""
    from src.data.local_store.store import market_of

    if not codes:
        return
    (root / 'meta' / 'financials').mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': list(codes),
        'name': [value[0] for value in codes.values()],
        'delist_date': [None] * len(codes),
    }).write_parquet(root / 'meta' / 'stock_basic.parquet')
    pl.DataFrame({
        'ts_code': list(codes),
        'trade_date': [_TODAY] * len(codes),
        'total_mv': [2e5] * len(codes),
        'circ_mv': [1e5] * len(codes),
    }).write_parquet(root / 'meta' / 'financials' / 'valuation_daily.parquet')
    for code, (_name, pct, amount) in codes.items():
        target = root / 'quotes' / 'stock' / market_of(code)
        target.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({
            'date': _DATES,
            'ts_code': [code] * len(_DATES),
            'open': [10.0] * len(_DATES),
            'high': [10.5] * len(_DATES),
            'low': [9.5] * len(_DATES),
            'close': [10.0] * len(_DATES),
            'pre_close': [10.0] * len(_DATES),
            'volume': [1e5] * len(_DATES),
            'amount': [amount] * len(_DATES),
            'pct_chg': [pct] * len(_DATES),
            'change': [0.0] * len(_DATES),
            'qfq_factor': [1.0] * len(_DATES),
            'hfq_factor': [1.0] * len(_DATES),
        }).write_parquet(target / f'{code}.parquet')


def _sector_panel() -> SectorPanel:
    empty = ('—',) * 8
    return SectorPanel(
        headers=('序号', '概念名', '成分家数', '涨跌幅%', '成交额(亿)', '换手率%',
                 '总市值(亿)', '涨/跌家数', '领涨股', '20日涨跌幅%'),
        rows=(
            ('甲', '2') + empty,
            ('乙', '1') + empty,
        ),
        row_keys=('concept:甲', 'concept:乙'),
        member_index={'concept:甲': ('000001.SZ', '600000.SH'),
                      'concept:乙': ('600519.SH',)},
    )


def _page(tmp_path):
    from src.ui.sector.concept_page import ConceptSectorPage

    page = ConceptSectorPage(store_root=tmp_path)
    page.render_panel(_sector_panel())
    return page


class _FakeActionManager:
    def __init__(self, host) -> None:
        self.host = host
        self.calls: list[tuple[str, str]] = []
        self.contexts: list[tuple[tuple[str, str], ...]] = []

    def _load_stock_chart(self, ts_code: str, stock_name: str, nav_context=None) -> None:
        self.calls.append((ts_code, stock_name))
        self.contexts.append(tuple(nav_context or ()))
        self.host.current_stock_code = ts_code

    def on_technical_analysis(self) -> None:
        self.host.tab_widget.setCurrentIndex(1)


def _fake_host(qapp):
    from PySide6.QtWidgets import QTabWidget, QWidget

    class _Host:
        def __init__(self) -> None:
            self.tab_widget = QTabWidget()
            self.tab_widget.addTab(QWidget(), '行情')
            self.tab_widget.addTab(QWidget(), '技术分析')
            self.tab_widget.setCurrentIndex(0)
            self.current_stock_code = ''
            self.action_manager = _FakeActionManager(self)

    return _Host()


def test_double_click_expands_inline_members_without_dialog(qapp, tmp_path):
    from PySide6.QtWidgets import QDialog

    _write_store(tmp_path, {'000001.SZ': ('平安银行', 2.0, 1e8),
                            '600000.SH': ('浦发银行', -1.0, 2e8)})
    page = _page(tmp_path)
    assert page.members_pane.isHidden() is True

    panel = page.open_members(0)

    assert panel is not None and len(panel.rows) == 2
    assert page.members_pane.isHidden() is False
    assert page.members_table.rowCount() == 2
    assert page.members_table.item(0, 0).text() == '000001.SZ'
    # 不再产生独立弹窗
    assert page.findChildren(QDialog) == []
    assert not hasattr(page, '_members_dialog')


def test_collapse_returns_to_single_pane(qapp, tmp_path):
    _write_store(tmp_path, {'000001.SZ': ('平安银行', 2.0, 1e8),
                            '600000.SH': ('浦发银行', -1.0, 2e8)})
    page = _page(tmp_path)
    page.open_members(0)

    page.collapse_members()

    assert page.members_pane.isHidden() is True
    assert page.table.isHidden() is False


def test_opening_another_sector_replaces_members(qapp, tmp_path):
    _write_store(tmp_path, {'000001.SZ': ('平安银行', 2.0, 1e8),
                            '600000.SH': ('浦发银行', -1.0, 2e8),
                            '600519.SH': ('贵州茅台', 1.0, 3e8)})
    page = _page(tmp_path)

    page.open_members(0)
    assert page.members_table.rowCount() == 2

    page.open_members(1)

    assert page.members_table.rowCount() == 1
    assert page.members_table.item(0, 0).text() == '600519.SH'
    assert '乙' in page.members_title.text()


def test_member_double_click_opens_technical_analysis_with_context(qapp, tmp_path):
    _write_store(tmp_path, {'000001.SZ': ('平安银行', 2.0, 1e8),
                            '600000.SH': ('浦发银行', -1.0, 2e8)})
    page = _page(tmp_path)
    host = _fake_host(qapp)
    page._host = host
    page.open_members(0)

    page.members_table.cellDoubleClicked.emit(0, 0)

    code = page.members_table.item(0, 0).text()
    assert host.action_manager.calls == [(code, page.members_table.item(0, 1).text())]
    # 导航上下文为下方成分表顺序，弹窗删除后能力不丢
    assert host.action_manager.contexts[0] == page.member_nav_members()
    assert [item[0] for item in host.action_manager.contexts[0]] == [
        '000001.SZ', '600000.SH']
    assert host.tab_widget.tabText(host.tab_widget.currentIndex()) == '技术分析'
    assert page.members_pane.isHidden() is False


def test_missing_quotes_show_requires_data_hint(qapp, tmp_path):
    _write_store(tmp_path, {})
    page = _page(tmp_path)

    panel = page.open_members(0)

    assert panel is not None and panel.requires_data
    assert page.members_table.rowCount() == 2
    assert page.members_table.item(0, 2).text() == '—'
    assert page.members_hint.isHidden() is False
    assert 'requires_data' in page.members_hint.text()


def test_member_panel_reports_requires_data_when_quotes_missing(tmp_path):
    _write_store(tmp_path, {})
    panel = load_sector_members(['000001.SZ'], store_root=tmp_path)

    assert panel.requires_data
    assert panel.rows and panel.rows[0][2] == '—'
