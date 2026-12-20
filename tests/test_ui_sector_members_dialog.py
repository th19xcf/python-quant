"""板块页双击成分股行情弹窗：打开、行数与代码一致、缺数据提示与关闭（离屏）。"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import pytest

pytest.importorskip('PySide6.QtWidgets')

import polars as pl

from src.ui.sector.assembly import (
    MEMBER_HEADERS,
    SectorMembersPanel,
    SectorPanel,
    load_concept_panel,
    load_sector_members,
)
from src.ui.sector.concept_page import ConceptSectorPage

_TODAY = date.today()
_DATES = [_TODAY - timedelta(days=offset) for offset in range(4, -1, -1)]


def _write_stock_quotes(root: Path, specs: dict[str, tuple[float, float, float]]) -> None:
    """个股行情夹具：``ts_code -> (close, pct_chg, amount)``，各 5 根日线。"""
    from src.data.local_store.store import market_of

    for code, (close, pct_chg, amount) in specs.items():
        target = root / 'quotes' / 'stock' / market_of(code)
        target.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({
            'date': _DATES,
            'ts_code': [code] * len(_DATES),
            'open': [close] * len(_DATES),
            'high': [close] * len(_DATES),
            'low': [close] * len(_DATES),
            'close': [close] * len(_DATES),
            'pre_close': [close] * len(_DATES),
            'volume': [123_456.0] * len(_DATES),
            'amount': [amount] * len(_DATES),
            'pct_chg': [pct_chg] * len(_DATES),
            'change': [0.0] * len(_DATES),
            'qfq_factor': [1.0] * len(_DATES),
            'hfq_factor': [1.0] * len(_DATES),
        }).write_parquet(target / f'{code}.parquet')


def _write_store(root: Path, *, with_quotes: bool = True) -> None:
    """概念成分 + 名录 + （可选）个股行情 + 换手率 + 估值 的最小列存夹具。"""
    (root / 'meta' / 'financials').mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000002.SZ', '600000.SH'],
        'name': ['平安银行', '万科A', '浦发银行'],
        'delist_date': [None, None, None],
    }).write_parquet(root / 'meta' / 'stock_basic.parquet')
    pl.DataFrame({
        'sector_type': ['concept'] * 3,
        'sector_id': ['concept:甲', 'concept:甲', 'concept:乙'],
        'sector_name': ['甲', '甲', '乙'],
        'ts_code': ['000001.SZ', '000002.SZ', '600000.SH'],
        'in_date': [date(2026, 1, 1)] * 3,
        'out_date': [None] * 3,
    }).write_parquet(root / 'meta' / 'concept_members.parquet')
    (root / 'factors').mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000002.SZ', '600000.SH'],
        'trade_date': [_TODAY] * 3,
        'turn': [1.23, 0.5, None],
    }).write_parquet(root / 'factors' / 'stock_turnover.parquet')
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000002.SZ', '600000.SH'],
        'trade_date': [_TODAY] * 3,
        'total_mv': [5e6, 3e6, None],
    }).write_parquet(root / 'meta' / 'financials' / 'valuation_daily.parquet')
    if with_quotes:
        _write_stock_quotes(root, {
            '000001.SZ': (10.5, 2.5, 5e8),
            '000002.SZ': (8.0, -1.2, 2e8),
            '600000.SH': (20.0, 0.0, 1e8),
        })


def _row_of(page: ConceptSectorPage, name: str) -> int:
    for index, row in enumerate(page._panel.rows):
        if row[0] == name:
            return index
    raise AssertionError(f'板块行不存在: {name}')


# ------------------------------------------------------------------ 装配层
def test_member_panel_formats_quote_turnover_and_market_cap(tmp_path):
    _write_store(tmp_path)

    panel = load_sector_members(['000001.SZ', '600000.SH'], store_root=tmp_path)

    assert panel.headers == MEMBER_HEADERS
    assert panel.requires_data == ()
    assert panel.missing_quotes == 0
    rows = {row[0]: row for row in panel.rows}
    assert rows['000001.SZ'] == (
        '000001.SZ', '平安银行', '10.50', '2.50%', '12.35', '5.00', '1.23%', '500.00')
    # 换手率/总市值缺值只留空，不填 0
    assert rows['600000.SH'][6] == '—'
    assert rows['600000.SH'][7] == '—'
    assert panel.as_of == str(_TODAY)


def test_member_panel_reports_requires_data_when_quotes_missing(tmp_path):
    _write_store(tmp_path, with_quotes=False)

    panel = load_sector_members(['000001.SZ'], store_root=tmp_path)

    assert panel.missing_quotes == 1
    assert panel.rows[0][2] == '—' and panel.rows[0][3] == '—'
    assert 'quotes/stock/**/*.parquet' in panel.requires_data
    assert any('缺个股行情' in note for note in panel.notes)


# ------------------------------------------------------------- 页面双击交互
def test_double_click_opens_dialog_with_matching_member_codes(qapp, tmp_path):
    _write_store(tmp_path)
    page = ConceptSectorPage(store_root=tmp_path)
    page.render_panel(load_concept_panel(tmp_path))
    row = _row_of(page, '甲')
    expected = page._panel.member_index[page._panel.row_keys[row]]

    page.table.cellDoubleClicked.emit(row, 1)

    dialog = page._members_dialog
    assert dialog is not None
    assert dialog.isHidden() is False
    assert dialog.table.rowCount() == len(expected) == int(page._panel.rows[row][1])
    assert {dialog.table.item(index, 0).text()
            for index in range(dialog.table.rowCount())} == set(expected)
    assert '共 2 只成分' in dialog.status_label.text()
    assert '未复权' in dialog.notes_label.text()


def test_double_click_ignores_out_of_range_row(qapp, tmp_path, monkeypatch):
    _write_store(tmp_path)
    page = ConceptSectorPage(store_root=tmp_path)
    page.render_panel(load_concept_panel(tmp_path))
    messages: list[tuple] = []
    monkeypatch.setattr('src.ui.sector.base.QMessageBox.information',
                        lambda *args, **kwargs: messages.append(args))

    assert page.open_members(99) is None
    assert page._members_dialog is None
    assert messages == []


def test_double_click_on_sector_without_members_shows_message(qapp, monkeypatch):
    panel = SectorPanel(
        headers=('概念名', '成分家数'), rows=(('空板块', '0'),),
        row_keys=('concept:空板块',), member_index={})
    page = ConceptSectorPage()
    page.render_panel(panel)
    messages: list[tuple] = []
    monkeypatch.setattr('src.ui.sector.base.QMessageBox.information',
                        lambda _parent, title, text: messages.append((title, text)))

    page.table.cellDoubleClicked.emit(0, 1)

    assert page._members_dialog is None
    assert messages and '空板块' in messages[0][0]
    assert '无有效成分' in messages[0][1]


def test_missing_quotes_dialog_shows_requires_data_hint(qapp, tmp_path):
    _write_store(tmp_path, with_quotes=False)
    page = ConceptSectorPage(store_root=tmp_path)
    panel = SectorPanel(
        headers=('概念名', '成分家数'), rows=(('甲', '2'),),
        row_keys=('concept:甲',),
        member_index={'concept:甲': ('000001.SZ', '000002.SZ')})
    page.render_panel(panel)

    dialog = page.open_members(0)

    assert dialog is not None
    assert dialog.table.rowCount() == 2
    assert all(dialog.table.item(row, 2).text() == '—' for row in range(2))
    assert dialog.hint_label.isHidden() is False
    assert 'requires_data' in dialog.hint_label.text()
    assert 'quotes/stock' in dialog.hint_label.text()


def test_dialog_closes_and_reopens_single_instance(qapp, tmp_path):
    _write_store(tmp_path)
    page = ConceptSectorPage(store_root=tmp_path)
    page.render_panel(load_concept_panel(tmp_path))
    row = _row_of(page, '甲')

    first = page.open_members(row)
    first.close_button.click()
    assert first.isHidden() is True

    second = page.open_members(row)
    assert second is not first
    assert second.isHidden() is False


def test_empty_member_panel_renders_hint_instead_of_rows(qapp):
    from src.ui.sector.members_dialog import SectorMembersDialog

    dialog = SectorMembersDialog('空板块', SectorMembersPanel(headers=MEMBER_HEADERS))

    assert dialog.table.isHidden() is True
    assert '无有效成分' in dialog.empty_label.text()
    assert dialog.status_label.text() == '无成分'


class _FakeActionManager:
    """记录主窗口既有入口的调用，并模拟「载入 → 切技术分析页」。"""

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


def test_double_click_member_switches_to_technical_analysis(qapp, tmp_path):
    from src.ui.sector.members_dialog import SectorMembersDialog

    _write_stock_quotes(tmp_path, {'000001.SZ': (10.0, 2.0, 1e8),
                                   '600000.SH': (8.0, -1.0, 2e8)})
    panel = load_sector_members(['000001.SZ', '600000.SH'], store_root=tmp_path)
    host = _fake_host(qapp)
    dialog = SectorMembersDialog('甲', panel, host=host)
    dialog.show()

    dialog.table.cellDoubleClicked.emit(0, 0)

    code = dialog.table.item(0, 0).text()
    # 复用既有入口载入所选股票，而不是在弹窗里另开一套图
    assert host.action_manager.calls == [(code, dialog.table.item(0, 1).text())]
    # 导航上下文顺序与弹窗表格一致，供技术分析页上一只/下一只使用
    assert host.action_manager.contexts[0] == tuple(
        (dialog.table.item(row, 0).text(), dialog.table.item(row, 1).text())
        for row in range(dialog.table.rowCount()))
    assert host.current_stock_code == code
    assert host.tab_widget.tabText(host.tab_widget.currentIndex()) == '技术分析'
    # 未再打开独立 K 线窗口，且按主流习惯关闭成分弹窗
    assert not hasattr(dialog, '_chart_dialog')
    assert dialog.isHidden() is True


def test_double_click_without_action_manager_keeps_dialog(qapp, tmp_path):
    from src.ui.sector.members_dialog import SectorMembersDialog

    _write_stock_quotes(tmp_path, {'000001.SZ': (10.0, 2.0, 1e8)})
    panel = load_sector_members(['000001.SZ'], store_root=tmp_path)
    dialog = SectorMembersDialog('甲', panel, host=object())
    dialog.show()

    assert dialog.open_technical_analysis(0) is False
    assert dialog.isHidden() is False
    assert dialog.hint_label.isHidden() is False
    assert '动作管理器未就绪' in dialog.hint_label.text()
