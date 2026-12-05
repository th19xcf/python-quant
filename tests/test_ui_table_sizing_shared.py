"""表格共用工厂（``table_sizing.SizedTableMixin``）的行为与去重棘轮。"""

import pytest

pytest.importorskip("PySide6.QtWidgets")

from types import SimpleNamespace

from PySide6.QtCore import Qt
from PySide6.QtWidgets import QAbstractItemView, QSizePolicy

from src.ui.table_sizing import SizedTableMixin

PAL = SimpleNamespace(card="#ffffff", text="#111111", buy="#d94f4f",
                      sell="#2f9e44", hold="#888888", selection="#d0d0d0")


class _Host(SizedTableMixin):
    _pal = PAL


#: 抽取前各自实现工厂、抽取后必须只继承的页面
PAGE_TABLE_OWNERS = {
    "src.ui.attribution.page:AttributionPage",
    "src.ui.portfolio_risk.page:PortfolioRiskPage",
    "src.ui.etf_timing.page:EtfTimingPage",
    "src.ui.market_trend.page:MarketTrendPage",
    "src.ui.style_rotation.page:StyleRotationPage",
    "src.ui.industry_heat.page:IndustryHeatPage",
    "src.ui.finance.page:FinancePage",
}
PAGE_ITEM_OWNERS = {
    "src.ui.attribution.page:AttributionPage",
    "src.ui.portfolio_risk.page:PortfolioRiskPage",
    "src.ui.etf_timing.page:EtfTimingPage",
    "src.ui.market_trend.page:MarketTrendPage",
    "src.ui.style_rotation.page:StyleRotationPage",
    "src.ui.industry_heat.page:IndustryHeatPage",
}


def _load(dotted):
    module, cls = dotted.split(":")
    return getattr(__import__(module, fromlist=[cls]), cls)


def test_make_table_default_state(qapp):
    table = _Host()._make_table(["维度", "分位"])
    try:
        assert table.columnCount() == 2
        assert [table.horizontalHeaderItem(i).text() for i in range(2)] == ["维度", "分位"]
        policy = table.sizePolicy()
        assert policy.verticalPolicy() == QSizePolicy.Policy.Expanding
        assert table.selectionMode() == QAbstractItemView.SelectionMode.NoSelection
        assert table.editTriggers() == QAbstractItemView.EditTrigger.NoEditTriggers
        assert not table.alternatingRowColors()
        assert table.showGrid()
        assert table.wordWrap()
        assert table.verticalHeader().isHidden()
        assert table.horizontalHeader().height() == _Host.HEADER_ROW_HEIGHT
    finally:
        table.deleteLater()


def test_make_table_fixed_height(qapp):
    table = _Host()._make_table(["指标"], fixed_height=True)
    try:
        assert table.sizePolicy().verticalPolicy() == QSizePolicy.Policy.Fixed
    finally:
        table.deleteLater()


def test_make_table_selectable(qapp):
    table = _Host()._make_table(["时间"], selectable=True)
    try:
        assert table.selectionBehavior() == \
            QAbstractItemView.SelectionBehavior.SelectRows
        assert table.selectionMode() == \
            QAbstractItemView.SelectionMode.SingleSelection
    finally:
        table.deleteLater()


def test_item_is_readonly_with_alignment():
    align = Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter
    item = SizedTableMixin._item("+1.23", align)
    assert item.text() == "+1.23"
    assert item.flags() == Qt.ItemFlag.ItemIsEnabled
    assert item.textAlignment() == align


def test_brush_maps_color():
    color = SizedTableMixin._brush("#123456").color()
    assert (color.red(), color.green(), color.blue(), color.alpha()) == (18, 52, 86, 255)


def test_pages_do_not_redefine_shared_table_factory():
    for dotted in PAGE_TABLE_OWNERS:
        page = _load(dotted)
        assert "_make_table" not in page.__dict__, dotted
        assert page._make_table is SizedTableMixin._make_table, dotted


def test_pages_do_not_redefine_shared_item_and_brush():
    for dotted in PAGE_ITEM_OWNERS:
        page = _load(dotted)
        for name in ("_item", "_brush"):
            assert name not in page.__dict__, f"{dotted} 重新定义了 {name}"
            assert getattr(page, name) is getattr(SizedTableMixin, name), dotted
