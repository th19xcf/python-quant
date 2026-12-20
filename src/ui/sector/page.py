"""「行情」页内部容器：行情主内容 + 行业 / 概念 / 地域三个板块子页签。"""

from __future__ import annotations

from typing import Any

from PySide6.QtWidgets import QTabWidget, QVBoxLayout, QWidget

from src.ui.sector.concept_page import ConceptSectorPage
from src.ui.sector.industry_page import IndustrySectorPage
from src.ui.sector.region_page import RegionSectorPage

#: 行情主内容页签的文字，固定在索引 0
MARKET_TAB_LABEL = '行情'

#: 板块子页签顺序，``show_tab`` 的索引即本元组下标
TAB_LABELS: tuple[str, ...] = ('行业板块', '概念板块', '地域板块')


class MarketTabsPage(QWidget):
    """行情页内部页签容器：第 0 个页签是行情主内容，其后是三个板块子页。

    板块内容复用 ``IndustrySectorPage`` / ``ConceptSectorPage`` /
    ``RegionSectorPage``，数据装配仍走 ``src.ui.sector.assembly``，不改口径。
    """

    def __init__(
            self, market_page: QWidget, host: Any = None,
            parent: QWidget | None = None) -> None:
        super().__init__(parent)
        self.setObjectName('marketTabsPage')
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)

        self.tabs = QTabWidget()
        self.tabs.setObjectName('marketTabs')
        self.tabs.addTab(market_page, MARKET_TAB_LABEL)
        #: 板块子页签相对内部页签的偏移（行情主内容占 1 个）
        self.sector_offset = self.tabs.count()

        self.industry_page = IndustrySectorPage(host=host)
        self.concept_page = ConceptSectorPage(host=host)
        self.region_page = RegionSectorPage(host=host)
        for page, label in zip(
                (self.industry_page, self.concept_page, self.region_page), TAB_LABELS,
                strict=True):
            self.tabs.addTab(page, label)
        layout.addWidget(self.tabs)

    def show_tab(self, index: int) -> None:
        """切到指定板块子页并确保该页完成首次装配（0 行业 / 1 概念 / 2 地域）。"""
        if not 0 <= index < len(TAB_LABELS):
            return
        self.tabs.setCurrentIndex(index + self.sector_offset)
        page = self.tabs.currentWidget()
        if hasattr(page, 'ensure_loaded'):
            page.ensure_loaded()

    def show_market(self) -> None:
        """回到行情主内容页签。"""
        self.tabs.setCurrentIndex(0)

    def current_page(self) -> QWidget:
        return self.tabs.currentWidget()
