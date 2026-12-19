"""「沪深京板块」页：行业 / 概念 / 地域三个子页签的容器。"""

from __future__ import annotations

from typing import Any

from PySide6.QtWidgets import QTabWidget, QVBoxLayout, QWidget

from src.ui.sector.concept_page import ConceptSectorPage
from src.ui.sector.industry_page import IndustrySectorPage
from src.ui.sector.region_page import RegionSectorPage

#: 页签顺序与导航分发索引一致
TAB_LABELS: tuple[str, ...] = ('行业板块', '概念板块', '地域板块')


class SectorTabsPage(QWidget):
    """三页签容器：导航点击切换到对应子页并触发首次装配。"""

    def __init__(self, host: Any = None, parent: QWidget | None = None) -> None:
        super().__init__(parent)
        self.setObjectName('sectorTabsPage')
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)

        self.tabs = QTabWidget()
        self.tabs.setObjectName('sectorTabs')
        self.industry_page = IndustrySectorPage(host=host)
        self.concept_page = ConceptSectorPage(host=host)
        self.region_page = RegionSectorPage(host=host)
        for page, label in zip(
                (self.industry_page, self.concept_page, self.region_page), TAB_LABELS,
                strict=True):
            self.tabs.addTab(page, label)
        layout.addWidget(self.tabs)

    def show_tab(self, index: int) -> None:
        """切到指定页签并确保该页完成首次装配。"""
        if not 0 <= index < self.tabs.count():
            return
        self.tabs.setCurrentIndex(index)
        page = self.tabs.currentWidget()
        if hasattr(page, 'ensure_loaded'):
            page.ensure_loaded()

    def current_page(self) -> QWidget:
        return self.tabs.currentWidget()
