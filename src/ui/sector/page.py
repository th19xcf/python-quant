"""「行情」页内部堆叠容器：原行情内容 + 行业 / 概念 / 地域三个板块页（无二级标签栏）。"""

from __future__ import annotations

from typing import Any, cast

from PySide6.QtWidgets import QStackedWidget, QVBoxLayout, QWidget

from src.ui.sector.concept_page import ConceptSectorPage
from src.ui.sector.industry_page import IndustrySectorPage
from src.ui.sector.region_page import RegionSectorPage

#: 板块页顺序，``show_sector`` 的索引即本元组下标
TAB_LABELS: tuple[str, ...] = ('行业板块', '概念板块', '地域板块')


class MarketStackPage(QWidget):
    """行情页内部堆叠页：索引 0 为原行情内容，1~3 为三个板块页。

    板块内容复用 ``IndustrySectorPage`` / ``ConceptSectorPage`` /
    ``RegionSectorPage``，数据装配仍走 ``src.ui.sector.assembly``，不改口径。
    """

    def __init__(
            self, market_page: QWidget, host: Any = None,
            parent: QWidget | None = None) -> None:
        super().__init__(parent)
        self.setObjectName('marketStackPage')
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)

        self.stack = QStackedWidget()
        self.stack.setObjectName('marketStack')
        self.stack.addWidget(market_page)
        #: 板块页相对堆叠索引的偏移（原行情内容占 1 个）
        self.sector_offset = self.stack.count()

        self.industry_page = IndustrySectorPage(host=host)
        self.concept_page = ConceptSectorPage(host=host)
        self.region_page = RegionSectorPage(host=host)
        for page in (self.industry_page, self.concept_page, self.region_page):
            self.stack.addWidget(page)
        layout.addWidget(self.stack)

    def show_sector(self, index: int) -> None:
        """切到指定板块页并确保该页完成首次装配（0 行业 / 1 概念 / 2 地域）。"""
        if not 0 <= index < len(TAB_LABELS):
            return
        self.stack.setCurrentIndex(index + self.sector_offset)
        page = self.stack.currentWidget()
        if page is not None and hasattr(page, 'ensure_loaded'):
            page.ensure_loaded()

    def show_market(self) -> None:
        """回到原行情内容页。"""
        self.stack.setCurrentIndex(0)

    def current_sector_index(self) -> int | None:
        """当前显示的板块页下标（0 行业 / 1 概念 / 2 地域）；原行情内容页返回 ``None``。"""
        index = self.stack.currentIndex() - self.sector_offset
        return index if 0 <= index < len(TAB_LABELS) else None

    def current_page(self) -> QWidget:
        # 堆叠里至少有原行情内容页，currentWidget() 不会是 None
        return cast(QWidget, self.stack.currentWidget())
