"""主界面「沪深京板块」页签：行业 / 概念 / 地域三个独立页面。"""

from src.ui.sector.concept_page import ConceptSectorPage
from src.ui.sector.industry_page import IndustrySectorPage
from src.ui.sector.page import TAB_LABELS, SectorTabsPage
from src.ui.sector.region_page import RegionSectorPage

__all__ = [
    'TAB_LABELS',
    'ConceptSectorPage',
    'IndustrySectorPage',
    'RegionSectorPage',
    'SectorTabsPage',
]
