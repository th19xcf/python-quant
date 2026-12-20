"""行情页内部的行业 / 概念 / 地域三个板块页面。"""

from src.ui.sector.concept_page import ConceptSectorPage
from src.ui.sector.industry_page import IndustrySectorPage
from src.ui.sector.page import TAB_LABELS, MarketStackPage
from src.ui.sector.region_page import RegionSectorPage

__all__ = [
    'TAB_LABELS',
    'ConceptSectorPage',
    'IndustrySectorPage',
    'MarketStackPage',
    'RegionSectorPage',
]
