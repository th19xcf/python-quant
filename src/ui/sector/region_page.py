"""「沪深京板块 → 地域板块」页：7 列；area_map 与地域成分都缺时显示空态与所需表名。"""

from __future__ import annotations

from src.ui.sector.assembly import REGION_HEADERS, load_region_panel
from src.ui.sector.base import SectorTablePage


class RegionSectorPage(SectorTablePage):
    """地域板块页：一股一地域；area 误写行业门类在装配层过滤并计数。"""

    OBJECT_NAME = 'regionSectorPage'
    TITLE = '地域板块'
    SUBTITLE = ('地域为一对一映射（一股一地域），家数可加总并与全市场对账；'
                '省份优先取 area_map 映射，缺失时回退地域成分快照，两者都缺才显示空态。')
    HEADERS = REGION_HEADERS
    LOADER = staticmethod(load_region_panel)
