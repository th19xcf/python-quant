"""「沪深京板块 → 行业板块」页：申万一级行业 5 列，默认涨跌幅降序。"""

from __future__ import annotations

from src.ui.sector.assembly import INDUSTRY_HEADERS, load_industry_panel
from src.ui.sector.base import SectorTablePage


class IndustrySectorPage(SectorTablePage):
    """行业板块页：行业名 / 涨跌幅 / 成交额 / 20 日涨跌 / 成分家数。"""

    OBJECT_NAME = 'industrySectorPage'
    TITLE = '行业板块'
    SUBTITLE = ('申万一级行业（PIT 当前有效）：涨跌幅与成交额取 801xxx 行业指数，'
                '20 日涨跌由指数收盘价派生，成分家数剔退市；默认按涨跌幅降序。')
    HEADERS = INDUSTRY_HEADERS
    LOADER = staticmethod(load_industry_panel)
