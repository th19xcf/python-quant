"""「沪深京板块 → 概念板块」页：9 列；缺概念成分表时显示空态与所需表名。"""

from __future__ import annotations

from src.ui.sector.assembly import CONCEPT_HEADERS, load_concept_panel
from src.ui.sector.base import SectorTablePage


class ConceptSectorPage(SectorTablePage):
    """概念板块页：多对多成分，缺 `meta/concept_members.parquet` 即空态。"""

    OBJECT_NAME = 'conceptSectorPage'
    TITLE = '概念板块'
    SUBTITLE = ('概念为多标签板块：一股可计入多个概念，成分重复计入，'
                '合计不等于全市场；缺成分 PIT 表时只显示空态与所需表名。')
    HEADERS = CONCEPT_HEADERS
    LOADER = staticmethod(load_concept_panel)
