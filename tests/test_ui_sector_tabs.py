"""行情页内板块堆叠页：装配层、列头/默认排序、空态与页面切换（离屏）。"""

import pytest

pytest.importorskip('PySide6.QtWidgets')

from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import polars as pl
from PySide6.QtCore import Qt
from PySide6.QtGui import QAction
from PySide6.QtWidgets import QMainWindow, QTabBar, QTabWidget, QWidget

from src.ui.data_market_renderer import (
    UPDOWN_COLOR_DOWN,
    UPDOWN_COLOR_FLAT,
    UPDOWN_COLOR_UP,
)
from src.ui.main_window_menu_mixin import MainWindowMenuMixin
from src.ui.main_window_navigation_mixin import MainWindowNavigationMixin
from src.ui.sector import (
    TAB_LABELS,
    ConceptSectorPage,
    IndustrySectorPage,
    MarketStackPage,
    RegionSectorPage,
)
from src.ui.sector.assembly import (
    CONCEPT_HEADERS,
    INDUSTRY_HEADERS,
    REGION_HEADERS,
    SW_L1_INDEX_CODE,
    SectorPanel,
    _industry_index_code,
    is_industry_category_value,
    load_concept_panel,
    load_industry_panel,
    load_region_panel,
)
from src.ui.sector.base import pct_text_color
from src.ui.table_sizing import FIXED_ROW_HEIGHT


# ----------------------------------------------------------------- 测试夹具
class _FakeTabs:
    def __init__(self, widgets=None) -> None:
        self.current_widget = None
        self.current_index = None
        self.widgets = list(widgets or [])

    def widget(self, index: int):
        return self.widgets[index]

    def currentWidget(self):
        return self.current_widget

    def setCurrentWidget(self, widget) -> None:
        self.current_widget = widget

    def setCurrentIndex(self, index) -> None:
        self.current_index = index


class _FakeStackPage:
    def __init__(self) -> None:
        self.shown: list[int] = []
        self.market_shown = 0
        self.current = None

    def show_sector(self, index: int) -> None:
        self.shown.append(index)
        self.current = index

    def show_market(self) -> None:
        self.market_shown += 1
        self.current = None

    def current_sector_index(self):
        return self.current


class _NavItem:
    def __init__(self, text: str, parent=None) -> None:
        self._text = text
        self._parent = parent

    def text(self, column: int = 0) -> str:
        return self._text

    def parent(self):
        return self._parent


class _FakeTree:
    def __init__(self) -> None:
        self.current = None
        self.cleared = 0

    def setCurrentItem(self, item) -> None:
        self.current = item

    def clearSelection(self) -> None:
        self.cleared += 1


class _FakeNode:
    """导航树父节点：只提供 child()，用来验证选中态跟随。"""

    def child(self, index: int) -> str:
        return f'child-{index}'


class _NavHost(MainWindowNavigationMixin):
    def __init__(self) -> None:
        self.market_tab = 'market'
        self.tab_widget = _FakeTabs([self.market_tab])
        self.market_stack_page = _FakeStackPage()
        self.sector_nav_node = _FakeNode()
        self.nav_tree = _FakeTree()
        self.current_market_view = None


def _write_industry_store(root: Path) -> None:
    """最小行业夹具：PIT 区间表 + 两只申万一级指数 + stock_basic 退市标记。"""
    (root / 'meta' / 'industry_pit').mkdir(parents=True)
    (root / 'quotes' / 'index' / 'sh').mkdir(parents=True)

    pl.DataFrame({
        'ts_code': ['000001.SZ', '600036.SH', '600519.SH', '000002.SZ',
                    '000725.SZ', '002415.SZ'],
        # PIT 表的 industry_l1 是申万 6 位行业代码，不是 801xxx 指数代码
        'industry_l1': ['480000', '480000', '340000', '430000', '270000', '270000'],
        'industry_l1_name': ['银行', '银行', '食品饮料', '房地产', '电子', '电子'],
        'in_date': [date(2020, 1, 1)] * 6,
        'out_date': [None, None, None, date(2024, 1, 1), None, None],
    }).write_parquet(root / 'meta' / 'industry_pit' / 'industry_pit_sw.parquet')

    pl.DataFrame({
        'ts_code': ['000001.SZ', '600036.SH', '600519.SH', '000002.SZ',
                    '000725.SZ', '002415.SZ'],
        'name': ['平安银行', '招商银行', '贵州茅台', '万科A', '京东方A', '海康威视'],
        'delist_date': [None, None, date(2024, 6, 1), None, None, None],
    }).write_parquet(root / 'meta' / 'stock_basic.parquet')

    today = date.today()
    dates = [today - timedelta(days=offset) for offset in range(24, -1, -1)]
    for code, closes, pct_chg, amount in (
        ('801780.SH', [100.0 + index for index in range(25)], 1.5, 1.2e10),
        ('801080.SH', [200.0 - index for index in range(25)], -2.0, 8e9),
    ):
        pl.DataFrame({
            'date': dates,
            'ts_code': [code] * 25,
            'open': closes,
            'high': closes,
            'low': closes,
            'close': closes,
            'pre_close': closes,
            'volume': [1e8] * 25,
            'amount': [amount] * 25,
            'pct_chg': [pct_chg] * 25,
            'change': [0.0] * 25,
            'qfq_factor': [1.0] * 25,
            'hfq_factor': [1.0] * 25,
        }).write_parquet(root / 'quotes' / 'index' / 'sh' / f'{code}.parquet')


# ----------------------------------------------------------------- 装配层
def test_industry_panel_columns_sort_and_counts(tmp_path):
    _write_industry_store(tmp_path)
    _write_stock_quotes(tmp_path, {
        '000001.SZ': (2.0, 1e10), '600036.SH': (1.0, 2e10),
        '000725.SZ': (-3.0, 1e10), '002415.SZ': (-1.0, 1e10),
    })
    _write_valuation(tmp_path, dict.fromkeys(
        ('000001.SZ', '600036.SH', '000725.SZ', '002415.SZ'), (200_000.0, 100_000.0)))

    panel = load_industry_panel(tmp_path)

    assert panel.headers == INDUSTRY_HEADERS
    assert len(panel.headers) == 10
    # 食品饮料唯一成分已退市、房地产 out_date 过期：只剩银行与电子
    assert [row[0] for row in panel.rows] == ['银行', '电子']
    rows = {row[0]: row for row in panel.rows}
    # 六列聚合：流通市值加权涨跌幅 / 成分家数 / 20 日（申万指数派生）
    assert rows['银行'][1] == '2'
    assert rows['银行'][2] == '1.50%'
    assert rows['银行'][3] == '300.00'
    assert rows['银行'][6] == '2/0'
    assert rows['银行'][7] == '平安银行 +2.00%'
    assert rows['银行'][8] == '19.23%'
    assert rows['电子'][2] == '-2.00%'
    # 行业页脚注须说明六列口径与指数派生列不同
    assert any('流通市值加权' in note for note in panel.notes)
    assert any('申万一级行业指数' in note for note in panel.notes)


def test_sw_l1_code_map_maps_pit_codes_to_index_shards():
    assert len(SW_L1_INDEX_CODE) == 31
    assert len(set(SW_L1_INDEX_CODE.values())) == 31
    assert all(value.startswith('801') for value in SW_L1_INDEX_CODE.values())
    assert _industry_index_code('110000') == '801010.SH'
    assert _industry_index_code('801010.SI') == '801010.SH'
    # 旧分类（采掘等）无对应分片：返回 None，不拼出不存在的代码
    assert _industry_index_code('210000') is None
    assert _industry_index_code('') is None


def test_industry_panel_keeps_row_when_index_shard_missing(tmp_path):
    _write_industry_store(tmp_path)
    _write_stock_quotes(tmp_path, {
        '000001.SZ': (2.0, 1e10), '600036.SH': (1.0, 2e10),
        '000725.SZ': (-3.0, 1e10), '002415.SZ': (-1.0, 1e10),
    })
    _write_valuation(tmp_path, dict.fromkeys(
        ('000001.SZ', '600036.SH', '000725.SZ', '002415.SZ'), (200_000.0, 100_000.0)))
    (tmp_path / 'quotes' / 'index' / 'sh' / '801780.SH.parquet').unlink()

    panel = load_industry_panel(tmp_path)

    rows = {row[0]: row for row in panel.rows}
    # 缺指数分片只影响 20 日列，六列聚合照常
    assert rows['银行'][8] == '—' and rows['银行'][1] == '2'
    assert rows['银行'][2] == '1.50%'
    assert rows['电子'][8] == '-10.20%'

    # 两只指数分片全缺：20 日列全空并追加缺表脚注，行与家数照旧保留
    (tmp_path / 'quotes' / 'index' / 'sh' / '801080.SH.parquet').unlink()
    panel = load_industry_panel(tmp_path)
    assert [row[8] for row in panel.rows] == ['—', '—']
    assert [row[1] for row in panel.rows] == ['2', '2']
    assert any('缺申万一级行业指数行情' in note for note in panel.notes)


def test_concept_and_region_empty_states_name_required_tables(tmp_path):
    concept = load_concept_panel(tmp_path)
    assert concept.headers == CONCEPT_HEADERS and len(concept.headers) == 10
    assert concept.is_empty
    assert '缺概念成分表' in concept.empty_message
    assert any('meta/concept_members.parquet' in table for table in concept.required_tables)

    region = load_region_panel(tmp_path)
    assert region.headers == REGION_HEADERS and len(region.headers) == 10
    assert region.is_empty
    assert 'meta/stock_basic.parquet' in ' '.join(region.required_tables)


def _write_concepts(root: Path, rows: list[tuple[str, str | None, str]]) -> None:
    """概念成分夹具：``rows`` 为 ``(sector_id, sector_name, ts_code)``。"""
    target = root / 'meta'
    target.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'sector_type': ['concept'] * len(rows),
        'sector_id': [row[0] for row in rows],
        'sector_name': [row[1] for row in rows],
        'ts_code': [row[2] for row in rows],
        'in_date': [date(2026, 1, 1)] * len(rows),
        'out_date': [None] * len(rows),
    }, schema={'sector_type': pl.String, 'sector_id': pl.String,
               'sector_name': pl.String, 'ts_code': pl.String,
               'in_date': pl.Date, 'out_date': pl.Date}).write_parquet(
        target / 'concept_members.parquet')


def test_concept_footnote_states_component_weights_and_snapshot_basis(qapp, tmp_path):
    """概念页脚注须标注「成分等权聚合、非概念指数」与「当期快照、历史成分不可得」。"""
    _write_concepts(tmp_path, [('concept:甲', '甲', '000001.SZ')])
    _write_stock_quotes(tmp_path, {'000001.SZ': (1.0, 1e9)})

    page = ConceptSectorPage()
    page.render_panel(load_concept_panel(tmp_path))

    notes = page.notes_label.text()
    assert '流通市值加权' in notes
    assert '多对多' in notes
    assert '快照' in notes and '历史成分不可得' in notes
    # 列头保持不含「成分等权」：口径只在一处（脚注）说明，不重复标注
    assert not any('成分等权' in header for header in CONCEPT_HEADERS)


def test_concept_names_follow_each_concept_not_broadcast(tmp_path):
    """两个概念各 2 只成分：概念名与成分一一对应，不得把末个名字广播给全表。"""
    _write_concepts(tmp_path, [
        ('concept:甲', '甲', '000001.SZ'),
        ('concept:甲', '甲', '000002.SZ'),
        ('concept:乙', '乙', '600000.SH'),
        ('concept:乙', '乙', '600001.SH'),
    ])
    _write_stock_quotes(tmp_path, dict.fromkeys(
        ('000001.SZ', '000002.SZ', '600000.SH', '600001.SH'), (1.0, 1e9)))

    panel = load_concept_panel(tmp_path)

    assert {row[0]: int(row[1]) for row in panel.rows} == {'甲': 2, '乙': 2}


def test_concept_name_falls_back_to_sector_id_when_blank(tmp_path):
    """``sector_name`` 全为空：回退到 ``sector_id``，不显示空名。"""
    _write_concepts(tmp_path, [
        ('concept:甲', None, '000001.SZ'),
        ('concept:乙', None, '600000.SH'),
    ])
    _write_stock_quotes(tmp_path, {'000001.SZ': (1.0, 1e9), '600000.SH': (-1.0, 1e9)})
    _write_valuation(tmp_path, {'000001.SZ': (2e5, 1e5), '600000.SH': (2e5, 1e5)})

    panel = load_concept_panel(tmp_path)

    assert [row[0] for row in panel.rows] == ['concept:甲', 'concept:乙']


def test_region_filters_area_written_as_industry_category(tmp_path):
    (tmp_path / 'meta').mkdir()
    pl.DataFrame({
        'ts_code': ['000001.SZ', '600000.SH', '600519.SH'],
        'area': ['深圳', 'C 制造业', 'I 信息技术'],
    }).write_parquet(tmp_path / 'meta' / 'stock_basic.parquet')

    panel = load_region_panel(tmp_path)

    assert is_industry_category_value('C 制造业')
    assert not is_industry_category_value('深圳')
    assert panel.is_empty
    assert '缺地域省市映射表' in panel.empty_message
    assert any('已过滤 area 误写为行业门类 2 行' in note for note in panel.notes)


def _write_stock_quotes(root: Path, specs: dict[str, tuple[float, float]]) -> None:
    """个股行情夹具：``specs`` 为 ``ts_code -> (pct_chg, amount)``，各 25 根。"""
    today = date.today()
    dates = [today - timedelta(days=offset) for offset in range(24, -1, -1)]
    target = root / 'quotes' / 'stock' / 'sh'
    target.mkdir(parents=True, exist_ok=True)
    for code, (pct_chg, amount) in specs.items():
        pl.DataFrame({
            'date': dates,
            'ts_code': [code] * 25,
            'close': [10.0 + index for index in range(25)],
            'pct_chg': [pct_chg] * 25,
            'amount': [amount] * 25,
            'hfq_factor': [1.0] * 25,
        }).write_parquet(target / f'{code}.parquet')


def _write_valuation(root: Path, specs: dict[str, tuple[float, float]]) -> None:
    """估值夹具：``ts_code -> (total_mv, circ_mv)``，单位万元，日期为当日。"""
    target = root / 'meta' / 'financials'
    target.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': list(specs),
        'trade_date': [date.today()] * len(specs),
        'total_mv': [value[0] for value in specs.values()],
        'circ_mv': [value[1] for value in specs.values()],
    }).write_parquet(target / 'valuation_daily.parquet')


def _write_area_map(root: Path, rows: list[tuple[str, str, str, str]]) -> None:
    """``rows`` 为 ``(area, province, province_code, level)``。"""
    target = root / 'meta' / 'region'
    target.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'area': [row[0] for row in rows],
        'province': [row[1] for row in rows],
        'province_code': [row[2] for row in rows],
        'level': [row[3] for row in rows],
        'source': ['sina_area'] * len(rows),
        'updated_at': [date(2026, 12, 20)] * len(rows),
    }).write_parquet(target / 'area_map.parquet')


def test_region_panel_maps_stock_area_through_area_map(tmp_path):
    """主路径：stock_basic 有 area，经 area_map 归一并按省聚合。"""
    (tmp_path / 'meta').mkdir()
    pl.DataFrame({
        'ts_code': ['000001.SZ', '600000.SH'],
        'area': ['深圳', '上海市'],
    }).write_parquet(tmp_path / 'meta' / 'stock_basic.parquet')
    _write_area_map(tmp_path, [('深圳', '深圳市', '440300', 'city'),
                               ('上海市', '上海市', '310000', 'province')])
    _write_stock_quotes(tmp_path, {'000001.SZ': (1.0, 1e9), '600000.SH': (-1.0, 2e9)})
    _write_valuation(tmp_path, {'000001.SZ': (2e5, 1e5), '600000.SH': (2e5, 1e5)})

    panel = load_region_panel(tmp_path)

    assert [row[0] for row in panel.rows] == ['深圳市', '上海市']
    assert sum(int(row[1]) for row in panel.rows) == 2
    assert panel.rows[0][2] == '1.00%'
    assert panel.rows[0][3] == '10.00'


def test_region_panel_falls_back_to_region_members_without_stock_area(tmp_path):
    """stock_basic 无 area：area_map 在、成分快照在时地域页仍有内容。"""
    (tmp_path / 'meta').mkdir()
    pl.DataFrame({
        'ts_code': ['000001.SZ', '600000.SH'],
        'name': ['平安银行', '浦发银行'],
        'board': ['深市主板', '沪市主板'],
    }).write_parquet(tmp_path / 'meta' / 'stock_basic.parquet')
    _write_area_map(tmp_path, [('广东', '广东省', '440000', 'province'),
                               ('上海市', '上海市', '310000', 'province')])
    pl.DataFrame({
        'sector_type': ['region', 'region'],
        'sector_id': ['region:广东省', 'region:上海市'],
        'sector_name': ['广东', '上海市'],
        'ts_code': ['000001.SZ', '600000.SH'],
        'in_date': [date(2026, 1, 1)] * 2,
        'out_date': [None, None],
    }).write_parquet(tmp_path / 'meta' / 'region_members.parquet')
    _write_stock_quotes(tmp_path, {'000001.SZ': (1.0, 1e9), '600000.SH': (-1.0, 2e9)})

    panel = load_region_panel(tmp_path)

    assert not panel.is_empty
    assert {row[0] for row in panel.rows} == {'广东省', '上海市'}
    assert any('回退 meta/region_members.parquet 成分' in note for note in panel.notes)


def test_region_panel_uses_region_members_when_area_map_missing(tmp_path):
    """area_map 缺但成分快照在：退化为成分省份，不再要求 stock_basic.area。"""
    (tmp_path / 'meta').mkdir()
    pl.DataFrame({'ts_code': ['000001.SZ']}).write_parquet(
        tmp_path / 'meta' / 'stock_basic.parquet')
    pl.DataFrame({
        'sector_type': ['region'],
        'sector_name': ['广东省'],
        'ts_code': ['000001.SZ'],
        'out_date': [None],
    }).write_parquet(tmp_path / 'meta' / 'region_members.parquet')
    _write_stock_quotes(tmp_path, {'000001.SZ': (0.5, 1e9)})

    panel = load_region_panel(tmp_path)

    assert [row[0] for row in panel.rows] == ['广东省']
    assert panel.rows[0][1] == '1'


def test_region_empty_state_hints_backfill_order(tmp_path):
    """两者都缺：空态列所需表，并给出补数命令顺序。"""
    (tmp_path / 'meta').mkdir()
    pl.DataFrame({'ts_code': ['000001.SZ'], 'name': ['平安银行']}).write_parquet(
        tmp_path / 'meta' / 'stock_basic.parquet')

    panel = load_region_panel(tmp_path)

    assert panel.is_empty
    assert '缺地域省市映射表' in panel.empty_message
    assert any('meta/region/area_map.parquet' in table for table in panel.required_tables)
    assert any('meta/region_members.parquet' in table for table in panel.required_tables)
    assert any('fetch_sector_members.py --scope region --apply' in note
               for note in panel.notes)
    assert any('build_area_map.py --apply' in note for note in panel.notes)



# ----------------------------------------------------------------- 页面渲染
def test_industry_page_headers_default_sort_and_no_empty_state(qapp):
    panel = SectorPanel(
        headers=INDUSTRY_HEADERS,
        rows=(('银行', '2', '1.50%', '120.00', '3.00%', '500.00', '2/0',
               '平安银行 +2.00%', '19.23%'),
              ('电子', '2', '-2.00%', '80.00', '2.00%', '300.00', '0/2',
               '京东方A -3.00%', '-5.00%')),
        as_of='2026-12-19',
    )
    page = IndustrySectorPage()
    page.render_panel(panel)

    headers = [page.table.horizontalHeaderItem(i).text()
               for i in range(page.table.columnCount())]
    assert headers == list(INDUSTRY_HEADERS)
    assert page.table.columnCount() == 10
    assert page.table.item(0, 0).text() == '1'
    assert page.table.item(0, 1).text() == '银行'
    assert page.table.item(0, 3).text() == '1.50%'
    assert page.table.item(0, 6).text() == '500.00'
    assert page.table.item(0, 7).text() == '2/0'
    assert page.table.isHidden() is False
    assert page.empty_label.isHidden() is True


def test_industry_page_footnote_labels_each_column_weighting(qapp, tmp_path):
    """行业页脚注逐列标注加权口径，并把 20 日列与成分聚合列区分开。"""
    _write_industry_store(tmp_path)
    _write_stock_quotes(tmp_path, {
        '000001.SZ': (2.0, 1e10), '600036.SH': (1.0, 2e10),
        '000725.SZ': (-3.0, 1e10), '002415.SZ': (-1.0, 1e10),
    })
    _write_valuation(tmp_path, dict.fromkeys(
        ('000001.SZ', '600036.SH', '000725.SZ', '002415.SZ'), (200_000.0, 100_000.0)))

    page = IndustrySectorPage()
    page.render_panel(load_industry_panel(tmp_path))

    notes = page.notes_label.text()
    assert '流通市值加权' in notes
    assert '20 日' in notes
    # 领涨股除「涨幅最大」外还要写明同幅取流通市值最大
    assert '同幅取流通市值最大' in notes


def test_pct_text_color_maps_up_down_zero_and_empty():
    # 复用行情表统一的涨跌配色：正红、负绿、零/空值中性
    assert pct_text_color('1.50%').name() == UPDOWN_COLOR_UP
    assert pct_text_color('-2.00%').name() == UPDOWN_COLOR_DOWN
    assert pct_text_color('0.00%').name() == UPDOWN_COLOR_FLAT
    assert pct_text_color('—').name() == UPDOWN_COLOR_FLAT
    assert pct_text_color('').name() == UPDOWN_COLOR_FLAT
    assert (UPDOWN_COLOR_UP, UPDOWN_COLOR_DOWN) == ('#ff0000', '#00ff00')


def test_industry_page_colors_only_pct_change_columns(qapp):
    panel = SectorPanel(
        headers=INDUSTRY_HEADERS,
        rows=(('银行', '2', '1.50%', '120.00', '3.00%', '500.00', '2/0',
               '平安银行 +2.00%', '19.23%'),
              ('电子', '2', '-2.00%', '80.00', '2.00%', '300.00', '0/2',
               '京东方A -3.00%', '0.00%'),
              ('地产', '1', '—', '—', '—', '—', '—', '—', '—')),
        as_of='2026-12-19',
    )
    page = IndustrySectorPage()
    page.render_panel(panel)

    # 只有两列「涨跌幅%」（加权涨跌幅与 20 日）上色
    assert page.table.item(0, 3).foreground().color().name() == UPDOWN_COLOR_UP
    assert page.table.item(0, 9).foreground().color().name() == UPDOWN_COLOR_UP
    assert page.table.item(1, 3).foreground().color().name() == UPDOWN_COLOR_DOWN
    assert page.table.item(1, 9).foreground().color().name() == UPDOWN_COLOR_FLAT
    assert page.table.item(2, 3).foreground().color().name() == UPDOWN_COLOR_FLAT
    assert page.table.item(2, 9).foreground().color().name() == UPDOWN_COLOR_FLAT
    # 非涨跌列（成交额、家数、领涨股）保持默认前景色
    assert page.table.item(0, 4).foreground().style() == Qt.BrushStyle.NoBrush
    assert page.table.item(0, 7).foreground().style() == Qt.BrushStyle.NoBrush
    assert page.table.item(0, 8).foreground().style() == Qt.BrushStyle.NoBrush
    # 序号列不上色
    assert page.table.item(0, 0).foreground().style() == Qt.BrushStyle.NoBrush
    assert page.table.item(0, 3).text() == '1.50%'


def test_concept_page_pct_columns_share_same_colors(qapp):
    panel = SectorPanel(
        headers=CONCEPT_HEADERS,
        rows=(('概念A', '10', '1.20%', '30.00', '5.00%', '100.00', '6/4',
               '甲 +2.00%', '-3.33%'),),
        as_of='2026-12-19',
    )
    page = ConceptSectorPage()
    page.render_panel(panel)

    assert page.table.item(0, 3).foreground().color().name() == UPDOWN_COLOR_UP
    assert page.table.item(0, 9).foreground().color().name() == UPDOWN_COLOR_DOWN
    # 成交额不是涨跌幅，不上色
    assert page.table.item(0, 4).foreground().style() == Qt.BrushStyle.NoBrush

def test_concept_page_empty_state_hides_table(qapp, tmp_path):
    page = ConceptSectorPage()
    page.render_panel(load_concept_panel(tmp_path))

    text = page.empty_label.text()
    assert '缺概念成分表' in text
    assert 'meta/concept_members.parquet' in text
    assert page.table.isHidden() is True
    assert page.table.rowCount() == 0
    assert page.table.columnCount() == len(CONCEPT_HEADERS)


def test_region_page_empty_state_hides_table(qapp, tmp_path):
    page = RegionSectorPage()
    page.render_panel(load_region_panel(tmp_path))

    assert '所需数据表' in page.empty_label.text()
    assert 'meta/region/area_map.parquet' in page.empty_label.text()
    assert page.table.isHidden() is True
    assert page.table.columnCount() == len(REGION_HEADERS)


def test_market_stack_switches_pages_without_tab_bar(qapp, monkeypatch):
    page = MarketStackPage(QWidget())
    loaded = []
    for sub_page in (page.industry_page, page.concept_page, page.region_page):
        monkeypatch.setattr(
            sub_page, 'load_async', lambda refresh=False, _p=sub_page: loaded.append(_p))

    # 行情页内部不得出现二级标签栏
    assert page.findChildren(QTabWidget) == []
    assert page.findChildren(QTabBar) == []
    assert page.stack.count() == 1 + len(TAB_LABELS)
    # 原行情内容默认显示
    assert page.stack.currentIndex() == 0
    page.show_sector(2)
    assert page.stack.currentIndex() == 3
    assert page.current_page() is page.region_page
    assert page.current_sector_index() == 2
    assert loaded == [page.region_page]
    page.show_market()
    assert page.stack.currentIndex() == 0
    assert page.current_sector_index() is None


# ------------------------------------------------------------- 导航与菜单
def test_nav_sector_items_show_sector_page_in_market_tab():
    host = _NavHost()

    host._on_nav_item_clicked_impl(_NavItem('地域板块', _NavItem('沪深京板块')), 0)

    assert host.market_stack_page.shown == [2]
    assert host.tab_widget.current_widget is host.market_tab
    # 左侧选中态跟随到对应子项
    assert host.nav_tree.current == 'child-2'


def test_nav_market_item_returns_to_market_content():
    host = _NavHost()
    host.market_stack_page.shown.append(1)

    host._on_nav_item_clicked_impl(_NavItem('沪深京个股', _NavItem('沪深京个股')), 0)

    assert host.market_stack_page.market_shown == 1
    assert host.tab_widget.current_index == 0


def test_top_tab_click_returns_to_market_content():
    host = _NavHost()
    host.tab_widget.current_widget = host.market_tab  # 已在行情页内，再点一次顶层「行情」
    host.market_stack_page.show_sector(1)

    host._on_top_tab_clicked(0)

    assert host.market_stack_page.market_shown == 1
    assert host.nav_tree.cleared == 1
    assert host.tab_widget.current_widget is host.market_tab


def test_top_tab_click_from_tech_keeps_sector_page_and_expanded_members(qapp, monkeypatch):
    """从技术分析点「行情」返回：子页、成分栏展开与左侧选中态原样保留。"""

    class _RealStackHost(_NavHost):
        def __init__(self) -> None:
            super().__init__()
            self.market_stack_page = MarketStackPage(QWidget(), host=self)
            self.tab_widget.widgets = [self.market_tab, 'tech']

    host = _RealStackHost()
    page = host.market_stack_page
    for sub_page in (page.industry_page, page.concept_page, page.region_page):
        monkeypatch.setattr(sub_page, 'load_async', lambda refresh=False: None)
    page.show_sector(0)
    page.industry_page.members_pane.show()
    # tabBarClicked 先于 currentChanged：处理器执行时容器仍停在技术分析页
    host.tab_widget.current_widget = 'tech'

    host._on_top_tab_clicked(0)

    assert page.current_page() is page.industry_page
    assert page.current_sector_index() == 0
    assert page.industry_page.members_pane.isHidden() is False
    assert host.nav_tree.current == 'child-0'
    assert host.nav_tree.cleared == 0


def test_real_chain_member_double_click_then_market_tab_keeps_sector_page(qapp, tmp_path, monkeypatch):
    """真实调用链：双击成分股 → 技术分析 → 鼠标点击顶层「行情」→ 回到原板块子页。

    构造真实 ``MainWindow``，用 ``QTest`` 发出双击与页签点击事件，不走处理器直调。
    """
    from PySide6.QtTest import QTest

    from src.ui.main_window import MainWindow
    from src.ui.sector import base as sector_base
    from src.ui.sector.assembly import MEMBER_HEADERS, SectorMembersPanel

    config = SimpleNamespace(data=SimpleNamespace(tdx_data_path=str(tmp_path)))
    window = MainWindow(config, SimpleNamespace(db_manager=None))
    try:
        # 双击只验证切页与堆叠保持，不触发真实读盘与指标计算
        monkeypatch.setattr(window, 'process_stock_data', lambda *args, **kwargs: None)
        page = window.market_stack_page.industry_page
        monkeypatch.setattr(page, 'load_async', lambda refresh=False: None)
        monkeypatch.setattr(
            sector_base, 'load_sector_members',
            lambda codes, store_root=None, as_of=None: SectorMembersPanel(
                headers=MEMBER_HEADERS,
                rows=(('600036.SH', '招商银行', '10.00', '1.00%', '1.00', '1.00',
                       '1.00%', '100.00'),),
                as_of='2026-12-19'))
        page.render_panel(SectorPanel(
            headers=INDUSTRY_HEADERS,
            rows=(('银行', '1', '1.00%', '10.00', '1.00%', '100.00', '1/0',
                   '招商银行 +1.00%', '0.00%'),),
            as_of='2026-12-19', row_keys=('480000',),
            member_index={'480000': ('600036.SH',)}))
        window.show_sector_page(0)
        page.open_members(0)
        window.show()
        qapp.processEvents()
        assert page.members_pane.isHidden() is False

        item = page.members_table.item(0, 0)
        assert item is not None and item.text() == '600036.SH'
        position = page.members_table.visualItemRect(item).center()
        # 先单击落点再双击：QAbstractItemView 的 doubleClicked 依赖按下时记录的索引
        QTest.mouseClick(page.members_table.viewport(), Qt.MouseButton.LeftButton,
                         Qt.KeyboardModifier.NoModifier, position)
        QTest.mouseDClick(page.members_table.viewport(), Qt.MouseButton.LeftButton,
                          Qt.KeyboardModifier.NoModifier, position)
        qapp.processEvents()
        assert window.tab_widget.currentWidget() is window.tech_tab

        tab_index = window.tab_widget.indexOf(window.market_tab)
        QTest.mouseClick(window.tab_bar, Qt.MouseButton.LeftButton,
                         Qt.KeyboardModifier.NoModifier,
                         window.tab_bar.tabRect(tab_index).center())
        qapp.processEvents()

        assert window.tab_widget.currentWidget() is window.market_tab
        assert window.market_stack_page.current_page() is page
        assert page.members_pane.isHidden() is False
        assert window.nav_tree.currentItem().text(0) == '行业板块'
    finally:
        window.hide()
        window.deleteLater()
        qapp.processEvents()


def test_menu_has_no_sector_item(qapp):
    class _MenuWindow(MainWindowMenuMixin, QMainWindow):
        pass

    window = _MenuWindow()
    window.data_view_manager = SimpleNamespace(show_index_overview=lambda: None)
    window.action_manager = SimpleNamespace(
        on_strategy_backtest=lambda: None,
        on_stock_recommendation=lambda: None,
        on_factor_analysis=lambda: None,
        on_exit=lambda: None,
    )
    window.open_quant_workbench = lambda: None
    window.open_strategy_lab = lambda: None

    window.create_menu_bar()

    assert not [action for action in window.findChildren(QAction)
                if action.text().endswith('沪深京板块')]


def test_menu_market_item_returns_to_market_content(qapp):
    class _MenuWindow(MainWindowMenuMixin, QMainWindow):
        pass

    window = _MenuWindow()
    overview = []
    window.data_view_manager = SimpleNamespace(
        show_index_overview=lambda: overview.append(1))
    window.action_manager = SimpleNamespace(
        on_strategy_backtest=lambda: None,
        on_stock_recommendation=lambda: None,
        on_factor_analysis=lambda: None,
        on_exit=lambda: None,
    )
    window.open_quant_workbench = lambda: None
    window.open_strategy_lab = lambda: None
    resets = []
    window.show_market_content = lambda clear_nav_selection=False: resets.append(
        clear_nav_selection)

    window.create_menu_bar()
    action = next(action for action in window.findChildren(QAction)
                  if action.text().endswith('沪深京指数'))
    action.trigger()

    assert resets == [True]
    assert overview == [1]


# ------------------------------------------------- 地域数据源优先级与空态区分
def _write_region_members(root: Path, rows: list[tuple[str, str]]) -> None:
    target = root / 'meta' / 'region_members.parquet'
    target.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'sector_type': ['region'] * len(rows),
        'sector_id': [f'region:{name}' for name, _code in rows],
        'sector_name': [name for name, _code in rows],
        'ts_code': [code for _name, code in rows],
        'in_date': [date(2026, 1, 1)] * len(rows),
        'out_date': [None] * len(rows),
        'snapshot_date': [date(2026, 12, 19)] * len(rows),
        'source': ['sina_area'] * len(rows),
    }, schema={
        'sector_type': pl.String, 'sector_id': pl.String, 'sector_name': pl.String,
        'ts_code': pl.String, 'in_date': pl.Date, 'out_date': pl.Date,
        'snapshot_date': pl.Date, 'source': pl.String,
    }).write_parquet(target)


def _write_region_quotes(root: Path, codes: list[str]) -> None:
    target = root / 'quotes' / 'stock' / '2026' / 'q.parquet'
    target.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'date': [date(2026, 12, 19)] * len(codes),
        'ts_code': codes,
        'close': [10.0] * len(codes),
        'pct_chg': [1.0] * len(codes),
        'amount': [1000.0] * len(codes),
        'hfq_factor': [1.0] * len(codes),
    }).write_parquet(target)


def test_region_prefers_region_members_over_area_map(tmp_path: Path) -> None:
    _write_region_members(tmp_path, [('广东省', '600000.SH')])
    _write_region_quotes(tmp_path, ['600000.SH'])
    map_dir = tmp_path / 'meta' / 'region'
    map_dir.mkdir(parents=True)
    pl.DataFrame({'area': ['火星'], 'province': ['火星省']}).write_parquet(
        map_dir / 'area_map.parquet')

    panel = load_region_panel(tmp_path, date(2026, 12, 19))

    assert not panel.is_empty
    assert panel.rows[0][0] == '广东省'
    assert any('region_members.parquet' in note for note in panel.notes)


def test_region_falls_back_to_area_map_when_members_absent(tmp_path: Path) -> None:
    (tmp_path / 'meta').mkdir()
    pl.DataFrame({
        'ts_code': ['600000.SH'], 'area': ['广东'],
    }).write_parquet(tmp_path / 'meta' / 'stock_basic.parquet')
    map_dir = tmp_path / 'meta' / 'region'
    map_dir.mkdir(parents=True)
    pl.DataFrame({'area': ['广东'], 'province': ['广东省']}).write_parquet(
        map_dir / 'area_map.parquet')
    _write_region_quotes(tmp_path, ['600000.SH'])

    panel = load_region_panel(tmp_path, date(2026, 12, 19))

    assert not panel.is_empty
    assert panel.rows[0][0] == '广东省'
    assert any('area_map.parquet' in note for note in panel.notes)


def test_region_empty_states_are_distinct_and_actionable(tmp_path: Path) -> None:
    missing = load_region_panel(tmp_path / 'none')

    empty_root = tmp_path / 'empty'
    target = empty_root / 'meta' / 'region_members.parquet'
    target.parent.mkdir(parents=True)
    pl.DataFrame({'sector_name': [], 'ts_code': []},
                 schema={'sector_name': pl.String, 'ts_code': pl.String}).write_parquet(target)
    empty = load_region_panel(empty_root)

    broken_root = tmp_path / 'broken'
    target = broken_root / 'meta' / 'region_members.parquet'
    target.parent.mkdir(parents=True)
    pl.DataFrame({'ts_code': ['600000.SH']}).write_parquet(target)
    broken = load_region_panel(broken_root)

    low_root = tmp_path / 'low'
    (low_root / 'meta').mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['600000.SH', '600001.SH'], 'area': ['广东', '新疆'],
    }).write_parquet(low_root / 'meta' / 'stock_basic.parquet')
    map_dir = low_root / 'meta' / 'region'
    map_dir.mkdir(parents=True)
    pl.DataFrame({'area': ['广东'], 'province': ['广东省']}).write_parquet(
        map_dir / 'area_map.parquet')
    low = load_region_panel(low_root)

    messages = [panel.empty_message for panel in (missing, empty, broken, low)]
    assert len(set(messages)) == 4
    assert all(panel.is_empty for panel in (missing, empty, broken, low))
    assert '缺证券基础信息表' in missing.empty_message
    assert '为 0 行' in empty.empty_message
    assert '缺必需列' in broken.empty_message
    assert '覆盖率不足' in low.empty_message
    assert all('python tools/' in message for message in messages)


_SERIAL_ROWS = (
    ('A板块', '1', '1.00%', '10.00', '1.00%', '100.00', '1/0', '甲 +1.00%', '0.00%'),
    ('B板块', '2', '2.00%', '20.00', '2.00%', '200.00', '2/0', '乙 +2.00%', '1.00%'),
    ('C板块', '3', '3.00%', '30.00', '3.00%', '300.00', '3/0', '丙 +3.00%', '2.00%'),
)


def _serial_page():
    page = ConceptSectorPage()
    page.render_panel(SectorPanel(headers=CONCEPT_HEADERS, rows=_SERIAL_ROWS))
    return page


def test_serial_column_is_first_readonly_and_narrow(qapp):
    page = _serial_page()

    assert page.table.horizontalHeaderItem(0).text() == '序号'
    assert page.table.columnCount() == len(CONCEPT_HEADERS)
    assert [page.table.item(row, 0).text() for row in range(3)] == ['1', '2', '3']
    # 序号列内容与表头都居中
    assert page.table.item(0, 0).textAlignment() & Qt.AlignmentFlag.AlignHCenter
    assert (page.table.horizontalHeaderItem(0).textAlignment()
            & Qt.AlignmentFlag.AlignHCenter)
    assert not page.table.item(0, 0).flags() & Qt.ItemFlag.ItemIsEditable
    assert page.table.columnWidth(0) == page.SERIAL_COLUMN_WIDTH


def test_table_reuses_quote_cell_padding_and_row_height(qapp):
    """单元格内边距与行高取行情表口径：padding 4px 6px + 固定行高 32。"""
    page = _serial_page()

    assert 'QTableWidget::item' in page.styleSheet()
    assert 'padding: 4px 6px' in page.styleSheet()
    assert page.table.verticalHeader().defaultSectionSize() == FIXED_ROW_HEIGHT


def test_serial_renumbers_after_sort(qapp):
    page = _serial_page()

    page.table.sortItems(1, Qt.SortOrder.DescendingOrder)

    assert [page.table.item(row, 1).text() for row in range(3)] == [
        'C板块', 'B板块', 'A板块']
    assert [page.table.item(row, 0).text() for row in range(3)] == ['1', '2', '3']


def test_serial_renumbers_after_filter(qapp):
    page = _serial_page()

    page.table.setRowHidden(1, True)
    page.renumber_serial_rows()

    visible = [(row, page.table.item(row, 0).text())
               for row in range(3) if not page.table.isRowHidden(row)]
    assert visible == [(0, '1'), (2, '2')]


def test_serial_column_survives_rerender(qapp):
    page = _serial_page()
    page.render_panel(SectorPanel(headers=CONCEPT_HEADERS, rows=_SERIAL_ROWS[:2]))

    assert page.table.columnCount() == len(CONCEPT_HEADERS)
    assert page.table.horizontalHeaderItem(0).text() == '序号'
    assert page.table.item(1, 1).text() == 'B板块'
    assert page.table.item(1, 0).text() == '2'
