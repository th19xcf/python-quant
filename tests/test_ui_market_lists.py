"""「热点主题 / 新股」列表页装配与导航接线测试（离屏，桩数据，不读真实仓库）。"""

from __future__ import annotations

import pytest

pytest.importorskip("PySide6.QtWidgets")

from datetime import date
from pathlib import Path
from types import SimpleNamespace

import polars as pl
from PySide6.QtWidgets import QWidget

from src.ui.main_window_navigation_mixin import MainWindowNavigationMixin
from src.ui.market_lists import assembly
from src.ui.market_lists.assembly import (
    NEW_STOCK_HEADERS,
    RANK_HEADERS,
    ListPanel,
    load_hot_rank_panel,
    load_ipo_record_panel,
    load_new_listing_panel,
    load_sub_new_panel,
)
from src.ui.market_lists.page import MarketListPage

_LAST = date(2026, 12, 22)


def _write_quote(root: Path, code: str, market: str, rows: list[dict]) -> None:
    folder = root / 'quotes' / 'stock' / market
    folder.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'date': [row['date'] for row in rows],
        'ts_code': [code] * len(rows),
        'open': [row.get('open', 10.0) for row in rows],
        'close': [row['close'] for row in rows],
        'pct_chg': [row.get('pct', 0.0) for row in rows],
        'amount': [row.get('amount', 0.0) for row in rows],
        'hfq_factor': [1.0] * len(rows),
    }).write_parquet(folder / f'{code}.parquet')


@pytest.fixture()
def store(tmp_path: Path) -> Path:
    (tmp_path / 'meta' / 'financials').mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['300001.SZ', '600001.SH', '000002.SZ', '000003.SZ'],
        'name': ['甲', '乙', '丙', '丁'],
        'list_date': [date(2026, 12, 1), date(2020, 1, 2), date(2020, 1, 2),
                      date(2026, 11, 20)],
        'delist_date': [None, None, None, None],
    }).write_parquet(tmp_path / 'meta' / 'stock_basic.parquet')
    pl.DataFrame({
        'ts_code': ['300001.SZ', '600001.SH', '000002.SZ', '920067.BJ'],
        'ipo_date': [date(2026, 12, 1), date(2026, 11, 20), date(2020, 1, 2),
                     date(2026, 11, 11)],
        'issue_date': [date(2026, 12, 1), date(2026, 11, 20), date(2020, 1, 10),
                       date(2026, 11, 23)],
        'price': [10.0, 0.0, 5.0, 23.52],
        'price_is_zero': [False, True, False, False],
    }).write_parquet(tmp_path / 'meta' / 'new_share.parquet')
    pl.DataFrame({
        'ts_code': ['300001.SZ', '600001.SH', '000002.SZ'],
        'trade_date': [_LAST] * 3,
        # 单位元（与真实 valuation_daily 一致）
        'total_mv': [3e9, 2e9, 1e9],
        'circ_mv': [1e9, 2e9, 4e8],
    }).write_parquet(tmp_path / 'meta' / 'financials' / 'valuation_daily.parquet')
    # 三只当日有行情（一只 pct 为空=停牌），另 000003.SZ 只有季初一根
    _write_quote(tmp_path, '300001.SZ', 'sz',
                 [{'date': _LAST, 'close': 11.0, 'pct': 10.0, 'amount': 3e8}])
    _write_quote(tmp_path, '600001.SH', 'sh',
                 [{'date': _LAST, 'close': 10.0, 'pct': 5.0, 'amount': 1e8}])
    _write_quote(tmp_path, '000002.SZ', 'sz',
                 [{'date': _LAST, 'close': 9.0, 'pct': -2.0, 'amount': 2e8}])
    _write_quote(tmp_path, '000003.SZ', 'sz',
                 [{'date': _LAST, 'close': 8.0, 'pct': None, 'amount': 1e8}])
    # 新股 300001.SZ 的上市日首根（12-01），另有 000002.SZ 的老行情日
    _write_quote(tmp_path, '300001.SZ', 'sz', [
        {'date': date(2026, 12, 1), 'close': 12.0, 'pct': 0.0, 'amount': 5e8, 'open': 11.0},
        {'date': _LAST, 'close': 11.0, 'pct': 10.0, 'amount': 3e8},
    ])
    assembly.clear_panel_cache()
    yield tmp_path
    assembly.clear_panel_cache()


# --------------------------------------------------------------- 榜单（热点主题）
def test_hot_rank_sorts_by_pct_and_converts_units(store):
    panel = load_hot_rank_panel(store, as_of=_LAST, key='pct')

    assert panel.headers == RANK_HEADERS
    assert panel.as_of == str(_LAST)
    # 涨跌幅降序；停牌（pct 为空）不参与
    assert [row[0] for row in panel.rows] == ['300001.SZ', '600001.SH', '000002.SZ']
    # 最新价/涨跌幅/成交额(亿)/换手率(额÷流通市值，单位元)/总市值(亿)
    assert panel.rows[0] == ('300001.SZ', '甲', '11.00', '10.00%', '3.00', '30.00%', '30.00')
    assert panel.rows[2] == ('000002.SZ', '丙', '9.00', '-2.00%', '2.00', '50.00%', '10.00')


def test_hot_rank_amount_uses_amount_order(store):
    panel = load_hot_rank_panel(store, as_of=_LAST, key='amount')

    assert [row[0] for row in panel.rows] == ['300001.SZ', '000002.SZ', '600001.SH']


def test_hot_rank_missing_quotes_reports_required_tables(tmp_path):
    panel = load_hot_rank_panel(tmp_path, as_of=_LAST, key='pct')

    assert panel.rows == ()
    assert panel.required_tables == ('quotes/stock/**/*.parquet',)


def test_hot_rank_limit_caps_rows(store):
    panel = load_hot_rank_panel(store, as_of=_LAST, key='pct', limit=2)

    assert len(panel.rows) == 2


# ------------------------------------------------------------------- 新股
def test_new_listing_reads_list_date_price_and_first_bar(store):
    panel = load_new_listing_panel(store, as_of=_LAST)

    assert panel.headers == NEW_STOCK_HEADERS
    by_code = {row[0]: row for row in panel.rows}
    # 180 天窗口内：12-01 与 11-20 两只
    assert set(by_code) == {'300001.SZ', '000003.SZ'}
    # 发行价 10.0、首日开盘 11.0、首日收盘 12.0、较发行价 +20%
    assert by_code['300001.SZ'] == (
        '300001.SZ', '甲', '2026-12-01', '10.00', '11.00', '12.00', '20.00%', '5.00')
    # 000003.SZ 无上市日分片 → 首日各列 —（发行价 price_is_zero 也留空）
    assert by_code['000003.SZ'][3:] == ('—', '—', '—', '—', '—')


def test_sub_new_excludes_fresh_listings_and_old_ones(store):
    panel = load_sub_new_panel(store, as_of=_LAST)

    # 12-01 上市仅 21 天（不足 30 天）被排除；11-20 上市 32 天入选
    assert [row[0] for row in panel.rows] == ['000003.SZ']


def test_ipo_records_sorted_by_ipo_date(store):
    panel = load_ipo_record_panel(store, as_of=_LAST)

    assert [row[0] for row in panel.rows][0] == '300001.SZ'
    assert panel.rows[0][2:] == ('2026-12-01', '2026-12-01', '10.00')
    assert any('不含未来待申购日历' in note for note in panel.notes)


def test_ipo_records_missing_table_is_empty_state(tmp_path):
    panel = load_ipo_record_panel(tmp_path, as_of=_LAST)

    assert panel.rows == ()
    assert panel.required_tables


def test_panel_cache_returns_same_object(store):
    first = load_new_listing_panel(store, as_of=_LAST)
    assert load_new_listing_panel(store, as_of=_LAST) is first
    assembly.clear_panel_cache()
    assert load_new_listing_panel(store, as_of=_LAST) is not first


# ------------------------------------------------------------------- 页面
RANK_PANEL = ListPanel(
    headers=RANK_HEADERS,
    rows=(('300001.SZ', '甲', '11.00', '10.00%', '3.00', '30.00%', '30.00'),
          ('600001.SH', '乙', '10.00', '5.00%', '1.00', '5.00%', '20.00')),
    as_of=str(_LAST),
)


def test_page_render_adds_serial_column_once(qapp):
    page = MarketListPage('hot_theme', 'pct')

    page.render_panel(RANK_PANEL)
    assert page.table.columnCount() == len(RANK_HEADERS) + 1
    assert page.row_code(0) == '300001.SZ' and page.row_name(0) == '甲'

    page.render_panel(RANK_PANEL)  # 重新加载不得整体右移一列
    assert page.table.columnCount() == len(RANK_HEADERS) + 1
    assert page.row_code(0) == '300001.SZ'
    assert page.table.item(0, 0).text() == '1'


def test_page_empty_panel_shows_required_tables(qapp):
    page = MarketListPage('hot_theme', 'pct')

    page.render_panel(ListPanel(headers=RANK_HEADERS, empty_message='缺行情',
                                required_tables=('quotes/stock/**/*.parquet',)))

    assert page.table.isHidden()
    assert 'quotes/stock/**/*.parquet' in page.empty_label.text()
    assert page.status_label.text() == '无数据'


def test_page_double_click_reuses_technical_analysis(qapp):
    calls: list = []
    host = SimpleNamespace(action_manager=SimpleNamespace(
        _load_stock_chart=lambda code, name, **kwargs: calls.append(
            (code, name, kwargs.get('nav_context'))),
        on_technical_analysis=lambda: calls.append('switch')))
    page = MarketListPage('hot_theme', 'pct', host=host)
    page.render_panel(RANK_PANEL)

    assert page.open_technical_analysis(0) is True

    assert calls[0][0] == '300001.SZ' and calls[0][1] == '甲'
    assert calls[0][2][0] == ('300001.SZ', '甲')
    assert calls[1] == 'switch'


# --------------------------------------------------------------- 导航接线
class _FakeTabs:
    def __init__(self):
        self.added = []
        self.current = None

    def addTab(self, widget, title):
        self.added.append((widget, title))
        return len(self.added) - 1

    def setCurrentWidget(self, widget):
        self.current = widget


class _Item:
    def __init__(self, text, parent=None):
        self._text = text
        self._parent = _Item(parent) if isinstance(parent, str) else parent

    def text(self, column=0):
        return self._text

    def parent(self):
        return self._parent


class _StubPage(QWidget):
    def __init__(self):
        super().__init__()
        self.loaded = 0

    def ensure_loaded(self):
        self.loaded += 1


@pytest.fixture()
def nav_host(monkeypatch):
    created: dict[tuple[str, str], _StubPage] = {}

    def _factory(group, key, host=None):
        return created.setdefault((group, key), _StubPage())

    monkeypatch.setattr(
        'src.ui.market_lists.page.create_market_list_page', _factory)
    host = MainWindowNavigationMixin()
    host.tab_widget = _FakeTabs()
    messages: list = []
    host.statusBar = lambda: SimpleNamespace(
        showMessage=lambda msg, timeout=0: messages.append(msg))
    host.messages = messages
    host.created = created
    return host


@pytest.mark.parametrize(('text', 'parent', 'group', 'key'), [
    ('涨幅榜', '热点主题', 'hot_theme', 'pct'),
    ('成交额榜', '热点主题', 'hot_theme', 'amount'),
    ('新股上市', '新股', 'new_stock', 'listing'),
    ('次新股', '新股', 'new_stock', 'sub_new'),
    ('新股申购', '新股', 'new_stock', 'ipo'),
    ('热点主题', '', 'hot_theme', 'pct'),
    ('新股', '', 'new_stock', 'listing'),
])
def test_nav_click_opens_market_list_page(nav_host, text, parent, group, key):
    nav_host._on_nav_item_clicked_impl(_Item(text, parent or None), 0)

    page = nav_host.created[(group, key)]
    assert page.loaded == 1
    assert nav_host.tab_widget.current is not None


def test_nav_click_reuses_existing_page(nav_host):
    nav_host._on_nav_item_clicked_impl(_Item('涨幅榜', '热点主题'), 0)
    nav_host._on_nav_item_clicked_impl(_Item('成交额榜', '热点主题'), 0)

    assert len(nav_host.tab_widget.added) == 1, '同一父菜单只占一个页签'
    assert len(nav_host.created) == 2
    assert nav_host.created[('hot_theme', 'pct')].loaded == 1


def test_nav_click_hot_concept_reuses_sector_page(nav_host):
    calls: list = []
    nav_host.show_sector_page = lambda index: calls.append(index)

    nav_host._on_nav_item_clicked_impl(_Item('热门概念', '热点主题'), 0)

    assert calls == [1], '热门概念复用「行情 → 概念板块」页'
    assert nav_host.created == {}


def test_nav_click_hk_parent_reports_no_source(nav_host):
    nav_host._on_nav_item_clicked_impl(_Item('港股'), 0)

    assert nav_host.messages and '暂无数据源' in nav_host.messages[0]
    assert nav_host.created == {}, '无源页不得建页面、不得发请求'


def test_nav_click_hk_child_is_ignored(nav_host):
    nav_host._on_nav_item_clicked_impl(_Item('港股通', '港股'), 0)

    assert nav_host.created == {}
    assert nav_host.tab_widget.current is None
