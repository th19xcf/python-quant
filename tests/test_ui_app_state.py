"""跨页状态与导航入口白名单的纯 Python 测试（不需要 Qt 运行库）。

覆盖《界面重设计建议_2026-12-21.md》P0 的可测行为：
跨页选中态（AppState）、未实现入口不再静默回落、技术分析页按身份定位
（禁止写死 ``setCurrentIndex(1)``）。
"""

from __future__ import annotations

from pathlib import Path

from src.ui.navigation_entries import (
    UNIMPLEMENTED_TOOLTIP,
    is_nav_item_supported,
    is_no_source_item,
    nav_item_tooltip,
    select_tab,
)
from src.ui.state import UNSET, AppState
from src.ui.state.app_state import EVENT_ALL, EVENT_BENCHMARK, EVENT_STOCK


class _FakeTabs:
    """与 TabbedPageContainer 相同的最小可测子集。"""

    def __init__(self, widgets, titles):
        self._widgets = list(widgets)
        self._titles = list(titles)
        self.current = None

    def count(self):
        return len(self._widgets)

    def widget(self, index):
        return self._widgets[index]

    def tabText(self, index):
        return self._titles[index]

    def setCurrentWidget(self, widget):
        self.current = widget


# --------------------------------------------------------------------- 状态


def test_set_stock_emits_event_and_exposes_label():
    state = AppState()
    events = []
    state.subscribe(events.append)

    state.set_stock('600519.SH', '贵州茅台', source='test')

    assert events == [EVENT_STOCK]
    assert state.stock is not None
    assert state.stock.code == '600519.SH'
    assert state.stock.label() == '贵州茅台(600519.SH)'


def test_nav_context_kept_unless_explicitly_given():
    state = AppState()
    members = (('600519.SH', '贵州茅台'), ('000858.SZ', '五粮液'))

    state.set_stock('600519.SH', '贵州茅台', nav_context=members)
    # 未传 nav_context：重绘/再选中同一只不得清掉板块上下文
    state.set_stock('600519.SH', '贵州茅台', source='draw')
    assert state.nav_context == members

    state.set_stock('000858.SZ', '五粮液', nav_context=None)
    assert state.nav_context is None


def test_unset_sentinel_is_not_treated_as_none():
    state = AppState()
    state.set_stock('600519.SH', '贵州茅台', nav_context=(('600519.SH', '贵州茅台'),))

    state.set_stock('600519.SH', '贵州茅台', nav_context=UNSET)

    assert state.nav_context == (('600519.SH', '贵州茅台'),)


def test_clear_stock_resets_nav_context_and_emits_once():
    state = AppState()
    state.set_stock('600519.SH', '贵州茅台', nav_context=(('600519.SH', '贵州茅台'),))
    events = []
    state.subscribe(events.append)

    state.clear_stock()

    assert state.stock is None
    assert state.nav_context is None
    assert events == [EVENT_STOCK]

    state.clear_stock()
    assert events == [EVENT_STOCK], '已是空态时不应重复广播'


def test_empty_code_clears_stock():
    state = AppState()
    state.set_stock('600519.SH', '贵州茅台')

    state.set_stock('', '')

    assert state.stock is None


def test_benchmark_defaults_and_deduplicates():
    state = AppState()
    events = []
    assert state.benchmark == 'equal_all'

    state.subscribe(events.append)
    state.set_benchmark('equal_all')          # 同值不广播
    state.set_benchmark('csi_all')
    assert events == [EVENT_BENCHMARK]

    state.set_benchmark('')                   # 空值回落默认，算一次变更
    assert state.benchmark == 'equal_all'
    assert events == [EVENT_BENCHMARK, EVENT_BENCHMARK]


def test_data_basis_ignores_empty_and_deduplicates():
    state = AppState()
    events = []
    state.subscribe(events.append)

    state.set_data_basis(None)
    state.set_data_basis('')
    assert events == [] and state.data_basis is None

    state.set_data_basis('2026-12-19')
    state.set_data_basis('2026-12-19')

    assert [event for event in events if event == 'data_basis'] == ['data_basis']
    assert state.data_basis.as_of == '2026-12-19'
    assert state.data_basis.version == 'unknown', '缺版本只写 unknown，不估算'


def test_backtest_draft_is_copied_on_write_and_read():
    state = AppState()
    draft = {'ts_code': '600519.SH', 'period': '日线'}

    state.set_backtest_draft(draft)
    draft['ts_code'] = '000001.SZ'

    assert state.backtest_draft == {'ts_code': '600519.SH', 'period': '日线'}
    state.backtest_draft['period'] = '周线'
    assert state.backtest_draft['period'] == '日线', '读出的副本不得回写内部状态'


def test_subscribe_returns_idempotent_unsubscribe():
    state = AppState()
    events = []
    unsubscribe = state.subscribe(events.append)

    unsubscribe()
    unsubscribe()
    state.set_stock('600519.SH', '贵州茅台')

    assert events == []


def test_listener_raising_runtime_error_is_dropped():
    state = AppState()
    seen = []

    def broken(_event):
        raise RuntimeError('widget deleted')

    state.subscribe(broken)
    state.subscribe(seen.append)

    state.set_stock('600519.SH', '贵州茅台')
    state.set_stock('000858.SZ', '五粮液')

    assert seen == [EVENT_STOCK, EVENT_STOCK]
    assert broken not in state._listeners, '失效订阅应被自动摘除'


def test_reset_clears_values_but_keeps_subscribers():
    state = AppState()
    events = []
    state.subscribe(events.append)
    state.set_stock('600519.SH', '贵州茅台', nav_context=(('600519.SH', '贵州茅台'),))
    state.set_benchmark('csi_all')

    state.reset()

    assert state.stock is None and state.nav_context is None
    assert state.benchmark == 'equal_all'
    assert events[-1] == EVENT_ALL


def test_app_state_module_has_no_qt_dependency():
    source = Path('src/ui/state/app_state.py').read_text(encoding='utf-8')
    assert 'PySide6' not in source, '状态模块必须可在无 Qt 环境导入'


# --------------------------------------------------------------- 导航入口白名单


def test_unimplemented_nav_items_are_rejected():
    for text, parent in (
        ('自定义板块1', '自选股'),
        ('自定义板块2', '自选股'),
        ('资金流入', '热点主题'),
        ('港股通', '港股'),
        ('恒生指数', '港股'),
        ('研报中心', '发现'),
        ('上证50ETF期权', '期权'),
        ('沪深300ETF期权', '期权'),
        ('精选层', '新三板'),
        ('创新层', '新三板'),
        ('基础层', '新三板'),
        ('可转债', '债券'),
    ):
        assert not is_nav_item_supported(text, parent), (text, parent)


def test_no_source_items_carry_no_source_tooltip():
    """本地无源（港股、资金流入、期权、新三板、研报中心、可转债）与「未实现」分开。"""
    for text, parent in (
        ('资金流入', '热点主题'),
        ('港股通', '港股'),
        ('恒生指数', '港股'),
        ('港股', ''),
        ('上证50ETF期权', '期权'),
        ('沪深300ETF期权', '期权'),
        ('期权', ''),
        ('精选层', '新三板'),
        ('新三板', ''),
        ('研报中心', '发现'),
        ('可转债', '债券'),
    ):
        assert is_no_source_item(text, parent), (text, parent)
        assert '暂无数据源' in nav_item_tooltip(text, parent), (text, parent)
    assert nav_item_tooltip('涨幅榜', '热点主题') == ''
    assert nav_item_tooltip('自定义板块1', '自选股') == UNIMPLEMENTED_TOOLTIP


def test_implemented_nav_items_are_accepted():
    for text, parent in (
        ('财务分析', '发现'),
        ('行业板块', '沪深京板块'),
        ('地域板块', '沪深京板块'),
        ('沪深京指数', ''),
        ('科创板指', '沪深京指数'),
        ('全部A股', '沪深京个股'),
        ('ETF基金', 'ETF'),
        ('LOF', '基金'),
        ('分级', '基金'),
        # 2026-12-22 接入：自选 / 大盘指数 / 涨跌幅榜 / 估值分析 / 债券两项
        ('我的自选', '自选股'),
        ('大盘指数', '全景图'),
        ('涨跌幅榜', '热点主题'),
        ('估值分析', '发现'),
        ('国债', '债券'),
        ('企业债', '债券'),
    ):
        assert is_nav_item_supported(text, parent), (text, parent)
        assert nav_item_tooltip(text, parent) == '', (text, parent)


def test_unimplemented_tooltip_text_is_shared():
    assert '未实现' in UNIMPLEMENTED_TOOLTIP


# -------------------------------------------------------- 技术分析页签定位（禁止写死索引）


def test_select_tab_matches_by_identity_after_tab_insertion():
    tech = object()
    tabs = _FakeTabs(['new_front', 'market', tech], ['回测分析', '行情', '技术分析'])

    assert select_tab(tabs, tech, '技术分析') is True
    assert tabs.current is tech, '按身份定位，插入前置页签后仍指向同一页'


def test_select_tab_falls_back_to_title():
    tech = object()
    tabs = _FakeTabs(['a', 'b'], ['回测分析', '技术分析'])

    assert select_tab(tabs, tech, '技术分析') is True
    assert tabs.current == 'b'


def test_select_tab_never_uses_fixed_index():
    tabs = _FakeTabs(['market', 'other'], ['行情', '财务分析'])

    assert select_tab(tabs, object(), '技术分析') is False
    assert tabs.current is None, '找不到目标页时不得退化为按索引切换'


def test_select_tab_tolerates_missing_container():
    assert select_tab(None, object(), '技术分析') is False
