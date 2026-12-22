"""左侧导航与菜单的入口白名单（纯 Python，不依赖 Qt）。

作用有三个，且各处共用同一份判定，避免"导航树里点了、代码里没分支"：

1. 布局层建树时据此把未实现条目置灰并标注提示（未实现 / 暂无数据源两种）；
2. 点击处理层对白名单外的文本直接忽略，不再静默回落到行情页；
3. 菜单/工具栏/父节点的置灰文案也从这里取，保证提示一致。

「暂无数据源」与「未实现」是两种不同结论：前者指本地确实没有该表或该行情
（如港股、资金流入），后者指有数据但功能尚未接入；两者都置灰，但文案不同。
"""

from __future__ import annotations

#: 未实现入口的统一提示（菜单、工具栏、导航树共用）
UNIMPLEMENTED_TOOLTIP = "未实现：该功能尚未接入，当前版本不可用"
#: 本地无数据源入口的统一提示
NO_SOURCE_TOOLTIP = "暂无数据源：本地无该表或该市场行情（缺口见 docs/数据缺口登记.md）"

#: 板块三页：父节点必须是板块父节点之一，值是该页在 MarketStackPage 里的下标
SECTOR_PARENT = '沪深京板块'
SECTOR_PARENTS = frozenset({SECTOR_PARENT, '全景图'})
SECTOR_ITEMS: dict[str, int] = {'行业板块': 0, '概念板块': 1, '地域板块': 2}

#: 指数类入口（父节点不限，点击后展示对应指数列表）
INDEX_ITEMS = frozenset({
    '沪深京指数', '沪市指数', '深市指数', '京市指数', '创业板指', '科创板指',
})

#: 个股/基金名录类入口
STOCK_ITEMS = frozenset({
    '沪深京个股', '沪深京A股', '全部A股', '上证A股', '深证A股',
    '京市个股', '创业板', '科创板', 'ETF基金', 'LOF', '分级',
})

#: 热点主题子项：父节点固定，值是该子页在列表页里的口径键
HOT_THEME_PARENT = '热点主题'
HOT_THEME_ITEMS: dict[str, str] = {
    '涨幅榜': 'pct', '涨跌幅榜': 'pct', '成交额榜': 'amount'}
#: 热门概念复用「行情 → 概念板块」页，不另造一份概念聚合
HOT_CONCEPT_ITEM = '热门概念'

#: 自选股子项：本地状态页（用户选择持久化到本地 JSON），值是该页的口径键
WATCH_PARENT = '自选股'
WATCH_ITEMS: dict[str, str] = {'我的自选': 'mine'}

#: 大盘指数：复用指数总览页，按 ``index_basic.category='宽基'`` 过滤（不另造指数表）
BROAD_INDEX_ITEM = '大盘指数'

#: 发现子项：估值分析复用 ``meta/financials/valuation_daily``，不另算估值
DISCOVER_PARENT = '发现'
VALUATION_ITEM = '估值分析'

#: 债券子项：国债 / 信用债（企业债）有中债源，可转债本地无源
BOND_PARENT = '债券'
BOND_ITEMS: dict[str, str] = {'国债': 'treasury', '企业债': 'credit'}

#: 新股子项：父节点固定，值是该子页在列表页里的口径键
NEW_STOCK_PARENT = '新股'
NEW_STOCK_ITEMS: dict[str, str] = {
    '新股上市': 'listing', '次新股': 'sub_new', '新股申购': 'ipo'}

#: 父节点点击后直接打开的列表页 ``(分组, 口径键)``
PARENT_ENTRY_PAGES: dict[str, tuple[str, str]] = {
    HOT_THEME_PARENT: ('hot_theme', 'pct'),
    NEW_STOCK_PARENT: ('new_stock', 'listing'),
}

#: 本地确定无源的入口：父节点 → 子项（点击只提示，不发请求、不造占位数据）
NO_SOURCE_ITEMS: dict[str, frozenset[str]] = {
    HOT_THEME_PARENT: frozenset({'资金流入'}),
    '港股': frozenset({'港股通', '恒生指数'}),
    # 2026-12-22：本地 data/ 无期权合约与期权行情，tools/ 也无采集入口
    '期权': frozenset({'上证50ETF期权', '沪深300ETF期权'}),
    # 本地 stock_basic 只有北交所（365 条），无新三板挂牌分层数据
    '新三板': frozenset({'精选层', '创新层', '基础层'}),
    # 本地无研报/盈利预测正文表，research_inputs 只有因子型月频面板
    DISCOVER_PARENT: frozenset({'研报中心'}),
    # 可转债：本地无转债名录与行情（债券页只覆盖中债指数与收益率曲线）
    BOND_PARENT: frozenset({'可转债'}),
}

#: 本地确定无源的父节点 → 提示语（子项全部无源时点父节点也给同一提示）
NO_SOURCE_PARENTS: dict[str, str] = {
    '港股': '港股：本地无港股名录与行情，暂无数据源',
    '期权': '期权：本地无期权合约与期权行情，暂无数据源',
    '新三板': '新三板：本地只有北交所名录与行情，无新三板挂牌数据，暂无数据源',
}


def is_nav_item_supported(text: str, parent_text: str = '') -> bool:
    """该导航条目当前是否有处理分支（决定是否置灰）。"""
    text = str(text or '').strip()
    parent_text = str(parent_text or '').strip()
    if text == '财务分析':
        return True
    if text in WATCH_ITEMS and parent_text == WATCH_PARENT:
        return True
    if text in (BROAD_INDEX_ITEM, VALUATION_ITEM):
        return True
    if parent_text == BOND_PARENT and text in BOND_ITEMS:
        return True
    if text in SECTOR_ITEMS and parent_text in SECTOR_PARENTS:
        return True
    if text == HOT_CONCEPT_ITEM and parent_text == HOT_THEME_PARENT:
        return True
    if parent_text == HOT_THEME_PARENT and text in HOT_THEME_ITEMS:
        return True
    if parent_text == NEW_STOCK_PARENT and text in NEW_STOCK_ITEMS:
        return True
    if text in PARENT_ENTRY_PAGES:
        return True
    return text in INDEX_ITEMS or text in STOCK_ITEMS


def is_no_source_item(text: str, parent_text: str = '') -> bool:
    """该条目是否属「本地确定无源」（置灰文案与未实现区分开）。"""
    text = str(text or '').strip()
    parent_text = str(parent_text or '').strip()
    if text in NO_SOURCE_PARENTS:
        return True
    return text in NO_SOURCE_ITEMS.get(parent_text, frozenset())


def nav_item_tooltip(text: str, parent_text: str = '') -> str:
    """未接入条目的提示文案；已接入条目返回空串。"""
    if is_nav_item_supported(text, parent_text):
        return ''
    return (NO_SOURCE_TOOLTIP if is_no_source_item(text, parent_text)
            else UNIMPLEMENTED_TOOLTIP)


def select_tab(tabs, target, title: str = '') -> bool:
    """按控件身份切页签，找不到再按标题匹配；绝不按固定索引切页。

    页签插入/重排后身份匹配仍然成立；``tabs`` 只需实现 ``count`` /
    ``widget`` / ``tabText`` / ``setCurrentWidget``，因此可脱离 Qt 单测。
    """
    if tabs is None or target is None:
        return False
    try:
        count = int(tabs.count())
    except (AttributeError, TypeError, ValueError):
        return False
    for index in range(count):
        if tabs.widget(index) is target:
            tabs.setCurrentWidget(target)
            return True
    if title:
        for index in range(count):
            if str(tabs.tabText(index)) == title:
                tabs.setCurrentWidget(tabs.widget(index))
                return True
    return False
