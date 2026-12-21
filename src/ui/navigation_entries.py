"""左侧导航与菜单的入口白名单（纯 Python，不依赖 Qt）。

作用有两个，且两处共用同一份判定，避免"导航树里点了、代码里没分支"：

1. 布局层建树时据此把未实现条目置灰并标注 ``UNIMPLEMENTED_TOOLTIP``；
2. 点击处理层对白名单外的文本直接忽略，不再静默回落到行情页。

菜单/工具栏的置灰文案也从这里取，保证两处提示一致。
"""

from __future__ import annotations

#: 未实现入口的统一提示（菜单、工具栏、导航树共用）
UNIMPLEMENTED_TOOLTIP = "未实现：该功能尚未接入，当前版本不可用"

#: 板块三页：父节点必须是「沪深京板块」，值是该页在 MarketStackPage 里的下标
SECTOR_PARENT = '沪深京板块'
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


def is_nav_item_supported(text: str, parent_text: str = '') -> bool:
    """该导航条目当前是否有处理分支（决定是否置灰）。"""
    text = str(text or '').strip()
    parent_text = str(parent_text or '').strip()
    if text == '财务分析':
        return True
    if text in SECTOR_ITEMS and parent_text == SECTOR_PARENT:
        return True
    return text in INDEX_ITEMS or text in STOCK_ITEMS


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
