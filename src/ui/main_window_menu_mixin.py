#!/usr/bin/env python3

"""
主窗口菜单与工具栏 Mixin：菜单栏、菜单动作与工具栏创建。
"""

from typing import Any

from PySide6.QtCore import QSize, Qt
from PySide6.QtGui import QAction
from PySide6.QtWidgets import (
    QPushButton,
    QSizePolicy,
    QWidget,
)

from src.ui.navigation_entries import (
    UNIMPLEMENTED_TOOLTIP as UNIMPLEMENTED_TOOLTIP_TEXT,
)
from src.ui.theme_manager import HighlightTabBar, is_dark_palette
from src.utils.logger import logger


class MainWindowMenuMixin:
    """主窗口菜单栏与工具栏构建。

    未接实现的入口一律以 callback=None 声明，由 add_menu_actions 统一置灰
    并写入「未实现」提示，避免界面看起来可点、点击后只静默打日志。
    """

    # 由宿主 MainWindow（QMainWindow + 其余 mixin）提供；仅供类型检查，不在此创建
    action_manager: Any
    addToolBar: Any
    data_view_manager: Any
    menuBar: Any
    statusBar: Any
    show_market_list_page: Any
    tab_widget: Any

    #: 未实现入口的统一提示文案（与左侧导航共用同一份常量）
    UNIMPLEMENTED_TOOLTIP = UNIMPLEMENTED_TOOLTIP_TEXT

    def create_menu_bar(self) -> None:
        """
        创建菜单栏
        """
        menu_bar = self.menuBar()

        # 行情菜单
        market_menu = menu_bar.addMenu("行情")
        self.add_menu_actions(market_menu, [
            ("自选股", None),
            ("全景图", None),
            ("沪深京指数", self.open_market_overview),
            ("沪深京个股", None),
        ])

        # 交易菜单
        trade_menu = menu_bar.addMenu("交易")
        self.add_menu_actions(trade_menu, [
            ("传统交易", None),
            ("条件单", None),
            ("新股申购", self.open_new_stock_page),
        ])

        # 发现菜单
        discovery_menu = menu_bar.addMenu("发现")
        self.add_menu_actions(discovery_menu, [
            ("热点主题", self.open_hot_theme_page),
            ("资金流向", None),
            ("研报中心", None),
        ])

        # 资讯菜单
        info_menu = menu_bar.addMenu("资讯")
        self.add_menu_actions(info_menu, [
            ("财经新闻", None),
            ("公司公告", None),
            ("行业资讯", None),
        ])

        # 数据菜单
        data_menu = menu_bar.addMenu("数据")
        self.add_menu_actions(data_menu, [
            ("宏观数据", None),
            ("财务数据", lambda: self.show_finance_tab()
             if hasattr(self, 'show_finance_tab') else None),
            ("技术指标", None),
            ("盘后数据下载", None),
        ])

        # 特色功能菜单
        feature_menu = menu_bar.addMenu("特色功能")
        self.add_menu_actions(feature_menu, [
            ("自动交易", None),
        ])

        # 量化分析菜单
        quant_menu = menu_bar.addMenu("量化分析")
        self.add_menu_actions(quant_menu, [
            ("回测工作台", self.open_quant_workbench),
            ("策略试算", self.open_strategy_lab),
            ("策略回测", self.action_manager.on_strategy_backtest),
            ("股票推荐", self.action_manager.on_stock_recommendation),
            ("因子分析", self.action_manager.on_factor_analysis),
        ])

        # 系统菜单
        system_menu = menu_bar.addMenu("系统")
        self.add_menu_actions(system_menu, [
            ("设置", None),
            ("关于", None),
            ("退出", self.action_manager.on_exit),
        ])

        # 窗口菜单已在__init__方法中创建，此处不再重新创建

    def add_menu_actions(self, menu, actions):
        """
        向菜单添加动作

        Args:
            menu: 菜单对象
            actions: 动作列表，每个动作是一个元组(名称, 回调函数, 图标名称)；
                     callback 为 None 表示该入口尚未实现，动作会被置灰并标注提示
        """

        # 图标映射字典
        icon_map = {
            # 行情菜单图标
            "自选股": "📋",
            "全景图": "🌐",
            "沪深京指数": "📊",
            "沪深京个股": "📈",

            # 交易菜单图标
            "传统交易": "💱",
            "条件单": "🎯",
            "新股申购": "📝",

            # 发现菜单图标
            "热点主题": "🔥",
            "资金流向": "💹",
            "研报中心": "📄",

            # 资讯菜单图标
            "财经新闻": "📰",
            "公司公告": "📢",
            "行业资讯": "📊",

            # 数据菜单图标
            "宏观数据": "📈",
            "财务数据": "💰",
            "技术指标": "📊",
            "盘后数据下载": "💾",

            # 特色功能菜单图标
            "自动交易": "🤖",

            # 量化分析菜单图标
            "回测工作台": "🧪",
            "策略试算": "🎛",
            "策略回测": "📊",
            "股票推荐": "⭐",
            "因子分析": "🔍",

            # 系统菜单图标
            "设置": "⚙️",
            "关于": "ℹ️",
            "退出": "🚪"
        }

        for item in actions:
            if len(item) == 2:
                name, callback = item
                icon_name = None
            elif len(item) == 3:
                name, callback, icon_name = item
            else:
                continue

            if icon_name or name in icon_map:
                icon_char = icon_map.get(name, icon_name)
                if icon_char:
                    # 使用Unicode图标
                    action = QAction(f"{icon_char} {name}", self)
                else:
                    action = QAction(name, self)
            else:
                action = QAction(name, self)

            if callback is None:
                action.setEnabled(False)
                action.setToolTip(self.UNIMPLEMENTED_TOOLTIP)
            else:
                action.triggered.connect(callback)
            menu.addAction(action)

    def open_market_overview(self) -> None:
        """菜单「行情 → 沪深京指数」：回到原行情内容后展示指数总览。"""
        if hasattr(self, 'show_market_content'):
            self.show_market_content(clear_nav_selection=True)
        self.data_view_manager.show_index_overview()

    def open_hot_theme_page(self) -> None:
        """菜单「发现 → 热点主题」：打开热点主题页签（默认涨幅榜）。"""
        self.show_market_list_page('hot_theme', 'pct')

    def open_new_stock_page(self) -> None:
        """菜单「交易 → 新股申购」：打开新股页签（默认新股上市）。"""
        self.show_market_list_page('new_stock', 'listing')

    def open_quant_workbench(self) -> None:
        """打开「回测工作台」标签页（新建回测 / 运行队列 / 结果看板 / 运行清单）。

        标签页内嵌本地回环页面，与浏览器通道共用同一份视图与队列；
        重复点击只切回已存在的标签页，不会新起第二个。
        """
        tab = getattr(self, 'quant_workbench_tab', None)
        if tab is None:
            from src.ui.workbench.tab import create_workbench_tab

            tab = create_workbench_tab(self.tab_widget)
            if tab is None:
                self.statusBar().showMessage('回测工作台不可用：当前环境缺少 QtWebEngine', 5000)
                return
            self.quant_workbench_tab = tab
            self.tab_widget.addTab(tab, '回测工作台')
        self.tab_widget.setCurrentWidget(tab)
        self.statusBar().showMessage('回测工作台：新建回测 / 运行队列 / 结果看板 / 运行清单', 3000)

    def open_strategy_lab(self) -> None:
        """打开「策略试算」标签页：结构化条件 → 复用既有引擎 → 净值与指标。

        页面为原生 Qt 控件（非内嵌网页），字段与运算符只能从白名单下拉中选择；
        重复点击只切回已存在的标签页，不会新起第二个。
        """
        tab = getattr(self, 'strategy_lab_tab', None)
        if tab is None:
            from src.ui.strategy_lab.tab import create_strategy_lab_tab

            tab = create_strategy_lab_tab(self.tab_widget)
            self.strategy_lab_tab = tab
            self.tab_widget.addTab(tab, '策略试算')
        self.tab_widget.setCurrentWidget(tab)
        self.statusBar().showMessage('策略试算：条件选股 + 月频回测 + 基准对比', 3000)

    def create_tool_bar(self) -> None:
        """
        创建工具栏
        """
        tool_bar = self.addToolBar("工具栏")
        tool_bar.setIconSize(QSize(16, 16))

        # 添加分隔符
        tool_bar.addSeparator()

        # 添加自选股按钮（未实现，置灰并标注）
        self.selected_btn = QPushButton("📋 自选股")
        self.selected_btn.setEnabled(False)
        self.selected_btn.setToolTip(self.UNIMPLEMENTED_TOOLTIP)
        tool_bar.addWidget(self.selected_btn)

        # 添加行情按钮（未实现，置灰并标注）
        self.market_btn = QPushButton("📊 行情")
        self.market_btn.setEnabled(False)
        self.market_btn.setToolTip(self.UNIMPLEMENTED_TOOLTIP)
        tool_bar.addWidget(self.market_btn)

        # 添加技术分析按钮
        self.tech_btn = QPushButton("📈 技术分析")
        self.tech_btn.clicked.connect(self.action_manager.on_technical_analysis)
        tool_bar.addWidget(self.tech_btn)

        # 添加分隔符
        tool_bar.addSeparator()

        # 添加刷新按钮（未实现，置灰并标注）
        refresh_btn = QPushButton("🔄 刷新")
        refresh_btn.setEnabled(False)
        refresh_btn.setToolTip(self.UNIMPLEMENTED_TOOLTIP)
        tool_bar.addWidget(refresh_btn)

        # 添加设置按钮（未实现，置灰并标注）
        settings_btn = QPushButton("⚙️ 设置")
        settings_btn.setEnabled(False)
        settings_btn.setToolTip(self.UNIMPLEMENTED_TOOLTIP)
        tool_bar.addWidget(settings_btn)

        # 标签栏放在工具栏同一行右侧：弹性占位把标签栏推到最右，窗口变窄时
        # 标签栏先收缩（超宽由 QTabBar 自己的滚动按钮处理），不挤压左侧按钮。
        spacer = QWidget()
        spacer.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Preferred)
        tool_bar.addWidget(spacer)

        self.tab_bar = HighlightTabBar(dark=is_dark_palette())
        self.tab_bar.setObjectName("mainTabBar")
        # 与改前 QTabWidget 内部标签栏一致：不撑满、不画基线、不省略文字；
        # 放不下时由 Qt 默认滚动按钮处理，不会挤压左侧工具栏控件。
        self.tab_bar.setExpanding(True)
        self.tab_bar.setDrawBase(False)
        self.tab_bar.setElideMode(Qt.TextElideMode.ElideNone)
        self.tab_bar.setUsesScrollButtons(True)
        self.tab_bar.setSizePolicy(QSizePolicy.Policy.Preferred, QSizePolicy.Policy.Preferred)
        tool_bar.addWidget(self.tab_bar)
