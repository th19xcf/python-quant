#!/usr/bin/env python3

"""
主窗口整体布局 Mixin：UI 初始化编排、左右分割布局、行情页、财务页与状态栏。
"""

import contextlib
import threading
from datetime import date, datetime
from typing import Any, cast

from PySide6.QtCore import QObject, QSize, Qt, QTimer, Signal
from PySide6.QtGui import QAction, QActionGroup
from PySide6.QtWidgets import (
    QAbstractItemView,
    QFrame,
    QHeaderView,
    QLabel,
    QMenu,
    QProgressBar,
    QScrollArea,
    QSizePolicy,
    QSplitter,
    QStatusBar,
    QTableWidget,
    QTreeWidget,
    QTreeWidgetItem,
    QVBoxLayout,
    QWidget,
)

from src.ui.advice.tokens import TOKENS, palette_for
from src.ui.data_market_renderer import (
    UPDOWN_COLOR_DOWN,
    UPDOWN_COLOR_FLAT,
    UPDOWN_COLOR_UP,
)
from src.ui.navigation_entries import nav_item_tooltip
from src.ui.state import app_state
from src.ui.tabbed_page_container import TabbedPageContainer
from src.ui.table_sizing import FIXED_ROW_HEIGHT, SEQ_COLUMN_WIDTH
from src.ui.theme_manager import SidebarItemDelegate, is_dark_palette, sidebar_qss
from src.utils.logger import logger


class _MarketInfoBridge(QObject):
    """主线程侧的信号桥：后台线程取完数后经它把结果投递回 GUI 线程。"""

    finished = Signal(object)


def _fetch_market_quotes(
    index_service: Any, codes: tuple[tuple[str, str], ...]
) -> list[tuple[str, dict[str, Any] | None]]:
    """抓取状态栏指数行情（在守护线程执行，禁止在此触碰 Qt 控件）。

    盘中快照是外网请求（连接 3s / 读 5s），放在 GUI 主线程会让界面在刷新时
    卡死；这里只做取数，结果由调用方经 ``_MarketInfoBridge`` 回到主线程渲染。
    """
    results: list[tuple[str, dict[str, Any] | None]] = []
    get_intraday = getattr(index_service, 'get_intraday_quote', None)
    for ts_code, name in codes:
        quote = None
        if callable(get_intraday):
            try:
                quote = get_intraday(ts_code)
            except (OSError, RuntimeError, ValueError) as exc:
                logger.warning(f"状态栏读取 {ts_code} 实时行情失败: {exc}")
                quote = None
        if quote is None:
            try:
                quote = index_service.get_latest_quote(ts_code)
            except (OSError, RuntimeError, ValueError) as exc:
                logger.warning(f"状态栏读取 {ts_code} 最新行情失败: {exc}")
                results.append((name, None))
                continue
        results.append((name, quote))
    return results


class MainWindowLayoutMixin:
    """主窗口骨架布局：导航栏、中央标签页、右侧信息栏与状态栏。"""

    # 状态栏展示的指数：(ts_code, 显示名)
    # 只保留被生产链路消费的代码：000001.SH 是交易日历与体检主源，399001.SZ 是
    # 分层/会话台账的日历第二源；399006.SZ 无基准、策略、回测消费者，已从状态栏移除
    # （数据侧采集与体检清单不变，判定依据见 docs/evidence/20261216/状态栏指数取舍_2026-12-16.md）
    STATUS_BAR_INDEX_CODES = (
        ('000001.SH', '上证指数'),
        ('399001.SZ', '深证成指'),
    )
    # 状态栏指数刷新间隔：日更在收盘后写回本地日线，5 分钟内即可显示新值
    STATUS_BAR_REFRESH_MS = 300_000
    # 盘中实时快照刷新间隔：交易时段 15 秒一次；非交易时段回落日线间隔，不请求外网
    STATUS_BAR_INTRADAY_REFRESH_MS = 15_000
    # 状态栏时钟刷新间隔：按秒显示真实本地时间
    STATUS_BAR_CLOCK_REFRESH_MS = 1_000
    # 状态栏连接状态刷新间隔：与时钟解耦，避免每秒读盘
    STATUS_BAR_CONNECTION_REFRESH_MS = 60_000
    # 连接判活阈值：最新日线日期距今超过该自然日数即判数据异常（覆盖周末与长假）
    STATUS_BAR_STALE_DAYS = 10

    # 由宿主 MainWindow（QMainWindow + 其余 mixin）提供；仅供类型检查，不在此创建
    _market_info_thread: _MarketInfoBridge | None
    _market_info_worker: threading.Thread | None
    create_indicator_menu: Any
    create_menu_bar: Any
    create_tool_bar: Any
    indicator_interaction_manager: Any
    setCentralWidget: Any
    setStatusBar: Any
    table_interaction_manager: Any

    def init_ui(self):
        """
        初始化UI组件（委托给UI管理器）
        """
        # 如果有ui_manager，则使用它，否则直接调用impl
        if hasattr(self, 'ui_manager'):
            return self.ui_manager.init_ui()
        return self._init_ui_impl()

    def _init_ui_impl(self) -> None:
        """
        初始化UI组件
        """
        # 初始化缺失的属性
        self.current_stock_data = None

        # 初始化窗口菜单
        self.current_window_count = 3
        host = cast(QWidget, self)  # 运行时宿主是 QMainWindow；mixin 自身不是 QObject
        self.window_menu = QMenu(host)
        self.window_actions = []

        # 创建QActionGroup，确保单选效果
        self.window_action_group = QActionGroup(host)
        self.window_action_group.setExclusive(True)

        for i in range(1, 10):  # 最大选择9个窗口
            action = QAction(f'{i}个窗口', host)
            action.setCheckable(True)
            action.setActionGroup(self.window_action_group)
            if i == self.current_window_count:  # 使用当前窗口数量作为默认选择
                action.setChecked(True)
            action.triggered.connect(lambda checked, w=i: self.indicator_interaction_manager.on_window_count_changed(w, checked))
            self.window_menu.addAction(action)
            self.window_actions.append(action)

        self.current_selected_window = 1
        # 保存每个窗口当前显示的指标
        self.window_indicators = {
            1: "MA",  # K线图默认显示MA指标
            2: "VOL",  # 成交量图默认显示成交量
            3: "KDJ"  # 第三个窗口默认显示KDJ指标
        }
        # 初始化指标菜单
        self.create_indicator_menu()

        # 创建菜单栏
        self.create_menu_bar()

        # 创建工具栏
        self.create_tool_bar()

        # 创建中央部件
        central_widget = QWidget()
        self.setCentralWidget(central_widget)

        # 创建主布局
        main_layout = QVBoxLayout(central_widget)

        # 创建主分割器（左右布局）
        main_splitter = QSplitter(Qt.Orientation.Horizontal)
        main_layout.addWidget(main_splitter)

        # 创建左侧导航栏
        self.create_left_navigation(main_splitter)

        # 创建中间和右侧的分割器
        center_right_splitter = QSplitter(Qt.Orientation.Horizontal)
        main_splitter.addWidget(center_right_splitter)

        # 设置分割器比例
        main_splitter.setSizes([205, 1195])

        # 创建中间主区域
        self.create_center_area(center_right_splitter)

        # 创建右侧信息栏
        self.create_right_area(center_right_splitter)

        # 设置中间和右侧分割器比例，初始最小化右侧区域
        center_right_splitter.setSizes([1200, 0])

        # 创建状态栏
        self.create_status_bar()

    def create_left_navigation(self, parent):
        """
        创建左侧导航栏

        Args:
            parent: 父部件
        """
        left_widget = QWidget()
        left_widget.setObjectName("navPanel")
        left_layout = QVBoxLayout(left_widget)
        left_layout.setContentsMargins(0, 0, 0, 0)
        left_layout.setSpacing(0)

        # 创建导航树：样式与绘制委托统一在 theme_manager 里，深浅主题共用一套结构
        self.nav_tree = QTreeWidget()
        self.nav_tree.setObjectName("navTree")
        self.nav_tree.setHeaderHidden(True)
        self.nav_tree.setIndentation(12)
        self.nav_tree.setIconSize(QSize(16, 16))
        self.nav_tree.setFrameShape(QFrame.NoFrame)
        # 视口开启鼠标跟踪与 hover 事件，条目悬停高亮才会被委托收到
        self.nav_tree.viewport().setMouseTracking(True)
        self.nav_tree.viewport().setAttribute(Qt.WidgetAttribute.WA_Hover, True)
        self.nav_tree.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        # 列宽撑满视口，悬停/选中高亮块才能铺满整行
        self.nav_tree.header().setStretchLastSection(True)
        self.nav_tree.header().setSectionResizeMode(0, QHeaderView.ResizeMode.Stretch)

        dark = is_dark_palette()
        left_widget.setStyleSheet(sidebar_qss(dark))
        self.nav_tree.setItemDelegate(SidebarItemDelegate(self.nav_tree, dark=dark))

        # 添加导航项
        self.add_nav_item(self.nav_tree, "自选股", ["我的自选", "自定义板块1", "自定义板块2"])
        self.add_nav_item(self.nav_tree, "全景图", ["大盘指数", "行业板块", "概念板块"])
        self.add_nav_item(self.nav_tree, "沪深京指数", ["沪市指数", "深市指数", "京市指数", "创业板指", "科创板指"])
        # 板块三页在行情页内部用堆叠容器显示，这里保留导航节点供直接跳转
        self.sector_nav_node = self.add_nav_item(
            self.nav_tree, "沪深京板块", ["行业板块", "概念板块", "地域板块"])
        self.add_nav_item(self.nav_tree, "沪深京个股", ["全部A股", "上证A股", "深证A股", "京市个股", "创业板", "科创板"])
        self.add_nav_item(self.nav_tree, "热点主题", ["热门概念", "资金流入", "涨跌幅榜"])
        self.add_nav_item(self.nav_tree, "新股", ["新股申购", "新股上市", "次新股"])
        self.add_nav_item(self.nav_tree, "港股", ["港股通", "恒生指数"])
        self.add_nav_item(self.nav_tree, "期权", ["上证50ETF期权", "沪深300ETF期权"])
        self.add_nav_item(self.nav_tree, "ETF", ["ETF基金"])
        self.add_nav_item(self.nav_tree, "基金", ["LOF", "分级"])
        self.add_nav_item(self.nav_tree, "债券", ["国债", "企业债", "可转债"])
        self.add_nav_item(self.nav_tree, "新三板", ["精选层", "创新层", "基础层"])
        self.add_nav_item(self.nav_tree, "发现", ["研报中心", "财务分析", "估值分析"])

        # 连接导航项点击信号
        self.nav_tree.itemClicked.connect(self.data_view_manager.handle_nav_item_clicked)

        left_layout.addWidget(self.nav_tree)
        parent.addWidget(left_widget)

    def add_nav_item(self, parent, title, children):
        """
        添加导航项

        Args:
            parent: 父部件
            title: 导航项标题
            children: 子项列表
        """
        item = QTreeWidgetItem(parent)
        item.setText(0, title)

        for child in children:
            child_item = QTreeWidgetItem(item)
            child_item.setText(0, child)
            # 未接入条目置灰并给统一提示：未实现 / 暂无数据源两种文案
            tooltip = nav_item_tooltip(child, title)
            if tooltip:
                child_item.setFlags(child_item.flags() & ~Qt.ItemFlag.ItemIsEnabled)
                child_item.setToolTip(0, tooltip)

        # 展开第一项
        if title == "自选股":
            item.setExpanded(True)
        return item

    def create_center_area(self, parent):
        """
        创建中间主区域

        Args:
            parent: 父部件
        """
        center_widget = QWidget()
        center_layout = QVBoxLayout(center_widget)
        # 上下外边距归零：页面容器与左侧导航面板同顶同底，
        # 左右保留原边距，不动横向版式。
        margins = center_layout.contentsMargins()
        center_layout.setContentsMargins(margins.left(), 0, margins.right(), 0)

        # 页面容器只放页面内容；标签栏已由 create_tool_bar 放进工具栏行，
        # 这里不再保留 QTabWidget 顶部标签条，页面区因此多出约一条标签栏高度。
        self.tab_widget = TabbedPageContainer(self.tab_bar)
        center_layout.addWidget(self.tab_widget)
        # 再次点击顶层「行情」标签时回到原行情内容（同时清掉导航选中态）
        self.tab_bar.tabBarClicked.connect(self._on_top_tab_clicked)

        # 添加行情标签页
        self.market_tab = QWidget()
        self.tab_widget.addTab(self.market_tab, "行情")
        self.create_market_tab()

        # 添加技术分析标签页
        self.tech_tab = QWidget()
        self.tab_widget.addTab(self.tech_tab, "技术分析")
        self.create_tech_tab()

        # 添加财务分析标签页
        self.finance_tab = QWidget()
        self.tab_widget.addTab(self.finance_tab, "财务分析")
        self.create_finance_tab()

        # 添加每日推荐标签页（追加在末尾，保持技术分析页 index=1）
        self.advice_tab = QWidget()
        self.tab_widget.addTab(self.advice_tab, "每日推荐")
        self.create_advice_tab()

        # 添加市场趋势标签页（继续追加在末尾，不改变既有页 index）
        self.market_trend_tab = QWidget()
        self.tab_widget.addTab(self.market_trend_tab, "市场趋势")
        self.create_market_trend_tab()

        # 添加风格轮动标签页（紧随市场趋势之后：大势 → 风格 → 行业）
        self.style_rotation_tab = QWidget()
        self.tab_widget.addTab(self.style_rotation_tab, "风格轮动")
        self.create_style_rotation_tab()

        # 添加行业热度标签页（紧随风格轮动之后）
        self.industry_heat_tab = QWidget()
        self.tab_widget.addTab(self.industry_heat_tab, "行业热度")
        self.create_industry_heat_tab()

        # 添加仓位与风控标签页（紧随行业热度之后）
        self.portfolio_risk_tab = QWidget()
        self.tab_widget.addTab(self.portfolio_risk_tab, "仓位与风控")
        self.create_portfolio_risk_tab()

        # 添加收益归因标签页（紧随仓位与风控之后）
        self.attribution_tab = QWidget()
        self.tab_widget.addTab(self.attribution_tab, "收益归因")
        self.create_attribution_tab()

        # 添加模型操作清单标签页（紧随收益归因之后）
        self.action_list_tab = QWidget()
        self.tab_widget.addTab(self.action_list_tab, "模型操作清单")
        self.create_action_list_tab()

        # 添加 ETF 仓位择时标签页（紧随模型操作清单之后）
        self.etf_timing_tab = QWidget()
        self.tab_widget.addTab(self.etf_timing_tab, "ETF仓位择时")
        self.create_etf_timing_tab()

        parent.addWidget(center_widget)

    def create_market_tab(self) -> None:
        """
        创建行情标签页：原行情内容 + 行业 / 概念 / 地域三个板块页（堆叠切换，无二级标签栏）
        """
        from src.ui.sector import MarketStackPage

        outer_layout = QVBoxLayout(self.market_tab)
        # 与左侧导航面板同顶同底：上下外边距归零，左右保留原边距
        margins = outer_layout.contentsMargins()
        outer_layout.setContentsMargins(margins.left(), 0, margins.right(), 0)

        # 原行情内容整体作为堆叠容器第 0 页（默认显示），其后追加三个板块页
        self.market_content = QWidget()
        market_layout = QVBoxLayout(self.market_content)
        market_layout.setContentsMargins(0, 0, 0, 0)

        # 创建进度条
        self.market_progress_bar = QProgressBar()
        self.market_progress_bar.setRange(0, 100)
        self.market_progress_bar.setValue(0)
        self.market_progress_bar.setVisible(False)  # 初始隐藏
        self.market_progress_bar.setStyleSheet("QProgressBar { height: 8px; background-color: #222; border: 1px solid #444; border-radius: 4px; text-align: left; text-indent: 10px; } QProgressBar::chunk { background-color: #00BFFF; border-radius: 0; margin: 0; }")
        market_layout.addWidget(self.market_progress_bar)
        # 设置进度条的大小策略，确保它在水平方向上拉伸
        self.market_progress_bar.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Fixed)

        # 创建股票列表
        self.stock_table = QTableWidget()
        self.stock_table.setColumnCount(13)  # 调整为通达信日线数据实际包含的字段
        self.stock_table.setHorizontalHeaderLabels([
            "日期", "代码", "名称", "涨跌幅%", "现价", "涨跌", "总量", "成交额", "今开", "最高", "最低", "昨收", "振幅%"
        ])

        # 列宽由 data_market_renderer 按每列最长内容实测（见 table_sizing 统一口径）

        # 设置表格为只读模式
        self.stock_table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)

        # 初始化排序状态跟踪
        self.column_sort_states: dict[int, Any] = {}  # 保存每列的排序状态：0=未排序，1=升序，2=降序
        self.current_sorted_column = -1  # 当前排序的列

        self.stock_table.horizontalHeader().sectionClicked.connect(self.table_interaction_manager.on_header_clicked)
        self.stock_table.cellDoubleClicked.connect(self.table_interaction_manager.on_stock_double_clicked)

        # 初始状态禁用默认排序
        self.stock_table.setSortingEnabled(False)

        # 表头作为序号列：宽 50、居中、按显示行序自动重编；大表固定行高 32px
        vertical = self.stock_table.verticalHeader()
        vertical.setVisible(True)
        vertical.setFixedWidth(SEQ_COLUMN_WIDTH)
        vertical.setDefaultAlignment(Qt.AlignmentFlag.AlignCenter)
        vertical.setSectionResizeMode(QHeaderView.ResizeMode.Fixed)
        vertical.setDefaultSectionSize(FIXED_ROW_HEIGHT)
        self.stock_table.setCornerButtonEnabled(False)
        self.stock_table.setWordWrap(False)
        self.stock_table.setAlternatingRowColors(False)
        self.stock_table.setShowGrid(True)

        # 底色与表头同色，与「市场趋势」等新页面的表格口径一致
        pal = palette_for('dark' if is_dark_palette() else 'light')
        self.stock_table.setStyleSheet(f"""
            QTableWidget {{
                background-color: {pal.card};
                color: {pal.text};
                gridline-color: {pal.faint};
                font-family: {TOKENS.font_family};
                font-size: {TOKENS.font_body}px;
            }}
            QTableWidget::item {{
                padding: 4px 6px;
                background-color: {pal.card};
            }}
            QHeaderView {{
                background-color: {pal.card};
            }}
            QHeaderView::section {{
                background-color: {pal.card};
                color: {pal.muted};
                border: none;
                border-bottom: 1px solid {pal.border};
                border-right: 1px solid {pal.border};
                font-weight: 600;
                padding: 6px 8px;
            }}
            QTableCornerButton::section {{
                background-color: {pal.card};
                border: none;
            }}
            QTableWidget::item:selected {{
                background-color: {pal.selection};
                color: {pal.text};
            }}
        """)


        market_layout.addWidget(self.stock_table)

        # 行情内容装配完成后作为堆叠容器第 0 页挂进行情页
        self.market_stack_page = MarketStackPage(self.market_content, host=self)
        outer_layout.addWidget(self.market_stack_page)

    def create_finance_tab(self) -> None:
        """
        创建财务分析标签页：财务指标 + 近期资讯，按需后台取数。
        """
        from src.ui.finance import FinancePage

        finance_layout = QVBoxLayout(self.finance_tab)
        finance_layout.setContentsMargins(0, 0, 0, 0)
        self.finance_page = FinancePage(host=self, parent=self.finance_tab)

        # 整页套竖向滚动容器：该页最小高度约 570px，不套滚动会成为「每日推荐」
        # 之后新的窗口最小高度瓶颈，技术分析页仍无法在 1024×600 下完整显示。
        self.finance_scroll_area = QScrollArea()
        self.finance_scroll_area.setWidgetResizable(True)
        self.finance_scroll_area.setFrameShape(QFrame.Shape.NoFrame)
        self.finance_scroll_area.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAsNeeded)
        self.finance_scroll_area.setVerticalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAsNeeded)
        self.finance_scroll_area.setWidget(self.finance_page)
        finance_layout.addWidget(self.finance_scroll_area)

        # 页签切到财务分析时才触发加载，避免后台无谓请求
        with contextlib.suppress(RuntimeError, TypeError):
            self.tab_widget.currentChanged.connect(self._on_finance_tab_changed)

    def _on_finance_tab_changed(self, index: int) -> None:
        """仅在当前页签就是财务分析时加载，避免其他页签切换误触。"""
        page = getattr(self, 'finance_page', None)
        if page is None:
            return
        if self.tab_widget.widget(index) is not self.finance_tab:
            return
        try:
            page.refresh_if_needed()
        except RuntimeError as exc:
            logger.error(f"财务分析页刷新失败: {exc}")

    def show_finance_tab(self) -> None:
        """统一入口：菜单/导航需要打开财务分析窗口时调用。"""
        page = getattr(self, 'finance_page', None)
        if page is None:
            logger.warning("财务分析页尚未初始化")
            return
        self.tab_widget.setCurrentWidget(self.finance_tab)
        try:
            page.refresh_if_needed()
        except RuntimeError as exc:
            logger.error(f"财务分析页刷新失败: {exc}")

    def create_right_area(self, parent):
        """
        创建右侧信息栏

        Args:
            parent: 父部件
        """
        right_widget = QWidget()
        right_layout = QVBoxLayout(right_widget)

        # 创建K线图区域
        kline_widget = QWidget()
        kline_layout = QVBoxLayout(kline_widget)

        kline_label = QLabel("K线图区域")
        kline_label.setAlignment(Qt.AlignCenter)
        kline_label.setStyleSheet("font-size: 16px; color: #666; background-color: #f0f0f0;")
        kline_layout.addWidget(kline_label)

        right_layout.addWidget(kline_widget)

        # 创建成交量图区域
        volume_widget = QWidget()
        volume_layout = QVBoxLayout(volume_widget)

        volume_label = QLabel("成交量图区域")
        volume_label.setAlignment(Qt.AlignCenter)
        volume_label.setStyleSheet("font-size: 16px; color: #666; background-color: #f5f5f5;")
        volume_layout.addWidget(volume_label)

        right_layout.addWidget(volume_widget)

        parent.addWidget(right_widget)

    def create_status_bar(self) -> None:
        """
        创建状态栏
        """
        status_bar = QStatusBar()
        self.setStatusBar(status_bar)

        # 添加状态栏信息：数值取自本地日线最新收盘，不再写死
        self.market_info_label = QLabel("指数行情加载中…")
        # 富文本只为给数值与涨跌幅上色，指数名与日期保持中性色
        self.market_info_label.setTextFormat(Qt.TextFormat.RichText)
        status_bar.addWidget(self.market_info_label)

        # 当前标的：与行情页/技术分析页/收益归因页共用 AppState，页面间不再各存一份
        stock_separator = QLabel(" | ")
        status_bar.addWidget(stock_separator)
        self.stock_context_label = QLabel("标的：—")
        self.stock_context_label.setObjectName('statusStockContext')
        self.stock_context_label.setToolTip("当前选中标的（跨页共用同一份状态）")
        status_bar.addWidget(self.stock_context_label)

        self._refresh_market_info()
        self._market_info_timer = QTimer(cast(QObject, self))
        self._market_info_timer.setInterval(self.STATUS_BAR_REFRESH_MS)
        self._market_info_timer.timeout.connect(self._refresh_market_info)
        self._market_info_timer.start()

        # 添加分隔符（使用QLabel作为分隔符）
        separator1 = QLabel(" | ")
        status_bar.addWidget(separator1)

        # 添加时间信息：真实当前时间，每秒刷新
        self.time_label = QLabel("")
        status_bar.addWidget(self.time_label)
        self._refresh_clock()
        self._clock_timer = QTimer(cast(QObject, self))
        self._clock_timer.setInterval(self.STATUS_BAR_CLOCK_REFRESH_MS)
        self._clock_timer.timeout.connect(self._refresh_clock)
        self._clock_timer.start()

        # 添加分隔符（使用QLabel作为分隔符）
        separator2 = QLabel(" | ")
        status_bar.addWidget(separator2)

        # 添加连接状态：按本地指数日线可读性与新鲜度判定，不写死
        self.connection_label = QLabel("检测中…")
        status_bar.addWidget(self.connection_label)

        # 数据基准日：取本地指数日线最新日期（与连接状态同一次读取，不额外读盘）
        data_basis_separator = QLabel(" | ")
        status_bar.addWidget(data_basis_separator)
        self.data_basis_label = QLabel("数据基准日：—")
        self.data_basis_label.setObjectName('statusDataBasis')
        self.data_basis_label.setToolTip("本地日线最新日期；回测/归因引用同一口径")
        status_bar.addWidget(self.data_basis_label)
        self._refresh_connection_status()
        self._connection_timer = QTimer(cast(QObject, self))
        self._connection_timer.setInterval(self.STATUS_BAR_CONNECTION_REFRESH_MS)
        self._connection_timer.timeout.connect(self._refresh_connection_status)
        self._connection_timer.start()

        # 添加分隔符（使用QLabel作为分隔符）
        separator3 = QLabel(" | ")
        status_bar.addWidget(separator3)

        # 添加进度条
        self.progress_bar = QProgressBar()
        self.progress_bar.setMaximumWidth(200)
        self.progress_bar.setMinimum(0)
        self.progress_bar.setMaximum(100)
        self.progress_bar.setValue(0)
        self.progress_bar.setVisible(False)  # 初始隐藏
        status_bar.addWidget(self.progress_bar)

        # 状态栏建好后订阅一次跨页状态，并立刻同步一次现值
        self._wire_app_state()

    # -------------------------------------------------- 跨页状态（AppState）
    def _wire_app_state(self) -> None:
        """订阅 AppState 并同步一次现值；窗口销毁时自动退订。"""
        self._app_state = app_state
        unsubscribe = app_state.subscribe(self._on_app_state_event)
        self._app_state_unsubscribe = unsubscribe
        destroyed = getattr(self, 'destroyed', None)
        if destroyed is not None:
            try:
                destroyed.connect(lambda *_: unsubscribe())
            except (RuntimeError, TypeError):
                pass
        self._on_app_state_event('all')

    def _on_app_state_event(self, event: str) -> None:
        """按事件只刷新对应控件：标的 chip / 加入回测按钮 / 状态栏两字段。"""
        try:
            state = self._app_state
            if event in ('all', 'stock'):
                stock = state.stock
                label = getattr(self, 'stock_context_label', None)
                if label is not None:
                    label.setText(f"标的：{stock.label() if stock else '—'}")
                button = getattr(self, 'add_to_backtest_btn', None)
                if button is not None:
                    button.setEnabled(stock is not None)
                self._apply_nav_context(state)
            if event in ('all', 'data_basis'):
                basis = state.data_basis
                label = getattr(self, 'data_basis_label', None)
                if label is not None:
                    label.setText(f"数据基准日：{basis.as_of if basis else '—'}")
        except RuntimeError:
            # 控件已销毁（窗口关闭/测试 deleteLater 后仍收到事件）：退订并放弃本轮
            unsubscribe = getattr(self, '_app_state_unsubscribe', None)
            if unsubscribe is not None:
                unsubscribe()

    def _apply_nav_context(self, state) -> None:
        """把 AppState 里的板块导航上下文落到主窗口（None 表示恢复默认列表）。"""
        context = state.nav_context
        stock = state.stock
        code = stock.code if stock is not None else ''
        if context is None:
            clear = getattr(self, 'clear_sector_nav_context', None)
            if clear is not None:
                clear()
            return
        setter = getattr(self, 'set_sector_nav_context', None)
        if setter is not None:
            setter(context, code)

    def _refresh_market_info(self) -> None:
        """盘中取实时快照、其余时段读日线收盘；全部取数失败时显示离线状态。

        「盘中」标注只有在 ``IndexService.session_status()`` 判定「交易日历命中
        当日为交易日 + 连续竞价时段」时才成立，本机时钟不再单独充当实时凭据；
        其余情况一律按日线（上一交易日收盘）口径标出 bar 日期。

        取数在守护线程执行、结果经 ``_MarketInfoBridge`` 回到主线程：盘中刷新
        间隔只有 15 秒，而实时快照是外网请求（连接 3s / 读 5s），同步执行会
        卡住 GUI 主线程。
        """
        index_service = getattr(self, 'index_service', None)
        label = getattr(self, 'market_info_label', None)
        if index_service is None or label is None:
            return

        # 刷新节奏跟随交易时段：盘中 15 秒，非交易时段回到日线间隔（不外呼）
        timer = getattr(self, '_market_info_timer', None)
        if timer is not None:
            is_trading = getattr(index_service, 'is_trading_session', None)
            trading = bool(is_trading()) if callable(is_trading) else False
            interval = (self.STATUS_BAR_INTRADAY_REFRESH_MS if trading
                        else self.STATUS_BAR_REFRESH_MS)
            if timer.interval() != interval:
                timer.setInterval(interval)

        # 上一轮还没取完就跳过：避免 15 秒定时器叠加出多条并发外网请求
        if getattr(self, '_market_info_thread', None) is not None:
            return

        bridge = _MarketInfoBridge()
        bridge.finished.connect(self._apply_market_info)
        bridge.finished.connect(self._on_market_info_finished)
        # 引用桥对象直到回调执行完，避免信号发出前被 GC
        self._market_info_thread = bridge
        self._market_info_worker = threading.Thread(
            target=self._market_info_worker_main,
            args=(bridge, index_service),
            name='status-bar-market-info',
            daemon=True,
        )
        self._market_info_worker.start()

    def _market_info_worker_main(self, bridge: _MarketInfoBridge, index_service: Any) -> None:
        """守护线程入口：取数完成后经信号桥回主线程；进程退出不等它。"""
        results: list[tuple[str, dict[str, Any] | None]] = []
        try:
            results = _fetch_market_quotes(index_service, self.STATUS_BAR_INDEX_CODES)
        except (OSError, RuntimeError, ValueError) as exc:
            logger.warning(f"状态栏指数行情取数失败: {exc}")
        finally:
            # 无论取数成功与否都要回主线程收尾，否则刷新标记永远不复位
            bridge.finished.emit(results)

    def _on_market_info_finished(self, _results: Any = None) -> None:
        """本轮渲染结束后释放引用，允许下一轮刷新重新启动。"""
        self._market_info_thread = None
        self._market_info_worker = None

    def _apply_market_info(self, results: list[tuple[str, Any]]) -> None:
        """把后台取回的指数行情渲染到状态栏（主线程执行）。"""
        label = getattr(self, 'market_info_label', None)
        if label is None:
            return

        parts: list[str] = []
        for name, quote in results:
            if quote is None:
                continue
            # 每个指数各自按自身涨跌幅取色：涨红、跌绿、平（0.00%）灰
            pct = float(quote['pct_chg'])
            if pct > 0:
                color = UPDOWN_COLOR_UP
            elif pct < 0:
                color = UPDOWN_COLOR_DOWN
            else:
                color = UPDOWN_COLOR_FLAT
            if quote.get('is_intraday') and quote.get('session_basis'):
                # 快照不含交易所时间戳：标注采样时刻，并以日历判定的时段作为凭据
                stamp = f"{quote['time'][:5]} 盘中"
            else:
                stamp = f"{quote['date'][5:]} 收盘"
            parts.append(
                f"{name}: <span style='color:{color}'>{quote['close']:.2f} "
                f"{pct:+.2f}%</span> ({stamp})")

        if parts:
            label.setText(" | ".join(parts))
            label.setToolTip(
                "「盘中」依据：项目交易日历判定当日为交易日且在连续竞价时段内，"
                "括号内为本机采样时刻（非交易所时间戳）；"
                "其余时段或非交易日为本地日线收盘口径。")
        else:
            # 显示指数实时与日线全部取不到：清空旧文本，禁止残留上一次的「实时」
            label.setText("指数行情：取数失败（离线）")
            label.setToolTip("显示指数的实时快照与本地日线均不可读，请检查本地数据与网络")

    def _refresh_clock(self) -> None:
        """状态栏时间显示真实本地时间（秒级刷新）。"""
        label = getattr(self, 'time_label', None)
        if label is not None:
            label.setText(datetime.now().strftime("%H:%M:%S"))

    def _refresh_connection_status(self) -> None:
        """按本地指数日线判活刷新连接状态。

        判据：能读到上证指数最新日线且日期距今不超过 ``STATUS_BAR_STALE_DAYS``
        自然日（覆盖周末与长假）→「已连接」；读不到 →「未连接」；能读但过旧或
        日期无法解析 →「数据异常」并带上最新日期。异常按日志告警不抛到 UI。
        """
        label = getattr(self, 'connection_label', None)
        if label is None:
            return
        index_service = getattr(self, 'index_service', None)
        if index_service is None:
            label.setText("未连接")
            label.setToolTip("未读到本地指数日线")
            return

        try:
            quote = index_service.get_latest_quote(self.STATUS_BAR_INDEX_CODES[0][0])
        except (OSError, RuntimeError, ValueError) as exc:
            logger.warning(f"状态栏连接判活读取本地行情失败: {exc}")
            label.setText("数据异常")
            label.setToolTip("读取本地指数日线出错或日期无法解析")
            return
        if quote is None:
            label.setText("未连接")
            label.setToolTip("未读到本地指数日线")
            return

        try:
            latest = datetime.strptime(quote['date'], '%Y-%m-%d').date()
        except (TypeError, ValueError):
            label.setText("数据异常")
            label.setToolTip("读取本地指数日线出错或日期无法解析")
            return

        # 同一份读取结果同时作为「数据基准日」的唯一来源（不额外读盘）
        app_state.set_data_basis(latest)

        if (date.today() - latest).days > self.STATUS_BAR_STALE_DAYS:
            label.setText(f"数据异常（最新 {quote['date']}）")
            label.setToolTip(f"本地日线最新日期 {quote['date']}，超过 "
                             f"{self.STATUS_BAR_STALE_DAYS} 天未更新")
        else:
            label.setText("已连接")
            label.setToolTip(f"本地日线最新日期 {quote['date']}")
