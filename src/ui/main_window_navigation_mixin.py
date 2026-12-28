#!/usr/bin/env python3

"""
主窗口导航 Mixin：股票/指数点击、导航树联动、键盘与按钮切换标的。
"""

import contextlib
from typing import Any

from PySide6.QtCore import Qt

from src.ui.navigation_entries import (
    BOND_ITEMS,
    BOND_PARENT,
    BROAD_INDEX_ITEM,
    HOT_CONCEPT_ITEM,
    HOT_THEME_ITEMS,
    HOT_THEME_PARENT,
    NEW_STOCK_ITEMS,
    NEW_STOCK_PARENT,
    NO_SOURCE_PARENTS,
    PARENT_ENTRY_PAGES,
    SECTOR_ITEMS,
    SECTOR_PARENTS,
    VALUATION_ITEM,
    WATCH_ITEMS,
    WATCH_PARENT,
    is_nav_item_supported,
    select_tab,
)
from src.utils.logger import logger


class MainWindowNavigationMixin:
    # 由宿主 MainWindow（QMainWindow + 其余 mixin）提供；仅供类型检查，不在此创建
    market_list_pages: Any
    market_tab: Any
    tab_widget: Any

    def on_stock_clicked(self, index):
        """
        Single click on stock list item
        """
        # Get data for the clicked row
        row = index.row()

        try:
            # Get stock code and name
            # Assuming code is in column 1 and name in column 2 (0-indexed)
            code_item = self.stock_table.item(row, 1)
            name_item = self.stock_table.item(row, 2)

            if code_item and name_item:
                code = code_item.text()
                name = name_item.text()

                # logger.info(f"Selected stock: {name}({code})")

                # Update status bar
                self.statusBar().showMessage(f"Selected: {name}({code})")

        except (OSError, RuntimeError, ValueError) as e:
            logger.error(f"Error handling stock click: {e}")

    def on_stock_double_clicked(self, index):
        """
        Double click on stock list item
        """
        row = index.row()

        try:
            # Get stock code and name
            code_item = self.stock_table.item(row, 1)
            name_item = self.stock_table.item(row, 2)

            if code_item and name_item:
                code = code_item.text()
                name = name_item.text()

                logger.info(f"Double clicked stock: {name}({code})")

                # Switch to chart tab
                self._open_tech_tab()

                # Process stock data and draw chart
                # This calls the method in MainWindow (or DataMixin/DrawingMixin)
                if hasattr(self, 'process_stock_data'):
                    self.process_stock_data(code, name)

        except (OSError, RuntimeError, ValueError) as e:
            logger.exception(f"Error handling stock double click: {e}")

    def on_nav_item_clicked(self, item, column):
        """
        Navigation tree item clicked
        """
        if hasattr(self, '_on_nav_item_clicked_impl'):
            self._on_nav_item_clicked_impl(item, column)

    def _on_nav_item_clicked_impl(self, item, column):
        """
        Implementation of navigation item click
        """
        text = item.text(column)
        logger.info(f"Clicked nav item: {text}")

        # 「发现 → 财务分析」：进入财务页签，而不是回落到行情页
        if text == "财务分析":
            if hasattr(self, 'show_finance_tab'):
                self.show_finance_tab()
            else:
                logger.warning("财务分析入口不可用：财务页尚未初始化")
            return

        # 「沪深京板块」/「全景图」下的行业/概念/地域：切到行情页内的对应板块页
        parent = item.parent() if hasattr(item, 'parent') else None
        parent_text = parent.text(0) if parent is not None else ''

        # 本地确定无源的父节点（港股）：只提示，不发请求、不造占位数据
        if text in NO_SOURCE_PARENTS:
            self.statusBar().showMessage(NO_SOURCE_PARENTS[text], 5000)
            logger.info(f"导航条目无数据源: {text}")
            return

        # 父节点直接点开第一子页（热点主题 → 涨幅榜，新股 → 新股上市）
        if text in PARENT_ENTRY_PAGES:
            group, key = PARENT_ENTRY_PAGES[text]
            self.show_market_list_page(group, key)
            return

        # 有源的列表页（估值分析 / 债券 / 我的自选）：复用同一套列表页与装配入口
        list_page = None
        if text == VALUATION_ITEM:
            list_page = ('valuation', 'daily')
        elif parent_text == BOND_PARENT and text in BOND_ITEMS:
            list_page = ('bond', BOND_ITEMS[text])
        elif parent_text == WATCH_PARENT and text in WATCH_ITEMS:
            list_page = ('watchlist', WATCH_ITEMS[text])
        if list_page is not None:
            self.show_market_list_page(*list_page)
            return

        # 大盘指数：复用指数总览页，按 index_basic.category='宽基' 过滤
        if text == BROAD_INDEX_ITEM:
            if getattr(self, 'current_market_view', None) != text \
                    and hasattr(self, 'table_interaction_manager'):
                self.table_interaction_manager.reset_sort_state()
            self.current_market_view = text
            self.tab_widget.setCurrentIndex(0)
            page = getattr(self, 'market_stack_page', None)
            if page is not None:
                page.show_market()
            if hasattr(self, 'data_view_manager'):
                self.data_view_manager.show_broad_index_overview()
            return

        # 白名单外的条目不再静默回落到行情页：未实现就在建树时置灰，这里兜底忽略
        if not is_nav_item_supported(text, parent_text):
            logger.info(f"导航条目未接实现，忽略点击: {text}")
            return

        if text in SECTOR_ITEMS and parent_text in SECTOR_PARENTS:
            self.show_sector_page(SECTOR_ITEMS[text])
            return

        # 「热点主题 → 热门概念」复用「行情 → 概念板块」页，不另造概念聚合
        if text == HOT_CONCEPT_ITEM and parent_text == HOT_THEME_PARENT:
            self.show_sector_page(SECTOR_ITEMS['概念板块'])
            return

        if parent_text == HOT_THEME_PARENT and text in HOT_THEME_ITEMS:
            self.show_market_list_page('hot_theme', HOT_THEME_ITEMS[text])
            return

        if parent_text == NEW_STOCK_PARENT and text in NEW_STOCK_ITEMS:
            self.show_market_list_page('new_stock', NEW_STOCK_ITEMS[text])
            return

        market_view_items = {
            "沪深京指数", "沪市指数", "深市指数", "京市指数", "创业板指", "科创板指",
            "沪深京个股", "沪深京A股", "全部A股", "上证A股", "深证A股",
            "京市个股", "创业板", "科创板", "ETF基金", "LOF", "分级"
        }

        if text in market_view_items:
            previous_market_view = getattr(self, 'current_market_view', None)
            if previous_market_view != text and hasattr(self, 'table_interaction_manager'):
                self.table_interaction_manager.reset_sort_state()
            self.current_market_view = text

        # Switch to market tab：导航落到行情页时统一显示原行情内容（堆叠第 0 页）
        self.tab_widget.setCurrentIndex(0)
        page = getattr(self, 'market_stack_page', None)
        if page is not None:
            page.show_market()

        try:
            # Handle index items
            if text == "沪深京指数":
                # 点击沪深京指数时显示所有指数
                if hasattr(self, 'data_view_manager'):
                    self.data_view_manager.show_index_overview()
            elif text == "沪市指数":
                # 点击沪市指数时显示所有沪市指数
                if hasattr(self, 'data_view_manager'):
                    self.data_view_manager.show_sh_index_overview()
            elif text == "深市指数":
                # 点击深市指数时显示所有深市指数
                if hasattr(self, 'data_view_manager'):
                    self.data_view_manager.show_sz_index_overview()
            elif text == "京市指数":
                # 点击京市指数时显示所有京市指数
                if hasattr(self, 'data_view_manager'):
                    self.data_view_manager.show_bj_index_overview()
            elif text in ["创业板指", "科创板指"]:
                # 按 index_basic 的 category 展示对应指数列表（不做名称到单一代码的强制映射）
                category_name = "创业板" if text == "创业板指" else "科创板"
                if hasattr(self, 'data_view_manager'):
                    self.data_view_manager.show_index_data_by_category(category_name)
            # Handle HS/AJ items
            elif text == "沪深京个股" or text == "沪深京A股":
                if hasattr(self, 'data_view_manager'):
                    self.data_view_manager.show_stock_data_by_type("全部A股")
            # Handle stock categories
            elif text in ["全部A股", "上证A股", "深证A股", "京市个股", "创业板", "科创板"]:
                if hasattr(self, 'data_view_manager'):
                    self.data_view_manager.show_stock_data_by_type(text)
            # Handle fund items（按本地名录 fund_type 分类）
            elif text == "ETF基金":
                self.fund_section.show_etf_funds()
            elif text == "LOF":
                self.fund_section.show_lof_funds()
            elif text == "分级":
                self.fund_section.show_graded_funds()
        except (OSError, RuntimeError, ValueError) as e:
            logger.exception(f"Failed to handle nav item click: {e}")

    def add_to_watchlist(self, ts_code: str, name: str = '') -> bool:
        """加入「我的自选」：写本地 work/watchlist.json（用户选择，不入库）。"""
        from src.ui.watchlist import add_to_watchlist as _add

        ok = _add(ts_code, name)
        if ok:
            logger.info(f"已加入自选: {name}({ts_code})")
        else:
            logger.warning(f"加入自选写盘失败: {ts_code}")
        return ok

    def remove_from_watchlist(self, ts_code: str) -> bool:
        """移出「我的自选」；幂等，代码不在名单里也算成功。"""
        from src.ui.watchlist import remove_from_watchlist as _remove

        return _remove(ts_code)

    def show_sector_page(self, index: int) -> None:
        """切到顶层「行情」页并显示对应板块页（0 行业 / 1 概念 / 2 地域）。"""
        page = getattr(self, 'market_stack_page', None)
        if page is None:
            logger.warning("板块页面不可用：行情页尚未初始化")
            return
        self.tab_widget.setCurrentWidget(self.market_tab)
        page.show_sector(index)
        self._sync_sector_nav_selection(index)

    def show_market_list_page(self, group: str, key: str) -> None:
        """打开「热点主题 / 新股」列表页：一个父菜单一个页签，子页在页签内切换。

        页签与页面都按需创建（首次点击才建、建好复用），切换到已加载过的子页
        不重复读盘（装配层按 ``(列存根, 口径键)`` 缓存）。
        """
        from PySide6.QtWidgets import QStackedWidget

        from src.ui.market_lists.page import GROUP_TITLES, create_market_list_page

        pages = getattr(self, 'market_list_pages', None)
        if pages is None:
            pages = self.market_list_pages = {}
        tab = pages.get(('tab', group))
        if tab is None:
            tab = QStackedWidget()
            tab.setObjectName(f'marketListStack_{group}')
            self.tab_widget.addTab(tab, GROUP_TITLES[group])
            pages[('tab', group)] = tab
        page = pages.get((group, key))
        if page is None:
            page = create_market_list_page(group, key, host=self)
            tab.addWidget(page)
            pages[(group, key)] = page
        tab.setCurrentWidget(page)
        self.tab_widget.setCurrentWidget(tab)
        # 「我的自选」的内容随用户增删变化，每次进入都重装一次（行情快照走缓存，
        # 只重读本地 JSON + 复用快照）；其它页仍按首次装载后复用，不重复读盘。
        if group == 'watchlist' and page.is_loaded():
            page.load_async(refresh=True)
        else:
            page.ensure_loaded()

    def show_market_content(self, clear_nav_selection: bool = False) -> None:
        """切到顶层「行情」页并显示原行情内容（堆叠第 0 页）。"""
        page = getattr(self, 'market_stack_page', None)
        if page is not None:
            page.show_market()
        tab_widget = getattr(self, 'tab_widget', None)
        market_tab = getattr(self, 'market_tab', None)
        if tab_widget is not None and market_tab is not None:
            tab_widget.setCurrentWidget(market_tab)
        if clear_nav_selection:
            tree = getattr(self, 'nav_tree', None)
            if tree is not None:
                tree.clearSelection()
                tree.setCurrentItem(None)

    def _open_tech_tab(self) -> bool:
        """切到「技术分析」页：按控件身份定位，找不到再按标题，禁止写死索引。

        页签插入/重排后仍指向同一页面；最小假容器（count/widget/tabText/
        setCurrentWidget）即可验证，不依赖 Qt 实例化。
        """
        tabs = getattr(self, 'tab_widget', None)
        tech = getattr(self, 'tech_tab', None)
        return select_tab(tabs, tech, '技术分析')

    def _sync_sector_nav_selection(self, index: int) -> None:
        """左侧导航选中态跟随当前板块页。"""
        node = getattr(self, 'sector_nav_node', None)
        tree = getattr(self, 'nav_tree', None)
        if node is None or tree is None:
            return
        child = node.child(index)
        if child is not None:
            tree.setCurrentItem(child)

    def _on_top_tab_clicked(self, index: int) -> None:
        """顶层页签被点击：点「行情」时按来源决定是否重置行情页内部堆叠。

        ``QTabBar.tabBarClicked`` 先于 ``currentChanged`` 触发，本处理器执行时
        容器仍停在点击前的页签，因此用 ``currentWidget()`` 即可区分来源：

        - 已在「行情」页内再点一次：回到原行情内容并清掉导航选中态（原行为）；
        - 从「技术分析」等其它页签点「行情」：不重置堆叠，保持进入前所在的
          板块子页、已展开的成分行情栏与选中态，只同步左侧导航选中态。
        """
        tab_widget = getattr(self, 'tab_widget', None)
        market_tab = getattr(self, 'market_tab', None)
        if tab_widget is None or market_tab is None:
            return
        if tab_widget.widget(index) is not market_tab:
            return
        if tab_widget.currentWidget() is market_tab:
            self.show_market_content(clear_nav_selection=True)
            return
        page = getattr(self, 'market_stack_page', None)
        if page is None:
            return
        sector_index = page.current_sector_index()
        if sector_index is not None:
            self._sync_sector_nav_selection(sector_index)

    def _handle_tech_tab_arrow_key(self, key) -> bool:
        """
        技术分析页方向键统一处理：左/右缩放柱体数，上/下切换相邻股票。

        QScrollArea 与 pyqtgraph 的 QGraphicsView 都会在 keyPressEvent 里消费方向键，
        所以由应用级事件过滤器在目标控件处理前调用本方法。焦点在输入框、按钮、
        页签栏时不拦截，避免方向键用于光标移动或焦点导航时误改柱体数。

        Returns:
            bool: 已处理返回 True，调用方应停止继续分发该按键
        """
        if key not in (Qt.Key.Key_Left, Qt.Key.Key_Right, Qt.Key.Key_Up, Qt.Key.Key_Down):
            return False

        tab_widget = getattr(self, 'tab_widget', None)
        tech_tab = getattr(self, 'tech_tab', None)
        if tab_widget is None or tech_tab is None:
            return False
        if tab_widget.currentWidget() is not tech_tab:
            return False

        from PySide6.QtWidgets import (
            QAbstractButton,
            QAbstractSpinBox,
            QApplication,
            QLineEdit,
            QPlainTextEdit,
            QTabBar,
            QTextEdit,
        )

        focus = QApplication.focusWidget()
        if focus is not None:
            if isinstance(focus, (QLineEdit, QTextEdit, QPlainTextEdit, QAbstractSpinBox)):
                return False
            if isinstance(focus, (QAbstractButton, QTabBar)):
                return False
            if focus is not self and not tech_tab.isAncestorOf(focus):
                return False

        if key == Qt.Key.Key_Left:
            # 左箭头：放大（增加柱体数）
            self._on_zoom_in()  # type: ignore[attr-defined]
        elif key == Qt.Key.Key_Right:
            # 右箭头：缩小（减少柱体数）
            self._on_zoom_out()  # type: ignore[attr-defined]
        elif key == Qt.Key.Key_Up:
            self._switch_to_adjacent_stock('prev')
        else:
            self._switch_to_adjacent_stock('next')
        return True

    def _handle_tech_tab_chip_shortcut(self, event) -> bool:
        """技术分析页 Ctrl+U：切换筹码分布栏显隐。

        只在技术分析页签内生效；焦点在文本输入控件时让给输入框，
        避免用户编辑柱体数时误触发。

        Returns:
            bool: 已处理返回 True，调用方应停止继续分发该按键
        """
        from PySide6.QtWidgets import (
            QAbstractSpinBox,
            QApplication,
            QLineEdit,
            QPlainTextEdit,
            QTextEdit,
        )

        if event.key() != Qt.Key.Key_U:
            return False
        if event.modifiers() != Qt.KeyboardModifier.ControlModifier:
            return False

        tab_widget = getattr(self, 'tab_widget', None)
        tech_tab = getattr(self, 'tech_tab', None)
        if tab_widget is None or tech_tab is None:
            return False
        if tab_widget.currentWidget() is not tech_tab:
            return False

        controller = getattr(self, 'chip_controller', None)
        if controller is None:
            return False

        focus = QApplication.focusWidget()
        if isinstance(focus, (QLineEdit, QTextEdit, QPlainTextEdit, QAbstractSpinBox)):
            return False

        controller.toggle_visible()
        logger.info(f"Ctrl+U 切换筹码分布 -> {controller.is_visible()}")
        return True

    def _handle_tech_tab_main_indicator_shortcut(self, event) -> bool:
        """技术分析页主图指标快捷键：Tab 显隐、Alt+R 用法注释、Alt+T 调参数。

        焦点在文本输入控件时让给输入框，与 Ctrl+U 的处理口径一致。

        Returns:
            bool: 已处理返回 True，调用方应停止继续分发该按键
        """
        from PySide6.QtWidgets import (
            QAbstractSpinBox,
            QApplication,
            QLineEdit,
            QPlainTextEdit,
            QTextEdit,
        )

        key = event.key()
        modifiers = event.modifiers()
        no_mod = Qt.KeyboardModifier.NoModifier
        alt = Qt.KeyboardModifier.AltModifier
        is_tab = key == Qt.Key.Key_Tab and modifiers == no_mod
        is_notes = key == Qt.Key.Key_R and modifiers == alt
        is_params = key == Qt.Key.Key_T and modifiers == alt
        if not (is_tab or is_notes or is_params):
            return False

        tab_widget = getattr(self, 'tab_widget', None)
        tech_tab = getattr(self, 'tech_tab', None)
        if tab_widget is None or tech_tab is None:
            return False
        if tab_widget.currentWidget() is not tech_tab:
            return False

        focus = QApplication.focusWidget()
        if isinstance(focus, (QLineEdit, QTextEdit, QPlainTextEdit, QAbstractSpinBox)):
            return False

        from src.ui.chart_context_menu import (
            MAIN_WINDOW_NUM,
            can_adjust_indicator,
            indicator_has_note,
            open_indicator_notes,
            open_indicator_params,
            toggle_indicator_visibility,
        )

        if is_tab:
            visible = toggle_indicator_visibility(self)
            logger.info(f"Tab 切换主图指标显隐 -> {visible}")
            return True

        # Alt+R / Alt+T 作用于当前选中的图表窗口（默认主图），与右键菜单一致
        window_num = getattr(self, 'current_selected_window', MAIN_WINDOW_NUM)
        if window_num not in (MAIN_WINDOW_NUM, 2, 3):
            window_num = MAIN_WINDOW_NUM
        if is_notes:
            if not indicator_has_note(self, window_num):
                return False
            open_indicator_notes(self, window_num)
        else:
            if not can_adjust_indicator(self, window_num):
                return False
            open_indicator_params(self, window_num)
        return True

    def keyPressEvent(self, event):
        """
        Handle key press events
        ESC: Return to market tab
        Up/Down: Switch to adjacent stock in tech tab
        Other keys: Show stock search dialog at bottom right
        """
        key = event.key()

        # 技术分析页方向键统一入口（与全局按键过滤器共用）
        if self._handle_tech_tab_arrow_key(key):
            return

        # 技术分析页 Ctrl+U：切换筹码栏显隐
        if self._handle_tech_tab_chip_shortcut(event):
            return

        # 技术分析页主图指标快捷键：Tab / Alt+R / Alt+T
        if self._handle_tech_tab_main_indicator_shortcut(event):
            return

        # ESC键：返回行情标签页
        if key == Qt.Key_Escape:
            if self.tab_widget.currentWidget() == self.tech_tab:
                logger.info("ESC pressed, returning to market tab")
                self.show_market_content(clear_nav_selection=True)
            return

        # 上下箭头键：在技术分析界面切换相邻股票
        if key in (Qt.Key_Up, Qt.Key_Down):
            if self.tab_widget.currentWidget() == self.tech_tab:
                direction = 'prev' if key == Qt.Key_Up else 'next'
                self._switch_to_adjacent_stock(direction)
                return
            else:
                # 不在技术分析界面，传递给父类处理
                with contextlib.suppress(AttributeError):
                    super().keyPressEvent(event)
                return

        # 左右箭头键：在技术分析界面实现放大缩小功能
        if key in (Qt.Key_Left, Qt.Key_Right):
            if self.tab_widget.currentWidget() == self.tech_tab:
                if key == Qt.Key_Left:
                    # 左箭头：放大（增加柱体数）
                    self._on_zoom_in()
                else:
                    # 右箭头：缩小（减少柱体数）
                    self._on_zoom_out()
                return
            else:
                # 不在技术分析界面，传递给父类处理
                with contextlib.suppress(AttributeError):
                    super().keyPressEvent(event)
                return

        # 忽略其他功能键、控制键等特殊按键
        if key in (Qt.Key_Control, Qt.Key_Shift, Qt.Key_Alt, Qt.Key_Meta,
                   Qt.Key_F1, Qt.Key_F2, Qt.Key_F3, Qt.Key_F4, Qt.Key_F5,
                   Qt.Key_F6, Qt.Key_F7, Qt.Key_F8, Qt.Key_F9, Qt.Key_F10,
                   Qt.Key_F11, Qt.Key_F12, Qt.Key_Tab, Qt.Key_CapsLock,
                   Qt.Key_NumLock, Qt.Key_ScrollLock, Qt.Key_Pause,
                   Qt.Key_Insert, Qt.Key_Delete, Qt.Key_Home, Qt.Key_End,
                   Qt.Key_PageUp, Qt.Key_PageDown):
            with contextlib.suppress(AttributeError):
                super().keyPressEvent(event)
            return

        # 获取按键字符
        text = event.text()
        if not text or not text.isprintable():
            with contextlib.suppress(AttributeError):
                super().keyPressEvent(event)
            return

        # 显示股票搜索对话框（右下角）
        logger.debug(f"Key pressed: {text}, showing search dialog")
        self._show_global_search_dialog(text)

        # Call parent implementation
        with contextlib.suppress(AttributeError):
            super().keyPressEvent(event)

    def _switch_to_adjacent_stock(self, direction: str):
        """
        切换到相邻的股票或指数

        Args:
            direction: 'prev' 上一个 或 'next' 下一个
        """
        try:
            # 获取当前代码
            if not hasattr(self, 'current_stock_code') or not self.current_stock_code:
                logger.warning("没有当前股票/指数，无法切换")
                return

            current_code = self.current_stock_code
            logger.info(f"切换到{direction}，当前: {current_code}")

            # 板块成分导航上下文优先：只在弹窗那份有序名单内前后移动
            context = getattr(self, 'sector_nav_context', None)
            if context is not None and context.contains(current_code):
                target = context.target(direction)
                if target is None:
                    logger.info(f"已在板块成分名单{'首' if direction == 'prev' else '末'}端，不循环")
                    self._sync_sector_nav_buttons()
                    return
                target_code, target_name = target
                next_context = context.with_current(target_code)
                self.sector_nav_context = next_context
                self._sync_sector_nav_buttons()
                if hasattr(self, 'action_manager'):
                    self.action_manager._load_stock_chart(
                        target_code, target_name, nav_context=next_context)
                return

            # 判断当前是股票还是指数
            is_index = self._is_index_code(current_code)

            # 获取当前显示的列表
            if is_index:
                item_list = self._get_current_index_list()
                item_type = "指数"
            else:
                item_list = self._get_current_stock_list()
                item_type = "股票"

            if not item_list:
                logger.warning(f"没有可用的{item_type}列表")
                return

            # 标准化当前代码（确保带后缀）
            current_code = self._normalize_adjacent_code(current_code)

            # 找到当前代码在列表中的位置
            current_index = self._locate_adjacent_code(item_list, current_code, item_type)
            if current_index is None:
                return

            # 按照列表顺序查找下一个项（不跳过任何项）
            target_index = self._next_list_index(current_index, len(item_list), direction)

            # 获取目标代码和名称
            target_code = item_list[target_index]
            if is_index:
                target_name = self._get_index_name(target_code)
            else:
                target_name = self._get_stock_name(target_code)

            logger.info(f"切换到{item_type}: {target_code} - {target_name}")

            # 加载目标K线图（指数和股票使用相同的方法）
            if hasattr(self, 'action_manager'):
                self.action_manager._load_stock_chart(target_code, target_name)
            else:
                logger.warning(f"没有action_manager，无法加载{item_type}")

        except (OSError, RuntimeError, ValueError) as e:
            logger.exception(f"切换失败: {e}")

    # --------------------------------------------- 板块成分导航上下文
    def set_sector_nav_context(self, members, current_code: str = '') -> None:
        """接管「上一只 / 下一只」：只在板块弹窗那份有序成分名单内移动。

        ``members`` 为有序 ``(ts_code, 名称)``（顺序与成分弹窗表格一致），
        也可直接传已有的 :class:`SectorNavContext`；仅切页签再回来不会清除，
        从其它入口载入股票时由 ``clear_sector_nav_context`` 恢复默认列表。
        """
        from src.ui.sector.navigation import SectorNavContext

        if isinstance(members, SectorNavContext):
            self.sector_nav_context = members.with_current(current_code)
        else:
            self.sector_nav_context = SectorNavContext.from_members(members, current_code)
        self._sync_sector_nav_buttons()

    def clear_sector_nav_context(self) -> None:
        """清除板块导航上下文，恢复技术分析页默认的上一只 / 下一只列表。"""
        if getattr(self, 'sector_nav_context', None) is None:
            return
        self.sector_nav_context = None
        self._sync_sector_nav_buttons()

    def _sync_sector_nav_buttons(self) -> None:
        """按上下文边界置灰按钮：首只禁用上一只、末只禁用下一只，不循环。"""
        context = getattr(self, 'sector_nav_context', None)
        for name, direction in (('prev_stock_btn', 'prev'), ('next_stock_btn', 'next')):
            button = getattr(self, name, None)
            if button is None:
                continue
            button.setEnabled(
                True if context is None else context.can_move(direction))

    def _normalize_adjacent_code(self, current_code):
        """
        标准化当前代码：缺少后缀时按市场规则补齐

        Args:
            current_code: 原始代码

        Returns:
            str: 补全后缀后的代码
        """
        if '.' not in current_code:
            # 如果没有后缀，添加默认后缀
            if current_code.startswith('sh'):
                # 沪市代码，如 sh000016
                symbol = current_code[2:]
                current_code = f"{symbol}.SH"
            elif current_code.startswith('sz'):
                # 深市代码，如 sz399001
                symbol = current_code[2:]
                current_code = f"{symbol}.SZ"
            elif current_code.startswith('bj'):
                # 京市代码，如 bj899001
                symbol = current_code[2:]
                current_code = f"{symbol}.BJ"
            elif current_code.startswith('6'):
                current_code = f"{current_code}.SH"
            elif current_code.startswith('8') or current_code.startswith('4') or current_code.startswith('92'):
                # 京市股票代码（北交所，8、4、92开头）
                current_code = f"{current_code}.BJ"
            else:
                current_code = f"{current_code}.SZ"
        return current_code

    def _locate_adjacent_code(self, item_list, current_code, item_type):
        """
        定位当前代码在列表中的位置，失败时按代码部分模糊匹配

        Args:
            item_list: 当前显示的股票/指数列表
            current_code: 已标准化的当前代码
            item_type: "股票" 或 "指数"，仅用于日志

        Returns:
            int | None: 当前代码在列表中的位置，未找到返回 None
        """
        try:
            return item_list.index(current_code)
        except ValueError:
            logger.warning(f"当前{item_type} {current_code} 不在列表中，尝试模糊匹配")
            # 尝试模糊匹配（只比较代码部分）
            current_symbol = current_code.split('.')[0] if '.' in current_code else current_code
            for i, code in enumerate(item_list):
                symbol = code.split('.')[0] if '.' in code else code
                if symbol == current_symbol:
                    return i
            logger.warning(f"当前{item_type} {current_code} 不在列表中")
            return None

    def _next_list_index(self, current_index, list_length, direction):
        """
        按列表顺序计算相邻项下标，越界时循环到另一端

        Args:
            current_index: 当前项下标
            list_length: 列表长度
            direction: 'prev' 或 'next'

        Returns:
            int: 目标项下标
        """
        if direction == 'prev':
            target_index = current_index - 1
            if target_index < 0:
                target_index = list_length - 1  # 循环到末尾
        else:  # next
            target_index = current_index + 1
            if target_index >= list_length:
                target_index = 0  # 循环到开头
        return target_index

    def _on_prev_stock_clicked(self) -> None:
        """
        点击"上一只"按钮时切换到列表中的上一只股票
        """
        logger.info("点击上一只按钮")
        self._switch_to_adjacent_stock('prev')

    def _on_next_stock_clicked(self) -> None:
        """
        点击"下一只"按钮时切换到列表中的下一只股票
        """
        logger.info("点击下一只按钮")
        self._switch_to_adjacent_stock('next')

    def _get_current_stock_list(self):
        """
        获取当前显示的股票列表
        从行情窗口的表格中获取当前显示的股票代码列表

        Returns:
            list: 股票代码列表
        """
        try:
            # 优先从当前显示的表格中获取股票列表
            if hasattr(self, 'stock_table') and self.stock_table:
                stock_list = []
                row_count = self.stock_table.rowCount()

                for row in range(row_count):
                    # 获取代码列的值（通常是第1列）
                    code_item = self.stock_table.item(row, 1)  # 代码列
                    if code_item:
                        code = code_item.text()
                        # 转换代码格式
                        if code.startswith('sh') or code.startswith('sz') or code.startswith('bj'):
                            # 已经是完整格式，如 sh000001, bj899001
                            if code.startswith('sh'):
                                market = 'SH'
                            elif code.startswith('sz'):
                                market = 'SZ'
                            else:
                                market = 'BJ'
                            symbol = code[2:]
                            ts_code = f"{symbol}.{market}"
                        elif code.isdigit():
                            # 纯数字代码，如 000014, 899001
                            if code.startswith('6') or code.startswith('51'):
                                # 沪市股票（6开头）和沪市ETF（51开头）
                                ts_code = f"{code}.SH"
                            elif code.startswith('8') or code.startswith('4') or code.startswith('92'):
                                # 京市股票代码（北交所，8、4、92开头）
                                ts_code = f"{code}.BJ"
                            elif code.startswith('15'):
                                # 深市ETF（15开头）
                                ts_code = f"{code}.SZ"
                            else:
                                # 其他代码默认为深市
                                ts_code = f"{code}.SZ"
                        else:
                            # 已经是ts_code格式
                            ts_code = code

                        stock_list.append(ts_code)

                if stock_list:
                    logger.info(f"从表格中获取到 {len(stock_list)} 只股票")
                    return stock_list

            # 如果表格中没有数据，尝试从数据管理器获取
            if hasattr(self, 'data_manager') and self.data_manager:
                return self.data_manager.list_stock_ts_codes()

            # 如果没有数据，返回空列表
            return []

        except (OSError, RuntimeError, ValueError) as e:
            logger.exception(f"获取股票列表失败: {e}")
            return []

    def _get_stock_name(self, ts_code: str):
        """
        获取股票名称

        Args:
            ts_code: 股票代码

        Returns:
            str: 股票名称
        """
        try:
            # 尝试从表格中获取名称
            if hasattr(self, 'stock_table') and self.stock_table:
                row_count = self.stock_table.rowCount()
                for row in range(row_count):
                    code_item = self.stock_table.item(row, 1)
                    name_item = self.stock_table.item(row, 2)
                    if code_item and name_item:
                        code = code_item.text()
                        symbol = ts_code.split('.')[0]
                        # 匹配各种格式：带后缀标准代码、纯数字、sh/sz/bj前缀
                        if (code.upper() == ts_code.upper() or code == symbol
                                or code == f"sh{symbol}" or code == f"sz{symbol}"
                                or code == f"bj{symbol}"):
                            return name_item.text()

            # 从数据库查询
            if hasattr(self, 'data_manager') and self.data_manager:
                name = self.data_manager.get_stock_name(ts_code)
                if name:
                    return name

            # 默认返回代码
            return ts_code

        except (OSError, RuntimeError, ValueError) as e:
            logger.exception(f"获取股票名称失败: {e}")
            return ts_code

    def _is_index_code(self, code: str) -> bool:
        """
        判断代码是否为指数代码（委托 code_converter 单一实现）

        Args:
            code: 股票/指数代码

        Returns:
            bool: 是否为指数
        """
        from src.utils.code_converter import is_index_code

        return is_index_code(code)

    def _get_current_index_list(self):
        """
        获取当前显示的指数列表
        从行情窗口的表格中获取当前显示的指数代码列表

        Returns:
            list: 指数代码列表
        """
        try:
            # 从当前显示的表格中获取指数列表
            if hasattr(self, 'stock_table') and self.stock_table:
                index_list = []
                row_count = self.stock_table.rowCount()

                from src.utils.code_converter import is_index_code, to_index_ts_code

                for row in range(row_count):
                    # 获取代码列的值（通常是第1列）
                    code_item = self.stock_table.item(row, 1)  # 代码列
                    if code_item:
                        code = code_item.text()
                        if not code:
                            continue
                        # 指数判定与代码归一统一委托 code_converter，不再内联前缀表
                        try:
                            ts_code = to_index_ts_code(code)
                        except (TypeError, ValueError):
                            continue
                        if is_index_code(ts_code):
                            index_list.append(ts_code)

                if index_list:
                    logger.info(f"从表格中获取到 {len(index_list)} 个指数")
                    return index_list

            # 如果表格中没有数据，返回空列表
            return []

        except (OSError, RuntimeError, ValueError) as e:
            logger.exception(f"获取指数列表失败: {e}")
            return []

    def _get_index_name(self, ts_code: str):
        """
        获取指数名称

        Args:
            ts_code: 指数代码

        Returns:
            str: 指数名称
        """
        try:
            # 直接从表格中获取名称，不再使用硬编码映射

            # 尝试从表格中获取名称
            if hasattr(self, 'stock_table') and self.stock_table:
                row_count = self.stock_table.rowCount()
                for row in range(row_count):
                    code_item = self.stock_table.item(row, 1)
                    name_item = self.stock_table.item(row, 2)
                    if code_item and name_item:
                        code = code_item.text()
                        symbol = ts_code.split('.')[0]
                        if code == symbol or code == f"sh{symbol}" or code == f"sz{symbol}" or code == f"bj{symbol}":
                            return name_item.text()

            # 默认返回代码
            return ts_code

        except (OSError, RuntimeError, ValueError) as e:
            logger.exception(f"获取指数名称失败: {e}")
            return ts_code

