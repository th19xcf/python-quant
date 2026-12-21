"""板块页基类：统一标题、状态、表格与空态，三个页签只声明列头与装配入口。"""

from __future__ import annotations

from datetime import date
from typing import Any

from PySide6.QtCore import Qt
from PySide6.QtGui import QColor
from PySide6.QtWidgets import (
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QMessageBox,
    QPushButton,
    QSplitter,
    QVBoxLayout,
    QWidget,
)

from src.ui.advice.tokens import TOKENS, palette_for
from src.ui.base_task_page import BaseTaskPage
from src.ui.data_market_renderer import (
    UPDOWN_COLOR_DOWN,
    UPDOWN_COLOR_FLAT,
    UPDOWN_COLOR_UP,
)
from src.ui.sector.assembly import (
    MEMBER_HEADERS,
    SectorMembersPanel,
    SectorPanel,
    load_sector_members,
)
from src.ui.table_sizing import (
    TABLE_FONT_SIZE_PX,
    SizedTableMixin,
    apply_content_widths,
)
from src.ui.theme_manager import is_dark_palette


def _qss(theme: str, object_name: str) -> str:
    palette = palette_for(theme)
    tokens = TOKENS
    return f"""
QWidget#{object_name} {{
    background: {palette.bg};
    color: {palette.text};
    font-family: {tokens.font_family};
    font-size: {TABLE_FONT_SIZE_PX}px;
}}
QLabel#sectorTitle {{
    font-size: {tokens.font_title}px;
    font-weight: 700;
    color: {palette.text};
}}
QLabel#sectorSubtitle, QLabel#sectorStatus, QLabel#sectorNotes {{
    font-size: {tokens.font_small}px;
    color: {palette.muted};
}}
QLabel#sectorEmpty {{
    font-size: {tokens.font_section}px;
    color: {palette.muted};
    padding: 24px;
}}
QPushButton {{
    background: {palette.accent_soft};
    color: {palette.accent};
    border: 1px solid {palette.accent};
    border-radius: {tokens.radius_sm}px;
    padding: 5px 16px;
}}
QPushButton:disabled {{
    color: {palette.faint};
    border-color: {palette.border};
    background: {palette.elevated};
}}
QTableWidget {{
    background: {palette.card};
    border: 1px solid {palette.border};
    border-radius: {tokens.radius_sm}px;
    gridline-color: {palette.faint};
    selection-background-color: {palette.selection};
}}
QTableWidget::item {{
    background-color: {palette.card};
    padding: 4px 6px;
}}
QHeaderView {{
    background-color: {palette.card};
}}
QTableCornerButton::section {{
    background-color: {palette.card};
    border: none;
}}
QHeaderView::section {{
    background: {palette.card};
    color: {palette.muted};
    border: none;
    border-bottom: 1px solid {palette.border};
    border-right: 1px solid {palette.border};
    padding: 6px 8px;
    font-weight: 600;
}}
"""


#: 需要按涨跌着色的列：列头含「涨跌幅%」（行业/概念/地域三页共用同一判定，
#: 概念页的「等权涨跌幅%」「成交额加权涨跌幅%」与「成交额占比%」不会误命中）
def is_pct_change_header(header: str) -> bool:
    return '涨跌幅%' in str(header)


def pct_text_color(text: str) -> QColor:
    """涨跌幅文本 → 涨红 / 跌绿 / 平灰。

    色值复用 ``data_market_renderer`` 的 A 股统一涨跌配色（``UPDOWN_COLOR_*``），
    不另造一套；阈值为正数红、负数绿、零与空值（``—`` / ``-``）中性色。
    """
    raw = str(text).strip().replace('%', '').replace(',', '')
    if raw in ('', '—', '-', '--'):
        return QColor(UPDOWN_COLOR_FLAT)
    try:
        value = float(raw)
    except ValueError:
        return QColor(UPDOWN_COLOR_FLAT)
    if value > 0:
        return QColor(UPDOWN_COLOR_UP)
    if value < 0:
        return QColor(UPDOWN_COLOR_DOWN)
    return QColor(UPDOWN_COLOR_FLAT)


class SectorTablePage(BaseTaskPage, SizedTableMixin):
    """板块页模板：表格 + 空态文案 + 后台装配。

    子类声明 :attr:`TITLE` / :attr:`SUBTITLE` / :attr:`HEADERS` / :attr:`LOADER`，
    页面不自带数据计算逻辑，装配统一走 ``src.ui.sector.assembly``。
    """

    OBJECT_NAME = 'sectorPage'
    TITLE = '板块'
    SUBTITLE = ''
    HEADERS: tuple[str, ...] = ()
    #: 装配入口（``load_*_panel``），由子类以 ``staticmethod`` 绑定
    LOADER: Any = None
    #: 表格高度交给外层布局拉伸
    TABLE_FIXED_HEIGHT = False

    def __init__(self, host: Any = None, parent: QWidget | None = None,
                 store_root: Any = None) -> None:
        super().__init__(parent)
        self.setObjectName(self.OBJECT_NAME)
        self._host = host
        #: 装配与双击弹窗共用的本地列存根目录（None 走全局配置，测试可指向夹具）
        self._store_root = store_root
        self.theme = 'dark' if is_dark_palette() else 'light'
        self._pal = palette_for(self.theme)
        self._panel: SectorPanel | None = None
        self._loaded = False
        #: 当前下方成分栏的装配结果（折叠后保留，供再次展开）
        self._member_panel: SectorMembersPanel | None = None
        self._build_ui()
        self.setStyleSheet(_qss(self.theme, self.OBJECT_NAME))
        self._connect_task_signals()

    # ------------------------------------------------------------------ UI
    def _build_ui(self) -> None:
        root = QVBoxLayout(self)
        root.setContentsMargins(16, 14, 16, 14)
        root.setSpacing(10)

        header = QHBoxLayout()
        title_box = QVBoxLayout()
        title_box.setSpacing(2)
        title = QLabel(self.TITLE)
        title.setObjectName('sectorTitle')
        subtitle = QLabel(self.SUBTITLE)
        subtitle.setObjectName('sectorSubtitle')
        subtitle.setWordWrap(True)
        title_box.addWidget(title)
        title_box.addWidget(subtitle)
        header.addLayout(title_box, 1)

        self.status_label = QLabel('尚未加载')
        self.status_label.setObjectName('sectorStatus')
        header.addWidget(self.status_label)

        self.refresh_button = QPushButton('重新加载')
        self.refresh_button.setCursor(Qt.CursorShape.PointingHandCursor)
        self.refresh_button.clicked.connect(lambda: self.load_async(refresh=True))
        header.addWidget(self.refresh_button)
        root.addLayout(header)

        # 上下分栏：上方板块列表（保留选中与序号列），下方成分股行情（默认折叠）
        self.list_container = QWidget()
        list_layout = QVBoxLayout(self.list_container)
        list_layout.setContentsMargins(0, 0, 0, 0)
        list_layout.setSpacing(6)

        self.table = self._make_table(list(self.HEADERS))
        # 序号列表头与单元格一样居中（其余列表头保持默认左对齐）
        serial_header = self.table.horizontalHeaderItem(0)
        if serial_header is not None:
            serial_header.setTextAlignment(Qt.AlignmentFlag.AlignCenter)
        self.table.hide()
        self.table.cellDoubleClicked.connect(self._on_cell_double_clicked)
        # 排序/重排后按当前可见顺序重新编号，不沿用原始索引
        self.table.model().layoutChanged.connect(self.renumber_serial_rows)
        self.table.horizontalHeader().sortIndicatorChanged.connect(
            lambda *_args: self.renumber_serial_rows())
        list_layout.addWidget(self.table, 1)

        self.empty_label = QLabel('尚未加载')
        self.empty_label.setObjectName('sectorEmpty')
        self.empty_label.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.empty_label.setWordWrap(True)
        list_layout.addWidget(self.empty_label, 1)

        self.notes_label = QLabel('')
        self.notes_label.setObjectName('sectorNotes')
        self.notes_label.setWordWrap(True)
        list_layout.addWidget(self.notes_label)

        self.members_pane = self._build_members_pane()
        self.splitter = QSplitter(Qt.Orientation.Vertical)
        self.splitter.setObjectName('sectorSplitter')
        self.splitter.setChildrenCollapsible(False)
        self.splitter.addWidget(self.list_container)
        self.splitter.addWidget(self.members_pane)
        self.splitter.setStretchFactor(0, 3)
        self.splitter.setStretchFactor(1, 2)
        self.members_pane.hide()
        root.addWidget(self.splitter, 1)

        self.hint_label = QLabel('')
        self.hint_label.setObjectName('sectorStatus')
        self.hint_label.setWordWrap(True)
        self.hint_label.hide()
        root.addWidget(self.hint_label)

    def _build_members_pane(self) -> QWidget:
        """页内下方的成分股行情栏（替代原独立弹窗）。"""
        pane = QWidget()
        pane.setObjectName('sectorMembersPane')
        layout = QVBoxLayout(pane)
        layout.setContentsMargins(0, 8, 0, 0)
        layout.setSpacing(6)

        header = QHBoxLayout()
        self.members_title = QLabel('成分股行情')
        self.members_title.setObjectName('sectorTitle')
        header.addWidget(self.members_title, 1)
        self.members_status = QLabel('')
        self.members_status.setObjectName('sectorStatus')
        header.addWidget(self.members_status)
        self.members_collapse_button = QPushButton('收起')
        self.members_collapse_button.setCursor(Qt.CursorShape.PointingHandCursor)
        self.members_collapse_button.clicked.connect(self.collapse_members)
        header.addWidget(self.members_collapse_button)
        layout.addLayout(header)

        self.members_table = self._make_table(list(MEMBER_HEADERS))
        self.members_table.cellDoubleClicked.connect(self._on_member_double_clicked)
        layout.addWidget(self.members_table, 1)

        self.members_empty = QLabel('')
        self.members_empty.setObjectName('sectorEmpty')
        self.members_empty.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.members_empty.setWordWrap(True)
        self.members_empty.hide()
        layout.addWidget(self.members_empty, 1)

        self.members_hint = QLabel('')
        self.members_hint.setObjectName('sectorStatus')
        self.members_hint.setWordWrap(True)
        self.members_hint.hide()
        layout.addWidget(self.members_hint)
        return pane

    # ------------------------------------------------------------- 后台任务
    def _task_title(self, token: int) -> str:
        return f'{self.TITLE}装配#{token}'

    def _fetch_callable(self) -> Any:
        return self._fetch_panel

    def _fetch_panel(self, token: int = 0, **_kwargs: Any) -> dict[str, Any]:
        """后台线程：只读本地列存装配面板（缓存与双击弹窗共用同一 ``store_root``）。"""
        return {'token': token, 'state': self.LOADER(store_root=self._store_root)}

    def _task_kwargs(self, token: int, refresh: bool) -> dict[str, Any]:
        return {'token': token}

    def _task_timeout_seconds(self) -> float | None:
        return 60

    def _loading_text(self) -> str:
        return '正在读取本地数据…'

    def _busy_button_text(self) -> str:
        return '加载中…'

    def _idle_button_text(self) -> str:
        return '重新加载'

    def _empty_result_text(self) -> str:
        return '未返回结果'

    def ensure_loaded(self) -> None:
        """首次显示时触发一次装配；已加载过不重复读盘。"""
        if not self._loaded:
            self.load_async()

    # ------------------------------------------------------------- 渲染
    #: 序号列宽度（够放 3 位数即可，尽量窄）
    SERIAL_COLUMN_WIDTH = 44

    def _prepare_table(self, table) -> None:
        """保留表头的「序号」列：本页序号属于 ``HEADERS``，重填时不能删。

        通用收尾只在 ``_finalize_table`` 的页面里补序号列，此处若沿用其
        「先删序号列」的逻辑，重填（重新加载 / 再渲染）会让数据列整体左移。
        """

    def _apply_serial_column_width(self) -> None:
        """序号列固定窄宽、内容居中；不随内容宽度撑开。"""
        header = self.table.horizontalHeader()
        header.setSectionResizeMode(0, QHeaderView.ResizeMode.Fixed)
        self.table.setColumnWidth(0, self.SERIAL_COLUMN_WIDTH)

    def renumber_serial_rows(self) -> None:
        """按当前**可见**行顺序把序号重排为 1..N（隐藏/筛掉的行不占号）。

        排序（表头点击或 ``sortItems``）、筛选（``setRowHidden`` 后调用本方法）
        都走这一入口，不沿用装配阶段的原始索引。
        """
        visible = 0
        for row in range(self.table.rowCount()):
            if self.table.isRowHidden(row):
                continue
            visible += 1
            item = self.table.item(row, 0)
            if item is None:
                item = self._item(str(visible),
                                  Qt.AlignmentFlag.AlignCenter)
                self.table.setItem(row, 0, item)
            else:
                item.setText(str(visible))

    def _render_result(self, state: SectorPanel, result: Any) -> None:
        self.render_panel(state)

    def render_state(self, state: SectorPanel) -> None:
        self.render_panel(state)

    def render_panel(self, panel: SectorPanel) -> None:
        """把装配结果灌入页面（后台回调与测试共用同一入口）。"""
        self._panel = panel
        self._loaded = True
        self._prepare_table(self.table)
        self.table.setRowCount(len(panel.rows))
        pct_columns = {index for index, header in enumerate(panel.headers)
                       if is_pct_change_header(header)}
        serial_alignment = Qt.AlignmentFlag.AlignCenter
        for row_index, row in enumerate(panel.rows):
            # 第 0 列是只读序号，按当前可见顺序从 1 开始
            self.table.setItem(row_index, 0,
                               self._item(str(row_index + 1), serial_alignment))
            for column, text in enumerate(row, start=1):
                alignment = (
                    Qt.AlignmentFlag.AlignLeft
                    if column == 1
                    else Qt.AlignmentFlag.AlignRight
                ) | Qt.AlignmentFlag.AlignVCenter
                item = self._item(text, alignment)
                if column in pct_columns:
                    item.setForeground(pct_text_color(text))
                self.table.setItem(row_index, column, item)
        self._apply_serial_column_width()

        if panel.rows:
            self.table.show()
            self.empty_label.hide()
            self._unify_table_surface(self.table)
            apply_content_widths(self.table, self.CELL_PADDING_H)
            self._apply_row_height_mode(self.table)
            # 内容宽度计算会改列宽模式，序号列固定窄宽放在最后再压一次
            self._apply_serial_column_width()
            suffix = f'（{panel.as_of}）' if panel.as_of else ''
            self.status_label.setText(f'已加载 {len(panel.rows)} 行{suffix}')
        else:
            self.table.hide()
            self.empty_label.setText(self._empty_text(panel))
            self.empty_label.show()
            self.status_label.setText('无数据')
        self.notes_label.setText('\n'.join(panel.notes))
        if panel.requires_data:
            self.hint_label.setText(
                'requires_data：' + '；'.join(panel.requires_data))
            self.hint_label.show()
        else:
            self.hint_label.setText('')
            self.hint_label.hide()

    @staticmethod
    def _empty_text(panel: SectorPanel) -> str:
        lines = [panel.empty_message or '暂无数据']
        if panel.required_tables:
            lines.append('所需数据表：' + '；'.join(panel.required_tables))
        return '\n\n'.join(lines)

    # ------------------------------------------------- 页内成分股行情（下方栏）
    def _on_cell_double_clicked(self, row: int, _column: int) -> None:
        """双击板块行 → 展开下方成分股行情栏；空行或空成分只给提示。"""
        self.open_members(row)

    def open_members(self, row: int) -> SectorMembersPanel | None:
        """展开下方分栏并载入第 ``row`` 行板块的成分股行情。

        成分直接取装配层已算好的 ``member_index``（沿用各板块 in_date /
        out_date 的 PIT 口径），只在这个板块当前有效成分为空时给提示，
        不展开空表、不填假值。重复双击别的板块行会替换内容。
        """
        panel = self._panel
        if panel is None or not panel.rows:
            QMessageBox.information(self, '暂无板块数据', '板块数据尚未加载完成，请稍后再试。')
            return None
        if row < 0 or row >= len(panel.rows):
            return None
        key = panel.row_keys[row] if row < len(panel.row_keys) else ''
        name = panel.rows[row][0] or key
        codes = panel.member_index.get(key, ()) if key else ()
        if not codes:
            QMessageBox.information(
                self, f'{name} 无成分',
                f'{name} 当前无有效成分（或本地缺该板块成分表），无法展示成分股行情。')
            return None
        members = load_sector_members(codes, store_root=self._store_root,
                                      as_of=self._panel_as_of())
        self._member_panel = members
        self.members_title.setText(f'{name} 成分股行情')
        self._render_members(members)
        self.members_pane.show()
        height = max(self.splitter.height(), 320)
        self.splitter.setSizes([height * 3 // 5, height * 2 // 5])
        return members

    def collapse_members(self) -> None:
        """折叠下方成分栏，回到单栏列表（内容保留，可再次双击展开）。"""
        self.members_pane.hide()

    def _render_members(self, panel: SectorMembersPanel) -> None:
        pct_columns = {index for index, header in enumerate(panel.headers)
                       if is_pct_change_header(header)}
        self.members_table.clearContents()
        self.members_table.setRowCount(len(panel.rows))
        for row_index, row in enumerate(panel.rows):
            for column, text in enumerate(row):
                alignment = (
                    Qt.AlignmentFlag.AlignLeft if column <= 1
                    else Qt.AlignmentFlag.AlignRight
                ) | Qt.AlignmentFlag.AlignVCenter
                item = self._item(text, alignment)
                if column in pct_columns:
                    item.setForeground(pct_text_color(text))
                self.members_table.setItem(row_index, column, item)
        if panel.rows:
            self.members_table.show()
            self.members_empty.hide()
            apply_content_widths(self.members_table, self.CELL_PADDING_H)
            suffix = f'（{panel.as_of}）' if panel.as_of else ''
            self.members_status.setText(f'{len(panel.rows)} 只{suffix}')
        else:
            self.members_table.hide()
            self.members_empty.setText(
                '该板块当前无有效成分行情'
                + (f'\n\n所需数据表：{"；".join(panel.required_tables)}'
                   if panel.required_tables else ''))
            self.members_empty.show()
            self.members_status.setText('无数据')
        self.members_hint.setText(
            'requires_data：' + '；'.join(panel.requires_data)
            if panel.requires_data else '')
        self.members_hint.setVisible(bool(panel.requires_data))
        if panel.notes:
            self.members_hint.setToolTip('\n'.join(panel.notes))

    # --------------------------------------------- 下方成分表双击进技术分析
    def _on_member_double_clicked(self, row: int, _column: int) -> None:
        self.open_member_technical_analysis(row)

    def member_code(self, row: int) -> str:
        """下方表格第 ``row`` 行的代码（第 0 列）；越界或空行返回空串。"""
        if row < 0 or row >= self.members_table.rowCount():
            return ''
        item = self.members_table.item(row, 0)
        return item.text().strip() if item is not None else ''

    def member_name(self, row: int) -> str:
        if row < 0 or row >= self.members_table.rowCount():
            return ''
        item = self.members_table.item(row, 1)
        return item.text().strip() if item is not None else ''

    def member_nav_members(self) -> tuple[tuple[str, str], ...]:
        """下方表格顺序的有序 ``(ts_code, 名称)``，作为上一只/下一只的名单。"""
        return tuple(
            (self.member_code(row), self.member_name(row))
            for row in range(self.members_table.rowCount())
            if self.member_code(row) and self.member_code(row) != '—'
        )

    def open_member_technical_analysis(self, row: int) -> bool:
        """双击下方成分股 → 复用主窗口入口切「技术分析」页并带上导航上下文。

        只复用主窗口 ``action_manager`` 的既有入口（``_load_stock_chart`` +
        ``on_technical_analysis``），不复制绘图逻辑，也不恢复内嵌 K 线弹窗。
        """
        code = self.member_code(row)
        if not code or code == '—':
            self.members_hint.setText('该行没有可用的个股代码，无法打开技术分析。')
            self.members_hint.show()
            return False
        action_manager = getattr(self._host, 'action_manager', None)
        loader = getattr(action_manager, '_load_stock_chart', None)
        if loader is None:
            self.members_hint.setText('无法打开技术分析：主窗口动作管理器未就绪。')
            self.members_hint.show()
            return False
        loader(code, self.member_name(row) or code,
               nav_context=self.member_nav_members())
        switch = getattr(action_manager, 'on_technical_analysis', None)
        if switch is not None:
            switch()
        else:
            self._select_technical_tab()
        return True

    def _select_technical_tab(self) -> None:
        """兜底：按页签标题定位「技术分析」，不硬编码索引。"""
        tabs = getattr(self._host, 'tab_widget', None)
        if tabs is None:
            return
        for index in range(tabs.count()):
            if tabs.tabText(index) == '技术分析':
                tabs.setCurrentIndex(index)
                return

    def _panel_as_of(self) -> date | None:
        """装配结果的快照日（行业取指数最新日，概念/地域取当日）。"""
        as_of = self._panel.as_of if self._panel is not None else ''
        try:
            return date.fromisoformat(as_of)
        except (TypeError, ValueError):
            return None
