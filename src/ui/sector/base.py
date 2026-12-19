"""板块页基类：统一标题、状态、表格与空态，三个页签只声明列头与装配入口。"""

from __future__ import annotations

from typing import Any

from PySide6.QtCore import Qt
from PySide6.QtGui import QColor
from PySide6.QtWidgets import QHBoxLayout, QLabel, QPushButton, QVBoxLayout, QWidget

from src.ui.advice.tokens import TOKENS, palette_for
from src.ui.base_task_page import BaseTaskPage
from src.ui.data_market_renderer import (
    UPDOWN_COLOR_DOWN,
    UPDOWN_COLOR_FLAT,
    UPDOWN_COLOR_UP,
)
from src.ui.sector.assembly import SectorPanel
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

    def __init__(self, host: Any = None, parent: QWidget | None = None) -> None:
        super().__init__(parent)
        self.setObjectName(self.OBJECT_NAME)
        self._host = host
        self.theme = 'dark' if is_dark_palette() else 'light'
        self._pal = palette_for(self.theme)
        self._panel: SectorPanel | None = None
        self._loaded = False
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

        self.table = self._make_table(list(self.HEADERS))
        self.table.hide()
        root.addWidget(self.table, 1)

        self.empty_label = QLabel('尚未加载')
        self.empty_label.setObjectName('sectorEmpty')
        self.empty_label.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.empty_label.setWordWrap(True)
        root.addWidget(self.empty_label, 1)

        self.notes_label = QLabel('')
        self.notes_label.setObjectName('sectorNotes')
        self.notes_label.setWordWrap(True)
        root.addWidget(self.notes_label)

    # ------------------------------------------------------------- 后台任务
    def _task_title(self, token: int) -> str:
        return f'{self.TITLE}装配#{token}'

    def _fetch_callable(self) -> Any:
        return self._fetch_panel

    def _fetch_panel(self, token: int = 0, **_kwargs: Any) -> dict[str, Any]:
        """后台线程：只读本地列存装配面板。"""
        return {'token': token, 'state': self.LOADER()}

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
        for row_index, row in enumerate(panel.rows):
            for column, text in enumerate(row):
                alignment = (
                    Qt.AlignmentFlag.AlignLeft
                    if column == 0
                    else Qt.AlignmentFlag.AlignRight
                ) | Qt.AlignmentFlag.AlignVCenter
                item = self._item(text, alignment)
                if column in pct_columns:
                    item.setForeground(pct_text_color(text))
                self.table.setItem(row_index, column, item)

        if panel.rows:
            self.table.show()
            self.empty_label.hide()
            self._unify_table_surface(self.table)
            apply_content_widths(self.table, self.CELL_PADDING_H)
            self._apply_row_height_mode(self.table)
            suffix = f'（{panel.as_of}）' if panel.as_of else ''
            self.status_label.setText(f'已加载 {len(panel.rows)} 行{suffix}')
        else:
            self.table.hide()
            self.empty_label.setText(self._empty_text(panel))
            self.empty_label.show()
            self.status_label.setText('无数据')
        self.notes_label.setText('\n'.join(panel.notes))

    @staticmethod
    def _empty_text(panel: SectorPanel) -> str:
        lines = [panel.empty_message or '暂无数据']
        if panel.required_tables:
            lines.append('所需数据表：' + '；'.join(panel.required_tables))
        return '\n\n'.join(lines)
