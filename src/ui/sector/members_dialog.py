"""板块成分股行情弹窗：双击板块行后展示该板块当前有效成分的行情表。

数据由 :func:`src.ui.sector.assembly.load_sector_members` 装配（行情取本地
列存、换手率取因子表、总市值取估值快照），本模块只负责渲染与关闭；缺数据时
把 ``requires_data``（所需表路径）显示在提示行，不用假值填充。
"""

from __future__ import annotations

from PySide6.QtCore import Qt
from PySide6.QtWidgets import (
    QDialog,
    QHBoxLayout,
    QLabel,
    QPushButton,
    QVBoxLayout,
    QWidget,
)

from src.ui.advice.tokens import palette_for
from src.ui.sector.assembly import SectorMembersPanel
from src.ui.table_sizing import SizedTableMixin, apply_content_widths
from src.ui.theme_manager import is_dark_palette


class SectorMembersDialog(QDialog, SizedTableMixin):
    """可关闭的成分股行情对话框（非模态，同一板块只保留一个实例）。

    双击某只成分股 → 复用主窗口既有的按代码加载入口切到顶层「技术分析」页，
    不在这里另画一套图；切换成功后关闭本弹窗，板块页状态不受影响。
    """

    OBJECT_NAME = 'sectorMembersDialog'
    TABLE_FIXED_HEIGHT = False

    def __init__(self, sector_name: str, panel: SectorMembersPanel,
                 parent: QWidget | None = None, host: object = None) -> None:
        super().__init__(parent)
        from src.ui.sector.base import _qss

        self.setObjectName(self.OBJECT_NAME)
        self.sector_name = sector_name
        self.panel = panel
        #: 顶层主窗口：双击时借它的 action_manager 载入个股并切页签
        self._host = host
        self.theme = 'dark' if is_dark_palette() else 'light'
        self._pal = palette_for(self.theme)
        self.setWindowTitle(f'{sector_name} 成分股行情')
        self.setModal(False)
        self.resize(900, 560)
        self._build_ui()
        self.setStyleSheet(_qss(self.theme, self.OBJECT_NAME))
        self.render_panel(panel)

    # ------------------------------------------------------------------ UI
    def _build_ui(self) -> None:
        root = QVBoxLayout(self)
        root.setContentsMargins(16, 14, 16, 14)
        root.setSpacing(10)

        header = QHBoxLayout()
        title_box = QVBoxLayout()
        title_box.setSpacing(2)
        title = QLabel(f'{self.sector_name} 成分股行情')
        title.setObjectName('sectorTitle')
        self.subtitle_label = QLabel('')
        self.subtitle_label.setObjectName('sectorSubtitle')
        self.subtitle_label.setWordWrap(True)
        title_box.addWidget(title)
        title_box.addWidget(self.subtitle_label)
        header.addLayout(title_box, 1)

        self.status_label = QLabel('尚未加载')
        self.status_label.setObjectName('sectorStatus')
        header.addWidget(self.status_label)
        root.addLayout(header)

        self.table = self._make_table([])
        self.table.cellDoubleClicked.connect(self._on_cell_double_clicked)
        root.addWidget(self.table, 1)

        self.empty_label = QLabel('')
        self.empty_label.setObjectName('sectorEmpty')
        self.empty_label.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.empty_label.setWordWrap(True)
        root.addWidget(self.empty_label, 1)

        self.hint_label = QLabel('')
        self.hint_label.setObjectName('sectorStatus')
        self.hint_label.setWordWrap(True)
        root.addWidget(self.hint_label)

        self.notes_label = QLabel('')
        self.notes_label.setObjectName('sectorNotes')
        self.notes_label.setWordWrap(True)
        root.addWidget(self.notes_label)

        footer = QHBoxLayout()
        footer.addStretch(1)
        self.close_button = QPushButton('关闭')
        self.close_button.setCursor(Qt.CursorShape.PointingHandCursor)
        self.close_button.clicked.connect(self.close)
        footer.addWidget(self.close_button)
        root.addLayout(footer)

    # ------------------------------------------------------------- 渲染
    def render_panel(self, panel: SectorMembersPanel) -> None:
        """把成分行情灌入表格（构造与测试共用同一入口）。"""
        from src.ui.sector.base import is_pct_change_header, pct_text_color

        self.panel = panel
        self._prepare_table(self.table)
        self.table.setColumnCount(len(panel.headers))
        self.table.setHorizontalHeaderLabels(list(panel.headers))
        self.table.setRowCount(len(panel.rows))
        pct_columns = {index for index, header in enumerate(panel.headers)
                       if is_pct_change_header(header)}
        for row_index, row in enumerate(panel.rows):
            for column, text in enumerate(row):
                alignment = (
                    Qt.AlignmentFlag.AlignLeft if column == 0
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
            status = f'共 {len(panel.rows)} 只成分{suffix}'
            if panel.missing_quotes:
                status += f'，{panel.missing_quotes} 只无行情'
            self.status_label.setText(status)
        else:
            self.table.hide()
            self.empty_label.setText('该板块当前无有效成分')
            self.empty_label.show()
            self.status_label.setText('无成分')

        self.subtitle_label.setText('行情列口径：最新价 / 涨跌幅 / 成交量 / 成交额取本地日线，'
                                    '换手率与总市值分别取因子表与估值快照；双击个股进技术分析。')
        if panel.requires_data:
            self.hint_label.setText('requires_data：' + '；'.join(panel.requires_data))
            self.hint_label.show()
        else:
            self.hint_label.setText('')
            self.hint_label.hide()
        self.notes_label.setText('\n'.join(panel.notes))

    # --------------------------------------------------- 双击进技术分析页
    def _on_cell_double_clicked(self, row: int, _column: int) -> None:
        self.open_technical_analysis(row)

    def member_code(self, row: int) -> str:
        """第 ``row`` 行的代码（第 0 列）；越界或空行返回空串。"""
        if row < 0 or row >= self.table.rowCount():
            return ''
        item = self.table.item(row, 0)
        return item.text().strip() if item is not None else ''

    def nav_members(self) -> tuple[tuple[str, str], ...]:
        """表格顺序的有序 ``(ts_code, 名称)``，作为技术分析页上一只/下一只的名单。"""
        return tuple(
            (self.member_code(row), self.member_name(row))
            for row in range(self.table.rowCount())
            if self.member_code(row) and self.member_code(row) != '—'
        )

    def member_name(self, row: int) -> str:
        if row < 0 or row >= self.table.rowCount():
            return ''
        item = self.table.item(row, 1)
        return item.text().strip() if item is not None else ''

    def open_technical_analysis(self, row: int) -> bool:
        """双击第 ``row`` 只成分股 → 载入并切到顶层「技术分析」页。

        只复用主窗口 ``action_manager`` 的既有入口（``_load_stock_chart`` +
        ``on_technical_analysis``），不复制绘图逻辑；载入失败或该股无数据时由
        技术分析页原有的错误提示（含 ``requires_data``）接管，这里不画假数据。
        成功调用后关闭本弹窗，板块页的行、列与页签状态不受影响。
        """
        code = self.member_code(row)
        if not code or code == '—':
            self._show_hint('该行没有可用的个股代码，无法打开技术分析。')
            return False
        name_item = self.table.item(row, 1)
        name = name_item.text().strip() if name_item is not None else ''
        action_manager = getattr(self._host, 'action_manager', None)
        loader = getattr(action_manager, '_load_stock_chart', None)
        if loader is None:
            self._show_hint('无法打开技术分析：主窗口动作管理器未就绪。')
            return False
        loader(code, name or code, nav_context=self.nav_members())
        switch = getattr(action_manager, 'on_technical_analysis', None)
        if switch is not None:
            switch()
        else:
            self._select_technical_tab()
        self.close()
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

    def _show_hint(self, text: str) -> None:
        self.hint_label.setText(text)
        self.hint_label.show()
