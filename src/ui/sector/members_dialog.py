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
    QMessageBox,
    QPushButton,
    QVBoxLayout,
    QWidget,
)

from src.ui.advice.tokens import palette_for
from src.ui.sector.aggregate import StockChartData, load_stock_chart
from src.ui.sector.assembly import SectorMembersPanel
from src.ui.table_sizing import SizedTableMixin, apply_content_widths
from src.ui.theme_manager import is_dark_palette


class SectorMembersDialog(QDialog, SizedTableMixin):
    """可关闭的成分股行情对话框（非模态，同一板块只保留一个实例）。

    双击某只成分股 → 打开该股的 K 线 / 分时对话框；图表是独立窗口，
    关闭或返回不影响本弹窗与板块页的行、列与选中状态。
    """

    OBJECT_NAME = 'sectorMembersDialog'
    TABLE_FIXED_HEIGHT = False

    def __init__(self, sector_name: str, panel: SectorMembersPanel,
                 parent: QWidget | None = None, store_root: object = None,
                 as_of: object = None) -> None:
        super().__init__(parent)
        from src.ui.sector.base import _qss

        self.setObjectName(self.OBJECT_NAME)
        self.sector_name = sector_name
        self.panel = panel
        #: 与板块页同一列存根与快照日，双击个股时只读同一份数据
        self._store_root = store_root
        self._as_of = as_of
        self._chart_dialog: object = None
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
                                    '换手率与总市值分别取因子表与估值快照；双击个股看 K 线。')
        if panel.requires_data:
            self.hint_label.setText('requires_data：' + '；'.join(panel.requires_data))
            self.hint_label.show()
        else:
            self.hint_label.setText('')
            self.hint_label.hide()
        self.notes_label.setText('\n'.join(panel.notes))

    # ------------------------------------------------------- 双击进 K 线/分时
    def _on_cell_double_clicked(self, row: int, _column: int) -> None:
        self.open_stock_chart(row)

    def member_code(self, row: int) -> str:
        """第 ``row`` 行的代码（第 0 列）；越界或空行返回空串。"""
        if row < 0 or row >= self.table.rowCount():
            return ''
        item = self.table.item(row, 0)
        return item.text().strip() if item is not None else ''

    def open_stock_chart(self, row: int) -> object:
        """打开第 ``row`` 只成分股的 K 线/分时；缺日线时提示而不开空窗口。"""
        from src.ui.sector.stock_chart_dialog import StockChartDialog

        code = self.member_code(row)
        if not code or code == '—':
            return None
        data: StockChartData = load_stock_chart(
            code, store_root=self._store_root, as_of=self._as_of)
        if not data.has_daily:
            QMessageBox.information(
                self, f'{code} 无 K 线数据',
                f'本地缺该股日线行情，无法打开 K 线。\n'
                f'requires_data：{"；".join(data.required_tables) or "quotes/stock"}')
            return None
        if self._chart_dialog is not None:
            self._chart_dialog.close()
            self._chart_dialog = None
        dialog = StockChartDialog(data, parent=self)
        self._chart_dialog = dialog
        dialog.show()
        return dialog
