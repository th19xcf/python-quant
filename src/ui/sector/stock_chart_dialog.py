"""成分股弹窗里双击个股打开的 K 线 / 分时对话框。

绘图不新造一套栈：K 线直接复用主窗口同一套 ``pyqtgraph`` 方案——数据转成
``[(x, open, high, low, close)]`` 后交给 ``src.ui.chart_items.CandleStickItem``
渲染，坐标轴与均线用 ``pyqtgraph`` 原生 ``PlotWidget``。``pyqtgraph`` 采用
延迟导入：运行环境缺这个可选依赖时对话框仍可打开，只把图表区换成提示，
不影响成分股弹窗与板块页。

分时只在本地存在分钟数据（``quotes/minute``）时可用；缺数据时页签禁用并
显示 ``requires_data``，不用日线插值冒充分时。
"""

from __future__ import annotations

from typing import Any

from PySide6.QtCore import Qt
from PySide6.QtWidgets import (
    QDialog,
    QHBoxLayout,
    QLabel,
    QPushButton,
    QTabWidget,
    QVBoxLayout,
    QWidget,
)

from src.ui.advice.tokens import palette_for
from src.ui.sector.aggregate import StockChartData, chart_ohlc
from src.ui.theme_manager import is_dark_palette


class StockChartDialog(QDialog):
    """单只个股的「K线 / 分时」对话框（非模态，关闭只关自己）。"""

    OBJECT_NAME = 'sectorStockChartDialog'

    def __init__(self, data: StockChartData,
                 parent: QWidget | None = None) -> None:
        super().__init__(parent)
        from src.ui.sector.base import _qss

        self.data = data
        self.theme = 'dark' if is_dark_palette() else 'light'
        self._pal = palette_for(self.theme)
        self.chart_available = False
        self.kline_plot: Any = None
        self.minute_plot: Any = None
        code = data.code
        title = f'{code} {data.name}'.strip()
        self.setObjectName(self.OBJECT_NAME)
        self.setWindowTitle(f'{title} K线/分时')
        self.setModal(False)
        self.resize(1000, 620)
        self._build_ui(title)
        self.setStyleSheet(_qss(self.theme, self.OBJECT_NAME))

    # ------------------------------------------------------------------ UI
    def _build_ui(self, title: str) -> None:
        root = QVBoxLayout(self)
        root.setContentsMargins(16, 14, 16, 14)
        root.setSpacing(10)

        header = QHBoxLayout()
        label = QLabel(title)
        label.setObjectName('sectorTitle')
        header.addWidget(label, 1)
        suffix = f'（{self.data.as_of}）' if self.data.as_of else ''
        self.status_label = QLabel(f'日线 {len(self.data.dates)} 根{suffix}')
        self.status_label.setObjectName('sectorStatus')
        header.addWidget(self.status_label)
        root.addLayout(header)

        self.tabs = QTabWidget()
        self.kline_tab = QWidget()
        self.minute_tab = QWidget()
        self.tabs.addTab(self.kline_tab, 'K线')
        self.tabs.addTab(self.minute_tab, '分时')
        root.addWidget(self.tabs, 1)

        self._render_kline()
        self._render_minute()
        if not self.data.minute_available:
            # 置灰而不是隐藏：让用户看到「有分时入口但缺数据」
            self.tabs.setTabEnabled(1, False)

        self.hint_label = QLabel('')
        self.hint_label.setObjectName('sectorStatus')
        self.hint_label.setWordWrap(True)
        if self.data.required_tables:
            self.hint_label.setText(
                'requires_data：' + '；'.join(self.data.required_tables))
        root.addWidget(self.hint_label)

        self.notes_label = QLabel('\n'.join(self.data.notes))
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

    def _placeholder(self, parent: QWidget, text: str) -> QLabel:
        label = QLabel(text)
        label.setObjectName('sectorEmpty')
        label.setAlignment(Qt.AlignmentFlag.AlignCenter)
        label.setWordWrap(True)
        layout = QVBoxLayout(parent)
        layout.addWidget(label)
        return label

    def _render_kline(self) -> None:
        if not self.data.has_daily:
            self._placeholder(self.kline_tab, '缺该股日线行情，K 线不可用。')
            return
        try:
            import pyqtgraph as pg

            from src.ui.chart_items import CandleStickItem
        except ImportError:
            self._placeholder(
                self.kline_tab,
                '绘图组件不可用（缺 pyqtgraph），K 线数据已加载但无法渲染。')
            return

        plot = pg.PlotWidget()
        plot.setBackground(self._pal.card)
        plot.showGrid(x=True, y=True, alpha=0.2)
        candle = CandleStickItem(chart_ohlc(self.data))
        plot.addItem(candle)
        ma5 = self._moving_average(self.data.close, 5)
        plot.plot(list(range(len(ma5))), ma5, pen=pg.mkPen('#f0a020', width=1))
        dates = self.data.dates
        step = max(1, len(dates) // 6)
        plot.getAxis('bottom').setTicks([[
            (index, dates[index]) for index in range(0, len(dates), step)]])
        plot.setXRange(-1, len(dates))
        self.kline_plot = plot
        self.chart_available = True
        layout = QVBoxLayout(self.kline_tab)
        layout.addWidget(plot)

    def _render_minute(self) -> None:
        if not self.data.minute_available:
            self._placeholder(
                self.minute_tab,
                '本地无该股分钟数据，分时不可用（不用日线插值冒充分时）。')
            return
        try:
            import pyqtgraph as pg
        except ImportError:
            self._placeholder(
                self.minute_tab, '绘图组件不可用（缺 pyqtgraph），分时数据已加载但无法渲染。')
            return
        plot = pg.PlotWidget()
        plot.setBackground(self._pal.card)
        plot.showGrid(x=True, y=True, alpha=0.2)
        prices = list(self.data.minute_prices)
        plot.plot(list(range(len(prices))), prices, pen=pg.mkPen('#2f80ed', width=1))
        times = self.data.minute_times
        step = max(1, len(times) // 6)
        plot.getAxis('bottom').setTicks([[
            (index, times[index]) for index in range(0, len(times), step)]])
        self.minute_plot = plot
        layout = QVBoxLayout(self.minute_tab)
        layout.addWidget(plot)

    @staticmethod
    def _moving_average(values: tuple[float, ...], window: int) -> list[float]:
        out: list[float] = []
        for index, value in enumerate(values):
            start = max(0, index - window + 1)
            chunk = values[start:index + 1]
            out.append(sum(chunk) / len(chunk) if chunk else value)
        return out
