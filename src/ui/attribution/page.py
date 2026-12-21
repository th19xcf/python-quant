"""主界面「收益归因」标签页：run 级超额 + 行业暴露 + 风格暴露（口径降级）。"""

from __future__ import annotations

from typing import Any

from PySide6.QtCore import Qt
from PySide6.QtWidgets import (
    QComboBox,
    QFrame,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QPushButton,
    QTableWidget,
    QVBoxLayout,
    QWidget,
)

from src.quant.analysis.attribution_state import AttributionState
from src.ui.advice.tokens import TOKENS, palette_for
from src.ui.base_task_page import BaseTaskPage
from src.ui.state import app_state
from src.ui.table_sizing import (
    FIXED_ROW_HEIGHT,
    TABLE_FONT_SIZE_PX,
    SizedTableMixin,
    sort_key,
)
from src.ui.theme_manager import is_dark_palette

#: 档位列语义排序权重（本页无档位列，保留空表供排序键复用）
LABEL_SORT_RANK: dict[str, int] = {}


def _sort_key(text: str) -> tuple[str, float | str] | None:
    """显示文本 → 排序键（委托 ``table_sizing.sort_key``，带本页档位权重）。"""
    return sort_key(text, LABEL_SORT_RANK)


def _fetch_state(token: int, asof: str | None = None, benchmark: str = 'equal_all',
                 task_id: str | None = None, refresh: bool = False,
                 signals: Any = None) -> dict[str, Any]:
    """后台任务：只读已有回测 run 与持仓做归因（状态级 + 单档 Brinson 双层缓存）。"""
    from src.quant.analysis import analysis_cache
    from src.quant.analysis.attribution_local import (
        build_attribution,
        latest_run_inputs,
    )

    dv = analysis_cache.data_version()
    run_id, files = latest_run_inputs()
    base_fingerprint = {'run': run_id or '', 'files': files}

    def brinson_loader(name: str, compute: Any) -> Any:
        cached = analysis_cache.cached(
            'attribution', 'brinson', asof=asof, dv=dv,
            fingerprint={**base_fingerprint, 'benchmark': name},
            compute=compute, refresh=refresh,
        )
        return cached.value

    def compute() -> Any:
        return build_attribution(asof=asof, benchmark=benchmark,
                                 brinson_loader=brinson_loader)

    result = analysis_cache.cached(
        'attribution', 'state', asof=asof, dv=dv,
        fingerprint={**base_fingerprint, 'benchmark': benchmark},
        compute=compute, refresh=refresh,
    )
    return {'token': token, 'state': result.value, 'cache': result.meta}


def _qss(theme: str) -> str:
    palette = palette_for(theme)
    tokens = TOKENS
    return f"""
QWidget#attributionPage {{
    background: {palette.bg};
    color: {palette.text};
    font-family: {tokens.font_family};
    font-size: {TABLE_FONT_SIZE_PX}px;
}}
QLabel#attrTitle {{
    font-size: {tokens.font_title}px;
    font-weight: 700;
    color: {palette.text};
}}
QLabel#attrSubtitle {{
    font-size: {tokens.font_small}px;
    color: {palette.muted};
}}
QLabel#attrBanner {{
    font-size: {tokens.font_small}px;
    color: {palette.hold};
}}
QLabel#attrSectionTitle {{
    font-size: {tokens.font_section}px;
    font-weight: 700;
    color: {palette.text};
}}
QLabel#attrNotes {{
    font-size: {tokens.font_small}px;
    color: {palette.muted};
}}
QFrame#attrCard {{
    background: {palette.card};
    border: 1px solid {palette.border};
    border-radius: {tokens.radius}px;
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
QHeaderView {{
    background: {palette.card};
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
QTableWidget::item {{
    background-color: {palette.card};
    padding: 6px 8px;
}}
"""


class AttributionPage(BaseTaskPage, SizedTableMixin):
    """收益归因页：降级说明 + run 超额 + 行业暴露 + 风格暴露。"""

    #: 表高交给外层布局拉伸（原页面实现不钉表高）
    TABLE_FIXED_HEIGHT = False
    #: 档位列语义排序权重（模块级定义，供排序键复用）
    LABEL_SORT_RANK = LABEL_SORT_RANK

    def __init__(self, host: Any = None, parent: QWidget | None = None) -> None:
        super().__init__(parent)
        self.setObjectName('attributionPage')
        self._host = host
        self.theme = 'dark' if is_dark_palette() else 'light'
        self._pal = palette_for(self.theme)
        #: 各表默认行序快照，供「取消排序」按原样还原
        self._row_orders: dict[QTableWidget, list[tuple[str, ...]]] = {}
        #: 表头点击计数（按列独立）：0 升序、1 降序、2 取消排序
        self._sort_clicks: dict[QTableWidget, dict[int, int]] = {}
        self._state: AttributionState | None = None
        self._build_ui()
        self.setStyleSheet(_qss(self.theme))
        self._connect_task_signals()
        # 基准口径跨页共享：订阅 AppState，窗口销毁时退订
        self._app_state_unsubscribe = app_state.subscribe(self._on_app_state_event)
        destroyed = getattr(self, 'destroyed', None)
        if destroyed is not None:
            try:
                destroyed.connect(lambda *_: self._app_state_unsubscribe())
            except (RuntimeError, TypeError):
                pass

    # ------------------------------------------------------------------ UI
    def _build_ui(self) -> None:
        root = QVBoxLayout(self)
        root.setContentsMargins(16, 14, 16, 14)
        root.setSpacing(12)

        root.addLayout(self._build_header())
        root.addWidget(self._build_banner())
        root.addWidget(self._build_brinson_card())
        root.addWidget(self._build_excess_card())
        root.addWidget(self._build_industry_card())
        root.addWidget(self._build_style_card(), 1)

        self.notes_label = QLabel('')
        self.notes_label.setObjectName('attrNotes')
        self.notes_label.setWordWrap(True)
        root.addWidget(self.notes_label)

    def _build_header(self) -> QHBoxLayout:
        header = QHBoxLayout()
        title_box = QVBoxLayout()
        title_box.setSpacing(2)
        title = QLabel('收益归因')
        title.setObjectName('attrTitle')
        subtitle = QLabel(
            '复用已有回测 run：Brinson 两段分解 / run 级超额与暴露；测试 run 自动排除')
        subtitle.setObjectName('attrSubtitle')
        title_box.addWidget(title)
        title_box.addWidget(subtitle)
        header.addLayout(title_box)
        header.addStretch(1)

        self.status_label = QLabel('尚未计算')
        self.status_label.setObjectName('attrSubtitle')
        header.addWidget(self.status_label)

        self.benchmark_box = QComboBox()
        self.benchmark_box.addItem('全市场等权', 'equal_all')
        self.benchmark_box.addItem('中证全指', 'csi_all')
        self.benchmark_box.addItem('行业等权', 'equal_industry')
        self.benchmark_box.addItem('沪深 300（仅作参考，含大盘风格偏差）', 'csi300')
        self.benchmark_box.setToolTip('完整 Brinson 的基准权重口径；切换后自动重算')
        # 初始值取跨页状态，保证从别的页面切回来时口径不丢
        initial = self.benchmark_box.findData(app_state.benchmark)
        if initial >= 0:
            self.benchmark_box.setCurrentIndex(initial)
        self.benchmark_box.currentIndexChanged.connect(self._on_benchmark_changed)
        header.addWidget(self.benchmark_box)

        self.refresh_button = QPushButton('重新计算')
        self.refresh_button.setCursor(Qt.CursorShape.PointingHandCursor)
        self.refresh_button.clicked.connect(lambda: self.load_async(refresh=True))
        header.addWidget(self.refresh_button)
        return header

    def _build_banner(self) -> QFrame:
        card = QFrame()
        card.setObjectName('attrCard')
        layout = QVBoxLayout(card)
        layout.setContentsMargins(18, 12, 18, 12)
        layout.setSpacing(4)
        section = QLabel('口径说明')
        section.setObjectName('attrSubtitle')
        layout.addWidget(section)

        self.banner_label = QLabel(
            '完整 Brinson 两段分解需要逐期持仓、逐笔成交与基准成分行业权重，'
            '现有 run 只保存净值序列，故本页为降级口径。')
        self.banner_label.setObjectName('attrBanner')
        self.banner_label.setWordWrap(True)
        layout.addWidget(self.banner_label)

        self.missing_label = QLabel('缺失：—')
        self.missing_label.setObjectName('attrSubtitle')
        self.missing_label.setWordWrap(True)
        layout.addWidget(self.missing_label)
        return card

    def _build_brinson_card(self) -> QFrame:
        card = QFrame()
        card.setObjectName('attrCard')
        layout = QVBoxLayout(card)
        layout.setContentsMargins(14, 12, 14, 12)
        layout.setSpacing(8)
        section = QLabel('完整 Brinson 两段分解（逐期）')
        section.setObjectName('attrSectionTitle')
        layout.addWidget(section)

        self.benchmark_table = self._make_table(
            ['基准', '行业配置', '个股选择', '交叉项', '累计超额', 'IR', 'α', 't'])
        self.benchmark_table.setToolTip(
            '双主基准并排：全市场等权 / 中证全指；中证全指无成分权重，三效应留空')
        layout.addWidget(self.benchmark_table)

        self.brinson_summary = QLabel('该 run 无 positions.parquet，未做分解')
        self.brinson_summary.setObjectName('attrSubtitle')
        # 摘要行是单一纯文本标签：所有「键 值」共用 ``attrSubtitle`` 一套字号/字重/颜色，
        # 无独立键样式；显式声明 PlainText，避免基准名或分隔符被 Qt 识别成富文本后
        # 让首个键（基准）单独换字体。
        self.brinson_summary.setTextFormat(Qt.TextFormat.PlainText)
        self.brinson_summary.setWordWrap(True)
        layout.addWidget(self.brinson_summary)

        self.brinson_table = self._make_table(
            ['区间', '行业配置', '个股选择', '交叉项', '组合收益', '基准收益'])
        layout.addWidget(self.brinson_table)
        self.brinson_card = card
        card.setVisible(False)
        return card

    def _build_excess_card(self) -> QFrame:
        card = QFrame()
        card.setObjectName('attrCard')
        layout = QVBoxLayout(card)
        layout.setContentsMargins(14, 12, 14, 12)
        layout.setSpacing(8)
        section = QLabel('run 级超额（组合净值 vs 000300.SH）')
        section.setObjectName('attrSectionTitle')
        layout.addWidget(section)

        self.excess_table = self._make_table(['指标', '数值', '说明'])
        layout.addWidget(self.excess_table)
        return card

    def _build_industry_card(self) -> QFrame:
        card = QFrame()
        card.setObjectName('attrCard')
        layout = QVBoxLayout(card)
        layout.setContentsMargins(14, 12, 14, 12)
        layout.setSpacing(8)
        section = QLabel('行业暴露（申万一级，对照全 A 等权）')
        section.setObjectName('attrSectionTitle')
        layout.addWidget(section)

        self.industry_table = self._make_table(['行业', '组合权重', '基准占比', '偏离'])
        layout.addWidget(self.industry_table)
        return card

    def _build_style_card(self) -> QFrame:
        card = QFrame()
        card.setObjectName('attrCard')
        layout = QVBoxLayout(card)
        layout.setContentsMargins(14, 12, 14, 12)
        layout.setSpacing(8)
        section = QLabel('风格暴露（持仓加权分位，对照全市场中位 50）')
        section.setObjectName('attrSectionTitle')
        layout.addWidget(section)

        self.style_table = self._make_table(['维度', '组合分位', '基准', '偏离', '说明'])
        layout.addWidget(self.style_table)
        return card

    # -------------------------------------------------------------- loading
    def _task_title(self, token: int) -> str:
        return f'收益归因#{token}'

    def _fetch_callable(self) -> Any:
        return _fetch_state

    def _task_kwargs(self, token: int, refresh: bool) -> dict[str, Any]:
        return {'token': token, 'benchmark': self._benchmark_mode(),
                'refresh': refresh}

    def _task_timeout_seconds(self) -> float | None:
        return 600

    def _loading_text(self) -> str:
        return '正在读取回测 run 与持仓…'

    def _render_result(self, state: AttributionState, result: Any) -> None:
        self.render_state(state)
        from src.quant.analysis.analysis_cache import describe

        self.status_label.setText(
            self.status_label.text() + describe(result.get('cache')))

    def _benchmark_mode(self) -> str:
        data = self.benchmark_box.currentData()
        return str(data or 'equal_all')

    def _on_benchmark_changed(self, index: int) -> None:
        app_state.set_benchmark(self._benchmark_mode())
        if self._state is None:
            return
        self.load_async()

    def _on_app_state_event(self, event: str) -> None:
        """其它页面改了基准时同步下拉（阻塞信号，避免再回写与重复重算）。"""
        if event not in ('all', 'benchmark'):
            return
        try:
            index = self.benchmark_box.findData(app_state.benchmark)
            if index < 0 or index == self.benchmark_box.currentIndex():
                return
            blocked = self.benchmark_box.blockSignals(True)
            self.benchmark_box.setCurrentIndex(index)
            self.benchmark_box.blockSignals(blocked)
            if self._state is not None:
                self.load_async()
        except RuntimeError:
            # 控件已销毁：退订，不再接收后续事件
            self._app_state_unsubscribe()

    # ------------------------------------------------------------ rendering
    def render_state(self, state: AttributionState) -> None:
        """把归因结果灌入页面（测试与截图走同一入口）。"""
        self._state = state
        run_name = state.run.name if state.run else '无 run'
        self.status_label.setText(f'归因完成（{run_name}）')
        from src.quant.analysis.attribution_local import is_test_run

        if state.run is not None and is_test_run(state.run.name):
            # 跳转前自检：测试/冒烟 run 不静默出数
            self.status_label.setText('归因失败：选中 run 属测试/冒烟 run')
            self.banner_label.setText(
                f'错误：run {state.run.name} 属测试/冒烟样本，禁止进入归因。')
            self.missing_label.setText('缺失：—')
            self.brinson_card.setVisible(False)
            self.brinson_table.setRowCount(0)
            self._fill_excess(state)
            self._fill_industries(state)
            self._fill_styles(state)
            self.notes_label.setText('\n'.join(state.notes))
            return
        if state.run is None:
            self.status_label.setText('暂无可用正式回测')
            self.banner_label.setText('暂无可用正式回测，请先跑一次正式 spec。')
        elif state.degraded:
            self.banner_label.setText(
                '口径降级：该 run 无持仓明细（positions.parquet），'
                'Brinson 两段分解不可做，当前为 run 级超额 + 单期行业/风格暴露。')
        else:
            benchmark = state.brinson.benchmark if state.brinson else state.benchmark
            self.banner_label.setText(
                f'完整 Brinson 两段分解：基准 {benchmark}，'
                '行业归属用申万 PIT，逐期用区间期初权重与区间收益。')
        self.missing_label.setText('缺失：' + ('；'.join(state.missing) or '—'))
        if state.run is not None and state.run.experimental:
            self.banner_label.setText(
                '注意：该 run 为零成本实验，不得用于正式结论。'
                + self.banner_label.text())
        self._fill_brinson(state)
        self._fill_excess(state)
        self._fill_industries(state)
        self._fill_styles(state)
        self.notes_label.setText('\n'.join(state.notes))

    def _fill_benchmarks(self, benchmarks: tuple[Any, ...]) -> None:
        """双主基准并排：全市场等权 + 中证全指（后者三效应留空）。"""
        table = self.benchmark_table
        self._prepare_table(table)
        rows = list(benchmarks)
        if not rows:
            table.setRowCount(1)
            table.setItem(0, 0, self._item('双主基准', Qt.AlignmentFlag.AlignLeft))
            for column in range(1, 8):
                table.setItem(0, column,
                              self._item('—', Qt.AlignmentFlag.AlignRight))
            self._finalize_table(table)
            return
        table.setRowCount(len(rows))
        for row, item in enumerate(rows):
            values = [
                item.benchmark,
                self._pct(item.allocation),
                self._pct(item.selection),
                self._pct(item.interaction),
                f'{item.excess:+.2%}',
                self._num(item.information_ratio),
                self._pct(item.alpha),
                self._num(item.alpha_t),
            ]
            for column, text in enumerate(values):
                align = (Qt.AlignmentFlag.AlignLeft | Qt.AlignmentFlag.AlignVCenter
                         if column == 0 else
                         Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter)
                table.setItem(row, column, self._item(text, align))
        self._finalize_table(table)

    def _fill_brinson(self, state: AttributionState) -> None:
        item = state.brinson
        self._fill_benchmarks(state.benchmarks)
        if item is None:
            self.brinson_card.setVisible(False)
            self.brinson_table.setRowCount(0)
            return
        self.brinson_card.setVisible(True)
        extra = ''
        if item.allocation is None:
            extra = '｜该基准无成分权重，不计算三效应'
        self.brinson_summary.setText(
            f'基准 {item.benchmark}｜{len(item.periods)} 期｜累计超额 '
            f'{item.excess:+.2%}｜IR {self._num(item.information_ratio)}'
            f'｜α {self._pct(item.alpha)}｜t {self._num(item.alpha_t)}'
            f'｜配置 {self._pct(item.allocation)}｜选择 {self._pct(item.selection)}'
            f'｜交叉 {self._pct(item.interaction)}{extra}')
        table = self.brinson_table
        self._prepare_table(table)
        table.setRowCount(len(item.periods))
        for row, period in enumerate(item.periods):
            values = [
                f'{period.start} ~ {period.end}',
                self._pct(period.allocation),
                self._pct(period.selection),
                self._pct(period.interaction),
                self._pct(period.portfolio_return),
                self._pct(period.benchmark_return),
            ]
            alignments = (
                Qt.AlignmentFlag.AlignLeft | Qt.AlignmentFlag.AlignVCenter,
                Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
                Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
                Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
                Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
                Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
            )
            for column, text in enumerate(values):
                table.setItem(row, column, self._item(text, alignments[column]))
        # 初始行序按区间倒序（最新一期在最上面）：区间已由 ``f'{start} ~ {end}'``
        # 拼成 ``YYYY-MM-DD ~ YYYY-MM-DD`` 字符串，ISO 形态下字典序与时间序一致，
        # 直接按文本降序即可。排序在收尾前完成，默认行序快照即为倒序，表头保持
        # 无指示器；用户点击后才出现箭头。
        self._sort_table_rows(table, 0, Qt.SortOrder.DescendingOrder)
        self._finalize_table(table)

    def _fill_excess(self, state: AttributionState) -> None:
        table = self.excess_table
        self._prepare_table(table)
        item = state.excess
        if item is None:
            table.setRowCount(1)
            table.setItem(0, 0, self._item('run 超额', Qt.AlignmentFlag.AlignLeft))
            table.setItem(0, 1, self._item('—', Qt.AlignmentFlag.AlignRight))
            table.setItem(0, 2, self._item('净值或基准序列不足', Qt.AlignmentFlag.AlignLeft))
            self._finalize_table(table)
            return
        rows = [
            ('组合年化收益', self._pct(item.annual_return), f'{item.days} 个交易日'),
            ('基准年化收益', self._pct(item.bench_annual), '000300.SH'),
            ('年化超额', self._pct(item.excess_annual), '组合 − 基准'),
            ('beta', self._num(item.beta), '日收益对基准回归'),
            ('跟踪误差', self._pct(item.tracking_error), '超额日收益标准差年化'),
            ('信息比率', self._num(item.information_ratio), '年化超额 / 跟踪误差'),
        ]
        table.setRowCount(len(rows))
        for row, (name, value, note) in enumerate(rows):
            alignments = (
                Qt.AlignmentFlag.AlignLeft | Qt.AlignmentFlag.AlignVCenter,
                Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
                Qt.AlignmentFlag.AlignLeft | Qt.AlignmentFlag.AlignVCenter,
            )
            for column, text in enumerate((name, value, note)):
                table.setItem(row, column, self._item(text, alignments[column]))
        self._finalize_table(table)

    def _fill_industries(self, state: AttributionState) -> None:
        table = self.industry_table
        self._prepare_table(table)
        table.setRowCount(len(state.industries))
        for row, item in enumerate(state.industries):
            values = [
                item.name,
                self._pct(item.weight, sign=False),
                '—' if item.baseline is None else f'{item.baseline:.2%}',
                self._pct(item.diff),
            ]
            alignments = (
                Qt.AlignmentFlag.AlignLeft | Qt.AlignmentFlag.AlignVCenter,
                Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
                Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
                Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
            )
            for column, text in enumerate(values):
                cell = self._item(text, alignments[column])
                if column == 3 and item.diff is not None:
                    cell.setForeground(self._brush(self._score_color(item.diff)))
                table.setItem(row, column, cell)
        self._finalize_table(table)

    def _fill_styles(self, state: AttributionState) -> None:
        table = self.style_table
        self._prepare_table(table)
        table.setRowCount(len(state.styles))
        for row, item in enumerate(state.styles):
            values = [
                item.name,
                self._num(item.weight, nd=1),
                '—' if item.baseline is None else f'{item.baseline:.0f}',
                self._num(item.diff, nd=1),
                item.note,
            ]
            alignments = (
                Qt.AlignmentFlag.AlignLeft | Qt.AlignmentFlag.AlignVCenter,
                Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
                Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
                Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
                Qt.AlignmentFlag.AlignLeft | Qt.AlignmentFlag.AlignVCenter,
            )
            for column, text in enumerate(values):
                table.setItem(row, column, self._item(text, alignments[column]))
        self._finalize_table(table)

    @staticmethod
    def _pct(value: float | None, sign: bool = True) -> str:
        if value is None:
            return '—'
        return f'{value * 100:+.2f}%' if sign else f'{value * 100:.2f}%'

    @staticmethod
    def _num(value: float | None, nd: int = 2) -> str:
        return '—' if value is None else f'{value:+.{nd}f}'

    def _score_color(self, value: float) -> str:
        if value > 0.0005:
            return self._pal.buy
        if value < -0.0005:
            return self._pal.sell
        return self._pal.hold
