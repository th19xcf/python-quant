"""导航「热点主题 / 新股」列表页：表格 + 空态 + 后台装配。

页面只负责把 :mod:`src.ui.market_lists.assembly` 的装配结果灌进表格，
不重算指标；双击某一行按「代码」列复用主窗口技术分析入口，与板块页成分表
同一做法（``action_manager._load_stock_chart`` + ``on_technical_analysis``）。
"""

from __future__ import annotations

from typing import Any, Callable

from PySide6.QtCore import Qt
from PySide6.QtWidgets import (
    QHBoxLayout,
    QLabel,
    QPushButton,
    QVBoxLayout,
    QWidget,
)

from src.ui.advice.tokens import TOKENS, palette_for
from src.ui.base_task_page import BaseTaskPage
from src.ui.market_lists.assembly import (
    BOND_CURVE_HEADERS,
    BOND_INDEX_HEADERS,
    RANK_HEADERS,
    VALUATION_HEADERS,
    ListPanel,
    load_bond_credit_panel,
    load_bond_treasury_panel,
    load_hot_rank_panel,
    load_ipo_record_panel,
    load_new_listing_panel,
    load_sub_new_panel,
    load_valuation_panel,
    load_watchlist_panel,
)
from src.ui.sector.base import is_pct_change_header, pct_text_color
from src.ui.table_sizing import TABLE_FONT_SIZE_PX, SizedTableMixin
from src.ui.theme_manager import is_dark_palette

#: 一组页签内各子页的口径键 → (标题, 副标题, 列头, 装配入口)
VIEW_SPECS: dict[str, dict[str, tuple[str, str, tuple[str, ...], Callable[..., ListPanel]]]] = {
    'hot_theme': {
        'pct': ('涨幅榜', '本地最新交易日全市场涨跌幅降序（前 100 只）',
                ('代码', '名称', '最新价', '涨跌幅%', '成交额(亿)', '换手率%', '总市值(亿)'),
                lambda **kwargs: load_hot_rank_panel(key='pct', **kwargs)),
        'amount': ('成交额榜', '本地最新交易日全市场成交额降序（前 100 只）',
                   ('代码', '名称', '最新价', '涨跌幅%', '成交额(亿)', '换手率%', '总市值(亿)'),
                   lambda **kwargs: load_hot_rank_panel(key='amount', **kwargs)),
    },
    'new_stock': {
        'listing': ('新股上市', '近 180 天上市的新股与首日表现',
                    ('代码', '名称', '上市日', '发行价', '首日开盘', '首日收盘',
                     '首日较发行价%', '首日成交额(亿)'),
                    load_new_listing_panel),
        'sub_new': ('次新股', '上市满 30 天且不足 365 天的次新股',
                    ('代码', '名称', '上市日', '发行价', '首日开盘', '首日收盘',
                     '首日较发行价%', '首日成交额(亿)'),
                    load_sub_new_panel),
        'ipo': ('新股申购', '近 365 天新股发行记录（申购日 / 上市日 / 发行价）',
                ('代码', '名称', '申购日', '上市日', '发行价'),
                load_ipo_record_panel),
    },
    # 发现 → 估值分析：直接展示 valuation_daily 最新截面，不另算估值
    'valuation': {
        'daily': ('估值分析', '本地最新交易日估值截面（按总市值降序，前 200 只）',
                  VALUATION_HEADERS, load_valuation_panel),
    },
    # 债券：国债有中债指数源；「企业债」展示中债中短期票据(AAA)收益率曲线
    'bond': {
        'treasury': ('国债', '中债国债指数（国债总指数 / 固定利率国债指数）最新值与区间涨跌',
                     BOND_INDEX_HEADERS, load_bond_treasury_panel),
        'credit': ('企业债', '本地无企业债个券行情，展示中债中短期票据(AAA)收益率曲线',
                   BOND_CURVE_HEADERS, load_bond_credit_panel),
    },
    # 自选股 → 我的自选：本地名单 + 最新交易日快照（口径同涨幅榜）
    'watchlist': {
        'mine': ('我的自选', '本地自选名单（work/watchlist.json）按最新交易日快照展示',
                 RANK_HEADERS, load_watchlist_panel),
    },
}

#: 页签标题（一个父菜单一个页签，子页在页签内按需增删）
GROUP_TITLES: dict[str, str] = {
    'hot_theme': '热点主题', 'new_stock': '新股',
    'valuation': '估值分析', 'bond': '债券', 'watchlist': '自选股',
}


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
QLabel#listTitle {{
    font-size: {tokens.font_title}px;
    font-weight: 700;
    color: {palette.text};
}}
QLabel#listSubtitle, QLabel#listStatus, QLabel#listNotes {{
    font-size: {tokens.font_small}px;
    color: {palette.muted};
}}
QLabel#listEmpty {{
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


class MarketListPage(BaseTaskPage, SizedTableMixin):
    """单个列表子页：表头固定，装配入口由 :data:`VIEW_SPECS` 指定。"""

    OBJECT_NAME = 'marketListPage'
    #: 表高交给外层布局拉伸
    TABLE_FIXED_HEIGHT = False

    def __init__(self, group: str, key: str, host: Any = None,
                 parent: QWidget | None = None,
                 store_root: Any = None) -> None:
        super().__init__(parent)
        title, subtitle, headers, loader = VIEW_SPECS[group][key]
        self.group = group
        self.view_key = key
        self.TITLE = title
        self.SUBTITLE = subtitle
        self.HEADERS = headers
        self.LOADER = loader
        self.setObjectName(self.OBJECT_NAME)
        self._host = host
        #: 装配用列存根目录（None 走全局配置，测试可指向夹具）
        self._store_root = store_root
        self.theme = 'dark' if is_dark_palette() else 'light'
        self._pal = palette_for(self.theme)
        self._panel: ListPanel | None = None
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
        title.setObjectName('listTitle')
        subtitle = QLabel(self.SUBTITLE)
        subtitle.setObjectName('listSubtitle')
        subtitle.setWordWrap(True)
        title_box.addWidget(title)
        title_box.addWidget(subtitle)
        header.addLayout(title_box, 1)

        self.status_label = QLabel('尚未加载')
        self.status_label.setObjectName('listStatus')
        header.addWidget(self.status_label)

        self.refresh_button = QPushButton('重新加载')
        self.refresh_button.setCursor(Qt.CursorShape.PointingHandCursor)
        self.refresh_button.clicked.connect(lambda: self.load_async(refresh=True))
        header.addWidget(self.refresh_button)
        root.addLayout(header)

        self.table = self._make_table(list(self.HEADERS))
        self.table.hide()
        self.table.cellDoubleClicked.connect(self._on_cell_double_clicked)
        root.addWidget(self.table, 1)

        self.empty_label = QLabel('尚未加载')
        self.empty_label.setObjectName('listEmpty')
        self.empty_label.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.empty_label.setWordWrap(True)
        root.addWidget(self.empty_label, 1)

        self.notes_label = QLabel('')
        self.notes_label.setObjectName('listNotes')
        self.notes_label.setWordWrap(True)
        root.addWidget(self.notes_label)

    # ------------------------------------------------------------- 后台任务
    def _task_title(self, token: int) -> str:
        return f'{self.TITLE}装配#{token}'

    def _fetch_callable(self) -> Any:
        return self._fetch_panel

    def _fetch_panel(self, token: int = 0, **_kwargs: Any) -> dict[str, Any]:
        return {'token': token,
                'state': self.LOADER(store_root=self._store_root)}

    def _task_kwargs(self, token: int, refresh: bool) -> dict[str, Any]:
        return {'token': token}

    def _task_timeout_seconds(self) -> float | None:
        return 120

    def _loading_text(self) -> str:
        return '正在读取本地数据…'

    def _busy_button_text(self) -> str:
        return '加载中…'

    def _idle_button_text(self) -> str:
        return '重新加载'

    def _empty_result_text(self) -> str:
        return '未返回结果'

    def ensure_loaded(self) -> None:
        """首次显示时装配一次；已加载过不重复读盘。"""
        if not self._loaded:
            self.load_async()

    def is_loaded(self) -> bool:
        """是否已装配过一次（自选页据此决定要不要重新装载）。"""
        return self._loaded

    # ------------------------------------------------------------- 渲染
    def _render_result(self, state: ListPanel, result: Any) -> None:
        self.render_panel(state)

    def render_state(self, state: ListPanel) -> None:
        self.render_panel(state)

    def render_panel(self, panel: ListPanel) -> None:
        """把装配结果灌入页面（后台回调与测试共用同一入口）。"""
        self._panel = panel
        self._loaded = True
        # 重填前移除上次收尾补的「序号」列，数据列下标才不会整体右移一列
        self._prepare_table(self.table)
        self.table.setRowCount(len(panel.rows))
        pct_columns = {index for index, header in enumerate(panel.headers)
                       if is_pct_change_header(header)}
        for row_index, row in enumerate(panel.rows):
            for column, text in enumerate(row):
                alignment = (
                    Qt.AlignmentFlag.AlignLeft if column <= 1
                    else Qt.AlignmentFlag.AlignRight
                ) | Qt.AlignmentFlag.AlignVCenter
                item = self._item(text, alignment)
                if column in pct_columns:
                    item.setForeground(pct_text_color(text))
                self.table.setItem(row_index, column, item)
        if panel.rows:
            self.table.show()
            self.empty_label.hide()
            self._finalize_table(self.table)
            suffix = f'（{panel.as_of}）' if panel.as_of else ''
            self.status_label.setText(f'已加载 {len(panel.rows)} 行{suffix}')
        else:
            self.table.hide()
            lines = [panel.empty_message or '暂无数据']
            if panel.required_tables:
                lines.append('所需数据表：' + '；'.join(panel.required_tables))
            self.empty_label.setText('\n\n'.join(lines))
            self.empty_label.show()
            self.status_label.setText('无数据')
        self.notes_label.setText('\n'.join(panel.notes))

    # ------------------------------------------------- 双击进技术分析
    #: 收尾补「序号」列后，代码与名称在表格里的实际列号
    CODE_COLUMN = 1
    NAME_COLUMN = 2

    def _on_cell_double_clicked(self, row: int, _column: int) -> None:
        self.open_technical_analysis(row)

    def row_code(self, row: int) -> str:
        """第 ``row`` 行的代码（序号列之后第 1 列）；越界或空行返回空串。"""
        if row < 0 or row >= self.table.rowCount():
            return ''
        item = self.table.item(row, self.CODE_COLUMN)
        text = item.text().strip() if item is not None else ''
        return '' if text == '—' else text

    def row_name(self, row: int) -> str:
        if row < 0 or row >= self.table.rowCount():
            return ''
        item = self.table.item(row, self.NAME_COLUMN)
        return item.text().strip() if item is not None else ''

    def nav_members(self) -> tuple[tuple[str, str], ...]:
        """当前列表顺序的有序 ``(ts_code, 名称)``，作为上一只/下一只名单。"""
        return tuple(
            (self.row_code(row), self.row_name(row))
            for row in range(self.table.rowCount())
            if self.row_code(row)
        )

    def open_technical_analysis(self, row: int) -> bool:
        """双击列表行 → 复用主窗口入口切「技术分析」页并带上导航上下文。"""
        code = self.row_code(row)
        if not code:
            self.status_label.setText('该行没有可用的个股代码，无法打开技术分析')
            return False
        action_manager = getattr(self._host, 'action_manager', None)
        loader = getattr(action_manager, '_load_stock_chart', None)
        if loader is None:
            self.status_label.setText('无法打开技术分析：主窗口动作管理器未就绪')
            return False
        loader(code, self.row_name(row) or code,
               nav_context=self.nav_members())
        switch = getattr(action_manager, 'on_technical_analysis', None)
        if switch is not None:
            switch()
        return True


def create_market_list_page(group: str, key: str, host: Any = None,
                            parent: QWidget | None = None,
                            store_root: Any = None) -> MarketListPage:
    """按 ``(分组, 口径键)`` 造一个列表子页；未知键直接抛 ``KeyError``。"""
    if group not in VIEW_SPECS or key not in VIEW_SPECS[group]:
        raise KeyError(f'未知列表页：{group}/{key}')
    return MarketListPage(group, key, host=host, parent=parent, store_root=store_root)


__all__ = ['GROUP_TITLES', 'MarketListPage', 'VIEW_SPECS', 'create_market_list_page']
