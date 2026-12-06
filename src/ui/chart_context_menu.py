"""图表右键菜单：主图/副图共用同一份「指标」子菜单定义与交互。

只按目标窗口区分作用对象，不另起第二套实现：
- 窗口 1（主图）：主图指标 = MA 均线线组 + SAR/BOLL/SUPERTREND 叠加；
- 窗口 2/3（副图）：副图指标为各窗口当前选中的单个指标。

菜单层级照通达信截图。已实现「选择指标」「显隐主图指标」「临时叠加其它指标」
「指标用法注释」「调整指标参数」「删除当前指标」；「修改当前指标公式」
「分享当前公式」「分享到指标平台」保持灰色占位（项目暂无公式编辑器与分享通道）。
"""

from __future__ import annotations

import unicodedata
from typing import Any

from PySide6.QtWidgets import (
    QDialog,
    QDialogButtonBox,
    QFormLayout,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QMenu,
    QMessageBox,
    QPushButton,
    QSpinBox,
    QTextBrowser,
    QVBoxLayout,
    QWidget,
)

from config.indicator_notes import get_indicator_note
from src.ui.indicator_parameters import (
    MA_DEFAULT_PERIODS,
    MA_MAX_PERIOD,
    MA_MIN_PERIOD,
    MAX_MA_LINES,
    PARAM_SPECS,
    apply_overrides,
    effective_ma_periods,
    effective_params,
    parse_param_text,
    reset_overrides,
    save_ma_periods,
    validate_ma_periods,
)

MAIN_WINDOW_NUM = 1
SUB_WINDOW_NUMS: tuple[int, ...] = (2, 3)

#: 主图可叠加指标（与 ``_render_overlay_indicators`` 同源）
MAIN_OVERLAY_INDICATORS: tuple[str, ...] = ('SAR', 'BOLL', 'SUPERTREND')

#: 「选择主图指标」列出的全部主图指标；MA 为均线线组，由 show_ma_lines 控制
MAIN_CHART_INDICATORS: tuple[str, ...] = ('MA', *MAIN_OVERLAY_INDICATORS)

#: 指标栏中的特殊按钮，不作为副图指标列出
_NON_INDICATOR_BUTTONS: frozenset[str] = frozenset({
    '指标A', '指标B', '模板', '窗口', '<', '>', 'MA',
})

#: 主图/副图共用的尾部菜单项（text, 本轮是否已实现）
_SHARED_ITEMS: tuple[tuple[str, bool], ...] = (
    ('指标用法注释', True),
    ('调整指标参数', True),
    ('修改当前指标公式', False),
    ('分享当前公式', False),
    ('分享到指标平台', False),
    ('删除当前指标', True),
)


def menu_structure(window_num: int) -> tuple[tuple[str, bool], ...]:
    """目标窗口对应的子菜单结构；主图/副图只在首两项与叠加能力上区分。"""
    if window_num == MAIN_WINDOW_NUM:
        return (
            ('选择主图指标', True),
            ('显隐主图指标', True),
            ('临时叠加其它指标', True),
            *_SHARED_ITEMS,
        )
    return (
        ('选择副图指标', True),
        ('临时叠加其它指标', False),
        *_SHARED_ITEMS,
    )


def _buttons(window: Any) -> dict[str, Any]:
    """当前指标按钮表；无按钮时返回空字典。"""
    return getattr(window, 'indicator_buttons', None) or {}


def _window_indicators(window: Any) -> dict[int, str | None]:
    """各副图窗口当前指标；无状态时返回空字典。"""
    return getattr(window, 'window_indicators', None) or {}


def _is_checked(window: Any, name: str) -> bool:
    """指标按钮是否处于勾选状态（叠加指标的唯一真值）。"""
    button = _buttons(window).get(name)
    return bool(button is not None and button.isChecked())


def is_main_indicator_shown(window: Any, name: str) -> bool:
    """主图指标当前是否显示；MA 以 ``show_ma_lines`` 为准。"""
    if name == 'MA':
        return bool(getattr(window, 'show_ma_lines', False))
    return _is_checked(window, name)


def is_selected(window: Any, window_num: int, name: str) -> bool:
    """某指标在目标窗口中是否处于选中/显示状态。"""
    if window_num == MAIN_WINDOW_NUM:
        return is_main_indicator_shown(window, name)
    return _window_indicators(window).get(window_num) == name


def current_indicator(window: Any, window_num: int) -> str | None:
    """目标窗口的当前指标：主图优先叠加指标，其次 MA；副图读窗口状态。"""
    if window_num != MAIN_WINDOW_NUM:
        return _window_indicators(window).get(window_num)
    for name in MAIN_OVERLAY_INDICATORS:
        if _is_checked(window, name):
            return name
    if getattr(window, 'show_ma_lines', False):
        return 'MA'
    return None


def indicator_has_note(window: Any, window_num: int) -> bool:
    """目标窗口当前指标是否有用法注释。"""
    indicator = current_indicator(window, window_num)
    return bool(indicator and get_indicator_note(indicator))


def can_adjust_indicator(window: Any, window_num: int) -> bool:
    """「调整指标参数」是否可点：有当前指标即可。

    无参数的指标不再静默禁用，而是打开只读窗口明确提示「参数固定」。
    """
    return current_indicator(window, window_num) is not None


def selectable_indicators(window: Any, window_num: int) -> list[str]:
    """「选择指标」子菜单的候选指标。"""
    if window_num == MAIN_WINDOW_NUM:
        return list(MAIN_CHART_INDICATORS)
    return [name for name in _buttons(window) if name not in _NON_INDICATOR_BUTTONS]


def overlay_candidates(window: Any, window_num: int) -> list[str]:
    """「临时叠加其它指标」候选：主图列出尚未开启的叠加指标；副图无叠加能力。"""
    if window_num != MAIN_WINDOW_NUM:
        return []
    return [name for name in MAIN_OVERLAY_INDICATORS if not _is_checked(window, name)]


def _replot(window: Any) -> None:
    """按当前数据重绘图表；无数据时不动。"""
    plot = getattr(window, 'plot_k_line', None)
    data = getattr(window, 'current_stock_data', None)
    if callable(plot) and data is not None:
        plot(data, getattr(window, 'current_stock_name', ''),
             getattr(window, 'current_stock_code', ''))


def toggle_indicator_visibility(window: Any) -> bool:
    """显隐主图指标（MA 线 + 全部叠加指标），按钮勾选状态保持不变。

    Returns:
        bool: 切换后的可见状态
    """
    window.show_main_indicators = not bool(
        getattr(window, 'show_main_indicators', True))
    _replot(window)
    return window.show_main_indicators


def select_indicator(window: Any, window_num: int, name: str, checked: bool) -> None:
    """选择指标：走既有指标按钮分发，不新建第二套状态。"""
    if window_num != MAIN_WINDOW_NUM and not checked:
        # 副图为单选，取消勾选语义等同「删除当前指标」，由该项统一处理
        return
    button = _buttons(window).get(name)
    if button is not None and button.isChecked() != checked:
        button.setChecked(checked)
    if window_num != MAIN_WINDOW_NUM:
        window.current_selected_window = window_num
    manager = getattr(window, 'indicator_interaction_manager', None)
    if manager is not None:
        manager.on_indicator_clicked(name, checked)
    else:
        window._on_indicator_clicked_impl(name, checked)


def delete_current_indicator(window: Any, window_num: int) -> None:
    """删除当前指标：主图清叠加/关均线，副图清空该窗口指标。"""
    name = current_indicator(window, window_num)
    if name is None:
        return
    button = _buttons(window).get(name)
    if button is not None:
        button.setChecked(False)
    if window_num == MAIN_WINDOW_NUM:
        if name == 'MA':
            window.show_ma_lines = False
        else:
            indicators = getattr(window, 'window_indicators', None)
            if indicators is not None:
                for sub_num in SUB_WINDOW_NUMS:
                    if indicators.get(sub_num) == name:
                        indicators[sub_num] = None
    else:
        window.window_indicators[window_num] = None
    _replot(window)


def build_chart_menu(window: Any, window_num: int) -> QMenu | None:
    """按目标窗口构造右键菜单；窗口号不在 1/2/3 时返回 None。"""
    if window_num not in (MAIN_WINDOW_NUM, *SUB_WINDOW_NUMS):
        return None
    parent = window if isinstance(window, QWidget) else None
    menu = QMenu(parent)
    sub_menu = menu.addMenu('主图指标' if window_num == MAIN_WINDOW_NUM else '副图指标')
    current = current_indicator(window, window_num)

    for text, implemented in menu_structure(window_num):
        if text in ('选择主图指标', '选择副图指标'):
            select_menu = sub_menu.addMenu(text)
            names = selectable_indicators(window, window_num)
            select_menu.setEnabled(bool(names) and implemented)
            for name in names:
                action = select_menu.addAction(name)
                action.setCheckable(True)
                action.setChecked(is_selected(window, window_num, name))
                action.triggered.connect(
                    lambda checked, n=name, w=window, num=window_num:
                    select_indicator(w, num, n, checked))
        elif text == '显隐主图指标':
            action = sub_menu.addAction(text)
            action.triggered.connect(
                lambda _checked=False, w=window: toggle_indicator_visibility(w))
        elif text == '临时叠加其它指标':
            overlay_menu = sub_menu.addMenu(text)
            names = overlay_candidates(window, window_num)
            overlay_menu.setEnabled(bool(names) and implemented)
            for name in names:
                action = overlay_menu.addAction(name)
                action.triggered.connect(
                    lambda _checked=False, n=name, w=window, num=window_num:
                    select_indicator(w, num, n, True))
        elif text == '指标用法注释':
            action = sub_menu.addAction(text)
            action.setEnabled(indicator_has_note(window, window_num))
            action.triggered.connect(
                lambda _checked=False, w=window, num=window_num:
                open_indicator_notes(w, num))
        elif text == '调整指标参数':
            action = sub_menu.addAction(text)
            action.setEnabled(can_adjust_indicator(window, window_num))
            action.triggered.connect(
                lambda _checked=False, w=window, num=window_num:
                open_indicator_params(w, num))
        elif text == '删除当前指标':
            action = sub_menu.addAction(text)
            action.setEnabled(current is not None)
            action.triggered.connect(
                lambda _checked=False, w=window, num=window_num:
                delete_current_indicator(w, num))
        else:
            action = sub_menu.addAction(text)
            action.setEnabled(False)

    return menu


def _note_html(name: str, note: dict[str, str]) -> str:
    sections = (
        ('含义', note.get('meaning', '')),
        ('参数含义', note.get('params', '')),
        ('常用判读', note.get('reading', '')),
        ('注意事项', note.get('caveat', '')),
    )
    body = ''.join(
        f"<h3 style='margin:10px 0 4px 0;'>{title}</h3>"
        f"<p style='margin:0 0 6px 0;'>{content}</p>"
        for title, content in sections
    )
    return (f"<h2 style='margin:0 0 8px 0;'>{name}</h2>{body}"
            "<p style='color:#808080;margin-top:12px;'>"
            "说明：以上内容按本项目公式口径整理，非通达信原文。</p>")


class IndicatorNotesDialog(QDialog):
    """只读的指标用法注释窗口。"""

    def __init__(self, indicator: str, parent: QWidget | None = None):
        super().__init__(parent)
        self.setWindowTitle(f'指标用法注释 - {indicator}')
        self.resize(460, 420)
        layout = QVBoxLayout(self)

        browser = QTextBrowser(self)
        browser.setReadOnly(True)
        note = get_indicator_note(indicator)
        if note:
            browser.setHtml(_note_html(indicator.upper(), note))
        else:
            browser.setPlainText(f'暂无 {indicator} 的用法注释。')
        layout.addWidget(browser)

        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Close, parent=self)
        buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)


class IndicatorParamsDialog(QDialog):
    """指标参数窗口：可调指标编辑参数，固定指标给出只读提示。

    - MA：可改线条数与各自周期（默认 5/10/20/60）；
    - PARAM_SPECS 收录的指标：数值型输入 + 范围校验 + 恢复默认；
    - 其余指标：不再静默，显示「参数固定」与当前固定参数说明。
    """

    def __init__(self, indicator: str, parent: QWidget | None = None):
        super().__init__(parent)
        self.indicator = indicator.upper()
        self.setWindowTitle(f'调整指标参数 - {self.indicator}')
        self.resize(360, 240)
        layout = QVBoxLayout(self)
        self._edits: dict[str, QLineEdit] = {}
        self._ma_edits: list[QLineEdit] = []
        self._ma_rows: list[QWidget] = []
        self._ma_count: QSpinBox | None = None
        self._fixed = False

        if self.indicator == 'MA':
            self._build_ma_form(layout)
        elif PARAM_SPECS.get(self.indicator):
            self._build_spec_form(layout)
        else:
            self._build_fixed_form(layout)

    # ---- 三种表单 ----
    def _build_ma_form(self, layout: QVBoxLayout) -> None:
        periods = effective_ma_periods()
        hint = QLabel(
            f'MA 周期可调：条数 {MAX_MA_LINES} 条以内，单条周期 '
            f'{MA_MIN_PERIOD}~{MA_MAX_PERIOD}，不可重复。', self)
        hint.setWordWrap(True)
        layout.addWidget(hint)

        count_row = QHBoxLayout()
        count_row.addWidget(QLabel('线条数：', self))
        self._ma_count = QSpinBox(self)
        self._ma_count.setRange(1, MAX_MA_LINES)
        self._ma_count.setValue(len(periods))
        self._ma_count.valueChanged.connect(self._sync_ma_rows)
        count_row.addWidget(self._ma_count)
        count_row.addStretch(1)
        layout.addLayout(count_row)

        for index in range(MAX_MA_LINES):
            row = QWidget(self)
            row_layout = QHBoxLayout(row)
            row_layout.setContentsMargins(0, 0, 0, 0)
            row_layout.addWidget(QLabel(f'第 {index + 1} 条周期：', row))
            edit = QLineEdit(row)
            edit.setToolTip('整数周期，空格与全角数字会自动转换')
            if index < len(periods):
                edit.setText(str(periods[index]))
            row_layout.addWidget(edit)
            self._ma_edits.append(edit)
            self._ma_rows.append(row)
            layout.addWidget(row)
        self._sync_ma_rows()

        restore = QPushButton('恢复默认', self)
        restore.clicked.connect(self._restore_defaults)
        layout.addWidget(restore)

        buttons = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel,
            parent=self)
        buttons.accepted.connect(self.accept)
        buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)

    def _build_spec_form(self, layout: QVBoxLayout) -> None:
        form = QFormLayout()
        current = effective_params(self.indicator)
        for key, label, default, _low, _high in PARAM_SPECS[self.indicator]:
            edit = QLineEdit(str(current.get(key, default)), self)
            edit.setToolTip('支持整数/小数，空格与全角数字会自动转换')
            self._edits[key] = edit
            form.addRow(f'{label}：', edit)
        layout.addLayout(form)

        restore = QPushButton('恢复默认', self)
        restore.clicked.connect(self._restore_defaults)
        layout.addWidget(restore)

        buttons = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel,
            parent=self)
        buttons.accepted.connect(self.accept)
        buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)

    def _build_fixed_form(self, layout: QVBoxLayout) -> None:
        self._fixed = True
        title = QLabel(f'{self.indicator} 参数固定', self)
        title.setStyleSheet('font-weight: bold;')
        layout.addWidget(title)
        hint = QLabel('该指标当前版本不提供参数调整，以下为固定参数说明：', self)
        hint.setWordWrap(True)
        layout.addWidget(hint)
        note = get_indicator_note(self.indicator) or {}
        browser = QTextBrowser(self)
        browser.setPlainText(note.get('params') or '该指标使用固定公式参数，当前不可调整。')
        browser.setMaximumHeight(120)
        layout.addWidget(browser)
        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Close, parent=self)
        buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)

    # ---- MA 辅助 ----
    def _sync_ma_rows(self) -> None:
        if self._ma_count is None:
            return
        count = self._ma_count.value()
        for index, row in enumerate(self._ma_rows):
            row.setVisible(index < count)

    def _ma_values(self) -> list[int]:
        if self._ma_count is None:
            raise ValueError('MA 参数未初始化')
        count = self._ma_count.value()
        values: list[int] = []
        for edit in self._ma_edits[:count]:
            raw = unicodedata.normalize('NFKC', edit.text()).strip().replace(',', '')
            if not raw:
                raise ValueError('MA 周期不能为空')
            try:
                number = float(raw)
            except ValueError as exc:
                raise ValueError(f'MA 周期「{edit.text()}」不是数字') from exc
            if not number.is_integer():
                raise ValueError('MA 周期必须是整数')
            values.append(int(number))
        return validate_ma_periods(values)

    def _restore_defaults(self) -> None:
        if self.indicator == 'MA':
            defaults = list(MA_DEFAULT_PERIODS)
            if self._ma_count is not None:
                self._ma_count.setValue(len(defaults))
            for index, edit in enumerate(self._ma_edits):
                edit.setText(str(defaults[index]) if index < len(defaults) else '')
            self._sync_ma_rows()
            return
        for key, _label, default, _low, _high in PARAM_SPECS.get(self.indicator, []):
            field = self._edits.get(key)
            if field is not None:
                field.setText(str(default))

    def values(self) -> dict[str, float]:
        """解析普通指标的输入框内容；非法输入抛出带可读消息的 ValueError。"""
        return {key: parse_param_text(self.indicator, key, edit.text())
                for key, edit in self._edits.items()}

    def accept(self) -> None:  # noqa: D401 - Qt 回调
        if self._fixed:
            super().accept()
            return
        if self.indicator == 'MA':
            try:
                periods = self._ma_values()
            except ValueError as exc:
                QMessageBox.warning(self, '参数无效', str(exc))
                return
            save_ma_periods(periods)
            super().accept()
            return
        try:
            values = self.values()
        except ValueError as exc:
            QMessageBox.warning(self, '参数无效', str(exc))
            return
        try:
            apply_overrides(self.indicator, values)
        except ValueError as exc:
            QMessageBox.warning(self, '参数无效', str(exc))
            return
        super().accept()


def open_indicator_notes(window: Any, window_num: int) -> None:
    """按目标窗口当前指标打开用法注释；无注释时不做任何事。"""
    indicator = current_indicator(window, window_num)
    if not indicator or get_indicator_note(indicator) is None:
        return
    IndicatorNotesDialog(indicator, window if isinstance(window, QWidget) else None).exec()


def open_indicator_params(window: Any, window_num: int) -> None:
    """按目标窗口当前指标调整参数：可调则编辑，固定参数则只读提示。"""
    indicator = current_indicator(window, window_num)
    if not indicator:
        return
    dialog = IndicatorParamsDialog(indicator, window if isinstance(window, QWidget) else None)
    if dialog.exec() != IndicatorParamsDialog.DialogCode.Accepted:
        return
    # 参数已保存：丢弃旧列并按新参数重算重绘（未改动的指标仍走默认值）
    _replot(window)


def show_chart_context_menu(window: Any, window_num: int, widget: QWidget, pos: Any) -> None:
    """在指定控件上弹出右键菜单（主图/副图同一入口）。"""
    menu = build_chart_menu(window, window_num)
    if menu is None:
        return
    menu.exec(widget.mapToGlobal(pos))


def restore_indicator_defaults(window: Any, indicator: str) -> None:
    """供外部恢复默认参数并重绘。"""
    reset_overrides(indicator)
    _replot(window)
