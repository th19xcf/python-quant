"""图表右键菜单：主图/副图共用一套定义（结构、选择/显隐/删除、参数与注释）。"""

from __future__ import annotations

import pytest

# GUI 属于可选组 gui；未安装 PySide6 时整文件跳过
pytest.importorskip("PySide6.QtWidgets")

import datetime

import numpy as np
import polars as pl
import pytest

from config.indicator_notes import INDICATOR_NOTES
from src.ui.chart_components.indicator_renderer import ensure_indicator_columns
from src.ui.chart_context_menu import (
    MAIN_CHART_INDICATORS,
    MAIN_OVERLAY_INDICATORS,
    build_chart_menu,
    current_indicator,
    delete_current_indicator,
    is_selected,
    menu_structure,
    overlay_candidates,
    select_indicator,
    toggle_indicator_visibility,
)
from src.ui.indicator_parameters import (
    PARAM_SPECS,
    apply_overrides,
    build_calc_kwargs,
    load_ma_periods,
    load_overrides,
    reset_overrides,
    validate_param_value,
)

EXPECTED_MAIN_TEXTS = [
    '选择主图指标',
    '显隐主图指标',
    '临时叠加其它指标',
    '指标用法注释',
    '调整指标参数',
    '修改当前指标公式',
    '分享当前公式',
    '分享到指标平台',
    '删除当前指标',
]

EXPECTED_SUB_TEXTS = [
    '选择副图指标',
    '临时叠加其它指标',
    '指标用法注释',
    '调整指标参数',
    '修改当前指标公式',
    '分享当前公式',
    '分享到指标平台',
    '删除当前指标',
]


class _FakeButton:
    def __init__(self, checked: bool = False):
        self._checked = checked

    def isChecked(self) -> bool:  # noqa: N802 - 对齐 Qt 接口
        return self._checked

    def setChecked(self, checked: bool) -> None:  # noqa: N802 - 对齐 Qt 接口
        self._checked = checked


class _FakeManager:
    def __init__(self):
        self.calls: list[tuple[str, bool]] = []

    def on_indicator_clicked(self, indicator, checked):
        self.calls.append((indicator, checked))


class _FakeWindow:
    def __init__(self, indicators=None, checked=(), show_ma_lines=True, data=True):
        self.indicator_buttons = {
            name: _FakeButton(name in checked) for name in MAIN_CHART_INDICATORS
        }
        # 副图候选按钮：包含特殊按钮以验证过滤
        for name in ('MACD', 'RSI', 'OBV', '指标A', '窗口'):
            self.indicator_buttons.setdefault(name, _FakeButton())
        self.window_indicators = dict(indicators or {2: None, 3: None})
        self.current_selected_window = 1
        self.show_ma_lines = show_ma_lines
        self.show_main_indicators = True
        self.current_stock_data = object() if data else None
        self.current_stock_name = '测试'
        self.current_stock_code = '000001'
        self.plot_calls = 0
        self.indicator_interaction_manager = _FakeManager()

    def plot_k_line(self, *_args):
        self.plot_calls += 1


def _submenu_actions(menu):
    return menu.actions()[0].menu().actions()


def test_menu_structure_is_shared_with_target_specific_head():
    assert [text for text, _ in menu_structure(1)] == EXPECTED_MAIN_TEXTS
    assert [text for text, _ in menu_structure(2)] == EXPECTED_SUB_TEXTS
    assert [text for text, _ in menu_structure(3)] == EXPECTED_SUB_TEXTS
    # 共用尾部完全一致（从「指标用法注释」起）
    assert menu_structure(1)[3:] == menu_structure(2)[2:]
    for text in ('修改当前指标公式', '分享当前公式', '分享到指标平台'):
        assert not dict(menu_structure(1))[text]
        assert not dict(menu_structure(2))[text]


def test_main_menu_order_and_gray_items(qapp):
    menu = build_chart_menu(_FakeWindow(checked=('BOLL',)), 1)
    actions = _submenu_actions(menu)
    assert [action.text() for action in actions] == EXPECTED_MAIN_TEXTS
    states = {action.text(): action.isEnabled() for action in actions}
    assert states['指标用法注释'] and states['调整指标参数']
    assert not states['修改当前指标公式']
    assert not states['分享当前公式']
    assert not states['分享到指标平台']
    assert states['删除当前指标']


def test_sub_menu_uses_same_builder(qapp):
    menu = build_chart_menu(_FakeWindow({2: 'MACD', 3: None}), 2)
    assert menu is not None
    submenu = menu.actions()[0].menu()
    assert submenu.title() == '副图指标'
    assert [action.text() for action in submenu.actions()] == EXPECTED_SUB_TEXTS
    states = {action.text(): action.isEnabled() for action in submenu.actions()}
    assert states['指标用法注释'] and states['调整指标参数']
    assert states['删除当前指标']

    empty_menu = build_chart_menu(_FakeWindow({2: None}), 2)
    empty_states = {a.text(): a.isEnabled() for a in _submenu_actions(empty_menu)}
    assert not empty_states['指标用法注释']
    assert not empty_states['调整指标参数']
    assert not empty_states['删除当前指标']

    assert build_chart_menu(_FakeWindow(), 9) is None


def test_sub_indicator_candidates_exclude_special_buttons(qapp):
    window = _FakeWindow({2: 'MACD', 3: None})
    menu = build_chart_menu(window, 2)
    select_menu = _submenu_actions(menu)[0].menu()
    names = [action.text() for action in select_menu.actions()]
    # 叠加指标（SAR/BOLL/SUPERTREND）可作为副图指标，特殊按钮（指标A/窗口/MA）被排除
    assert names == ['SAR', 'BOLL', 'SUPERTREND', 'MACD', 'RSI', 'OBV']


def test_current_indicator_for_main_and_sub(qapp):
    window = _FakeWindow({2: 'MACD', 3: None}, checked=('SUPERTREND',))
    assert current_indicator(window, 1) == 'SUPERTREND'
    window.indicator_buttons['SUPERTREND'].setChecked(False)
    assert current_indicator(window, 1) == 'MA'
    window.show_ma_lines = False
    assert current_indicator(window, 1) is None
    assert current_indicator(window, 2) == 'MACD'
    assert current_indicator(window, 3) is None


def test_notes_and_params_follow_current_indicator(qapp):
    # MA 两项都可用：注释可读，参数可调
    ma_menu = build_chart_menu(_FakeWindow(), 1)
    ma_states = {a.text(): a.isEnabled() for a in _submenu_actions(ma_menu)}
    assert ma_states['指标用法注释'] and ma_states['调整指标参数']

    # BOLL 有注释且有参数
    boll_menu = build_chart_menu(_FakeWindow(checked=('BOLL',)), 1)
    boll_states = {a.text(): a.isEnabled() for a in _submenu_actions(boll_menu)}
    assert boll_states['指标用法注释'] and boll_states['调整指标参数']

    # SAR 本轮开放参数：两项都可用
    sar_menu = build_chart_menu(_FakeWindow(checked=('SAR',)), 1)
    sar_states = {a.text(): a.isEnabled() for a in _submenu_actions(sar_menu)}
    assert sar_states['指标用法注释'] and sar_states['调整指标参数']


def test_notes_dialog_renders_real_content_for_main_indicators(qapp):
    """主图四个指标都要能弹出真实注释（不是「暂无」空壳）。"""
    from PySide6.QtWidgets import QTextBrowser

    from src.ui.chart_context_menu import IndicatorNotesDialog

    for name in ('MA', 'BOLL', 'SAR', 'SUPERTREND'):
        note = INDICATOR_NOTES.get(name)
        assert note, f'{name} 缺少注释'
        dialog = IndicatorNotesDialog(name)
        text = dialog.findChild(QTextBrowser).toPlainText()
        assert '暂无' not in text
        assert note['meaning'][:8] in text
        assert note['reading'][:8] in text


def test_menu_actions_dispatch_to_target_window(qapp, monkeypatch):
    """菜单项真的把「窗口号」传给打开逻辑（主图=1，副图=2）。"""
    import src.ui.chart_context_menu as menu_module

    opened: list[tuple[str, int]] = []
    monkeypatch.setattr(menu_module, 'open_indicator_notes',
                        lambda w, num: opened.append(('notes', num)))
    monkeypatch.setattr(menu_module, 'open_indicator_params',
                        lambda w, num: opened.append(('params', num)))

    sar_menu = build_chart_menu(_FakeWindow(checked=('SAR',)), 1)
    next(a for a in _submenu_actions(sar_menu) if a.text() == '指标用法注释').trigger()
    boll_menu = build_chart_menu(_FakeWindow(checked=('BOLL',)), 1)
    next(a for a in _submenu_actions(boll_menu) if a.text() == '调整指标参数').trigger()
    sub_menu = build_chart_menu(_FakeWindow({2: 'MACD'}), 2)
    next(a for a in _submenu_actions(sub_menu) if a.text() == '调整指标参数').trigger()
    assert opened == [('notes', 1), ('params', 1), ('params', 2)]


def test_shortcut_targets_selected_window_and_gates(qapp, monkeypatch):
    """Alt+R/Alt+T 跟随当前选中窗口；无注释/无参数时不弹空壳。"""
    from PySide6.QtCore import QEvent, Qt
    from PySide6.QtGui import QKeyEvent
    from PySide6.QtWidgets import QTabWidget, QWidget

    import src.ui.chart_context_menu as menu_module
    from src.ui.main_window_navigation_mixin import MainWindowNavigationMixin

    opened: list[tuple[str, int]] = []
    monkeypatch.setattr(menu_module, 'open_indicator_notes',
                        lambda w, num: opened.append(('notes', num)))
    monkeypatch.setattr(menu_module, 'open_indicator_params',
                        lambda w, num: opened.append(('params', num)))

    class _ShortcutWindow(_FakeWindow):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.tab_widget = QTabWidget()
            self.tech_tab = QWidget()
            self.tab_widget.addTab(self.tech_tab, '技术分析')
            self.tab_widget.setCurrentWidget(self.tech_tab)

    def _event(key, modifiers):
        return QKeyEvent(QEvent.Type.KeyPress, key, modifiers)

    alt = Qt.KeyboardModifier.AltModifier
    handler = MainWindowNavigationMixin._handle_tech_tab_main_indicator_shortcut

    # 主图默认 MA：Alt+R 有注释；Alt+T 可调周期
    window = _ShortcutWindow()
    assert handler(window, _event(Qt.Key.Key_R, alt)) is True
    assert handler(window, _event(Qt.Key.Key_T, alt)) is True
    assert opened == [('notes', 1), ('params', 1)]

    # 选中副图窗口 2（MACD）：Alt+R / Alt+T 都作用到窗口 2
    opened.clear()
    window.current_selected_window = 2
    window.window_indicators[2] = 'MACD'
    assert handler(window, _event(Qt.Key.Key_R, alt)) is True
    assert handler(window, _event(Qt.Key.Key_T, alt)) is True
    assert opened == [('notes', 2), ('params', 2)]

    # 主图 SAR：参数本轮开放，两项都可用
    opened.clear()
    window.current_selected_window = 1
    window.indicator_buttons['SAR'].setChecked(True)
    assert handler(window, _event(Qt.Key.Key_R, alt)) is True
    assert handler(window, _event(Qt.Key.Key_T, alt)) is True
    assert opened == [('notes', 1), ('params', 1)]

    # 副图固定参数指标（VOL）：Alt+T 仍打开只读提示，不再静默
    opened.clear()
    window.current_selected_window = 3
    window.window_indicators[3] = 'VOL'
    assert handler(window, _event(Qt.Key.Key_T, alt)) is True
    assert opened == [('params', 3)]


def _last_row(df, columns):
    return tuple(round(float(df[col][-1]), 4) for col in columns)


def test_boll_param_change_recomputes_curve_and_title(tmp_path, monkeypatch, qapp):
    """BOLL 改参数后按新参数重算，曲线末值与标题栏数值同步变化。"""
    from PySide6.QtWidgets import QLabel

    from src.ui.chart_context_menu import IndicatorParamsDialog
    from src.ui.main_window_drawing_mixin import MainWindowDrawingMixin
    from src.ui.main_window_indicator_window_mixin import MainWindowIndicatorWindowMixin

    monkeypatch.setenv('QUANT_INDICATOR_PARAMS_PATH', str(tmp_path / 'params.json'))
    df = _ohlcv()
    base = ensure_indicator_columns(df, ['BOLL'])
    before = _last_row(base, ['mb', 'up', 'dn'])

    dialog = IndicatorParamsDialog('BOLL')
    dialog._edits['period'].setText('10')
    dialog._edits['std_dev'].setText('1.5')
    dialog.accept()
    overrides = load_overrides()
    assert overrides['BOLL'] == {'period': 10, 'std_dev': 1.5}

    # 走生产路径：plot_k_line 内的 _ensure_indicators（丢旧列 + 按参数重算）
    after_df = MainWindowDrawingMixin._ensure_indicators(_FakeWindow(checked=('BOLL',)), base)
    after = _last_row(after_df, ['mb', 'up', 'dn'])
    assert before != after
    assert 'mb' in after_df.columns and 'up' in after_df.columns

    class _TitleWindow:
        def __init__(self):
            self.indicator_buttons = {
                name: _FakeButton(name == 'BOLL') for name in MAIN_CHART_INDICATORS}
            self.show_ma_lines = True
            self.show_main_indicators = True
            self.ma_values_label = QLabel()

    title_window = _TitleWindow()
    MainWindowIndicatorWindowMixin._update_ma_values_display(
        title_window, after_df, after_df['date'].to_list())
    label_text = title_window.ma_values_label.text()
    assert 'BOLL:' in label_text
    assert f'{after[0]:.2f}/{after[1]:.2f}/{after[2]:.2f}' in label_text


def test_supertrend_param_change_recomputes(tmp_path, monkeypatch):
    from src.ui.chart_context_menu import IndicatorParamsDialog
    from src.ui.main_window_drawing_mixin import MainWindowDrawingMixin

    monkeypatch.setenv('QUANT_INDICATOR_PARAMS_PATH', str(tmp_path / 'params.json'))
    df = _ohlcv()
    base = ensure_indicator_columns(df, ['SUPERTREND'])
    before = _last_row(base, ['supertrend'])

    dialog = IndicatorParamsDialog('SUPERTREND')
    dialog._edits['period'].setText('5')
    dialog._edits['multiplier'].setText('2.0')
    dialog.accept()

    after_df = MainWindowDrawingMixin._ensure_indicators(
        _FakeWindow(checked=('SUPERTREND',)), base)
    after = _last_row(after_df, ['supertrend'])
    assert before != after


def test_subchart_param_change_recomputes_macd(tmp_path, monkeypatch):
    from src.ui.chart_context_menu import IndicatorParamsDialog
    from src.ui.main_window_drawing_mixin import MainWindowDrawingMixin

    monkeypatch.setenv('QUANT_INDICATOR_PARAMS_PATH', str(tmp_path / 'params.json'))
    df = _ohlcv()
    base = ensure_indicator_columns(df, ['MACD'])
    before = _last_row(base, ['macd'])

    dialog = IndicatorParamsDialog('MACD')
    dialog._edits['fast_period'].setText('6')
    dialog._edits['slow_period'].setText('13')
    dialog._edits['signal_period'].setText('5')
    dialog.accept()

    after_df = MainWindowDrawingMixin._ensure_indicators(
        _FakeWindow({2: 'MACD', 3: None}), base)
    after = _last_row(after_df, ['macd'])
    assert before != after


def test_param_dialog_confirm_triggers_replot(qapp, monkeypatch):
    """确认才重绘、取消不重绘，证明「调整参数」不是只存配置。"""
    import src.ui.chart_context_menu as menu_module

    class _AcceptedDialog:
        class DialogCode:
            Accepted = 1

        def __init__(self, indicator, parent=None):
            self.indicator = indicator

        def exec(self):
            return self.DialogCode.Accepted

    class _RejectedDialog(_AcceptedDialog):
        def exec(self):
            return 0

    window = _FakeWindow(checked=('BOLL',))
    monkeypatch.setattr(menu_module, 'IndicatorParamsDialog', _AcceptedDialog)
    menu_module.open_indicator_params(window, 1)
    assert window.plot_calls == 1

    monkeypatch.setattr(menu_module, 'IndicatorParamsDialog', _RejectedDialog)
    menu_module.open_indicator_params(window, 1)
    assert window.plot_calls == 1


def test_overlay_candidates_only_for_main(qapp):
    window = _FakeWindow(checked=('SAR',))
    assert overlay_candidates(window, 1) == ['BOLL', 'SUPERTREND']
    assert overlay_candidates(window, 2) == []
    main_menu = build_chart_menu(window, 1)
    overlay_menu = next(a for a in _submenu_actions(main_menu)
                        if a.text() == '临时叠加其它指标').menu()
    assert overlay_menu.isEnabled()
    sub_menu = build_chart_menu(_FakeWindow(), 2)
    sub_overlay = next(a for a in _submenu_actions(sub_menu)
                       if a.text() == '临时叠加其它指标')
    assert not sub_overlay.isEnabled()


def test_toggle_visibility_keeps_checks_and_replots(qapp):
    window = _FakeWindow(checked=('BOLL',))
    assert toggle_indicator_visibility(window) is False
    assert window.show_main_indicators is False
    assert window.indicator_buttons['BOLL'].isChecked()  # 勾选状态保留
    assert window.plot_calls == 1
    assert toggle_indicator_visibility(window) is True
    assert window.plot_calls == 2


def test_delete_main_overlay_clears_subchart_slot(qapp):
    window = _FakeWindow({2: 'SAR', 3: None}, checked=('SAR',))
    delete_current_indicator(window, 1)
    assert not window.indicator_buttons['SAR'].isChecked()
    assert window.window_indicators[2] is None
    assert window.plot_calls == 1


def test_delete_ma_turns_off_ma_lines(qapp):
    window = _FakeWindow(show_ma_lines=True)
    delete_current_indicator(window, 1)
    assert window.show_ma_lines is False
    assert window.plot_calls == 1


def test_delete_sub_indicator_clears_window(qapp):
    window = _FakeWindow({2: 'MACD', 3: 'RSI'})
    delete_current_indicator(window, 2)
    assert window.window_indicators[2] is None
    assert window.window_indicators[3] == 'RSI'
    assert window.plot_calls == 1


def test_selection_dispatches_existing_click_path(qapp):
    window = _FakeWindow()
    select_indicator(window, 1, 'BOLL', True)
    assert window.indicator_interaction_manager.calls == [('BOLL', True)]

    window.indicator_interaction_manager.calls.clear()
    select_indicator(window, 2, 'MACD', True)
    assert window.current_selected_window == 2
    assert window.indicator_interaction_manager.calls == [('MACD', True)]

    # 副图取消勾选等同删除，由删除项处理，这里不分发
    window.indicator_interaction_manager.calls.clear()
    select_indicator(window, 2, 'MACD', False)
    assert window.indicator_interaction_manager.calls == []


def test_selected_state_reads_same_truth(qapp):
    window = _FakeWindow({2: 'MACD', 3: None}, checked=('BOLL',), show_ma_lines=True)
    assert is_selected(window, 1, 'BOLL')
    assert is_selected(window, 1, 'MA')
    assert not is_selected(window, 1, 'SAR')
    assert is_selected(window, 2, 'MACD')
    assert not is_selected(window, 3, 'MACD')


def test_overlay_indicators_have_notes_and_optional_params():
    for name in MAIN_OVERLAY_INDICATORS:
        note = INDICATOR_NOTES.get(name)
        assert note, f'{name} 缺少用法注释'
        for field in ('meaning', 'params', 'reading', 'caveat'):
            assert note.get(field, '').strip(), f'{name}.{field} 为空'
    assert {'BOLL', 'SUPERTREND', 'SAR'} <= set(PARAM_SPECS)


def test_notes_cover_all_implemented_sub_indicators():
    from src.ui.main_window_indicator_bar_mixin import IMPLEMENTED_INDICATORS

    expected = {name.upper() for name in IMPLEMENTED_INDICATORS} - {'MA'}
    missing = expected - set(INDICATOR_NOTES)
    assert not missing, f'缺少用法注释: {sorted(missing)}'
    for name in expected:
        note = INDICATOR_NOTES[name]
        for field in ('meaning', 'params', 'reading', 'caveat'):
            assert note.get(field, '').strip(), f'{name}.{field} 为空'


def _ohlcv(n: int = 120) -> pl.DataFrame:
    rng = np.random.default_rng(7)
    close = 20 + np.cumsum(rng.normal(0, 0.2, n))
    dates = pl.date_range(datetime.date(2025, 1, 1), datetime.date(2025, 12, 31),
                          eager=True).head(n)
    return pl.DataFrame({
        'date': dates,
        'open': close,
        'high': close + 0.3,
        'low': close - 0.3,
        'close': close,
        'volume': np.full(n, 1e5),
    })


def test_param_dialog_confirm_cancel_and_illegal_input(tmp_path, monkeypatch, qapp):
    """弹窗链路：确认→重算+存配置；取消→不改动；非法输入→提示且不保存。"""
    import src.ui.chart_context_menu as menu_module
    from src.ui.chart_context_menu import IndicatorParamsDialog

    monkeypatch.setenv('QUANT_INDICATOR_PARAMS_PATH', str(tmp_path / 'params.json'))
    df = _ohlcv()

    # 确认路径：MACD 12/26/9 -> 6/13/5，保存后按新参数重算
    base = ensure_indicator_columns(df, ['MACD'])
    dialog = IndicatorParamsDialog('MACD')
    dialog._edits['fast_period'].setText(' ６ ')
    dialog._edits['slow_period'].setText('13')
    dialog._edits['signal_period'].setText('5')
    dialog.accept()
    assert dialog.result() == IndicatorParamsDialog.DialogCode.Accepted
    overrides = load_overrides()
    assert overrides['MACD'] == {'fast_period': 6, 'slow_period': 13, 'signal_period': 5}
    custom = ensure_indicator_columns(df, ['MACD'], overrides=overrides,
                                      **build_calc_kwargs(overrides))
    assert not np.allclose(base['macd'].to_numpy(), custom['macd'].to_numpy())

    # 取消路径：输入 7 但取消，配置不变、重算仍用默认 14
    dialog_cancel = IndicatorParamsDialog('RSI')
    dialog_cancel._edits['period'].setText('7')
    dialog_cancel.reject()
    assert 'RSI' not in load_overrides()
    default_rsi = ensure_indicator_columns(df, ['RSI'])
    assert 'rsi14' in default_rsi.columns

    # 非法输入：0 周期被拒并弹出可读提示，不写配置
    warnings: list[str] = []

    class _StubMessageBox:
        @staticmethod
        def warning(_parent, _title, text):
            warnings.append(text)

    monkeypatch.setattr(menu_module, 'QMessageBox', _StubMessageBox)
    dialog_bad = IndicatorParamsDialog('RSI')
    dialog_bad._edits['period'].setText('0')
    dialog_bad.accept()
    assert warnings and '需在' in warnings[0]
    assert 'RSI' not in load_overrides()

    # 小数参数对话框可正常构造（原 QSpinBox.setDecimals 崩溃点）
    boll_dialog = IndicatorParamsDialog('BOLL')
    assert set(boll_dialog._edits) == {'period', 'std_dev'}


def test_parse_param_text_accepts_excel_style_input():
    from src.ui.indicator_parameters import parse_param_text

    assert parse_param_text('RSI', 'period', ' １４ ') == 14
    assert parse_param_text('MACD', 'fast_period', '12.0') == 12
    assert parse_param_text('BOLL', 'std_dev', '２．５') == 2.5
    assert parse_param_text('RSI', 'period', '20.') == 20
    assert parse_param_text('MACD', 'fast_period', '1,2') == 12
    for bad in ('', '   ', 'abc', '0', '-3', '1e9'):
        with pytest.raises(ValueError):
            parse_param_text('RSI', 'period', bad)


def test_param_validation_rejects_illegal_values():
    for illegal in (0, -5, 1000):
        with pytest.raises(ValueError):
            validate_param_value('RSI', 'period', illegal)
    with pytest.raises(ValueError):
        validate_param_value('MACD', 'fast_period', -1)
    with pytest.raises(ValueError):
        validate_param_value('MACD', 'fast_period', 12.5)
    assert validate_param_value('RSI', 'period', 7) == 7
    assert validate_param_value('BOLL', 'std_dev', 2.5) == 2.5


def test_param_change_recomputes_macd_and_rsi(tmp_path, monkeypatch):
    monkeypatch.setenv('QUANT_INDICATOR_PARAMS_PATH', str(tmp_path / 'params.json'))
    df = _ohlcv()

    base_macd = ensure_indicator_columns(df, ['MACD'])
    apply_overrides('MACD', {'fast_period': 6, 'slow_period': 13, 'signal_period': 5})
    overrides = load_overrides()
    custom_macd = ensure_indicator_columns(
        df, ['MACD'], overrides=overrides, **build_calc_kwargs(overrides))

    assert not np.allclose(base_macd['macd'].to_numpy(), custom_macd['macd'].to_numpy())
    assert not np.allclose(base_macd['macd_signal'].to_numpy(),
                           custom_macd['macd_signal'].to_numpy())

    base_rsi = ensure_indicator_columns(df, ['RSI'])
    apply_overrides('RSI', {'period': 7})
    overrides = load_overrides()
    custom_rsi = ensure_indicator_columns(
        df, ['RSI'], overrides=overrides, **build_calc_kwargs(overrides))

    assert 'rsi14' in base_rsi.columns
    assert 'rsi7' in custom_rsi.columns
    assert not np.allclose(base_rsi['rsi14'].to_numpy(), custom_rsi['rsi7'].to_numpy())

    # 持久化：文件存在且恢复默认后清空
    assert (tmp_path / 'params.json').exists()
    reset_overrides('MACD')
    reset_overrides('RSI')
    assert load_overrides() == {}


def test_fixed_param_indicator_shows_readonly_notice(qapp):
    """固定参数指标不再静默：弹窗明确写「参数固定」并给只读说明。"""
    from PySide6.QtWidgets import QLabel

    from src.ui.chart_context_menu import IndicatorParamsDialog
    from src.ui.main_window_indicator_bar_mixin import IMPLEMENTED_INDICATORS

    for name in ('OBV', 'CCI', 'VOL'):
        assert name in IMPLEMENTED_INDICATORS
        assert name not in PARAM_SPECS
        dialog = IndicatorParamsDialog(name)
        labels = [w.text() for w in dialog.findChildren(QLabel)]
        assert any('参数固定' in text for text in labels), name
        assert dialog._fixed is True
        assert dialog._edits == {}


def test_ma_param_dialog_edits_periods(tmp_path, monkeypatch, qapp):
    """MA 弹窗可改条数与各自周期，非法输入不落盘。"""
    from src.ui.chart_context_menu import IndicatorParamsDialog

    monkeypatch.setenv('QUANT_MA_PERIODS_PATH', str(tmp_path / 'ma.json'))
    dialog = IndicatorParamsDialog('MA')
    assert dialog._ma_count.value() == 4
    dialog._ma_count.setValue(3)
    for edit, value in zip(dialog._ma_edits, ('7', '21', '34'), strict=False):
        edit.setText(value)
    dialog.accept()
    assert dialog.result() == IndicatorParamsDialog.DialogCode.Accepted
    assert load_ma_periods() == [7, 21, 34]

    # 重复周期被拒，配置保持上一次已保存值
    bad = IndicatorParamsDialog('MA')
    bad._ma_count.setValue(2)
    bad._ma_edits[0].setText('5')
    bad._ma_edits[1].setText('5')
    warnings: list[str] = []
    import src.ui.chart_context_menu as menu_module

    monkeypatch.setattr(menu_module, 'QMessageBox', type(
        'Stub', (), {'warning': staticmethod(lambda *a: warnings.append(a[2]))}))
    bad.accept()
    assert warnings and '不能重复' in warnings[-1]
    assert load_ma_periods() == [7, 21, 34]


def test_ma_param_change_recomputes_all_lines_and_title(tmp_path, monkeypatch, qapp):
    """MA 改 5/10/20/60 -> 7/21/34：全部线重算，标题栏同步。"""
    from PySide6.QtWidgets import QLabel

    from src.ui.chart_components.chart_data_preparer import ChartDataPreparer
    from src.ui.chart_context_menu import IndicatorParamsDialog
    from src.ui.main_window_indicator_window_mixin import MainWindowIndicatorWindowMixin

    monkeypatch.setenv('QUANT_MA_PERIODS_PATH', str(tmp_path / 'ma.json'))
    df = _ohlcv(160)
    preparer = ChartDataPreparer()
    before_df = preparer._calculate_moving_averages(df)
    before = {c: round(float(before_df[c][-1]), 4)
              for c in ('ma5', 'ma10', 'ma20', 'ma60')}
    assert 'ma7' not in before_df.columns

    dialog = IndicatorParamsDialog('MA')
    dialog._ma_count.setValue(3)
    for edit, value in zip(dialog._ma_edits, ('7', '21', '34'), strict=False):
        edit.setText(value)
    dialog.accept()
    assert load_ma_periods() == [7, 21, 34]

    after_df = preparer._calculate_moving_averages(df)
    after = {c: round(float(after_df[c][-1]), 4) for c in ('ma7', 'ma21', 'ma34')}
    assert before['ma5'] != after['ma7']
    assert after['ma7'] > after['ma21'] > after['ma34'] or after['ma7'] != after['ma21']

    class _TitleWindow:
        def __init__(self):
            self.indicator_buttons = {
                name: _FakeButton(False) for name in MAIN_CHART_INDICATORS}
            self.show_ma_lines = True
            self.show_main_indicators = True
            self.ma_values_label = QLabel()

    title_window = _TitleWindow()
    MainWindowIndicatorWindowMixin._update_ma_values_display(
        title_window, after_df, after_df['date'].to_list())
    text = title_window.ma_values_label.text()
    for label, col in (('MA7', 'ma7'), ('MA21', 'ma21'), ('MA34', 'ma34')):
        assert f'{label}:' in text
        assert f'{after[col]:.2f}' in text
    assert 'MA5:' not in text and 'MA60:' not in text


def test_sar_param_change_recomputes(tmp_path, monkeypatch):
    from src.ui.chart_context_menu import IndicatorParamsDialog
    from src.ui.main_window_drawing_mixin import MainWindowDrawingMixin

    monkeypatch.setenv('QUANT_INDICATOR_PARAMS_PATH', str(tmp_path / 'params.json'))
    df = _ohlcv()
    base = ensure_indicator_columns(df, ['SAR'])

    dialog = IndicatorParamsDialog('SAR')
    dialog._edits['af_step'].setText('0.04')
    dialog._edits['max_af'].setText('0.4')
    dialog.accept()

    after_df = MainWindowDrawingMixin._ensure_indicators(
        _FakeWindow(checked=('SAR',)), base)
    # 末值可能巧合相同，按整条曲线差异判定是否真的重算
    diff_rows = int((base['sar'] != after_df['sar']).sum())
    assert diff_rows > 0, 'SAR 参数改动后曲线未变化'
