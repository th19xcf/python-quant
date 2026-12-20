"""成分股弹窗双击进 K 线/分时：图表对话框、分时降级与弹窗状态保持（离屏）。

依赖 PySide6 运行库；无 Qt 环境按既有 ``importorskip`` 跳过。
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import pytest

pytest.importorskip('PySide6.QtWidgets')

import polars as pl

from src.ui.sector.assembly import load_sector_members

_LAST = date(2026, 12, 18)
_DATES = [_LAST - timedelta(days=offset) for offset in range(24, -1, -1)]


def _write_store(root: Path, *, with_quotes: bool = True) -> None:
    """名录 + 日线 + 估值；分钟数据默认不写（分时降级路径）。"""
    (root / 'meta' / 'financials').mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000002.SZ'],
        'name': ['平安银行', '万科A'],
        'delist_date': [None, None],
    }).write_parquet(root / 'meta' / 'stock_basic.parquet')
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000002.SZ'],
        'trade_date': [_LAST] * 2,
        'total_mv': [2e5, 3e5],
        'circ_mv': [1e5, 2e5],
    }).write_parquet(root / 'meta' / 'financials' / 'valuation_daily.parquet')
    if not with_quotes:
        return
    from src.data.local_store.store import market_of

    for code, pct in (('000001.SZ', 2.0), ('000002.SZ', -1.0)):
        target = root / 'quotes' / 'stock' / market_of(code)
        target.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({
            'date': _DATES,
            'ts_code': [code] * len(_DATES),
            'open': [10.0] * len(_DATES),
            'high': [10.5] * len(_DATES),
            'low': [9.5] * len(_DATES),
            'close': [10.0] * len(_DATES),
            'pre_close': [10.0] * len(_DATES),
            'volume': [1e5] * len(_DATES),
            'amount': [1e8] * len(_DATES),
            'pct_chg': [pct] * len(_DATES),
            'change': [0.0] * len(_DATES),
            'qfq_factor': [1.0] * len(_DATES),
            'hfq_factor': [1.0] * len(_DATES),
        }).write_parquet(target / f'{code}.parquet')


def _dialog(tmp_path: Path):
    from src.ui.sector.members_dialog import SectorMembersDialog

    codes = ('000001.SZ', '000002.SZ')
    panel = load_sector_members(codes, store_root=tmp_path, as_of=_LAST)
    dialog = SectorMembersDialog('甲', panel, store_root=tmp_path, as_of=_LAST)
    dialog.show()
    return dialog


def test_double_click_member_opens_chart_and_keeps_dialog(qapp, tmp_path):
    _write_store(tmp_path)
    dialog = _dialog(tmp_path)

    dialog.table.cellDoubleClicked.emit(0, 0)

    chart = dialog._chart_dialog
    assert chart is not None and chart.isHidden() is False
    assert [chart.tabs.tabText(index) for index in range(chart.tabs.count())] == ['K线', '分时']
    # 本地无分钟数据：分时页签置灰，所需路径写进 requires_data
    assert chart.tabs.isTabEnabled(1) is False
    assert 'requires_data' in chart.hint_label.text()
    assert 'quotes/minute' in chart.hint_label.text()

    rows_before = dialog.table.rowCount()
    chart.close()
    assert chart.isHidden() is True
    assert dialog.isHidden() is False
    assert dialog.table.rowCount() == rows_before
    assert dialog.table.item(0, 0).text() == '000001.SZ'


def test_minute_tab_enabled_when_local_minute_data_exists(qapp, tmp_path):
    _write_store(tmp_path)
    minute_dir = tmp_path / 'quotes' / 'minute' / 'sz'
    minute_dir.mkdir(parents=True)
    pl.DataFrame({
        'datetime': ['2026-12-18 09:30', '2026-12-18 09:35'],
        'close': [10.1, 10.2],
    }).write_parquet(minute_dir / '000001.SZ.parquet')
    dialog = _dialog(tmp_path)

    dialog.table.cellDoubleClicked.emit(0, 0)

    chart = dialog._chart_dialog
    assert chart is not None
    assert chart.tabs.isTabEnabled(1) is True
    assert chart.data.minute_available is True


def test_double_click_without_daily_quote_prompts_requires_data(qapp, tmp_path, monkeypatch):
    _write_store(tmp_path, with_quotes=False)
    dialog = _dialog(tmp_path)
    messages: list[tuple] = []
    monkeypatch.setattr('src.ui.sector.members_dialog.QMessageBox.information',
                        lambda _parent, title, text: messages.append((title, text)))

    assert dialog.open_stock_chart(99) is None
    assert messages == []

    dialog.table.cellDoubleClicked.emit(0, 0)

    assert dialog._chart_dialog is None
    assert messages and 'requires_data' in messages[0][1]
    # 原弹窗与表格不受影响
    assert dialog.isHidden() is False
    assert dialog.table.rowCount() == 2
