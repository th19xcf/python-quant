"""状态栏指数行情异步刷新回归：外网请求不得阻塞 GUI 主线程。

合成数据：假 index_service 用 ``time.sleep`` 模拟盘中快照的 3s/5s 超时，
不访问网络、不读写本地数据。
"""

import os
import time

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest

pytest.importorskip("PySide6.QtWidgets")

from PySide6.QtCore import QObject, QTimer
from PySide6.QtWidgets import QApplication, QLabel

from src.ui.main_window_layout_mixin import MainWindowLayoutMixin

_CODES = (("000001.SH", "上证指数"), ("399001.SZ", "深证成指"))


def _intraday_quote(ts_code: str) -> dict:
    return {
        "date": "2026-12-17",
        "ts_code": ts_code,
        "close": 3300.0,
        "pct_chg": 0.5,
        "is_intraday": True,
        "session_basis": "calendar_continuous_auction",
        "time": "10:30:00",
    }


def _daily_quote(ts_code: str) -> dict:
    return {
        "date": "2026-12-16",
        "ts_code": ts_code,
        "close": 3280.0,
        "pct_chg": -0.2,
        "is_intraday": False,
    }


class _SlowIndexService:
    """每次实时快照阻塞 0.4s，模拟外网请求超时。"""

    def __init__(self, delay: float = 0.4) -> None:
        self.delay = delay
        self.intraday_calls: list[str] = []
        self.daily_calls: list[str] = []

    def is_trading_session(self) -> bool:
        return True

    def get_intraday_quote(self, ts_code: str):
        self.intraday_calls.append(ts_code)
        time.sleep(self.delay)
        return _intraday_quote(ts_code)

    def get_latest_quote(self, ts_code: str):
        self.daily_calls.append(ts_code)
        return _daily_quote(ts_code)


class _OfflineIntradayService(_SlowIndexService):
    def get_intraday_quote(self, ts_code: str):
        self.intraday_calls.append(ts_code)
        return None


class _IdleSessionService(_SlowIndexService):
    """非交易时段：定时器应回到日线间隔，不再 15 秒一次外呼。"""

    def is_trading_session(self) -> bool:
        return False


class _Host(QObject, MainWindowLayoutMixin):
    """只提供状态栏刷新所需的最小宿主属性。"""

    STATUS_BAR_INDEX_CODES = _CODES
    STATUS_BAR_INTRADAY_REFRESH_MS = 15_000
    STATUS_BAR_REFRESH_MS = 300_000


@pytest.fixture
def app():
    instance = QApplication.instance() or QApplication([])
    yield instance


def _make_host(service) -> _Host:
    host = _Host()
    host.index_service = service
    host.market_info_label = QLabel()
    host._market_info_timer = None
    return host


def _wait_for(app, predicate, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        app.processEvents()
        if predicate():
            return True
        time.sleep(0.01)
    return False


def test_refresh_does_not_block_main_thread(app):
    """两次 0.4s 的取数不得让调用方阻塞（同步实现会 ≥0.8s）。"""
    service = _SlowIndexService(delay=0.4)
    host = _make_host(service)

    started = time.monotonic()
    host._refresh_market_info()
    elapsed = time.monotonic() - started

    assert elapsed < 0.15, f"主线程被阻塞 {elapsed:.3f}s"
    assert _wait_for(app, lambda: host._market_info_thread is None)
    assert "盘中" in host.market_info_label.text()


def test_refresh_skips_overlapping_round(app):
    """上一轮未完成时再次触发不得叠加第二条请求。"""
    service = _SlowIndexService(delay=0.3)
    host = _make_host(service)

    host._refresh_market_info()
    host._refresh_market_info()

    assert _wait_for(app, lambda: host._market_info_thread is None)
    # 两个指数各取一次；若叠加第二轮会变成 4 次
    assert service.intraday_calls == [code for code, _ in _CODES]


def test_intraday_failure_falls_back_to_daily_quote(app):
    """实时快照不可用时仍应回退本地日线并在主线程渲染「收盘」。"""
    service = _OfflineIntradayService()
    host = _make_host(service)

    host._refresh_market_info()
    assert _wait_for(app, lambda: host._market_info_thread is None)

    text = host.market_info_label.text()
    assert "收盘" in text
    assert service.daily_calls == [code for code, _ in _CODES]


def test_refresh_interval_follows_trading_session(app):
    """盘中 15 秒、非交易时段回落 300 秒：节奏由交易日历判定，不由主线程外呼。"""
    trading_host = _make_host(_SlowIndexService(delay=0.0))
    trading_timer = QTimer()
    trading_timer.setInterval(trading_host.STATUS_BAR_REFRESH_MS)
    trading_host._market_info_timer = trading_timer

    trading_host._refresh_market_info()
    assert _wait_for(app, lambda: trading_host._market_info_thread is None)
    assert trading_timer.interval() == trading_host.STATUS_BAR_INTRADAY_REFRESH_MS

    idle_host = _make_host(_IdleSessionService(delay=0.0))
    idle_timer = QTimer()
    idle_timer.setInterval(idle_host.STATUS_BAR_INTRADAY_REFRESH_MS)
    idle_host._market_info_timer = idle_timer

    idle_host._refresh_market_info()
    assert _wait_for(app, lambda: idle_host._market_info_thread is None)
    assert idle_timer.interval() == idle_host.STATUS_BAR_REFRESH_MS
