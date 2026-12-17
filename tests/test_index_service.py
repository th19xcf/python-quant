"""IndexService 单元测试。"""

import struct
from datetime import datetime
from types import SimpleNamespace

import pytest

from src.data.services import index_service as index_service_module
from src.data.services.index_service import IndexService

_REAL_LOCAL_BASIC = IndexService._local_basic


@pytest.fixture(autouse=True)
def _isolate_local_snapshot(monkeypatch):
    """单测默认不读真实 data/local_store 快照，避免环境耦合。"""
    monkeypatch.setattr(IndexService, '_local_basic', lambda self: None)


def _write_day_file(path, close, preclose):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "wb") as f:
        for day, price in (("20240102", preclose), ("20240103", close)):
            f.write(struct.pack(
                "<IIIIIIII",
                int(day), int(price * 100), int(price * 100), int(price * 100),
                int(price * 100), 100, 100000, 0,
            ))


@pytest.fixture()
def tdx_tree(tmp_path):
    _write_day_file(tmp_path / "sh" / "lday" / "sh000001.day", 3100.0, 3000.0)
    _write_day_file(tmp_path / "sz" / "lday" / "sz399001.day", 9800.0, 9700.0)
    _write_day_file(tmp_path / "bj" / "lday" / "bj899050.day", 1200.0, 1180.0)
    return tmp_path


def test_list_index_quotes_all_markets(tdx_tree):
    service = IndexService(str(tdx_tree), db_manager=None)

    quotes = service.list_index_quotes()

    assert [quote["ts_code"] for quote in quotes] == ["000001.SH", "399001.SZ", "899050.BJ"]
    assert quotes[0]["name"] == "000001"
    assert quotes[0]["close"] == 3100.0
    assert quotes[0]["preclose"] == 3000.0
    assert quotes[0]["pct_chg"] == pytest.approx(100 / 3000 * 100)


def test_list_index_quotes_market_filter(tdx_tree):
    service = IndexService(str(tdx_tree), db_manager=None)

    quotes = service.list_index_quotes(market_filter="sh")

    assert len(quotes) == 1
    assert quotes[0]["ts_code"] == "000001.SH"


def test_list_index_quotes_category_filter_without_db(tdx_tree):
    service = IndexService(str(tdx_tree), db_manager=None)

    assert service.list_index_quotes(category_filter="宽基指数") == []


def test_resolve_ts_code_numeric_fallback():
    service = IndexService(None, db_manager=None)

    assert service.resolve_ts_code("000001") == "000001.SH"
    assert service.resolve_ts_code("399006") == "399006.SZ"
    assert service.resolve_ts_code("899050") == "899050.BJ"
    assert service.resolve_ts_code("399006.SZ") == "399006.SZ"


def test_normalize_index_name():
    assert IndexService.normalize_index_name("沪深300指数") == "沪深300"
    assert IndexService.normalize_index_name("上证 50（成份指数）") == "上证50"
    assert IndexService.normalize_index_name("") == ""


def test_list_index_quotes_without_tdx_path():
    service = IndexService(None, db_manager=None)

    assert service.list_index_quotes() == []


def test_local_basic_snapshot_preferred(monkeypatch, tmp_path):
    """存在本地 index_basic.parquet 时优先用它解析名称与分类。"""
    import polars as pl

    from src.data.local_store import store as store_mod

    (tmp_path / 'meta').mkdir()
    pl.DataFrame({
        'ts_code': ['000300.SH'],
        'name': ['沪深300'],
        'category': ['宽基指数'],
    }).write_parquet(tmp_path / 'meta' / 'index_basic.parquet')
    monkeypatch.setattr(
        store_mod, 'resolve_store_root', lambda config: str(tmp_path))
    monkeypatch.setattr(IndexService, '_local_basic', _REAL_LOCAL_BASIC)

    service = IndexService(None, db_manager=None)

    assert service.resolve_ts_code('沪深300') == '000300.SH'
    assert service._query_category_file_names('宽基指数') == {'sh000300'}


# ----------------------------------------------------------------------
# 盘中实时：实时凭据 / 节假日 / 回退日线 / 全失败清空
# ----------------------------------------------------------------------

_SINA_BODY = (
    'var hq_str_sh000001="上证指数,3100.000,3000.000,3150.000,3160.000,3090.000,'
    '0,0,123456,7890123,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,'
    '2026-12-16,10:23:45,00";\n'
)


class _FakeResponse:
    status_code = 200

    def __init__(self, body: str) -> None:
        self.content = body.encode('gbk')


class _FakeSession:
    def __init__(self, body: str = _SINA_BODY) -> None:
        self._body = body
        self.calls = 0

    def get(self, url, headers=None, timeout=None):  # noqa: ANN001
        self.calls += 1
        return _FakeResponse(self._body)


class _FakeLabel:
    def __init__(self, text: str = '') -> None:
        self._text = text
        self.tooltip = ''

    def setText(self, text: str) -> None:  # noqa: N802
        self._text = text

    def text(self) -> str:
        return self._text

    def setToolTip(self, text: str) -> None:  # noqa: N802
        self.tooltip = text


def _layout_stub(index_service, text: str = ''):
    """构造只挂状态栏依赖的 Mixin 子类实例，不建窗口。"""
    from PySide6.QtCore import QObject

    from src.ui.main_window_layout_mixin import MainWindowLayoutMixin

    class _Stub(QObject, MainWindowLayoutMixin):
        pass

    stub = _Stub()
    stub.index_service = index_service
    stub.market_info_label = _FakeLabel(text)
    return stub


def _refresh_and_wait(stub, timeout: float = 5.0) -> None:
    """触发一次状态栏刷新并等待后台取数线程结束（行情渲染是异步的）。"""
    import time

    from PySide6.QtWidgets import QApplication

    app = QApplication.instance() or QApplication([])
    stub._refresh_market_info()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        app.processEvents()
        if getattr(stub, '_market_info_thread', None) is None:
            break
        time.sleep(0.01)
    app.processEvents()


def test_intraday_quote_uses_calendar_session_as_realtime_basis(monkeypatch):
    """盘中：日历判定当日为交易日且在竞价时段，快照带 session_basis 才算实时。"""
    fake = _FakeSession()
    monkeypatch.setattr(index_service_module, '_shared_http_session', lambda: fake)
    monkeypatch.setattr(
        IndexService, '_day_is_trading',
        staticmethod(lambda day: (True, '交易日历命中（正式日历）')))
    service = IndexService(None, db_manager=None)
    moment = datetime(2026, 12, 16, 10, 23, 45)

    quote = service.get_intraday_quote('000001.SH', now=moment)

    assert quote is not None
    assert fake.calls == 1
    assert quote['source'] == 'intraday' and quote['is_intraday'] is True
    assert quote['date'] == '2026-12-16'
    assert quote['time'] == '10:23:45'
    assert quote['time_basis'] == 'local_sample_clock'
    assert '连续竞价时段' in quote['session_basis']
    assert quote['close'] == 3150.0
    # 同一时刻再取走短 TTL 缓存，不重复外呼
    assert service.get_intraday_quote('000001.SH', now=moment)['close'] == 3150.0
    assert fake.calls == 1


def test_holiday_never_marked_intraday(monkeypatch):
    """法定节假日（工作日）即使落在竞价时段，也不得请求快照、不得标实时。"""
    fake = _FakeSession()
    monkeypatch.setattr(index_service_module, '_shared_http_session', lambda: fake)
    monkeypatch.setattr(
        IndexService, '_day_is_trading',
        staticmethod(lambda day: (False, '法定节假日休市')))
    service = IndexService(None, db_manager=None)
    moment = datetime(2026, 10, 1, 10, 0, 0)

    assert service.is_trading_session(now=moment) is False
    assert '法定节假日休市' in service.session_status(moment)[1]
    assert service.get_intraday_quote('000001.SH', now=moment) is None
    assert fake.calls == 0


def test_status_bar_falls_back_to_daily_when_intraday_unavailable():
    """实时取不到时回退本地日线，文本标「收盘」而不是「盘中」。"""
    quotes = {
        '000001.SH': {'close': 3400.0, 'pct_chg': 1.23, 'date': '2026-12-15'},
        '399001.SZ': {'close': 10500.0, 'pct_chg': -0.56, 'date': '2026-12-15'},
    }
    stub = _layout_stub(SimpleNamespace(
        get_intraday_quote=lambda code: None,
        get_latest_quote=quotes.__getitem__,
        is_trading_session=lambda: False,
    ))

    _refresh_and_wait(stub)

    text = stub.market_info_label.text()
    assert text.count('(12-15 收盘)') == 2, text
    assert '盘中' not in text


def test_status_bar_clears_text_when_all_sources_fail():
    """显示指数实时与日线全部失败时清空旧文本，不残留上一次的实时/收盘。"""

    def _raise(code: str):
        raise RuntimeError('boom')

    stub = _layout_stub(
        SimpleNamespace(
            get_intraday_quote=_raise,
            get_latest_quote=lambda code: None,
            is_trading_session=lambda: False,
        ),
        text='上证指数: 3400.00 +1.23% (10:23 盘中)',
    )

    _refresh_and_wait(stub)

    assert stub.market_info_label.text() == '指数行情：取数失败（离线）'
    assert '盘中' not in stub.market_info_label.text()
    assert '均不可读' in stub.market_info_label.tooltip
