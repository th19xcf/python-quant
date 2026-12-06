"""``BaseTaskPage`` 生命周期模板与 MarketTrend + 8 个后台任务页的迁移等价性。"""

import importlib

import pytest

pytest.importorskip('PySide6.QtWidgets')

from PySide6.QtWidgets import QLabel, QPushButton

from src.quant.analysis.analysis_cache import CacheMeta, describe
from src.ui.base_task_page import BaseTaskPage
from src.ui.market_trend import page as market_trend_page
from src.ui.market_trend.page import MarketTrendPage


class _SignalStub:
    """无实际信号的连接桩，供财务页 ``task_finished`` 等信号绑定使用。"""

    def connect(self, handler) -> None:
        pass

    def disconnect(self, handler) -> None:
        pass


class _FakeTaskManager:
    """记录 create_task 入参并返回固定 task_id。"""

    def __init__(self, task_id: str = 'task-1') -> None:
        self.task_id = task_id
        self.calls: list[dict] = []
        # 财务页会连 task_finished；基类其他页面不会用到这三个属性
        self.task_completed = _SignalStub()
        self.task_error = _SignalStub()
        self.task_finished = _SignalStub()

    def create_task(self, name, func, args=(), kwargs=None, timeout_seconds=None):
        self.calls.append({'name': name, 'func': func, 'kwargs': kwargs,
                           'timeout_seconds': timeout_seconds})
        return self.task_id


def _probe_fetch(**kwargs):
    return kwargs


class _ProbePage(BaseTaskPage):
    """最小页面：只提供钩子，用于验证基类模板行为。"""

    def __init__(self, manager: _FakeTaskManager) -> None:
        super().__init__()
        self.refresh_button = QPushButton('重新计算')
        self.status_label = QLabel('尚未计算')
        self._task_manager = manager
        self.rendered = None

    def _task_title(self, token: int) -> str:
        return f'probe#{token}'

    def _fetch_callable(self):
        return _probe_fetch

    def _task_kwargs(self, token: int, refresh: bool) -> dict:
        return {'token': token, 'refresh': refresh}

    def _task_timeout_seconds(self) -> float:
        return 30

    def render_state(self, state) -> None:
        self.rendered = state


def test_load_async_sets_busy_and_passes_task_args(qapp):
    manager = _FakeTaskManager()
    page = _ProbePage(manager)

    page.load_async(refresh=True)

    assert manager.calls == [{
        'name': 'probe#1', 'func': _probe_fetch,
        'kwargs': {'token': 1, 'refresh': True}, 'timeout_seconds': 30,
    }]
    assert page._busy is True
    assert page._task_id == 'task-1'
    assert page.refresh_button.isEnabled() is False
    assert page.refresh_button.text() == '计算中…'
    assert page.status_label.text() == '正在计算…'

    page.load_async()
    assert len(manager.calls) == 1, '在途任务必须忽略重复请求'


def test_completed_renders_state_and_finishes(qapp):
    manager = _FakeTaskManager()
    page = _ProbePage(manager)
    page.load_async()

    page._on_task_completed('other-task', {'state': {'v': 0}})
    assert page.rendered is None, '非本页 task_id 必须过滤'

    page._on_task_completed('task-1', {'state': {'v': 1}})
    assert page.rendered == {'v': 1}
    assert page._busy is False
    assert page.refresh_button.isEnabled() is True
    assert page.refresh_button.text() == '重新计算'


def test_completed_without_state_reports_empty(qapp):
    manager = _FakeTaskManager()
    page = _ProbePage(manager)
    page.load_async()

    page._on_task_completed('task-1', {'state': None})

    assert page.rendered is None
    assert page.status_label.text() == '未返回结果'
    assert page._busy is False


def test_error_restores_button_and_reports_message(qapp):
    manager = _FakeTaskManager()
    page = _ProbePage(manager)
    page.load_async()

    page._on_task_error('task-1', 'boom')

    assert page.status_label.text() == '计算失败：boom'
    assert page._busy is False
    assert page.refresh_button.isEnabled() is True


def test_market_trend_page_inherits_lifecycle_methods():
    for name in ('_connect_task_signals', 'load_async', '_on_task_completed',
                 '_on_task_error', '_finish_busy'):
        assert name not in MarketTrendPage.__dict__, name
        assert getattr(MarketTrendPage, name) is getattr(BaseTaskPage, name), name


def test_market_trend_load_async_matches_old_behavior(qapp):
    page = MarketTrendPage()
    manager = _FakeTaskManager()
    page._task_manager = manager

    page.load_async(refresh=True)

    call = manager.calls[0]
    assert call['name'] == '市场趋势判定#1'
    assert call['func'] is market_trend_page._fetch_state
    assert call['kwargs'] == {'token': 1, 'refresh': True}
    assert call['timeout_seconds'] == 120
    assert page.status_label.text() == '正在读取本地数据并计算…'
    assert page.refresh_button.text() == '计算中…'


def test_market_trend_completed_renders_and_appends_cache_note(qapp, monkeypatch):
    page = MarketTrendPage()
    page._task_manager = _FakeTaskManager()
    page.load_async()

    def _render(state):
        page.status_label.setText('判定完成')

    monkeypatch.setattr(page, 'render_state', _render)
    meta = CacheMeta(page='market_trend', namespace='state', key='k', dv='dv1',
                     asof=None, computed_at='2026-12-06T00:00:00', hit=True)

    page._on_task_completed('task-1', {'state': object(), 'cache': meta})

    assert page.status_label.text() == '判定完成' + describe(meta)


# --------------------------------------------------- 6 个同构页面迁移校验
_LIFECYCLE_METHODS = ('_connect_task_signals', 'load_async', '_on_task_completed',
                      '_on_task_error', '_finish_busy')

#: (模块, 类名, 迁移前的任务名, kwargs, 超时, loading 文案)
_ISOMORPHIC_PAGES = (
    ('src.ui.action_list.page', 'ActionListPage', '模型操作清单#1',
     {'token': 1, 'capital': 1e9, 'refresh': True}, 300,
     '正在读取台账与三层状态…'),
    ('src.ui.attribution.page', 'AttributionPage', '收益归因#1',
     {'token': 1, 'benchmark': 'equal_all', 'refresh': True}, 600,
     '正在读取回测 run 与持仓…'),
    ('src.ui.etf_timing.page', 'EtfTimingPage', 'ETF仓位择时#1',
     {'token': 1, 'capital': 1_000_000.0, 'refresh': True}, 300,
     '正在读取本地数据并计算…'),
    ('src.ui.industry_heat.page', 'IndustryHeatPage', '行业热度判定#1',
     {'token': 1, 'refresh': True}, 180,
     '正在聚合个股行情并计算…'),
    ('src.ui.portfolio_risk.page', 'PortfolioRiskPage', '仓位风控#1',
     {'token': 1, 'refresh': True}, 180,
     '正在读取趋势、基准与持仓…'),
    ('src.ui.style_rotation.page', 'StyleRotationPage', '风格轮动判定#1',
     {'token': 1, 'refresh': True}, 180,
     '正在聚合个股行情并计算…'),
)


@pytest.mark.parametrize('module_path,class_name', [
    (spec[0], spec[1]) for spec in _ISOMORPHIC_PAGES])
def test_isomorphic_page_inherits_lifecycle(module_path, class_name):
    page_cls = getattr(importlib.import_module(module_path), class_name)
    assert issubclass(page_cls, BaseTaskPage)
    for name in _LIFECYCLE_METHODS:
        assert name not in page_cls.__dict__, f'{class_name}.{name} 不应再本地重写'
        assert getattr(page_cls, name) is getattr(BaseTaskPage, name), \
            f'{class_name}.{name} 必须来自 BaseTaskPage'


@pytest.mark.parametrize('module_path,class_name,task_name,kwargs,timeout,loading',
                         _ISOMORPHIC_PAGES)
def test_isomorphic_page_load_async_matches_old_behavior(
        qapp, module_path, class_name, task_name, kwargs, timeout, loading):
    module = importlib.import_module(module_path)
    page = getattr(module, class_name)()
    manager = _FakeTaskManager()
    page._task_manager = manager

    page.load_async(refresh=True)

    call = manager.calls[0]
    assert call['name'] == task_name
    assert call['func'] is module._fetch_state
    assert call['kwargs'] == kwargs
    assert call['timeout_seconds'] == timeout
    assert page.status_label.text() == loading
    assert page.refresh_button.text() == '计算中…'
    assert page.refresh_button.isEnabled() is False


# --------------------------------------------- Advice / Finance 差异覆盖校验
def test_advice_page_inherits_signal_wiring_but_keeps_own_lifecycle(qapp):
    from src.ui.advice import page as advice_page

    page = advice_page.AdvicePage(host=None)
    manager = _FakeTaskManager()
    page._task_manager = manager

    # 信号连接与基类完全一致，不再本地重写
    assert '_connect_task_signals' not in advice_page.AdvicePage.__dict__
    assert (advice_page.AdvicePage._connect_task_signals
            is BaseTaskPage._connect_task_signals)

    # 骨架屏 / token 过滤 / 空状态页无法由基类模板表达，保留覆盖
    for name in ('load_async', '_on_task_completed', '_on_task_error',
                 '_finish_busy'):
        assert name in advice_page.AdvicePage.__dict__, name
        assert getattr(advice_page.AdvicePage, name) is not getattr(
            BaseTaskPage, name), name

    page.load_async(refresh=True)
    call = manager.calls[0]
    assert call['name'] == '生成每日推荐#1'
    assert call['func'] is advice_page._fetch_bundle
    assert call['kwargs'] == {'token': 1, 'refresh': True}
    assert call['timeout_seconds'] is None
    assert page.fresh_label.text() == '正在生成…'
    assert page.refresh_button.text() == '生成中…'
    assert page.stack.currentWidget() is page.skeleton

    page._finish_busy()
    assert page.refresh_button.text() == '重新生成'


def test_finance_page_keeps_own_lifecycle_and_load_async(qapp):
    from src.ui.finance import page as finance_page

    page_cls = finance_page.FinancePage
    assert issubclass(page_cls, BaseTaskPage)

    # 标的驱动、snapshot 协议与信号断开属于页面自有生命周期，保留覆盖
    for name in ('load_async', '_connect_task_signals', '_on_task_completed',
                 '_on_task_error'):
        assert name in page_cls.__dict__, name
        assert getattr(page_cls, name) is not getattr(BaseTaskPage, name), name

    manager = _FakeTaskManager()
    page = page_cls(task_manager=manager)
    page.show()
    page.set_stock('600519.SH', '贵州茅台')

    call = manager.calls[0]
    assert call['name'] == '财务分析: 贵州茅台(600519.SH)'
    assert call['func'] is finance_page._fetch_finance_task
    assert call['kwargs'] == {'refresh': False}
    assert call['timeout_seconds'] == 90
    assert page.refresh_button.text() == '获取中…'
    assert page.snapshot_state_text().startswith('正在获取财务与资讯…')

    page.close()

