"""``BaseTaskPage`` 生命周期模板与 ``MarketTrendPage`` 迁移等价性。"""

import pytest

pytest.importorskip('PySide6.QtWidgets')

from PySide6.QtWidgets import QLabel, QPushButton

from src.quant.analysis.analysis_cache import CacheMeta, describe
from src.ui.base_task_page import BaseTaskPage
from src.ui.market_trend import page as market_trend_page
from src.ui.market_trend.page import MarketTrendPage


class _FakeTaskManager:
    """记录 create_task 入参并返回固定 task_id。"""

    def __init__(self, task_id: str = 'task-1') -> None:
        self.task_id = task_id
        self.calls: list[dict] = []

    def create_task(self, name, func, kwargs=None, timeout_seconds=None):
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
