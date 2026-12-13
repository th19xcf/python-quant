"""交易所年度休市公告探测（TD-A-11）用例。

覆盖四条硬要求：未发布不动作、已发布触发告警与标记、抓取失败不影响主流程、
连续失败升级告警；另补页面结构变化与配置驱动两条边界。
"""

from __future__ import annotations

import json
from datetime import date, datetime
from types import SimpleNamespace

import pytest

from tools import daily_update as du
from tools import exchange_holiday_probe as probe

SSE_2026 = (
    '<html><body><h2>年度休市安排</h2><strong>2026年休市安排</strong>'
    '<dl><dd><a href="/disclosure/x/c/c_1.shtml" '
    'title="关于2026年春节休市安排的公告">关于2026年春节休市安排的公告</a>'
    '<span>2026-02-05</span></dd></dl></body></html>'
)
SSE_2027 = (
    '<html><body><strong>2027年休市安排</strong>'
    '<dl><dd><a href="/disclosure/x/c/c_2.shtml" '
    'title="关于2027年全年休市安排的公告">关于2027年全年休市安排的公告</a>'
    '<span>2026-12-18</span></dd></dl></body></html>'
)
SZSE_2026 = '<html><body><h3>Stock Market Holiday Schedule (2026)</h3></body></html>'
SZSE_2027 = '<html><body><h3>Stock Market Holiday Schedule (2027)</h3></body></html>'

_NOW = datetime(2026, 12, 6, 9, 0, 0)


def _config(threshold: int = 3, sources: list[dict] | None = None) -> dict:
    return {
        'version': 1,
        'failure_alert_threshold': threshold,
        'target_year_offset': 1,
        'sources': sources or [
            {'id': 'SSE', 'adapter': 'sse_closed_page',
             'url': 'https://www.sse.com.cn/disclosure/dealinstruc/closed/'},
            {'id': 'SZSE', 'adapter': 'szse_calendar_page',
             'url': 'https://www.szse.cn/English/services/trading/calendar/index.html'},
        ],
    }


def _run(tmp_path, pages: dict[str, object], year: int = 2027,
         threshold: int = 3, sources: list[dict] | None = None) -> dict:
    fetchers = {}
    for source_id, value in pages.items():
        if isinstance(value, Exception):
            def _fail(exc=value):
                raise exc
            fetchers[source_id] = _fail
        else:
            fetchers[source_id] = lambda body=value: body
    return probe.run_probe(tmp_path, year, _config(threshold, sources),
                           fetchers=fetchers, cache_root=tmp_path / 'cache',
                           now=_NOW)


def _state(tmp_path) -> dict:
    path = tmp_path / 'meta' / 'registry' / 'exchange_holiday_probe.json'
    return json.loads(path.read_text(encoding='utf-8'))


def test_not_published_does_nothing(tmp_path):
    payload = _run(tmp_path, {'SSE': SSE_2026, 'SZSE': SZSE_2026})
    assert payload['published'] is False
    assert payload['failures'] == 0
    assert probe._exit_code(payload) == 0
    state = _state(tmp_path)
    assert state['published'] is False
    assert state['first_published_at'] is None
    # 文件优先管线：正文先落盘，解析只取四个字段
    assert (tmp_path / 'cache' / '2026-12-06' / 'SSE.html').is_file()
    assert (tmp_path / 'cache' / '2026-12-06' / 'SZSE.html').is_file()
    assert '休市安排' not in json.dumps(payload, ensure_ascii=False)


def test_published_marks_and_warns(tmp_path):
    payload = _run(tmp_path, {'SSE': SSE_2027, 'SZSE': SZSE_2026})
    assert payload['published'] is True
    assert payload['published_sources'] == ['SSE']
    announcement = payload['announcement']
    assert announcement['title'] == '关于2027年全年休市安排的公告'
    assert announcement['date'] == '2026-12-18'
    assert announcement['url'].endswith('/disclosure/x/c/c_2.shtml')
    assert probe._exit_code(payload) == 1
    assert '需人工确认替换' in probe._human_line(payload)
    state = _state(tmp_path)
    assert state['published'] is True
    assert state['first_published_at'] == '2026-12-06T09:00:00'
    assert 'staging' in state['next_action']


def test_fetch_failure_does_not_break_main_flow(tmp_path, monkeypatch):
    payload = _run(tmp_path, {'SSE': probe.ProbeError('network', 'timeout'),
                              'SZSE': SZSE_2026})
    assert payload['failures'] == 1
    assert payload['published'] is False
    assert probe._exit_code(payload) == 1
    state = _state(tmp_path)
    assert state['sources']['SSE']['consecutive_failures'] == 1
    assert state['sources']['SSE']['last_error'] == 'network'
    assert state['sources']['SZSE']['consecutive_failures'] == 0

    class _Proc:
        returncode = 1
        stdout = json.dumps({'target_year': 2027, 'published': False,
                             'published_sources': [], 'failures': 1,
                             'max_consecutive_failures': 1, 'escalated': False})
        stderr = ''

    # 探测失败不影响日更：步骤返回非致命告警，不抛异常、不标记本周期
    monkeypatch.setattr(du.subprocess, 'run', lambda *a, **k: _Proc())
    plan = SimpleNamespace(root=tmp_path, latest=date(2026, 12, 4),
                           expected=set())
    ok, detail = du._step_exchange_holiday_probe(plan)
    assert not ok and '探测失败' in detail
    assert not (tmp_path / 'meta' / 'registry' / 'weekly_steps.json').exists()


def test_consecutive_failures_escalate(tmp_path):
    pages = {'SSE': probe.ProbeError('network', 'boom'),
             'SZSE': probe.ProbeError('network', 'boom')}
    payload = None
    for _ in range(3):
        payload = _run(tmp_path, pages)
    assert payload['failures'] == 2
    assert payload['max_consecutive_failures'] == 3
    assert payload['escalated'] is True
    assert '[升级]' in probe._human_line(payload)
    assert _state(tmp_path)['escalated'] is True
    # 成功一轮即把连续失败计数清零
    payload = _run(tmp_path, {'SSE': SSE_2026, 'SZSE': SZSE_2026})
    assert payload['max_consecutive_failures'] == 0
    assert payload['escalated'] is False


def test_structure_change_is_warning(tmp_path):
    payload = _run(tmp_path, {'SSE': '<html><body>页面改版</body></html>',
                              'SZSE': SZSE_2026})
    sse = next(item for item in payload['sources'] if item['id'] == 'SSE')
    assert sse['ok'] is False
    assert sse['kind'] == 'structure_changed'
    assert payload['failures'] == 1


def test_config_controls_probed_sources(tmp_path):
    with pytest.raises(ValueError):
        probe.validate_config({'sources': []})
    with pytest.raises(ValueError):
        probe.validate_config({'sources': [
            {'id': 'X', 'adapter': 'unknown', 'url': 'https://example.com'}]})
    config_path = tmp_path / 'probe.json'
    config_path.write_text(json.dumps(_config(
        sources=[{'id': 'SSE', 'adapter': 'sse_closed_page',
                  'url': 'https://www.sse.com.cn/x'}])), encoding='utf-8')
    assert probe.main(['--check', '--config', str(config_path)]) == 0
    payload = probe.run_probe(
        tmp_path, 2027, probe.load_config(config_path),
        fetchers={'SSE': lambda: SSE_2026}, cache_root=tmp_path / 'cache',
        now=_NOW)
    assert [item['id'] for item in payload['sources']] == ['SSE']


def test_daily_step_gates_and_marks_periods(tmp_path, monkeypatch):
    plan = SimpleNamespace(root=tmp_path, latest=date(2026, 12, 4),
                           expected=set())
    iso = plan.latest.isocalendar()
    period = f'{iso[0]}-W{iso[1]:02d}'

    class _Proc:
        returncode = 0
        stdout = json.dumps({'target_year': 2027, 'published': False,
                             'published_sources': [], 'failures': 0,
                             'max_consecutive_failures': 0, 'escalated': False})
        stderr = ''

    monkeypatch.setattr(du.subprocess, 'run', lambda *a, **k: _Proc())
    ok, detail = du._step_exchange_holiday_probe(plan)
    assert ok and '未发布' in detail
    state = json.loads(
        (tmp_path / 'meta' / 'registry' / 'weekly_steps.json').read_text(
            encoding='utf-8'))
    assert state['exchange_holiday_probe'] == period
    # 本周期已执行后直接跳过（与月频/季频同一套窗口与补跑逻辑）
    again_ok, again_detail = du._step_exchange_holiday_probe(plan)
    assert again_ok and '本周期已执行' in again_detail
