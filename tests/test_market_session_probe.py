"""当日行情探针（tools/market_session_probe.py）判定与失败口径用例。

覆盖四种情形：日历休市 + 有当日 bar → 告警；日历开市 + 有当日 bar → 静默；
日历开市 + 已过收盘仍无当日 bar → 单条告警（不与 source_lag 重复）；
网络异常 → info 且退出码不变。
"""

from __future__ import annotations

import json
from datetime import date, datetime

import pytest

from tools import daily_update as du
from tools import market_session_probe as probe


def _moment(day: date, hour: int, minute: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute,
                    tzinfo=probe.CN_TZ)


TRADING_DAY = date(2026, 12, 28)


def test_calendar_closed_but_bar_exists_warns():
    """日历判休市、源端已有当日 bar → stale_calendar 告警（日历落后）。"""
    payload = probe.probe_once(
        now=_moment(TRADING_DAY, 16, 0),
        calendar_status=lambda day: (False, '周末/节假日'),
        fetch_bar_date=lambda: TRADING_DAY)
    assert payload['verdict'] == probe.VERDICT_STALE_CALENDAR
    assert payload['warning'] is True
    assert payload['bar_date'] == '2026-12-28'
    assert '疑似日历落后' in payload['detail']
    assert probe._exit_code(payload) == 1


def test_calendar_open_with_bar_is_silent():
    """日历判开市、源端已有当日 bar → 静默（无告警、退出码 0）。"""
    payload = probe.probe_once(
        now=_moment(TRADING_DAY, 16, 0),
        calendar_status=lambda day: (True, '交易日'),
        fetch_bar_date=lambda: TRADING_DAY)
    assert payload['verdict'] == probe.VERDICT_OK
    assert payload['warning'] is False
    assert probe._exit_code(payload) == 0
    # 日更侧同样静默：返回 True，不进 failed/warning 汇总。
    ok, detail = du._probe_step_result(payload)
    assert ok is True
    assert '当日 bar' in detail


def test_calendar_open_missing_bar_warns_once():
    """日历判开市、已过收盘仍无当日 bar → 单条告警，并注明不与 source_lag 重复。"""
    payload = probe.probe_once(
        now=_moment(TRADING_DAY, 16, 0),
        calendar_status=lambda day: (True, '交易日'),
        fetch_bar_date=lambda: date(2026, 12, 25))
    assert payload['verdict'] == probe.VERDICT_MISSING_BAR
    assert payload['warning'] is True
    assert 'source_lag' in payload['detail']
    assert '\n' not in payload['detail']
    ok, detail = du._probe_step_result(payload)
    assert ok is False, '缺当日 bar 必须走告警通道'
    assert detail == payload['detail']


def test_before_close_is_silent():
    """未到收盘判定时刻（15:05）：当日 bar 未定版不算缺，静默。"""
    payload = probe.probe_once(
        now=_moment(TRADING_DAY, 14, 30),
        calendar_status=lambda day: (True, '交易日'),
        fetch_bar_date=lambda: date(2026, 12, 25))
    assert payload['verdict'] == probe.VERDICT_PENDING_CLOSE
    assert payload['warning'] is False


def test_network_error_is_info_and_keeps_exit_code():
    """网络 / 解析异常 → 判「探针不可用」记 info，退出码与日更退出码都不变。"""

    def boom() -> date:
        raise OSError('connection reset by peer')

    payload = probe.probe_once(
        now=_moment(TRADING_DAY, 16, 0),
        calendar_status=lambda day: (True, '交易日'),
        fetch_bar_date=boom)
    assert payload['verdict'] == probe.VERDICT_UNAVAILABLE
    assert payload['warning'] is False
    assert payload['detail'].startswith('[info]')
    assert 'connection reset' in payload['detail']
    assert probe._exit_code(payload) == 0
    ok, detail = du._probe_step_result(payload)
    assert ok is True, '探针自身异常不得判失败'
    assert detail.startswith('[info]')


def test_calendar_failure_is_info():
    """交易日历不可用同样只记 info，不退化成「按工作日猜测」。"""

    def broken(day: date) -> tuple[bool, str]:
        raise RuntimeError('日历文件缺失')

    payload = probe.probe_once(now=_moment(TRADING_DAY, 16, 0),
                               calendar_status=broken,
                               fetch_bar_date=lambda: TRADING_DAY)
    assert payload['verdict'] == probe.VERDICT_UNAVAILABLE
    assert payload['warning'] is False
    assert probe._exit_code(payload) == 0


def test_empty_bar_table_is_unavailable():
    """源端返回空表：不判定、只记 info（不误报「缺当日 bar」）。"""
    payload = probe.probe_once(now=_moment(TRADING_DAY, 16, 0),
                               calendar_status=lambda day: (True, '交易日'),
                               fetch_bar_date=lambda: None)
    assert payload['verdict'] == probe.VERDICT_UNAVAILABLE
    assert payload['warning'] is False


def test_cli_json_and_exit_code(monkeypatch, capsys):
    """CLI：--run --json 输出 JSON，告警判定退出码 1（仅探针自身，不参与日更）。"""
    monkeypatch.setattr(probe, 'probe_once', lambda **kwargs: {
        'verdict': probe.VERDICT_STALE_CALENDAR, 'warning': True,
        'detail': '日历判休市但已有当日 bar'})
    rc = probe.main(['--run', '--json'])
    out = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert out['verdict'] == probe.VERDICT_STALE_CALENDAR


@pytest.mark.parametrize('verdict,expected', [
    (probe.VERDICT_OK, True),
    (probe.VERDICT_OK_CLOSED, True),
    (probe.VERDICT_PENDING_CLOSE, True),
    (probe.VERDICT_UNAVAILABLE, True),
    (probe.VERDICT_STALE_CALENDAR, False),
    (probe.VERDICT_MISSING_BAR, False),
])
def test_step_result_mapping(verdict, expected):
    """日更步只把两类「需人工确认」判定映射为告警，其余一律通过。"""
    ok, _ = du._probe_step_result({'verdict': verdict, 'detail': 'x'})
    assert ok is expected
