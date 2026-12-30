"""涨跌停契约校验范围收敛（分区口径 vs 全表口径）的判据测试。"""
from __future__ import annotations

import json
from datetime import date, datetime

from src.data.quality.limit_contract_scope import (
    FULL_INTERVAL_DAYS,
    MAX_SCOPE_MONTHS,
    ScopeState,
    decide_scope,
    load_state,
    months_from_since,
    record,
)


def _state(last_full: str = '2026-12-29', data_version: str | None = 'v1') -> ScopeState:
    return ScopeState(last_full_at=f'{last_full}T18:00:00',
                      last_full_date=last_full,
                      last_full_data_version=data_version)


def test_default_scopes_to_rewritten_months() -> None:
    decision = decide_scope(requested='auto', rebuild_mode='incremental',
                            months=('202611', '202612'),
                            state=_state(), now=date(2026, 12, 31))
    assert decision.mode == 'partition'
    assert decision.months == ('202611', '202612')
    assert decision.label() == '分区(202611,202612)'


def test_explicit_full_wins() -> None:
    decision = decide_scope(requested='full', rebuild_mode='incremental',
                            months=('202612',), state=_state(),
                            now=date(2026, 12, 31))
    assert decision.is_full
    assert decision.reason == 'E1'
    assert decision.label() == '全表(E1)'


def test_explicit_partition_keeps_scope_even_without_state() -> None:
    decision = decide_scope(requested='partition', months=('202611', '202612'),
                            state=None, now=date(2026, 12, 31))
    assert decision.mode == 'partition'
    assert decision.months == ('202611', '202612')


def test_full_rebuild_escalates() -> None:
    decision = decide_scope(requested='auto', rebuild_mode='full',
                            months=('202612',), state=_state(),
                            now=date(2026, 12, 31))
    assert decision.is_full
    assert decision.reason == 'E2'


def test_missing_state_escalates() -> None:
    decision = decide_scope(requested='auto', rebuild_mode='incremental',
                            months=('202612',), state=None,
                            now=date(2026, 12, 31))
    assert decision.is_full
    assert decision.reason == 'E3'


def test_data_version_change_escalates() -> None:
    decision = decide_scope(requested='auto', rebuild_mode='incremental',
                            months=('202612',), data_version='v2',
                            state=_state(data_version='v1'),
                            now=date(2026, 12, 31))
    assert decision.is_full
    assert decision.reason == 'E4'


def test_periodic_fallback_escalates() -> None:
    assert (date(2026, 12, 31) - date(2026, 12, 20)).days >= FULL_INTERVAL_DAYS
    decision = decide_scope(requested='auto', rebuild_mode='incremental',
                            months=('202612',), state=_state(last_full='2026-12-20'),
                            now=date(2026, 12, 31))
    assert decision.is_full
    assert decision.reason == 'E5'
    # 阈值边界：正好 7 天即升级，6 天仍走分区
    assert decide_scope(requested='auto', rebuild_mode='incremental',
                        months=('202612',), state=_state(last_full='2026-12-24'),
                        now=date(2026, 12, 31)).reason == 'E5'
    assert decide_scope(requested='auto', rebuild_mode='incremental',
                        months=('202612',), state=_state(last_full='2026-12-25'),
                        now=date(2026, 12, 31)).mode == 'partition'


def test_too_many_months_escalates() -> None:
    months = tuple(f'{2025 + i // 12:04d}{i % 12 + 1:02d}'
                   for i in range(MAX_SCOPE_MONTHS + 1))
    decision = decide_scope(requested='auto', rebuild_mode='incremental',
                            months=months, state=_state(),
                            now=date(2026, 12, 31))
    assert decision.is_full
    assert decision.reason == 'E6'
    assert decide_scope(requested='auto', rebuild_mode='incremental',
                        months=(), state=_state(),
                        now=date(2026, 12, 31)).reason == 'E6'


def test_missing_partition_escalates() -> None:
    decision = decide_scope(requested='auto', rebuild_mode='incremental',
                            months=('202612',), missing_months=('202611',),
                            state=_state(), now=date(2026, 12, 31))
    assert decision.is_full
    assert decision.reason == 'E7'


def test_months_from_since_maps_window() -> None:
    present = {'202509', '202510', '202511', '202512'}
    assert months_from_since('2025-10-20', present, date(2025, 12, 1)) == (
        '202510', '202511', '202512')
    assert months_from_since(None, present, date(2025, 12, 1)) == ()
    # 缺分区不臆造：窗口内不存在的月份不返回，由调用方按 E7 升级
    assert months_from_since('2025-09-01', {'202510'}, date(2025, 10, 1)) == ('202510',)


def test_record_first_run_escalates_to_full(tmp_path) -> None:
    path = tmp_path / 'limit_contract_scope.json'
    assert load_state(path) is None
    decision = decide_scope(requested='auto', months=('202611', '202612'),
                            state=load_state(path), now=date(2026, 12, 31))
    record(path, decision, now=datetime(2026, 12, 31, 7, 0, 0))
    raw = json.loads(path.read_text(encoding='utf-8'))
    assert raw['last_run']['mode'] == 'full'
    assert raw['last_run']['reason'] == 'E3'
    assert raw['last_full_date'] == '2026-12-31'


def test_record_partition_keeps_last_full_anchor(tmp_path) -> None:
    path = tmp_path / 'limit_contract_scope.json'
    record(path, decide_scope(requested='full', months=('202612',)),
           now=datetime(2026, 12, 31, 7, 0, 0), data_version='v1')
    scoped = decide_scope(requested='auto', rebuild_mode='incremental',
                          months=('202612',), data_version='v1',
                          state=load_state(path), now=date(2026, 12, 31))
    assert scoped.mode == 'partition'
    record(path, scoped, now=datetime(2026, 12, 31, 7, 10, 0), data_version='v1')
    loaded = load_state(path)
    assert loaded is not None
    assert loaded.last_run['mode'] == 'partition'
    assert loaded.last_run['months'] == ['202612']
    assert loaded.last_full_date == '2026-12-31'
    assert loaded.last_full_data_version == 'v1'
