"""官方未来交易日历剩余覆盖告警：充足不告警、不足 30 天告警、超出终点判未覆盖。"""

from __future__ import annotations

import json
import types
from datetime import date, timedelta
from pathlib import Path

import polars as pl

from src.data.trading_calendar import (
    COVERAGE_WARN_DAYS,
    OFFICIAL_FUTURE_REL,
    PROVISIONAL_FUTURE_REL,
    SESSION_LEDGER_REL,
    coverage_status,
    reset_calendar_cache,
    trading_status,
)
from tools import daily_update as du


def _write_calendar_files(root: Path, *, coverage_end: date) -> None:
    index = root / 'quotes' / 'index' / 'sh' / '000001.SH.parquet'
    index.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {'date': [date(2026, 12, 1), date(2026, 12, 2)]},
        schema={'date': pl.Date},
    ).write_parquet(index)

    ledger = root / SESSION_LEDGER_REL
    ledger.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {'date': [date(2026, 12, 5)], 'status': ['closed']},
        schema={'date': pl.Date, 'status': pl.String},
    ).write_parquet(ledger)

    days: list[date] = []
    cursor = date(2026, 12, 3)
    while cursor <= coverage_end:
        if cursor.weekday() < 5:
            days.append(cursor)
        cursor += timedelta(days=1)
    path = root / OFFICIAL_FUTURE_REL
    pl.DataFrame(
        {'trade_date': days}, schema={'trade_date': pl.Date},
    ).write_parquet(path)


def _plan(root: Path) -> types.SimpleNamespace:
    return types.SimpleNamespace(root=root)


def _write_provisional(root: Path, *, source: str = 'provisional:test') -> None:
    days: list[str] = []
    cursor = date(2027, 1, 4)
    while cursor <= date(2027, 12, 31):
        if cursor.weekday() < 5:
            days.append(cursor.isoformat())
        cursor += timedelta(days=1)
    path = root / PROVISIONAL_FUTURE_REL
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({'provisional': True, 'source': source,
                                'trading_dates': days}), encoding='utf-8')


def _write_gap_registry(tmp_path: Path, monkeypatch, **overrides) -> None:
    gap = {
        'gap_id': 'G-TEST',
        'dataset': 'official_future_trading_calendar',
        'provisional_source': 'provisional:test',
        'official_coverage_end': '2026-12-31',
        'reason': '交易所年度安排未发布（测试）',
        'review_by': '2027-01-15',
        'reminder': '探测到公告或过期即恢复告警',
    }
    gap.update(overrides)
    path = tmp_path / 'calendar_coverage_gaps.json'
    path.write_text(json.dumps({'gaps': [gap]}), encoding='utf-8')
    monkeypatch.setattr(du, 'CALENDAR_COVERAGE_GAPS_REL', path)


def test_coverage_status_sufficient_does_not_warn(tmp_path: Path) -> None:
    """剩余窗口远大于阈值：状态与日更步骤都保持安静。"""
    reset_calendar_cache()
    try:
        _write_calendar_files(tmp_path, coverage_end=date(2027, 3, 31))
        status = coverage_status(tmp_path, as_of=date(2026, 12, 2))

        assert status['covered'] is True
        assert status['warning'] is False
        assert status['remaining_natural_days'] == 119
        assert status['remaining_trading_days'] >= COVERAGE_WARN_DAYS

        ok, detail = du._step_calendar_coverage(
            _plan(tmp_path), today=date(2026, 12, 2))
        assert ok is True
        assert '剩余' in detail and '2027-03-31' in detail
    finally:
        reset_calendar_cache()


def test_coverage_status_below_threshold_warns(tmp_path: Path) -> None:
    """剩 29 个自然日：状态告警，日更步骤返回 False 走非致命 warning 通道。"""
    reset_calendar_cache()
    try:
        _write_calendar_files(tmp_path, coverage_end=date(2026, 12, 31))
        status = coverage_status(tmp_path, as_of=date(2026, 12, 2))

        assert status['coverage_end'] == '2026-12-31'
        assert status['remaining_natural_days'] == 29
        assert status['warning'] is True

        ok, detail = du._step_calendar_coverage(
            _plan(tmp_path), today=date(2026, 12, 2))
        assert ok is False
        assert '剩余' in detail and '29 个自然日' in detail
        assert 'build_trading_calendar.py' in detail
    finally:
        reset_calendar_cache()


def test_registered_provisional_gap_downgrades_warning(
        tmp_path: Path, monkeypatch) -> None:
    """provisional 与登记前提一致且未过期：降级为已知缺口，不再走失败告警。"""
    reset_calendar_cache()
    try:
        _write_calendar_files(tmp_path, coverage_end=date(2026, 12, 31))
        _write_provisional(tmp_path)
        _write_gap_registry(tmp_path, monkeypatch)
        ok, detail = du._step_calendar_coverage(
            _plan(tmp_path), today=date(2026, 12, 2))
        assert ok is True
        assert 'G-TEST' in detail and '到期提醒' in detail
        assert 'provisional 覆盖至 2027-12-31' in detail
    finally:
        reset_calendar_cache()


def test_expired_or_mismatched_gap_keeps_warning(
        tmp_path: Path, monkeypatch) -> None:
    """豁免过期或前提（官方终点 / provisional 来源）变化时恢复告警。"""
    reset_calendar_cache()
    try:
        _write_calendar_files(tmp_path, coverage_end=date(2026, 12, 31))
        _write_provisional(tmp_path)
        _write_gap_registry(tmp_path, monkeypatch, review_by='2026-12-01')
        ok, _ = du._step_calendar_coverage(_plan(tmp_path), today=date(2026, 12, 2))
        assert ok is False

        _write_gap_registry(tmp_path, monkeypatch, official_coverage_end='2025-12-31')
        ok, _ = du._step_calendar_coverage(_plan(tmp_path), today=date(2026, 12, 2))
        assert ok is False

        _write_provisional(tmp_path, source='provisional:other')
        _write_gap_registry(tmp_path, monkeypatch)
        ok, _ = du._step_calendar_coverage(_plan(tmp_path), today=date(2026, 12, 2))
        assert ok is False
    finally:
        reset_calendar_cache()


def test_coverage_beyond_end_is_uncovered(tmp_path: Path) -> None:
    """观察日已超出覆盖终点：判未覆盖，交易日判定不得静默当交易日。"""
    reset_calendar_cache()
    try:
        _write_calendar_files(tmp_path, coverage_end=date(2026, 12, 31))
        status = coverage_status(tmp_path, as_of=date(2027, 1, 4))

        assert status['covered'] is False
        assert status['warning'] is True
        assert status['remaining_natural_days'] < 0

        trading, reason = trading_status(date(2027, 1, 4), tmp_path)
        assert trading is False
        assert '未覆盖' in reason
    finally:
        reset_calendar_cache()
