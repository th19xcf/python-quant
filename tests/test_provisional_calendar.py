"""provisional 临时交易日历：覆盖延长、告警、未定日期不默认成交易日。"""

from __future__ import annotations

import json
import types
from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pytest

from src.data import provisional_calendar as pc
from src.data.trading_calendar import (
    OFFICIAL_FUTURE_REL,
    PROVISIONAL_FUTURE_REL,
    SESSION_LEDGER_REL,
    coverage_status,
    get_calendar,
    reset_calendar_cache,
    trading_status,
)
from tools import daily_update as du

GOV_NOTICE_URL = "http://cpc.people.com.cn/n1/2026/1106/c64387-40828788.html"


@pytest.fixture(autouse=True)
def _clear_calendar_cache():
    reset_calendar_cache()
    yield
    reset_calendar_cache()


def _weekdays(start: date, end: date) -> list[date]:
    out: list[date] = []
    cursor = start
    while cursor <= end:
        if cursor.weekday() < 5:
            out.append(cursor)
        cursor += timedelta(days=1)
    return out


def _write_root(root: Path, *, official_end: date = date(2026, 12, 31)) -> None:
    index = root / "quotes" / "index" / "sh" / "000001.SH.parquet"
    index.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {"date": [date(2026, 12, 1), date(2026, 12, 2)]},
        schema={"date": pl.Date},
    ).write_parquet(index)

    ledger = root / SESSION_LEDGER_REL
    ledger.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {"date": [date(2026, 12, 5)], "status": ["closed"]},
        schema={"date": pl.Date, "status": pl.String},
    ).write_parquet(ledger)

    path = root / OFFICIAL_FUTURE_REL
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {"trade_date": _weekdays(date(2026, 12, 3), official_end)},
        schema={"trade_date": pl.Date},
    ).write_parquet(path)


def _write_provisional(root: Path, payload: dict) -> None:
    path = root / PROVISIONAL_FUTURE_REL
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")


def _plan(root: Path) -> types.SimpleNamespace:
    return types.SimpleNamespace(root=root)


def test_official_future_recognises_trading_day(tmp_path: Path) -> None:
    _write_root(tmp_path)
    trading, reason = trading_status(date(2026, 12, 7), tmp_path)
    assert trading is True
    assert "official_future" in reason
    assert get_calendar(tmp_path, as_of=date(2026, 12, 6)).provisional is False


def test_provisional_triggers_warning_and_trading(tmp_path: Path,
                                                  monkeypatch) -> None:
    _write_root(tmp_path)
    _write_provisional(tmp_path, pc.build_payload(generated_at="2026-12-06T00:00:00"))

    status = coverage_status(tmp_path, as_of=date(2027, 1, 4))
    assert status["provisional"] is True
    assert status["warning"] is True
    assert status["coverage_end"] == "2027-12-31"
    assert status["official_coverage_end"] == "2026-12-31"
    assert "provisional" in status["detail"]

    cal = get_calendar(tmp_path, as_of=date(2027, 1, 4))
    assert cal.provisional is True
    assert cal.provisional_source == pc.SOURCE

    trading, reason = trading_status(date(2027, 1, 4), tmp_path)
    assert trading is True
    assert "provisional" in reason

    # 未登记已知缺口：provisional 生效即告警（下游按 failed_noncritical 处理）
    monkeypatch.setattr(du, 'CALENDAR_COVERAGE_GAPS_REL',
                        tmp_path / 'no_gaps.json')
    ok, detail = du._step_calendar_coverage(_plan(tmp_path), today=date(2027, 1, 4))
    assert ok is False
    assert "provisional" in detail

    # 已登记已知缺口（官方未发布 + 来源与覆盖终点一致 + 未过期）降级为已知缺口
    gaps = tmp_path / 'gaps.json'
    gaps.write_text(json.dumps({'gaps': [{
        'gap_id': 'G-TEST',
        'dataset': 'official_future_trading_calendar',
        'provisional_source': pc.SOURCE,
        'official_coverage_end': '2026-12-31',
        'reason': '用例登记的已知缺口',
        'review_by': '2027-12-31',
    }]}, ensure_ascii=False), encoding='utf-8')
    monkeypatch.setattr(du, 'CALENDAR_COVERAGE_GAPS_REL', gaps)
    ok, detail = du._step_calendar_coverage(_plan(tmp_path), today=date(2027, 1, 4))
    assert ok is True
    assert 'G-TEST' in detail


def test_uncertain_date_is_not_trading(tmp_path: Path) -> None:
    _write_root(tmp_path)
    payload = pc.build_payload(generated_at="2026-12-06T00:00:00")
    payload["trading_dates"] = [
        d for d in payload["trading_dates"] if d != "2027-02-09"
    ]
    payload["trading_day_count"] = len(payload["trading_dates"])
    payload["uncertain_dates"] = [{"date": "2027-02-09", "reason": "春节调休未定"}]
    _write_provisional(tmp_path, payload)

    cal = get_calendar(tmp_path, as_of=date(2027, 2, 1))
    assert date(2027, 2, 9) in cal.uncertain_dates
    assert cal.is_trading_day(date(2027, 2, 9)) is False

    trading, reason = trading_status(date(2027, 2, 9), tmp_path)
    assert trading is False
    assert "临时日历未确定休市" in reason


def test_coverage_extends_to_2027_year_end(tmp_path: Path) -> None:
    _write_root(tmp_path)
    _write_provisional(tmp_path, pc.build_payload(generated_at="2026-12-06T00:00:00"))

    status = coverage_status(tmp_path, as_of=date(2026, 12, 6))
    assert status["coverage_end"] == "2027-12-31"
    assert status["covered"] is True
    assert status["official_remaining_trading_days"] < status["remaining_trading_days"]
    assert trading_status(date(2027, 12, 31), tmp_path)[0] is True


def test_official_shadows_provisional_after_replacement(tmp_path: Path) -> None:
    _write_root(tmp_path, official_end=date(2027, 12, 31))
    _write_provisional(tmp_path, pc.build_payload(generated_at="2026-12-06T00:00:00"))

    cal = get_calendar(tmp_path, as_of=date(2026, 12, 6))
    assert cal.provisional is False
    assert "provisional" not in cal.source
    status = coverage_status(tmp_path, as_of=date(2026, 12, 6))
    assert status["provisional"] is False
    assert status["warning"] is False


def test_provisional_without_marker_is_rejected(tmp_path: Path) -> None:
    _write_root(tmp_path)
    payload = pc.build_payload(generated_at="2026-12-06T00:00:00")
    payload["provisional"] = False
    _write_provisional(tmp_path, payload)

    cal = get_calendar(tmp_path, as_of=date(2027, 1, 4))
    assert cal.provisional is False
    assert cal.coverage_end == date(2026, 12, 31)
    assert trading_status(date(2027, 1, 4), tmp_path)[0] is False


def test_coverage_status_separates_authoritative_and_provisional(
        tmp_path: Path) -> None:
    """权威段末日与含推算段的覆盖末日分开报，并给出临时段提示（非 error）。"""
    _write_root(tmp_path)
    _write_provisional(tmp_path, pc.build_payload(generated_at="2026-12-06T00:00:00"))

    status = coverage_status(tmp_path, as_of=date(2026, 12, 6))
    assert status["authoritative_end"] == "2026-12-02"
    assert status["coverage_end"] == "2027-12-31"
    assert status["provisional_days"] == 243
    assert status["provisional_range"] == {"start": "2027-01-04",
                                           "end": "2027-12-31"}
    # 权威段仅滞后 4 天：只出提示，不升级为 warning
    assert status["authoritative_stale_days"] == 4
    assert status["notice_level"] == "info"
    notice = status["provisional_notice"]
    assert pc.SOURCE in notice
    assert "待交易所年度休市公告发布后由 official_future 替换" in notice
    assert "不升级为 error" in notice


def test_stale_authoritative_end_escalates_notice(tmp_path: Path) -> None:
    """权威段停滞超过阈值（30 天）：提示升级为 warning。"""
    _write_root(tmp_path)
    _write_provisional(tmp_path, pc.build_payload(generated_at="2026-12-06T00:00:00"))

    status = coverage_status(tmp_path, as_of=date(2027, 2, 1))
    assert status["authoritative_end"] == "2026-12-02"
    assert status["authoritative_stale_days"] == 61
    assert status["notice_level"] == "warning"
    assert status["warning"] is True


def test_no_provisional_has_no_notice(tmp_path: Path) -> None:
    """无临时段：临时字段为 0/None，且不产生提示。"""
    _write_root(tmp_path, official_end=date(2027, 12, 31))

    status = coverage_status(tmp_path, as_of=date(2026, 12, 6))
    assert status["provisional"] is False
    assert status["provisional_days"] == 0
    assert status["provisional_range"] is None
    assert status["provisional_notice"] is None
    assert status["notice_level"] is None


def test_authoritative_dates_excludes_provisional(tmp_path: Path) -> None:
    """``authoritative_dates()`` 只含权威段（指数并集 − 台账 closed），不含推算段。"""
    _write_root(tmp_path)
    _write_provisional(tmp_path, pc.build_payload(generated_at="2026-12-06T00:00:00"))

    cal = get_calendar(tmp_path, as_of=date(2026, 12, 6))
    assert cal.provisional is True
    assert cal.authoritative_dates() == (date(2026, 12, 1), date(2026, 12, 2))
    assert date(2027, 1, 4) in cal.dates
    assert date(2027, 1, 4) not in cal.authoritative_dates()


def test_build_payload_follows_official_notice() -> None:
    payload = pc.build_payload(generated_at="2026-12-06T00:00:00")
    dates = {date.fromisoformat(d) for d in payload["trading_dates"]}

    # 国务院通知：元旦、春节、清明、劳动节、端午、中秋、国庆的休市工作日
    for day in (
        date(2027, 1, 1),
        date(2027, 2, 5),
        date(2027, 2, 8),
        date(2027, 2, 9),
        date(2027, 2, 10),
        date(2027, 2, 11),
        date(2027, 2, 12),
        date(2027, 4, 5),
        date(2027, 5, 3),
        date(2027, 5, 4),
        date(2027, 5, 5),
        date(2027, 6, 9),
        date(2027, 9, 15),
        date(2027, 10, 1),
        date(2027, 10, 4),
        date(2027, 10, 5),
        date(2027, 10, 6),
        date(2027, 10, 7),
    ):
        assert day not in dates, day
    # 休市结束后的首个工作日、以及年末最后一天仍可交易
    for day in (
        date(2027, 1, 4),
        date(2027, 2, 15),
        date(2027, 10, 8),
        date(2027, 12, 31),
    ):
        assert day in dates, day

    assert payload["provisional"] is True
    assert payload["source"].startswith("provisional:")
    assert payload["trading_day_count"] == len(dates) == 243
    assert payload["uncertain_dates"] == []
    assert GOV_NOTICE_URL in {item["url"] for item in payload["sources"]}
    # 周末调休上班日交易所仍休市，不得进入交易日
    for day in (
        date(2027, 1, 31),
        date(2027, 2, 14),
        date(2027, 5, 8),
        date(2027, 9, 26),
        date(2027, 10, 9),
    ):
        assert day not in dates, day
