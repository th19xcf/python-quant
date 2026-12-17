"""巨潮公告时间线：同一生效日多份公告必须归并成一个状态。

回归背景：2026-12-17 d7 历史一致性检查（--strict）报 `st_intervals` 顺序错 25 条，
全部是 ``end_date = start_date - 1 天`` 的倒置空区间。「实施退市风险警示及继续
实施其他风险警示」被解析成 *st、st 两段同日起点，前一段被后一段减一天闭合。
"""
from datetime import date

from src.data import st_history


def _timeline(events: list[tuple[date, str, str]]) -> list[tuple[date, str]]:
    segments, _ = st_history._cninfo_timeline(
        '600136.SH', events, date(2000, 1, 1), date(2026, 12, 17))
    return segments


def test_same_day_impl_takes_highest_flag() -> None:
    day = date(2023, 4, 28)
    events = [
        (date(2022, 5, 6), st_history.FLAG_ST, 'impl'),
        (day, st_history.FLAG_STAR, 'impl'),
        (day, st_history.FLAG_ST, 'impl'),
    ]
    assert _timeline(events) == [
        (date(2022, 5, 6), st_history.FLAG_ST),
        (day, st_history.FLAG_STAR),
    ]


def test_same_day_lift_then_impl_downgrades() -> None:
    day = date(2022, 5, 20)
    events = [
        (date(2021, 4, 29), st_history.FLAG_STAR, 'impl'),
        (day, st_history.FLAG_STAR, 'lift'),
        (day, st_history.FLAG_ST, 'impl'),
    ]
    assert _timeline(events) == [
        (date(2021, 4, 29), st_history.FLAG_STAR),
        (day, st_history.FLAG_ST),
    ]


def test_same_day_impl_without_lift_replaces_state() -> None:
    day = date(2022, 5, 20)
    events = [
        (date(2021, 4, 29), st_history.FLAG_STAR, 'impl'),
        (day, st_history.FLAG_ST, 'impl'),
    ]
    assert _timeline(events) == [
        (date(2021, 4, 29), st_history.FLAG_STAR),
        (day, st_history.FLAG_ST),
    ]


def test_lift_only_closes_interval_and_no_reversed_rows() -> None:
    events = [
        (date(2021, 4, 29), st_history.FLAG_STAR, 'impl'),
        (date(2024, 7, 4), st_history.FLAG_STAR, 'lift'),
    ]
    segments = _timeline(events)
    assert segments == [
        (date(2021, 4, 29), st_history.FLAG_STAR),
        (date(2024, 7, 4), ''),
    ]
    rows = st_history._segments_to_intervals(
        '600518.SH', segments, date(2026, 12, 17), date(2026, 12, 17),
        st_history.SOURCE_CNINFO)
    assert [(row['start_date'], row['end_date']) for row in rows] == [
        (date(2021, 4, 29), date(2024, 7, 3))]
