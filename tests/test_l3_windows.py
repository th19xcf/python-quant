"""L3 窗口与观测构造（tools/l3_windows.py）的定向测试。"""

import json
from datetime import date, timedelta

import polars as pl
import pytest

from tools import l3_contract as contract
from tools import l3_frozen_sample as freeze
from tools import l3_windows as windows


def _weekdays(start: date, count: int) -> list[date]:
    days: list[date] = []
    current = start
    while len(days) < count:
        if current.weekday() < 5:
            days.append(current)
        current += timedelta(days=1)
    return days


def _frame(days):
    return pl.DataFrame({
        'date': list(days),
        'close': [100.0 + index for index in range(len(days))],
    })


def _frozen(series):
    codes = sorted(series)
    start = min(min(days) for days in series.values())
    end = max(max(days) for days in series.values())
    spec = {
        'hold_period_h': 1,
        'signal_definition': {'input_fields': ['close']},
        'stock_universe': {'codes': codes, 'start': start.isoformat()},
    }

    def provider(requested, _start, _end, _frequency, _adjustment, _as_of):
        return {code: _frame(series[code]) for code in requested}

    return freeze.build_frozen_sample(spec, end.isoformat(), provider=provider)


def _frames(series):
    return {code: _frame(days) for code, days in series.items()}


def _single(days):
    return _frozen({'510050.SH': days})


def test_identities_and_evidence_keys_for_clean_sample():
    days = _weekdays(date(2024, 1, 2), 120)
    result = windows.build_windows(
        _single(days), _frames({'510050.SH': days}), h=1,
        segment_rule='alternative_three',
        segment_boundaries=[days[40].isoformat(), days[80].isoformat()])

    assert result['K_full'] == 120
    assert result['K_void'] == 0
    assert result['K'] == 120
    assert result['T_eff'] == 120
    assert result['tail_days'] == 0
    assert result['shift_count'] == 119
    assert result['K_seg'] == [41, 40, 39]
    assert result['K_void_seg'] == [0, 0, 0]
    assert result['K'] == result['T_eff'] // result['h']
    assert sum(result['K_seg']) == result['K']
    assert sum(result['K_void_seg']) == result['K_void']
    assert result['K_full'] == result['K'] + result['K_void']
    assert result['data_sufficient'] is True
    assert result['unfreeze'] == 'none'

    evidence = windows.window_evidence(result)
    assert set(evidence) == set(windows.WINDOW_EVIDENCE_KEYS)
    assert set(evidence) <= set(contract.EVIDENCE_FIELDS)


def test_windows_include_head_and_tail_and_drop_tail_days():
    days = _weekdays(date(2024, 1, 2), 100)
    result = windows.build_windows(
        _single(days), _frames({'510050.SH': days}), h=3)

    assert result['K_full'] == 33
    assert result['tail_days'] == 1
    first = result['windows'][0]
    last = result['windows'][-1]
    assert first['days'] == [day.isoformat() for day in days[0:3]]
    assert last['days'] == [day.isoformat() for day in days[96:99]]
    assert days[-1].isoformat() not in last['days']


def test_single_day_window_aligns_signal_to_previous_trading_day():
    days = _weekdays(date(2024, 1, 2), 40)
    result = windows.build_windows(
        _single(days), _frames({'510050.SH': days}), h=1,
        analysis_start=days[5])

    first = result['windows'][0]
    assert first['start'] == first['end'] == days[5].isoformat()
    assert first['signal_date'] == days[4].isoformat()
    assert all(item['days'][0] == item['days'][-1] for item in result['windows'])


def test_cross_holiday_and_cross_year_split_by_trading_day_index():
    days = [date(2024, 12, 3) + timedelta(days=offset) for offset in range(40)]
    days += [date(2025, 1, 12) + timedelta(days=offset) for offset in range(50)]
    result = windows.build_windows(
        _single(days), _frames({'510050.SH': days}), h=3)

    crossing = [item for item in result['windows']
                if item['start'][:4] != item['end'][:4]]
    assert len(crossing) == 1
    assert crossing[0]['start'] == '2024-12-30'
    assert crossing[0]['end'] == '2025-01-01'
    assert result['K_full'] == 30


def test_segment_assignment_uses_window_start_date():
    days = [date(2015, 12, 1) + timedelta(days=offset) for offset in range(31)]
    days += [date(2016, 1, 4) + timedelta(days=offset) for offset in range(19)]
    result = windows.build_windows(
        _single(days), _frames({'510050.SH': days}), h=1)

    assert result['segment_boundaries'] == ['2015-12-31', '2020-12-31']
    assert result['K_seg'] == [31, 19, 0]
    by_day = {item['start']: item['segment'] for item in result['windows']}
    assert by_day['2015-12-31'] == 0
    assert by_day['2016-01-04'] == 1


def test_alternative_three_uses_registered_boundaries():
    days = _weekdays(date(2024, 1, 2), 120)
    boundaries = [days[40], days[80]]
    result = windows.build_windows(
        _single(days), _frames({'510050.SH': days}), h=1,
        segment_rule='alternative_three',
        segment_boundaries=[day.isoformat() for day in boundaries])

    assert result['segment_rule'] == 'alternative_three'
    assert result['K_seg'] == [41, 40, 39]
    with pytest.raises(windows.WindowError, match='必须给出两个内部分界日'):
        windows.build_windows(
            _single(days), _frames({'510050.SH': days}), h=1,
            segment_rule='alternative_three')


def test_hold_period_above_floor_fails_explicitly():
    days = _weekdays(date(2024, 1, 2), 20)
    with pytest.raises(windows.WindowDataError, match='超过'):
        windows.build_windows(
            _single(days), _frames({'510050.SH': days}), h=1)


def test_all_void_windows_fail_explicitly():
    days = _weekdays(date(2024, 1, 2), 120)
    series = {'510050.SH': days, '510300.SH': days}
    with pytest.raises(windows.WindowDataError, match='全部作废'):
        windows.build_windows(
            _frozen(series), _frames(series), h=1, line='cs_top_decile_long',
            min_valid_stocks=3)


def test_void_ratio_over_thirty_percent_marks_data_insufficient():
    days = _weekdays(date(2024, 1, 2), 300)
    series = {'510050.SH': days, '510300.SH': days}
    truncated = {'510050.SH': days[:150], '510300.SH': days}
    result = windows.build_windows(
        _frozen(series), _frames(truncated), h=1,
        line='cs_top_decile_long', min_valid_stocks=2,
        segment_rule='alternative_three',
        segment_boundaries=[days[30].isoformat(), days[100].isoformat()])

    assert result['K_void'] == 150
    assert result['K_void_ratio'] == pytest.approx(0.5)
    assert result['K_seg'] == [31, 70, 49]
    assert 'void_ratio_gt_30pct' in result['data_insufficient_reasons']
    assert result['data_state'] == '数据不足'
    assert result['unfreeze'] == 'extend_data'


def test_suspension_over_five_days_voids_window():
    days = _weekdays(date(2024, 1, 2), 240)
    missing = set(days[96:102])
    series = {'510050.SH': days, '510300.SH': days}
    primary = [day for day in days if day not in missing]
    frames = {'510050.SH': _frame(primary), '510300.SH': _frame(days)}
    result = windows.build_windows(
        _frozen(series), frames, h=6, primary_symbol='510050.SH')

    void = [item for item in result['windows'] if item['void']]
    assert len(void) == 1
    assert void[0]['index'] == 16
    assert void[0]['void_reason'] == 'suspended_over_5d'


def test_delisting_voids_remaining_windows():
    days = _weekdays(date(2024, 1, 2), 120)
    series = {'510050.SH': days, '510300.SH': days}
    frames = {'510050.SH': _frame(days[:100]), '510300.SH': _frame(days)}
    result = windows.build_windows(
        _frozen(series), frames, h=2, primary_symbol='510050.SH')

    assert result['K_full'] == 60
    assert result['K_void'] == 10
    assert {item['void_reason'] for item in result['windows'] if item['void']} \
        == {'delisted_in_window'}
    assert result['windows'][49]['void'] is False


def test_repeated_build_is_byte_identical():
    days = _weekdays(date(2024, 1, 2), 120)
    frozen = _single(days)
    frames = _frames({'510050.SH': days})
    first = windows.build_windows(frozen, frames, h=2)
    second = windows.build_windows(frozen, frames, h=2)
    assert json.dumps(first, sort_keys=True) == json.dumps(second, sort_keys=True)


def test_dates_outside_frozen_interval_fail_explicitly():
    days = _weekdays(date(2024, 1, 2), 120)
    extra = days + [days[-1] + timedelta(days=1)]
    with pytest.raises(windows.WindowDataError, match='越出冻结区间'):
        windows.build_windows(
            _single(days), _frames({'510050.SH': extra}), h=1)


def test_lookback_window_stays_inside_frozen_sample():
    days = _weekdays(date(2024, 1, 2), 40)
    result = windows.build_windows(
        _single(days), _frames({'510050.SH': days}), h=1,
        analysis_start=days[5], lookback=5)
    first = result['windows'][0]
    assert first['observation_start'] == days[0].isoformat()
    assert first['observation_end'] == days[4].isoformat()

    with pytest.raises(windows.WindowDataError, match='观察窗口'):
        windows.build_windows(
            _single(days), _frames({'510050.SH': days}), h=1,
            analysis_start=days[2], lookback=5)
