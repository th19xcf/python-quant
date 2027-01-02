"""数据集频率/停更登记表的回归测试（对应 2026-11-29 时效核查）。"""

from datetime import date

from src.data.quality.dataset_cadence import (
    CADENCE,
    STALE,
    SW_INDUSTRY_NOTE,
    cadence_of,
    due,
    is_stale,
    stale_of,
)

EXPECTED_KEYS = {
    'fund_corporate_actions', 'etf_fee', 'index_weight_monthly', 'session_ledger',
    'st_namechange_intervals_tushare', 'fund_share_change', 'new_share',
    'universe_exclusions', 'cn_bond_index', 'cn_treasury_yield_curve',
    'cn_treasury_yield_10y', 'cn_credit_yield_curve', 'stock_shares', 'trading_calendar',
    'source_drift_probe',
}


def test_registry_covers_all_unscheduled_tables():
    assert set(CADENCE) == EXPECTED_KEYS
    for key, entry in CADENCE.items():
        assert entry.cadence in {'daily', 'weekly', 'monthly', 'event'}, key
        assert entry.gate in {'iso_week', 'iso_month', 'manual', 'auto'}, key
        assert entry.entrypoint.strip(), key
        assert entry.owner.strip(), key


def test_stale_entries_have_evidence_and_resume():
    assert set(STALE) <= set(CADENCE)
    for key, entry in STALE.items():
        assert entry.status in {'source_stalled', 'manual_not_wired', 'source_empty',
                                'standby_source'}, key
        assert date.fromisoformat(entry.since), key
        assert len(entry.evidence) > 20, key
        assert entry.resume.strip(), key
        assert is_stale(key) and stale_of(key).key == key


def test_due_gates():
    fri, next_mon = date(2026, 11, 27), date(2026, 11, 30)
    assert due('daily', date(2026, 11, 26), fri) is True
    assert due('daily', fri, fri) is False
    # 同一 ISO 周内不重建，跨周重建
    assert due('weekly', date(2026, 11, 24), fri) is False
    assert due('weekly', date(2026, 11, 20), fri) is True
    assert due('monthly', date(2026, 10, 30), fri) is True
    assert due('monthly', date(2026, 11, 2), fri) is False
    assert due('event', date(2020, 1, 1), fri) is False
    assert due('weekly', None, fri) is True
    assert due('daily', next_mon, next_mon) is False


def test_sw_note_states_our_gap_not_upstream():
    assert '2026-11-27' in SW_INDUSTRY_NOTE
    assert '不是上游停更' in SW_INDUSTRY_NOTE


def test_lookup_helpers():
    assert cadence_of('new_share').cadence == 'weekly'
    assert cadence_of('not_exists') is None
    assert not is_stale('new_share')
