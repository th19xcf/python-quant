"""表级更新频率契约回归测试（2026-12-06）。

覆盖：
- 契约覆盖 dataset_health / freshness_config / 表级体检的全部表；
- 每类频率各一条正常与一条真陈旧用例；
- 未标注表按最严格日更口径并输出显式告警；
- 例外台账（session_ledger）不再被当日更表误报。
"""

from __future__ import annotations

from dataclasses import replace
from datetime import date
from types import SimpleNamespace

import pytest

from src.data.dataset_contracts import contract_for_key, contract_keys
from src.data.quality import freshness as fq
from src.data.quality import freshness_contract as fc
from tools.dataset_health_check import _check_freshness, _observe_members, check_dataset

TODAY = date(2026, 12, 6)

#: ``_freshness_tables.TABLE_SPECS`` 的 rel_path -> 契约 key
TABLE_SPEC_KEYS = {
    'factors/stock_dividend.parquet': 'stock_dividend',
    'factors/stock_adj_factor.parquet': 'stock_adj_factor',
    'meta/breadth/breadth_daily.parquet': 'breadth_daily',
    'meta/financials/valuation_daily.parquet': 'valuation_daily',
    'meta/events/events.parquet': 'events',
    'factors/fund_dividend.parquet': 'fund_dividend',
    'meta/fund_basic.parquet': 'fund_basic',
    'meta/index_basic.parquet': 'index_basic',
    'meta/stock_basic.parquet': 'stock_basic',
    'meta/st/st_intervals.parquet': 'st_intervals',
    'meta/st/st_coverage.parquet': 'st_coverage',
    'meta/multi_asset/etf_pool.parquet': 'etf_pool',
}


def test_contract_covers_all_dataset_health_tables():
    assert fc.missing_keys(contract_keys()) == []


def test_contract_covers_freshness_config_tables():
    config = fq.load_config()
    aliases = {'limit_board_daily': 'limit_daily', 'stock_margin_detail': 'margin_detail'}
    keys = sorted({aliases.get(str(item['key']), str(item['key']))
                   for item in config['datasets']})
    assert fc.missing_keys(keys) == []


def test_contract_covers_table_level_specs():
    from src.data.quality._freshness_tables import TABLE_SPECS  # noqa: PLC0415

    assert {spec.rel_path for spec in TABLE_SPECS} == set(TABLE_SPEC_KEYS)
    assert fc.missing_keys(sorted(TABLE_SPEC_KEYS.values())) == []


def test_migrated_tables_match_existing_contract_semantics():
    ledger = fc.require_entry('session_ledger')
    assert (ledger.frequency, ledger.freshness_rule, ledger.freshness_source) == (
        'ledger', 'lag_days', 'manifest_generated_at')
    assert ledger.max_lag_days == 35

    month_end = fc.require_entry('index_valuation')
    contract = contract_for_key('index_valuation')
    assert (month_end.frequency, month_end.freshness_rule) == ('monthly', 'month_end')
    assert month_end.freshness_rule == contract.freshness_rule
    assert month_end.max_lag_days == contract.max_lag_days


def _run(key: str, *, max_date: date | None = None, refresh: date | None = None,
         payload: dict | None = None, content_max: date | None = None,
         reference_max: date | None = None,
         exemptions: dict[str, dict] | None = None,
         today: date = TODAY) -> tuple[dict, list[dict[str, str]]]:
    entry = fc.require_entry(key)
    contract = SimpleNamespace(key=key, manifest='meta/probe/manifest.json')
    result: dict = {}
    findings: list[dict[str, str]] = []
    _check_freshness(contract, entry, payload, max_date, refresh, today, result, findings,
                     content_max=content_max, reference_max=reference_max,
                     exemptions=exemptions)
    return result, findings


@pytest.mark.parametrize('key, kwargs, expect_stale, expect_lag', [
    # 日更：5 天窗口
    ('quotes_index', {'max_date': date(2026, 12, 4)}, False, 2),
    ('quotes_index', {'max_date': date(2026, 11, 20)}, True, 16),
    # 周更：10 天窗口
    ('cn_bond_index', {'max_date': date(2026, 11, 30)}, False, 6),
    ('cn_bond_index', {'max_date': date(2026, 11, 1)}, True, 35),
    # 月更：35 天窗口
    ('etf_pool', {'max_date': date(2026, 11, 30)}, False, 6),
    ('etf_pool', {'max_date': date(2026, 10, 1)}, True, 66),
    # 季更：200 天窗口
    ('financials_income', {'max_date': date(2026, 9, 30)}, False, 67),
    ('financials_income', {'max_date': date(2026, 1, 1)}, True, 339),
    # 派生表：内容末日 vs 参考源末日（lag=参考-内容）
    ('events', {'content_max': date(2026, 12, 1), 'reference_max': date(2026, 12, 6)},
     False, 5),
    ('events', {'content_max': date(2026, 8, 1), 'reference_max': date(2026, 12, 6)},
     True, 127),
    # 例外台账：按 manifest 生成时间，35 天窗口
    ('session_ledger', {'payload': {'generated_at': '2026-12-02'}}, False, 4),
    ('session_ledger', {'payload': {'generated_at': '2026-09-01'}}, True, 96),
])
def test_each_frequency_has_normal_and_stale_case(key, kwargs, expect_stale, expect_lag):
    result, findings = _run(key, **kwargs)
    stale = [f for f in findings if f['kind'] == 'stale']
    assert bool(stale) is expect_stale
    assert result['lag_days'] == expect_lag
    if expect_stale:
        assert stale[0]['level'] == 'error'


def test_month_end_monthly_is_not_judged_by_calendar_lag():
    result, findings = _run('index_valuation', max_date=date(2026, 11, 30))
    assert not [f for f in findings if f['kind'] == 'stale']
    assert result['freshness_due'] == '2026-11-30'


def test_unlabeled_table_uses_strict_fallback_and_warns(tmp_path):
    probe = replace(contract_for_key('quotes_stock'), key='__unlabeled_probe__',
                    pattern='nope/*.parquet')
    result = check_dataset(probe, tmp_path, TODAY, {})
    unlabeled = [f for f in result['findings'] if f['kind'] == 'unlabeled_freshness']
    assert unlabeled and unlabeled[0]['level'] == 'warn'
    assert result['frequency'] == 'daily'
    assert fc.require_entry('__unlabeled_probe__').labeled is False
    assert fc.require_entry('__unlabeled_probe__').max_lag_days == 5


def test_exception_ledger_not_treated_as_daily(tmp_path):
    """台账 max_date 停在旧例外日不报 stale；只有 manifest 重建停摆才报。"""
    entry = fc.require_entry('session_ledger')
    assert entry.frequency == 'ledger'
    _, fresh = _run('session_ledger', max_date=date(2020, 1, 5),
                    payload={'generated_at': '2026-12-02'})
    assert not [f for f in fresh if f['kind'] == 'stale']
    _, stale = _run('session_ledger', max_date=date(2020, 1, 5),
                    payload={'generated_at': '2026-10-01'})
    assert [f for f in stale if f['kind'] == 'stale']


def test_derived_table_judged_against_reference_not_today():
    """内容停在旧日但参考源也停在同一日时判 ok，不按观察日误判失鲜。"""
    result, findings = _run('st_supplement_intervals',
                            content_max=date(2026, 12, 7),
                            reference_max=date(2026, 12, 7))
    assert result['judge_type'] == 'derived'
    assert result['lag_days'] == 0
    assert not [f for f in findings if f['kind'] == 'stale']


def test_fund_corporate_actions_scope_stall_is_surfaced():
    """内容停在 2025-03-19、基金行情已到 2026-12-07：派生判定必须报失鲜。"""
    result, findings = _run('fund_corporate_actions',
                            content_max=date(2025, 3, 19),
                            reference_max=date(2026, 12, 7))
    stale = [f for f in findings if f['kind'] == 'stale']
    assert stale and stale[0]['level'] == 'error'
    assert result['lag_days'] > 90


def test_snapshot_member_observation_detects_change_and_static():
    state: dict = {}
    first = _observe_members('k', ('aaa', 3), state, date(2026, 12, 1))
    assert first['change'] == 'baseline'
    second = _observe_members('k', ('bbb', 3), state, date(2026, 12, 8))
    assert second['change'] == 'changed'
    third = _observe_members('k', ('bbb', 3), state, date(2026, 12, 15))
    assert third['change'] == 'unchanged' and third['static_days'] == 7


_EXEMPTION = {
    'key': 'index_membership',
    'gap_id': 'G-165',
    'blockers': ['max_lag'],
    'reason': 'tushare index_weight 2026-11 月末快照源端全空',
    'review_by': '2027-02-01',
}


def test_index_weight_monthly_declares_exemption_key():
    """保鲜表必须指向既有豁免登记 key，不新造一套豁免机制。"""
    assert fc.require_entry('index_weight_monthly').exemption_key == 'index_membership'


def test_index_weight_monthly_exempted_while_valid():
    """豁免有效期内：只报 freshness_exempted，不出 stale / freshness_lag。"""
    result, findings = _run(
        'index_weight_monthly', content_max=date(2026, 10, 30),
        reference_max=date(2027, 1, 1), today=date(2027, 1, 4),
        exemptions={'index_membership': _EXEMPTION})
    assert not [f for f in findings if f['kind'] in ('stale', 'freshness_lag')]
    exempted = [f for f in findings if f['kind'] == 'freshness_exempted']
    assert exempted and exempted[0]['level'] == 'info'
    assert result['exemption']['gap_id'] == 'G-165'
    assert result['lag_days'] == 63


def test_index_weight_monthly_expired_exemption_reports_stale():
    """豁免过期后照常按阈值报错。"""
    expired = {**_EXEMPTION, 'review_by': '2026-12-31'}
    result, findings = _run(
        'index_weight_monthly', content_max=date(2026, 10, 30),
        reference_max=date(2027, 1, 1), today=date(2027, 1, 4),
        exemptions={'index_membership': expired})
    stale = [f for f in findings if f['kind'] == 'stale']
    assert stale and stale[0]['level'] == 'error'
    assert 'exemption' not in result


def test_index_weight_monthly_without_exemption_reports_stale():
    """无豁免登记时照常报错。"""
    result, findings = _run(
        'index_weight_monthly', content_max=date(2026, 10, 30),
        reference_max=date(2027, 1, 1), today=date(2027, 1, 4),
        exemptions={})
    stale = [f for f in findings if f['kind'] == 'stale']
    assert stale and stale[0]['level'] == 'error'
    assert 'exemption' not in result
