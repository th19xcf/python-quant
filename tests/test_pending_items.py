"""待证/挂起项状态变化监控（src.data.quality.pending_items）测试。"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest

from src.data.quality.pending_items import (
    TD_A12_ROWS,
    PendingResult,
    run_pending_state_check,
)

# 生产常量已于 2026-12-07 全部定案清空；这里用本地代表键覆盖分组逻辑，
# 避免测试依赖某批真实待证行是否仍在数据里。
_TEST_SHARE_PENDING = (('002175.SZ', date(2015, 8, 4)),
                       ('002289.SZ', date(2014, 4, 17)))
_TEST_RATIO_MISMATCH = (('600114.SH', date(2026, 1, 7)),)

_ASOF = date(2026, 12, 7)
_LIMIT_SCHEMA = {
    'trade_date': pl.Date,
    'ts_code': pl.Utf8,
    'limit_basis': pl.Utf8,
    'can_buy': pl.Boolean,
}
_DIV_SCHEMA = {
    'ts_code': pl.Utf8,
    'report_date': pl.Utf8,
    'ex_date': pl.Date,
    'cash_div': pl.Float64,
    'share_div': pl.Float64,
    'progress': pl.Utf8,
}


def _limit_rows(basis: str = 'g_share_unresolved',
                can_buy_600691: bool = True) -> list[dict]:
    return [
        {'trade_date': day, 'ts_code': code, 'limit_basis': basis,
         'can_buy': (can_buy_600691 if code == '600691.SH' else True)}
        for day, code in TD_A12_ROWS
    ]


def _dividend_rows(missing: int = 2, progress: str | None = None) -> list[dict]:
    rows = [
        {'ts_code': f'00000{i}.SZ', 'report_date': '2020-06-30',
         'ex_date': None, 'cash_div': 1.0, 'share_div': 0.0,
         'progress': progress}
        for i in range(missing)
    ]
    rows.append({'ts_code': '600000.SH', 'report_date': '2020-06-30',
                 'ex_date': date(2020, 7, 1), 'cash_div': 1.0,
                 'share_div': 0.0, 'progress': '实施分配'})
    return rows


def _grouped_dividend_rows() -> list[dict]:
    """覆盖 TD-A-13 五档分组：2 送转待证 / 1 比例不符 / 2 待实施 / 1 预披露 / 1 其他。"""
    rows = [
        {'ts_code': code, 'report_date': day.isoformat(), 'ex_date': None,
         'cash_div': 0.1, 'share_div': 1.0, 'progress': None}
        for code, day in _TEST_SHARE_PENDING
    ]
    code, day = _TEST_RATIO_MISMATCH[0]
    rows.append({'ts_code': code, 'report_date': day.isoformat(),
                 'ex_date': None, 'cash_div': 0.1, 'share_div': 0.0,
                 'progress': None})
    rows += [
        {'ts_code': '600001.SH', 'report_date': '2026-06-30', 'ex_date': None,
         'cash_div': 0.2, 'share_div': 0.0, 'progress': '董事会决议通过'},
        {'ts_code': '600002.SH', 'report_date': '2026-06-30', 'ex_date': None,
         'cash_div': 0.2, 'share_div': 0.0, 'progress': '董事会决议通过'},
        {'ts_code': '600003.SH', 'report_date': '2026-06-30', 'ex_date': None,
         'cash_div': 0.2, 'share_div': 0.0, 'progress': '股东大会决议通过'},
        {'ts_code': '600004.SH', 'report_date': '2014-04-26', 'ex_date': None,
         'cash_div': 0.1, 'share_div': 0.0, 'progress': None},
    ]
    return rows


def _make_root(tmp_path: Path, limit_rows: list[dict] | None = None,
               dividend_rows: list[dict] | None = None) -> Path:
    limit_dir = tmp_path / 'meta' / 'limit' / 'daily'
    limit_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(limit_rows if limit_rows is not None else _limit_rows(),
                 schema=_LIMIT_SCHEMA).write_parquet(
                     limit_dir / 'limit_daily_202601.parquet')
    div_dir = tmp_path / 'factors'
    div_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(dividend_rows if dividend_rows is not None else _dividend_rows(),
                 schema=_DIV_SCHEMA).write_parquet(
                     div_dir / 'stock_dividend.parquet')
    return tmp_path


def _make_extended_root(tmp_path: Path,
                        dividend_rows: list[dict] | None = None,
                        a11_pending: int = 2,
                        a11_resolved: int = 1) -> Path:
    """补齐六类外部缺口所需的本地文件。"""
    root = _make_root(
        tmp_path,
        dividend_rows=(dividend_rows if dividend_rows is not None
                       else _grouped_dividend_rows()))
    ledger_dir = root / 'meta' / 'dividend_status'
    ledger_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ts_code': ['600083.SH', '600146.SH', '920680.BJ', '600000.SH'],
        'status': ['unconfirmed_coverage', 'unconfirmed_coverage',
                   'unconfirmed_coverage', 'confirmed_no_dividend'],
    }).write_parquet(ledger_dir / 'no_dividend_ledger.parquet')
    registry = root / 'meta' / 'registry'
    registry.mkdir(parents=True, exist_ok=True)
    codes = [f'90000{i}.BJ' for i in range(a11_pending)]
    resolved = [f'80000{i}.SZ' for i in range(a11_resolved)]
    pl.DataFrame({
        'ts_code': codes + resolved,
        'status': (['pending_external'] * a11_pending
                   + ['resolved'] * a11_resolved),
    }).write_csv(registry / 'a11_factor_without_action_20261207.csv')
    coverage_dir = root / 'meta' / 'st' / 'raw'
    coverage_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'verification': ['unverified', 'unverified', 'indirect', None],
    }).write_parquet(coverage_dir / 'reviewed_coverage.parquet')
    cal_dir = root / 'meta' / 'trading_calendar'
    cal_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({'trade_date': [date(2026, 12, 31)]}).write_parquet(
        cal_dir / 'official_future.parquet')
    payload = {
        'provisional': True,
        'source': 'provisional:test',
        'trading_dates': ['2027-01-04', '2027-01-05', '2027-01-06'],
    }
    (cal_dir / 'provisional_future.json').write_text(
        json.dumps(payload), encoding='utf-8')
    return root


def _run(root: Path, state: Path, a11: int = 3) -> PendingResult:
    return run_pending_state_check(root, a11, _ASOF, state_path=state)


@pytest.fixture
def grouped_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    """把已清空的送转/比例待证常量替换为测试代表键。"""
    import src.data.quality.pending_items as pi
    monkeypatch.setattr(pi, 'SHARE_PENDING_KEYS', _TEST_SHARE_PENDING)
    monkeypatch.setattr(pi, 'RATIO_MISMATCH_KEYS', _TEST_RATIO_MISMATCH)


def test_pending_state_quiet_when_unchanged(tmp_path: Path) -> None:
    root = _make_root(tmp_path)
    state = tmp_path / 'state.json'
    first = _run(root, state)
    assert first.status == 'baseline'
    second = _run(root, state)
    assert second.status == 'pass'
    assert second.changes == []
    assert second.anomalies == []
    assert second.counts['td_a12_unresolved_rows'] == 9
    assert second.counts['td_a12_600691_can_buy'] is True
    assert second.counts['dividend_missing_ex_date_rows'] == 2


def test_pending_state_reads_all_external_gap_counts(
        tmp_path: Path, grouped_keys: None) -> None:
    root = _make_extended_root(tmp_path)
    result = _run(root, tmp_path / 'state.json', a11=3)
    counts = result.counts
    assert counts['dividend_unconfirmed_coverage_codes'] == 3
    assert counts['td_a12_unresolved_rows'] == 9
    assert counts['a11_factor_without_action_rows'] == 2
    assert counts['a11_residual_codes'] == 2
    assert counts['a11_live_unmatched_rows'] == 3
    assert counts['a11_registry_rows'] == 3
    assert counts['dividend_missing_ex_date_rows'] == 7
    assert counts['dividend_missing_share_pending_rows'] == 2
    assert counts['dividend_missing_ratio_mismatch_rows'] == 1
    assert counts['dividend_missing_waiting_implement_rows'] == 2
    assert counts['dividend_missing_pre_disclosed_rows'] == 1
    assert counts['dividend_missing_not_processed_rows'] == 1
    assert counts['calendar_provisional_trading_days'] == 3
    assert counts['calendar_provisional_active'] is True
    assert counts['calendar_official_remaining_days'] == 24
    assert counts['st_unverified_coverage_rows'] == 2


def test_unconfirmed_coverage_counts_codes_without_delisted_filter(
        tmp_path: Path) -> None:
    """计数按 ts_code 去重，且不隐含退市过滤（键名不再写 delisted）。"""
    root = _make_extended_root(tmp_path)
    pl.DataFrame({
        'ts_code': ['600083.SH', '600146.SH', '600146.SH', '600001.SH',
                    '600000.SH'],
        'kind': ['个股', '个股', '个股', 'ETF', '个股'],
        'status': ['unconfirmed_coverage', 'unconfirmed_coverage',
                   'unconfirmed_coverage', 'unconfirmed_coverage',
                   'confirmed_no_dividend'],
    }).write_parquet(
        root / 'meta' / 'dividend_status' / 'no_dividend_ledger.parquet')
    counts = _run(root, tmp_path / 'state.json', a11=3).counts
    assert 'dividend_unconfirmed_delisted_rows' not in counts
    # 600146 重复行只计 1 只；600001（ETF，未退市）同样计入
    assert counts['dividend_unconfirmed_coverage_codes'] == 3


def test_pending_state_excludes_marked_non_events(tmp_path: Path) -> None:
    rows = _dividend_rows(missing=3)
    rows[0]['progress'] = '已被替代'
    rows[1]['progress'] = '取消分配（终态）'
    root = _make_root(tmp_path, dividend_rows=rows)
    result = _run(root, tmp_path / 'state.json')
    assert result.counts['dividend_missing_ex_date_rows'] == 1


def test_pending_state_alerts_on_count_change(tmp_path: Path) -> None:
    root = _make_root(tmp_path)
    state = tmp_path / 'state.json'
    _run(root, state)

    _make_root(root, limit_rows=_limit_rows()[1:],
               dividend_rows=_dividend_rows(missing=1))
    changed = _run(root, state, a11=2)
    assert changed.status == 'changed'
    by_item = {change.item: change for change in changed.changes}
    assert by_item['td_a12_unresolved_rows'].before == 9
    assert by_item['td_a12_unresolved_rows'].after == 8
    assert by_item['dividend_missing_ex_date_rows'].after == 1
    assert by_item['a11_live_unmatched_rows'].after == 2

    again = _run(root, state, a11=2)
    assert again.status == 'pass'
    assert again.changes == []


def test_pending_state_alerts_when_marker_released(tmp_path: Path) -> None:
    root = _make_root(tmp_path)
    state = tmp_path / 'state.json'
    _run(root, state)

    _make_root(root, limit_rows=_limit_rows(basis='board',
                                            can_buy_600691=False))
    released = _run(root, state)
    assert released.status == 'changed'
    by_item = {change.item: change for change in released.changes}
    assert by_item['td_a12_unresolved_rows'].after == 0
    assert by_item['td_a12_unresolved_rows'].released is True
    assert by_item['td_a12_600691_can_buy'].after is False
    assert by_item['td_a12_600691_can_buy'].released is True
    assert '标记解除' in released.detail


def test_pending_state_flags_rise_as_local_checkable(
        tmp_path: Path, grouped_keys: None) -> None:
    root = _make_extended_root(tmp_path)
    state = tmp_path / 'state.json'
    _run(root, state, a11=3)

    rows = _grouped_dividend_rows()
    rows.append(dict(rows[0]))  # 送转待证同键重复行 -> 计数上升
    _make_extended_root(tmp_path, dividend_rows=rows)
    risen = _run(root, state, a11=3)
    assert risen.status == 'changed'
    assert risen.counts['dividend_missing_share_pending_rows'] == 3
    assert any('送转待证' in text and '本地可查' in text
               for text in risen.anomalies)
    assert any('本地可查' in line for line in risen.warning_lines())


def test_pending_state_flags_new_a11_rows_outside_registry(tmp_path: Path) -> None:
    root = _make_extended_root(tmp_path)
    result = _run(root, tmp_path / 'state.json', a11=5)
    assert any('A11 实时未匹配 5 行 > 登记表 pending 2 行' in text
               for text in result.anomalies)


def test_pending_state_a11_guard_uses_pending_not_registry_total(
        tmp_path: Path) -> None:
    """登记表总行远大于 pending 时，实时超出 pending 仍须报出（旧口径漏报）。"""
    root = _make_extended_root(tmp_path, a11_pending=2, a11_resolved=8)
    result = _run(root, tmp_path / 'state.json', a11=5)
    counts = result.counts
    assert counts['a11_registry_rows'] == 10
    assert counts['a11_factor_without_action_rows'] == 2
    assert any('A11 实时未匹配 5 行 > 登记表 pending 2 行' in text
               for text in result.anomalies)


def test_pending_state_flags_stale_registry_when_pending_exceeds_live(
        tmp_path: Path) -> None:
    """回填后实时已降、登记表未刷新：登记表 pending > 实时须报两套数。"""
    root = _make_extended_root(tmp_path, a11_pending=3, a11_resolved=1)
    result = _run(root, tmp_path / 'state.json', a11=1)
    assert any('A11 登记表 pending 3 行 > 实时未匹配 1 行' in text
               for text in result.anomalies)


def test_pending_state_no_alert_on_decrease(
        tmp_path: Path, grouped_keys: None) -> None:
    root = _make_extended_root(tmp_path)
    state = tmp_path / 'state.json'
    _run(root, state, a11=2)

    fewer = _grouped_dividend_rows()
    fewer = [row for row in fewer if row['ts_code'] != _TEST_SHARE_PENDING[0][0]]
    _make_extended_root(tmp_path, dividend_rows=fewer)
    dropped = _run(root, state, a11=2)
    assert dropped.status == 'changed'
    assert dropped.anomalies == []


def test_dataset_health_entry_invokes_pending_check(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from tools import dataset_health_check as dh

    calls: dict[str, int] = {}

    def fake_check(contract, root, today, ledger, *, resolver=None,
                   member_state=None):
        return {
            'key': contract.key, 'label': contract.label,
            'category': contract.category, 'partition': contract.partition,
            'path_pattern': contract.pattern, 'files': 1, 'rows': 1,
            'min_date': None, 'max_date': None, 'lag_days': None,
            'frequency': 'daily', 'freshness_rule': 'daily',
            'date_column': 'trade_date', 'null_rates': {}, 'findings': [],
            'status': 'ok',
        }

    def fake_pending(root, a11_unmatched, asof, state_path=None, out_dir=None):
        calls['pending'] = calls.get('pending', 0) + 1
        return PendingResult(counts={'a11_live_unmatched_rows': a11_unmatched},
                             status='pass', state_path=str(state_path),
                             detail='ok')

    monkeypatch.setattr(dh, 'check_dataset', fake_check)
    monkeypatch.setattr(dh, '_check_a11',
                        lambda root, out: SimpleNamespace(violations=0))
    monkeypatch.setattr(dh, 'run_pending_state_check', fake_pending)
    monkeypatch.setattr('src.data.dataset_contracts.unregistered_writers',
                        lambda: [])
    monkeypatch.setattr('src.data.raw_write_scan.scan_raw_writes', lambda: {
        'new_writes': False, 'tools_files': 0, 'tools_calls': 0,
        'src_files': 0, 'src_calls': 0, 'exempt_calls': 0,
        'doc_scope_calls': 0, 'baseline': 0, 'delta': 0})
    monkeypatch.setattr('src.data.quality.fund_price_basis.registry_consistency',
                        lambda root: [])

    rc = dh.main([
        '--root', str(tmp_path), '--only', 'quotes_index',
        '--out-dir', str(tmp_path / 'out'),
        '--pending-state', str(tmp_path / 'state.json'),
    ])
    assert calls.get('pending') == 1
    assert rc == 0
