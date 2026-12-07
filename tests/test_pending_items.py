"""待证/挂起项状态变化监控（src.data.quality.pending_items）测试。"""

from __future__ import annotations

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


def _run(root: Path, state: Path, a11: int = 1183) -> PendingResult:
    return run_pending_state_check(root, a11, _ASOF, state_path=state)


def test_pending_state_quiet_when_unchanged(tmp_path: Path) -> None:
    root = _make_root(tmp_path)
    state = tmp_path / 'state.json'
    first = _run(root, state)
    assert first.status == 'baseline'
    second = _run(root, state)
    assert second.status == 'pass'
    assert second.changes == []
    assert second.counts['td_a12_unresolved_rows'] == 9
    assert second.counts['td_a12_600691_can_buy'] is True
    assert second.counts['dividend_missing_ex_date_rows'] == 2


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
    changed = _run(root, state, a11=1180)
    assert changed.status == 'changed'
    by_item = {change.item: change for change in changed.changes}
    assert by_item['td_a12_unresolved_rows'].before == 9
    assert by_item['td_a12_unresolved_rows'].after == 8
    assert by_item['dividend_missing_ex_date_rows'].after == 1
    assert by_item['a11_factor_without_action_rows'].after == 1180

    again = _run(root, state, a11=1180)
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


def test_dataset_health_entry_invokes_pending_check(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from tools import dataset_health_check as dh

    calls: dict[str, int] = {}

    def fake_check(contract, root, today, ledger):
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
        return PendingResult(counts={'a11_factor_without_action_rows': a11_unmatched},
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
