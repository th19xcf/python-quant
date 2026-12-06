"""数据集体检三处修复的回归测试（2026-12-06）。

覆盖：
- session_ledger 新鲜度按 manifest.generated_at 判定（普通日不误报 stale）；
- quotes_* 目录 manifest 行数落后于磁盘时能报 manifest_lag；
- index_valuation 月末快照缺失后的补采重试判定；
- 申万指数写盘后回写 quotes/manifest.json（修复 manifest 滞后）。
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from src.data.dataset_contracts import contract_for_key
from tools.dataset_health_check import check_dataset


def _cast(frame: pl.DataFrame, contract) -> pl.DataFrame:
    mapping = {'Date': pl.Date, 'String': pl.String, 'Boolean': pl.Boolean}
    return frame.select([
        pl.col(name).cast(mapping[dtype]) if dtype in mapping else pl.col(name)
        for name, dtype in contract.dtypes.items()
    ])


def _session_ledger_root(tmp_path: Path, generated_at: str) -> Path:
    contract = contract_for_key('session_ledger')
    row = {
        'date': date(2020, 1, 5), 'status': 'closed', 'kind': 'nav_placeholder_weekend',
        'evidence': '夹具', 'source': 'manual', 'evidence_path': 'x',
        'effective_from': date(1990, 1, 1), 'effective_to': date(2099, 12, 31),
        'unresolved': False, 'decided_at': date(2026, 11, 13), 'note': None,
    }
    target = tmp_path / 'meta' / 'trading_calendar'
    target.mkdir(parents=True)
    _cast(pl.DataFrame([row]), contract).write_parquet(target / 'session_ledger.parquet')
    (target / 'manifest.json').write_text(
        json.dumps({'rows': 1, 'generated_at': generated_at}), encoding='utf-8')
    return tmp_path


def _ledger() -> dict:
    return {'datasets': {'session_ledger': {'last_write': {'max_date': '2020-01-05'}}}}


@pytest.mark.parametrize('generated_at, expect_stale', [
    ('2026-12-02T11:16:51+00:00', False),
    ('2026-10-01T00:00:00+00:00', True),
])
def test_session_ledger_freshness_uses_manifest(tmp_path, generated_at, expect_stale):
    """max_date 停在旧例外日不判 stale；manifest 重建时间落后才报 stale。"""
    root = _session_ledger_root(tmp_path, generated_at)
    result = check_dataset(contract_for_key('session_ledger'), root,
                           date(2026, 12, 6), _ledger())
    stale = [f for f in result['findings'] if f['kind'] == 'stale']
    assert bool(stale) is expect_stale
    assert result['freshness_basis'] == 'manifest.generated_at'
    assert result['status'] == ('error' if expect_stale else 'ok')


def test_quotes_index_manifest_lag_reported(tmp_path):
    """manifest 登记行数落后磁盘即报 manifest_lag；补齐后同一判定通过。"""
    contract = contract_for_key('quotes_index')
    frame = pl.DataFrame([{
        'date': date(2026, 12, 4), 'ts_code': '000001.SH', 'open': 1.0, 'high': 1.0,
        'low': 1.0, 'close': 1.0, 'pre_close': 1.0, 'volume': 1.0, 'amount': 1.0,
        'pct_chg': 0.0, 'change': 0.0, 'qfq_factor': 1.0, 'hfq_factor': 1.0,
    }])
    shard = tmp_path / 'quotes' / 'index' / 'sh' / '000001.SH.parquet'
    shard.parent.mkdir(parents=True)
    _cast(frame, contract).write_parquet(shard)
    manifest = tmp_path / 'quotes' / 'manifest.json'
    manifest.write_text(json.dumps({'universe': {'index': {'rows': 1}}}), encoding='utf-8')

    ok = check_dataset(contract, tmp_path, date(2026, 12, 6), {})
    assert not [f for f in ok['findings'] if f['kind'] == 'manifest_lag']

    manifest.write_text(json.dumps({'universe': {'index': {'rows': 2}}}), encoding='utf-8')
    lag = check_dataset(contract, tmp_path, date(2026, 12, 6), {})
    findings = [f for f in lag['findings'] if f['kind'] == 'manifest_lag']
    assert findings and '-1' in findings[0]['detail']


def _write_index_valuation(root: Path, last: date) -> None:
    target = root / 'meta' / 'index_valuation'
    target.mkdir(parents=True, exist_ok=True)
    pl.DataFrame([{'index_code': '000300.SH', 'trade_date': last}]).write_parquet(
        target / 'index_valuation.parquet')


def test_index_valuation_catchup_due(tmp_path, monkeypatch):
    """上一月末快照缺失且过宽限期要补采；补齐后不再触发。"""
    from tools import daily_update

    monkeypatch.setattr(daily_update, '_is_month_end_signal', lambda *_: False)
    monkeypatch.setattr(daily_update, '_last_trading_day_of_month',
                        lambda *_: date(2026, 11, 30))

    _write_index_valuation(tmp_path, date(2026, 10, 30))
    due, why = daily_update._index_valuation_due(tmp_path, date(2026, 12, 6))
    assert due and '补采重试' in why

    _write_index_valuation(tmp_path, date(2026, 11, 30))
    due, _ = daily_update._index_valuation_due(tmp_path, date(2026, 12, 6))
    assert not due

    # 上一月末后第 2 天仍在宽限期内，不提前触发
    due, why = daily_update._index_valuation_due(tmp_path, date(2026, 12, 2))
    assert not due and '窗口未到' in why


def test_sw_index_write_syncs_quotes_manifest(tmp_path):
    """申万指数写盘后立即回写总账，不再等到下一次 build/manifest 步。"""
    from tools.build_sw_industry_index import _sync_quotes_manifest

    contract = contract_for_key('quotes_index')
    frame = pl.DataFrame([
        {'date': date(2026, 12, 3), 'ts_code': '801010.SH', 'open': 1.0, 'high': 1.0,
         'low': 1.0, 'close': 1.0, 'pre_close': 1.0, 'volume': 1.0, 'amount': 1.0,
         'pct_chg': 0.0, 'change': 0.0, 'qfq_factor': 1.0, 'hfq_factor': 1.0},
        {'date': date(2026, 12, 4), 'ts_code': '801010.SH', 'open': 1.0, 'high': 1.0,
         'low': 1.0, 'close': 1.0, 'pre_close': 1.0, 'volume': 1.0, 'amount': 1.0,
         'pct_chg': 0.0, 'change': 0.0, 'qfq_factor': 1.0, 'hfq_factor': 1.0},
    ])
    shard = tmp_path / 'quotes' / 'index' / 'sh' / '801010.SH.parquet'
    shard.parent.mkdir(parents=True)
    _cast(frame, contract).write_parquet(shard)
    manifest = tmp_path / 'quotes' / 'manifest.json'
    manifest.write_text(json.dumps({
        'universe': {'index': {'rows': 1}}, 'files': [], 'rows': 1, 'bytes': 0,
    }), encoding='utf-8')

    _sync_quotes_manifest(tmp_path)
    payload = json.loads(manifest.read_text(encoding='utf-8'))
    assert payload['universe']['index']['rows'] == 2
    assert payload['rows'] == 2


def _index_valuation_ledger(last: date) -> dict:
    return {'datasets': {'index_valuation': {'last_write': {'max_date': last.isoformat()}}}}


def _write_index_valuation_full(root: Path, last: date) -> None:
    """写一份满足 index_valuation 严格契约的最小夹具。"""
    contract = contract_for_key('index_valuation')
    target = root / 'meta' / 'index_valuation'
    target.mkdir(parents=True, exist_ok=True)
    frame = pl.DataFrame([{
        'index_code': '000300.SH', 'trade_date': last, 'pe': 1.0, 'pe_ttm': 1.0,
        'pb': 1.0, 'dividend_yield': 1.0, 'pe_cov': 1.0, 'n': 10, 'source': 'test',
    }])
    _cast(frame, contract).write_parquet(target / 'index_valuation.parquet')


@pytest.mark.parametrize('as_of, last, expect_stale, expect_lag', [
    (date(2026, 12, 6), date(2026, 11, 30), False, 0),   # 12 月未到月末，11 月快照即应到
    (date(2026, 12, 1), date(2026, 11, 30), False, 0),   # 正常月度数据
    (date(2026, 12, 6), date(2026, 10, 30), True, 37),   # 真缺 11 月快照
    (date(2027, 1, 2), date(2026, 11, 30), False, 0),    # 跨年 3 天宽限内不报
    (date(2027, 1, 4), date(2026, 11, 30), True, 35),    # 宽限已过，缺 12 月快照
])
def test_index_valuation_month_end_rule(tmp_path, as_of, last, expect_stale, expect_lag):
    """按月生成的表按「应到月末」判定：月末未到不报，缺整月才报。"""
    _write_index_valuation_full(tmp_path, last)
    result = check_dataset(contract_for_key('index_valuation'), tmp_path, as_of,
                           _index_valuation_ledger(last))
    stale = [f for f in result['findings'] if f['kind'] == 'stale']
    assert bool(stale) is expect_stale
    assert result['status'] == ('error' if expect_stale else 'ok')
    assert result['lag_days'] == expect_lag
    assert result['freshness_due'] is not None
    if expect_stale:
        assert '缺' in stale[0]['detail'] and '月末快照' in stale[0]['detail']

