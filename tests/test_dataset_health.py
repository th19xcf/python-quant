"""数据集体检的回归测试（2026-12-06 起，2026-12-13 补快照表判活）。

覆盖：
- session_ledger 新鲜度按 manifest.generated_at 判定（普通日不误报 stale）；
- quotes_* 目录 manifest 行数落后于磁盘时能报 manifest_lag；
- index_valuation 月末快照缺失后的补采重试判定；
- 申万指数写盘后回写 quotes/manifest.json（修复 manifest 滞后）；
- 幂等写的快照表（futures_contracts）按 max(文件 mtime, manifest 构建时间) 判活；
- ledger 登记为 standalone 局部重建时不拿它跟磁盘全表末日比滞后。
"""

from __future__ import annotations

import json
import os
from datetime import date, datetime, time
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



# ----------------------------------------------------------------------
# 2026-12-13：快照表幂等写与文件刷新日判活的冲突（futures_contracts 长期误报）
# ----------------------------------------------------------------------
_ROW = {
    'ts_code': 'IF2412.CFX', 'symbol': 'IF2412', 'exchange': 'CFX', 'name': '沪深300',
    'fut_code': 'IF', 'multiplier': 300.0, 'trade_unit': '手', 'per_unit': '300',
    'quote_unit': '点', 'quote_unit_desc': '指数点', 'd_mode_desc': '现金交割',
    'list_date': date(2024, 4, 22), 'delist_date': date(2024, 12, 20),
    'd_month': '202412', 'last_ddate': '20241220',
}


def _write_futures_contracts(root: Path, *, mtime: date) -> None:
    """写一份最小合约表，并把 mtime 固定在「最后一次内容变更日」。"""
    contract = contract_for_key('futures_contracts')
    target = root / 'meta' / 'multi_asset'
    target.mkdir(parents=True, exist_ok=True)
    path = target / 'futures_contracts.parquet'
    _cast(pl.DataFrame([_ROW]), contract).write_parquet(path)
    stamp = datetime.combine(mtime, time(9, 0)).timestamp()
    os.utime(path, (stamp, stamp))


def _futures_ledger() -> dict:
    """登记口径与磁盘对齐的 ledger（避免测试因 unregistered 告警变成 warn）。"""
    return {'datasets': {'futures_contracts': {'last_write': {
        'max_date': '2024-04-22', 'write_mode': 'scheduled'}}}}


def _write_futures_manifest(root: Path, built_at: str | None) -> None:
    path = root / 'meta' / 'multi_asset' / 'futures_manifest.json'
    if built_at is None:
        path.unlink(missing_ok=True)
        return
    path.write_text(json.dumps({'built_at': built_at, 'rows': 1}), encoding='utf-8')


def test_snapshot_table_freshness_uses_freshness_manifest(tmp_path):
    """内容不变→文件不落盘（mtime 停在 12-01），但流程每天都跑（manifest 12-11）。

    只按 mtime 判活会把「跑了但没新合约上市」误判成停摆（lag 12 > 10 报 stale）；
    并取 manifest 构建时间后应判 ok，且判据明确写成 manifest.built_at。
    """
    _write_futures_contracts(tmp_path, mtime=date(2026, 12, 1))
    _write_futures_manifest(tmp_path, '2026-12-11T16:54:41')

    result = check_dataset(contract_for_key('futures_contracts'), tmp_path,
                           date(2026, 12, 13), _futures_ledger())

    assert not [f for f in result['findings'] if f['kind'] == 'stale']
    assert result['status'] == 'ok'
    assert result['lag_days'] == 2
    assert result['freshness_basis'] == 'manifest.built_at'
    # 文件刷新日仍单独留证，便于区分「内容变更日」与「流程运行日」。
    assert result['file_refresh_date'] == '2026-12-01'


def test_snapshot_table_still_stale_when_manifest_also_old(tmp_path):
    """manifest 也停在旧日 → 判停摆照旧（并取较晚者不等于放宽口径）。"""
    _write_futures_contracts(tmp_path, mtime=date(2026, 12, 1))
    _write_futures_manifest(tmp_path, '2026-12-01T18:04:39')

    result = check_dataset(contract_for_key('futures_contracts'), tmp_path,
                           date(2026, 12, 13), _futures_ledger())

    stale = [f for f in result['findings'] if f['kind'] == 'stale']
    assert stale and result['status'] == 'error'
    assert '滞后 12 自然日' in stale[0]['detail']


def test_snapshot_table_missing_manifest_warns_and_falls_back_to_mtime(tmp_path):
    """声明了 freshness_manifest 却读不到：显式告警，不静默退回 mtime 判活。"""
    _write_futures_contracts(tmp_path, mtime=date(2026, 12, 1))
    _write_futures_manifest(tmp_path, None)

    result = check_dataset(contract_for_key('futures_contracts'), tmp_path,
                           date(2026, 12, 13), _futures_ledger())

    kinds = {f['kind'] for f in result['findings']}
    assert 'freshness_manifest_missing' in kinds
    assert result['freshness_basis'] == 'file_mtime'


def test_ledger_lag_skipped_for_standalone_write(tmp_path):
    """standalone 是登记在案的一次性局部重建：max_date 只代表该分区，不判滞后。

    limit_daily 被这样回写过 201912 分区后，ledger max_date 长期停在 2019-12-31；
    拿它跟磁盘全表末日比会永久告警，把真告警淹没。
    """
    contract = contract_for_key('limit_daily')
    month_dir = tmp_path / 'meta' / 'limit' / 'daily'
    month_dir.mkdir(parents=True)
    frame = pl.DataFrame([{
        'trade_date': date(2026, 12, 11), 'ts_code': '000001.SZ', 'board': 'main',
        'st_status': None, 'listing_days': 100, 'listing_phase': 'normal',
        'prev_close': 10.0, 'prev_close_source': 'close', 'limit_pct': 10.0,
        'limit_basis': 'main', 'limit_up_price': 11.0, 'limit_down_price': 9.0,
        'touch_up': False, 'touch_down': False, 'close_at_up': False,
        'close_at_down': False, 'one_word_up': False, 'one_word_down': False,
        'suspended': False, 'can_buy': True, 'can_sell': True,
    }])
    _cast(frame, contract).write_parquet(month_dir / 'limit_daily_202612.parquet')

    ledger = {'datasets': {'limit_daily': {'last_write': {
        'max_date': '2019-12-31', 'write_mode': 'standalone',
        'standalone_reason': '除权参考价定案重建'}}}}
    result = check_dataset(contract, tmp_path, date(2026, 12, 12), ledger)
    assert not [f for f in result['findings'] if f['kind'] == 'ledger_lag']
    assert result['ledger_lag_basis'] == 'standalone_skipped'

    # 同一份登记改成 scheduled（表级覆盖）后，滞后照旧要报。
    ledger['datasets']['limit_daily']['last_write']['write_mode'] = 'scheduled'
    result = check_dataset(contract, tmp_path, date(2026, 12, 12), ledger)
    assert [f for f in result['findings'] if f['kind'] == 'ledger_lag']



# --- 2026-12-14 P0：股本稀疏事件表按采集心跳判活，不再拿内容末日硬卡 ---
_SHARES_ROW = {
    'ts_code': '600000.SH', 'effective_date': date(2026, 11, 27),
    'total_share': 1000, 'float_share': 900, 'free_float_share': 500,
    'change_reason': '夹具', 'source': 'fixture',
    'fetched_at': datetime(2026, 11, 28, 13, 13),
    'free_float_share_filled': None, 'free_float_source': None,
}


def _write_stock_shares(root: Path, *, mtime: date) -> None:
    """最小股本表：内容末日固定 11-27，mtime 停在该日（无变动就不落盘）。"""
    contract = contract_for_key('stock_shares')
    target = root / 'meta' / 'factors'
    target.mkdir(parents=True, exist_ok=True)
    path = target / 'stock_shares.parquet'
    # 显式 schema：可空整数字段若为 None，polars 会推断成 Null 而非 Int64，
    # 触发 schema 不符（与被测的新鲜度判活无关）。
    frame = pl.DataFrame([_SHARES_ROW], schema={
        'ts_code': pl.String, 'effective_date': pl.Date,
        'total_share': pl.Int64, 'float_share': pl.Int64,
        'free_float_share': pl.Int64, 'change_reason': pl.String,
        'source': pl.String, 'fetched_at': pl.Datetime('us'),
        'free_float_share_filled': pl.Int64, 'free_float_source': pl.String,
    })
    _cast(frame, contract).write_parquet(path)
    stamp = datetime.combine(mtime, time(13, 13)).timestamp()
    os.utime(path, (stamp, stamp))


def _shares_ledger() -> dict:
    return {'datasets': {'stock_shares': {'last_write': {
        'max_date': '2026-11-27', 'write_mode': 'scheduled'}}}}


def _write_shares_heartbeat(root: Path, built_at: str | None) -> None:
    path = root / 'meta' / 'factors' / 'stock_shares.manifest.json'
    if built_at is None:
        path.unlink(missing_ok=True)
        return
    path.write_text(json.dumps({'built_at': built_at, 'dataset': 'stock_shares'}),
                    encoding='utf-8')


def test_stock_shares_freshness_uses_heartbeat_not_content_date(tmp_path):
    """内容末日停在 11-27（落后 17 天），但采集心跳 12-13 刚跑 → 不判 stale。

    这是 P0 的核心回归：旧的 content_ref 口径会在 lag>30（约 12-27）触发 critical
    阻断日更；改按采集流程判活后，只要心跳新鲜就不误报。
    """
    _write_stock_shares(tmp_path, mtime=date(2026, 11, 27))
    _write_shares_heartbeat(tmp_path, '2026-12-13T09:00:00+08:00')

    result = check_dataset(contract_for_key('stock_shares'), tmp_path,
                           date(2026, 12, 14), _shares_ledger())

    assert not [f for f in result['findings'] if f['kind'] == 'stale']
    assert result['status'] == 'ok'
    assert result['freshness_basis'] == 'manifest.built_at'
    assert result['lag_days'] == 1
    assert result['file_refresh_date'] == '2026-11-27'


def test_stock_shares_stale_when_heartbeat_old(tmp_path):
    """采集心跳也停在旧日 → 判停摆照旧（并取较晚者不等于放宽口径）。

    同时验证 21 天上限：16 天（12-14）不报、23 天（12-21）报，避免「并取 manifest」
    被误解成无限放宽。
    """
    _write_stock_shares(tmp_path, mtime=date(2026, 11, 27))
    _write_shares_heartbeat(tmp_path, '2026-11-28T13:13:00+08:00')

    fresh = check_dataset(contract_for_key('stock_shares'), tmp_path,
                          date(2026, 12, 14), _shares_ledger())
    assert not [f for f in fresh['findings'] if f['kind'] == 'stale']

    result = check_dataset(contract_for_key('stock_shares'), tmp_path,
                           date(2026, 12, 21), _shares_ledger())

    stale = [f for f in result['findings'] if f['kind'] == 'stale']
    assert stale and result['status'] == 'error'
    assert '滞后 23 自然日' in stale[0]['detail']


def test_stock_shares_missing_heartbeat_warns_and_falls_back(tmp_path):
    """声明心跳却读不到：显式告警并退回 mtime 判活，不静默当成新鲜。"""
    _write_stock_shares(tmp_path, mtime=date(2026, 11, 27))
    _write_shares_heartbeat(tmp_path, None)

    result = check_dataset(contract_for_key('stock_shares'), tmp_path,
                           date(2026, 12, 14), _shares_ledger())

    kinds = {f['kind'] for f in result['findings']}
    assert 'freshness_manifest_missing' in kinds
    assert result['freshness_basis'] == 'file_mtime'
