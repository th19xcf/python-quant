"""2026-12-16：manifest 时序修复 + ETF 份额日更接入的回归用例。"""
from __future__ import annotations

import hashlib
from datetime import date
from pathlib import Path

import polars as pl
import pytest

import tools.daily_update as du
from src.data.dataset_contracts import STEP_DATASETS, contract_for_key
from tools import refresh_etf_share_daily as rs


def test_version_sidecars_counted_as_expected_writes(tmp_path):
    """pool 步在 manifest 之前写版本台账，两件必须算预期写件（2026-12-15 差异 2 根因）。"""
    for rel in ('meta/data_version.json', 'meta/derived_versions.json'):
        assert rel in du.SIDE_OUTPUTS
    root = tmp_path
    (root / 'meta').mkdir(parents=True)
    changed = {}
    for rel in ('meta/data_version.json', 'meta/derived_versions.json'):
        path = root / rel
        path.write_text('{"schema": 1}', encoding='utf-8')
        changed[rel] = path.stat().st_size
    report = du._verify(root, changed, set(du.SIDE_OUTPUTS), {}, {})
    assert report['unexpected'] == []
    assert report['problems'] == []


def test_etf_share_step_wired_into_daily_chain():
    assert 'etf_share' in [spec[0] for spec in du.STEP_PLAN]
    assert STEP_DATASETS['etf_share'] == ('etf_share_daily',)
    assert 'meta/multi_asset/etf_share_daily.parquet' in du.AUX_ETF_SHARE_OUTPUTS
    assert 'meta/multi_asset/etf_share_daily.manifest.json' in du.AUX_ETF_SHARE_OUTPUTS


def test_merge_new_only_appends_unknown_keys():
    schema = {'ts_code': pl.Utf8, 'trade_date': pl.Date, 'fd_share': pl.Float64,
              'fund_type': pl.Utf8, 'market': pl.Utf8, 'source': pl.Utf8}
    existing = pl.DataFrame({
        'ts_code': ['510300.SH'], 'trade_date': [date(2026, 12, 14)],
        'fd_share': [100.0], 'fund_type': ['ETF'], 'market': ['SH'],
        'source': ['tushare.fund_share']}, schema=schema)
    fetched = [pl.DataFrame({
        'ts_code': ['510300.SH', '510300.SH'], 'trade_date': [date(2026, 12, 14), date(2026, 12, 15)],
        'fd_share': [999.0, 120.0], 'fund_type': ['ETF', 'ETF'], 'market': ['SH', 'SH'],
        'source': ['tushare.fund_share'] * 2}, schema=schema)]
    merged = rs.merge_new(existing, fetched)
    assert merged.height == 2
    old = merged.filter(pl.col('trade_date') == date(2026, 12, 14))['fd_share'].item()
    assert old == 100.0  # 既有值不被源端重复行覆盖


def test_sidecar_matches_disk(tmp_path):
    contract = contract_for_key('etf_share_daily')
    target = tmp_path / contract.pattern
    target.parent.mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['510300.SH'], 'trade_date': [date(2026, 12, 15)],
        'fd_share': [120.0], 'fund_type': ['ETF'], 'market': ['SH'],
        'source': ['tushare.fund_share']},
        schema={'ts_code': pl.Utf8, 'trade_date': pl.Date, 'fd_share': pl.Float64,
                'fund_type': pl.Utf8, 'market': pl.Utf8, 'source': pl.Utf8},
    ).write_parquet(target)
    payload = rs.write_sidecar(tmp_path)
    assert payload['rows'] == pl.read_parquet(target).height
    assert payload['bytes'] == target.stat().st_size
    assert payload['sha256'] == hashlib.sha256(Path(target).read_bytes()).hexdigest()
    sidecar = tmp_path / rs.sidecar_rel()
    assert sidecar.is_file()
    assert Path(contract.pattern).with_suffix('.manifest.json').as_posix() \
        == rs.sidecar_rel()


def test_token_from_env_skips_tk_csv_cache(monkeypatch, tmp_path):
    """token 走环境变量且直传 pro_api：全程不调用 set_token，故不写 ~/tk.csv（rc=1 根因）。"""
    sample = 'placeholder-value'
    monkeypatch.setenv('TS_TOKEN', sample)
    monkeypatch.delenv('TUSHARE_TOKEN', raising=False)
    monkeypatch.setattr(rs, 'TOKEN_FILE', tmp_path / 'absent.txt')
    seen: list[tuple[str, str]] = []

    class FakeTs:
        @staticmethod
        def set_token(token, *args):  # 被调用即写缓存，本用例视为失败
            seen.append(('set_token', token))
            raise PermissionError(13, 'denied')

        @staticmethod
        def pro_api(token=''):
            seen.append(('pro_api', token))
            return ('client', token)

    token = rs._token()
    assert token == sample
    assert rs._client(FakeTs, token) == ('client', sample)
    assert seen == [('pro_api', sample)]


def test_cache_write_failure_still_returns_client():
    """显式要求写缓存时，写失败只降级为告警，客户端仍返回。"""

    class FakeTs:
        @staticmethod
        def pro_api(token=''):
            return ('client', token)

    def deny(token):
        raise PermissionError(13, 'denied')

    assert rs._client(FakeTs, 'tok', cache_writer=deny) == ('client', 'tok')


def test_missing_token_raises_actionable_error(monkeypatch, tmp_path):
    """环境变量与 secrets 文件都没有时，报错须点名该设哪个环境变量。"""
    monkeypatch.delenv('TS_TOKEN', raising=False)
    monkeypatch.delenv('TUSHARE_TOKEN', raising=False)
    monkeypatch.setattr(rs, 'TOKEN_FILE', tmp_path / 'absent.txt')
    with pytest.raises(rs.CollectError) as exc:
        rs._token()
    assert 'TS_TOKEN' in str(exc.value)
