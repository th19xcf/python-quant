"""日更两道数值门禁（tools/daily_audit_gate.py）的行为用例。

覆盖用户要求的三类断言：正常一致 → 通过；人为篡改一行 → 红；对账差异 → 红。
双跑用例一律用假适配器（不跑真实重算，避免测试依赖整库行情），但仍走
``run_double_run`` 的隔离临时目录 + 规范化哈希比对全链路。
"""

from __future__ import annotations

import hashlib
import json
from datetime import date

import polars as pl
import pytest

from tools import daily_audit_gate as gate


def _write(path, frame: pl.DataFrame) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(path)


def _sha(path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _st_intervals(rows: list[tuple[str, date, date, str]]) -> pl.DataFrame:
    return pl.DataFrame(
        [{'ts_code': code, 'start_date': start, 'end_date': end, 'flag': flag,
          'source': 'sz_official'} for code, start, end, flag in rows],
        schema={'ts_code': pl.Utf8, 'start_date': pl.Date, 'end_date': pl.Date,
                'flag': pl.Utf8, 'source': pl.Utf8})


def _minimal_store(tmp_path):
    """最小 store：ST 区间 + 涨跌停分区 + 上游覆盖索引 + 两份 manifest。"""
    root = tmp_path / 'local_store'
    intervals = _st_intervals([
        ('000001.SZ', date(2020, 1, 2), date(2021, 3, 5), 'ST'),
        ('600000.SH', date(2022, 5, 6), date(2022, 9, 30), '*ST'),
    ])
    _write(root / 'meta' / 'st' / 'st_intervals.parquet', intervals)
    (root / 'meta' / 'st' / 'manifest.json').write_text(json.dumps({
        'dataset': 'st', 'files': [
            {'path': 'meta/st/st_intervals.parquet', 'rows': intervals.height}]},
        ensure_ascii=False), encoding='utf-8')

    limit = pl.DataFrame({
        'trade_date': [date(2026, 12, 18), date(2026, 12, 19), date(2026, 12, 22)],
        'ts_code': ['000001.SZ', '000001.SZ', '000001.SZ'],
        'limit_up_price': [11.0, 11.1, 11.2],
    }, schema={'trade_date': pl.Date, 'ts_code': pl.Utf8,
               'limit_up_price': pl.Float64})
    _write(root / 'meta' / 'limit' / 'daily' / 'limit_daily_202612.parquet', limit)
    (root / 'meta' / 'limit' / 'manifest.json').write_text(json.dumps({
        'dataset': 'limit_daily', 'dir': 'meta/limit/daily', 'files': [
            {'path': 'limit_daily_202612.parquet', 'rows': limit.height}]},
        ensure_ascii=False), encoding='utf-8')

    _write(root / 'meta' / 'daily_index.parquet', pl.DataFrame({
        'ts_code': ['000001.SZ', '600000.SH'],
        'data_type': ['stock', 'stock'],
        'market': ['sz', 'sh'],
        'rows': [8000, 6000],
        'end': [date(2026, 12, 22), date(2026, 12, 22)],
    }, schema={'ts_code': pl.Utf8, 'data_type': pl.Utf8, 'market': pl.Utf8,
               'rows': pl.Int64, 'end': pl.Date}))
    return root


def _double_run_config(outputs: list[str]) -> dict:
    return {'double_run': {'tables': [{
        'table': 'st_intervals', 'adapter': 'st_intervals',
        'outputs': outputs, 'keys': ['ts_code', 'start_date'],
        'basis': 'unittest'}]}}


def _reconcile_config(**overrides) -> dict:
    table = {'table': 'st_intervals', 'path': 'meta/st/st_intervals.parquet',
             'manifest': 'meta/st/manifest.json', 'code_column': 'ts_code',
             'interval_columns': ['start_date', 'end_date'],
             'invariants': ['interval_order'], 'basis': 'unittest'}
    table.update(overrides)
    limit = {'table': 'limit_daily', 'path': 'meta/limit/daily',
             'manifest': 'meta/limit/manifest.json', 'date_column': 'trade_date',
             'code_column': 'ts_code', 'upstream_data_type': ['stock'],
             'basis': 'unittest'}
    return {'reconcile': {'tables': [table, limit]}}


def test_double_run_passes_when_recompute_matches(tmp_path, monkeypatch):
    root = _minimal_store(tmp_path)
    rel = 'meta/st/st_intervals.parquet'

    def _fake(store, tmp, spec):
        return {'meta/st/st_intervals.parquet': pl.read_parquet(store / rel)}

    monkeypatch.setitem(gate.ADAPTERS, 'st_intervals', _fake)
    payload = gate.run_double_run(root, _double_run_config([rel]))
    assert payload['summary'] == {'tables': 1, 'pass': 1, 'fail': 0}
    assert payload['results'][0]['status'] == 'pass'
    assert payload['results'][0]['outputs'][0]['diff_rows'] == 0


def test_double_run_red_when_one_row_tampered(tmp_path, monkeypatch):
    root = _minimal_store(tmp_path)

    def _fake(store, tmp, spec):
        frame = pl.read_parquet(store / 'meta/st/st_intervals.parquet')
        # 人为篡改一行：把第一条区间的终点改早一天（模拟倒置/错值）
        frame = frame.with_columns(
            pl.when(pl.col('ts_code') == '000001.SZ')
            .then(pl.lit(date(2021, 3, 4))).otherwise(pl.col('end_date'))
            .alias('end_date'))
        return {'meta/st/st_intervals.parquet': frame}

    monkeypatch.setitem(gate.ADAPTERS, 'st_intervals', _fake)
    payload = gate.run_double_run(root, _double_run_config(['meta/st/st_intervals.parquet']))
    item = payload['results'][0]
    assert item['status'] == 'fail'
    assert payload['summary']['fail'] == 1
    assert '哈希' in item['detail'] and '000001.SZ' in item['detail']
    assert item['outputs'][0]['diff_rows'] == 2  # 一行被改值（两侧各计一行）


def test_double_run_leaves_store_untouched(tmp_path, monkeypatch):
    root = _minimal_store(tmp_path)
    target = root / 'meta' / 'st' / 'st_intervals.parquet'
    before = (_sha(target), target.stat().st_mtime_ns)

    def _fake(store, tmp, spec):
        frame = pl.read_parquet(store / 'meta/st/st_intervals.parquet')
        (tmp / 'scratch.parquet').parent.mkdir(parents=True, exist_ok=True)
        frame.write_parquet(tmp / 'scratch.parquet')  # 只写临时目录
        return {'meta/st/st_intervals.parquet': frame}

    monkeypatch.setitem(gate.ADAPTERS, 'st_intervals', _fake)
    gate.run_double_run(root, _double_run_config(['meta/st/st_intervals.parquet']))
    assert (_sha(target), target.stat().st_mtime_ns) == before


def test_double_run_red_when_adapter_missing(tmp_path):
    root = _minimal_store(tmp_path)
    payload = gate.run_double_run(root, {'double_run': {'tables': [{
        'table': 'x', 'adapter': 'nope',
        'outputs': ['meta/st/st_intervals.parquet']}]}})
    assert payload['results'][0]['status'] == 'fail'
    assert '未注册的重算适配器' in payload['results'][0]['detail']


def test_reconcile_passes_on_consistent_store(tmp_path):
    root = _minimal_store(tmp_path)
    payload = gate.run_reconcile(root, _reconcile_config(), target=date(2026, 12, 22))
    assert payload['summary']['fail'] == 0, payload['results']
    assert payload['results'][0]['checks'][0]['violations'] == 0


def test_reconcile_red_on_manifest_row_mismatch(tmp_path):
    root = _minimal_store(tmp_path)
    manifest = root / 'meta' / 'limit' / 'manifest.json'
    data = json.loads(manifest.read_text(encoding='utf-8'))
    data['files'][0]['rows'] = 5  # 登记 5 行、实际 3 行
    manifest.write_text(json.dumps(data), encoding='utf-8')
    payload = gate.run_reconcile(root, _reconcile_config(), target=date(2026, 12, 22))
    failed = [item for item in payload['results'] if item['status'] == 'fail']
    assert failed and failed[0]['table'] == 'limit_daily'
    assert '行数 3 ≠ manifest 登记 5' in failed[0]['detail']
    assert payload['summary']['fail'] == 1


def test_reconcile_red_on_inverted_interval(tmp_path):
    root = _minimal_store(tmp_path)
    bad = _st_intervals([
        ('000001.SZ', date(2021, 3, 5), date(2020, 1, 2), 'ST'),
        ('600000.SH', date(2022, 5, 6), date(2022, 9, 30), '*ST'),
    ])
    _write(root / 'meta' / 'st' / 'st_intervals.parquet', bad)
    manifest = root / 'meta' / 'st' / 'manifest.json'
    manifest.write_text(json.dumps({'files': [
        {'path': 'meta/st/st_intervals.parquet', 'rows': bad.height}]},
        ensure_ascii=False), encoding='utf-8')
    payload = gate.run_reconcile(root, _reconcile_config(), target=date(2026, 12, 22))
    st = [item for item in payload['results'] if item['table'] == 'st_intervals'][0]
    assert st['status'] == 'fail'
    assert 'interval_order 违规 1 条' in st['detail']


def test_reconcile_separates_our_lag_from_source_lag(tmp_path):
    root = _minimal_store(tmp_path)
    # 我方少算：涨跌停只到 12-19，上游末日 12-22 → 红
    path = root / 'meta' / 'limit' / 'daily' / 'limit_daily_202612.parquet'
    frame = pl.read_parquet(path).filter(pl.col('trade_date') <= date(2026, 12, 19))
    _write(path, frame)
    manifest = root / 'meta' / 'limit' / 'manifest.json'
    manifest.write_text(json.dumps({'dir': 'meta/limit/daily', 'files': [
        {'path': 'limit_daily_202612.parquet', 'rows': frame.height}]},
        ensure_ascii=False), encoding='utf-8')
    payload = gate.run_reconcile(root, _reconcile_config(), target=date(2026, 12, 23))
    limit = [item for item in payload['results'] if item['table'] == 'limit_daily'][0]
    assert limit['status'] == 'fail'
    assert '我方少算/漏算' in limit['detail']

    # 源端未发布：上游末日也退到 12-19，目标仍是 12-23 → 只记录、不红
    index_path = root / 'meta' / 'daily_index.parquet'
    frame = pl.read_parquet(index_path).with_columns(
        pl.lit(date(2026, 12, 19)).cast(pl.Date).alias('end'))
    frame.write_parquet(index_path)
    payload = gate.run_reconcile(root, _reconcile_config(), target=date(2026, 12, 23))
    limit = [item for item in payload['results'] if item['table'] == 'limit_daily'][0]
    assert limit['status'] == 'pass'
    assert '源端未发布' in limit['detail']


def test_reconcile_red_on_extra_code_not_in_upstream_index(tmp_path):
    root = _minimal_store(tmp_path)
    path = root / 'meta' / 'limit' / 'daily' / 'limit_daily_202612.parquet'
    frame = pl.read_parquet(path)
    extra = pl.DataFrame({'trade_date': [date(2026, 12, 22)],
                          'ts_code': ['999999.SZ'], 'limit_up_price': [1.0]},
                         schema=frame.schema)
    merged = pl.concat([frame, extra])
    _write(path, merged)
    manifest = root / 'meta' / 'limit' / 'manifest.json'
    manifest.write_text(json.dumps({'dir': 'meta/limit/daily', 'files': [
        {'path': 'limit_daily_202612.parquet', 'rows': merged.height}]},
        ensure_ascii=False), encoding='utf-8')
    payload = gate.run_reconcile(root, _reconcile_config(), target=date(2026, 12, 22))
    limit = [item for item in payload['results'] if item['table'] == 'limit_daily'][0]
    assert limit['status'] == 'fail'
    assert '999999.SZ' in limit['detail']


def test_reconcile_uses_declared_coverage_for_sparse_tables(tmp_path):
    """只登记部分日期的表（停牌表）用 coverage.json.end 判末日，不用行级 max。"""
    root = _minimal_store(tmp_path)
    frame = pl.DataFrame({
        'trade_date': [date(2026, 12, 10)], 'ts_code': ['000001.SZ']},
        schema={'trade_date': pl.Date, 'ts_code': pl.Utf8})
    _write(root / 'meta' / 'suspension' / 'suspension_daily.parquet', frame)
    (root / 'meta' / 'suspension' / 'manifest.json').write_text(json.dumps({
        'files': [{'path': 'meta/suspension/suspension_daily.parquet',
                   'rows': frame.height}]}, ensure_ascii=False), encoding='utf-8')
    coverage = root / 'meta' / 'suspension' / 'coverage.json'
    coverage.write_text(json.dumps({'end': '2026-12-19'}), encoding='utf-8')
    spec = {'table': 'suspension_daily',
            'path': 'meta/suspension/suspension_daily.parquet',
            'manifest': 'meta/suspension/manifest.json',
            'coverage_json': 'meta/suspension/coverage.json',
            'code_column': 'ts_code', 'upstream_data_type': ['stock'],
            'basis': 'unittest'}
    payload = gate.run_reconcile(root, {'reconcile': {'tables': [spec]}},
                                 target=date(2026, 12, 22))
    assert payload['results'][0]['status'] == 'fail'
    assert '声明覆盖末日 2026-12-19 落后上游' in payload['results'][0]['detail']

    coverage.write_text(json.dumps({'end': '2026-12-22'}), encoding='utf-8')
    payload = gate.run_reconcile(root, {'reconcile': {'tables': [spec]}},
                                 target=date(2026, 12, 22))
    assert payload['results'][0]['status'] == 'pass'


def test_reconcile_red_when_config_empty(tmp_path):
    payload = gate.run_reconcile(tmp_path, {'reconcile': {'tables': []}})
    assert payload.get('error')
    empty = tmp_path / 'cfg.json'
    empty.write_text(json.dumps({'reconcile': {'tables': []}}), encoding='utf-8')
    assert gate.main(['--mode', 'reconcile', '--root', str(tmp_path),
                      '--config', str(empty)]) != 0


def test_default_config_wires_both_gates():
    config = json.loads((gate.DEFAULT_CONFIG).read_text(encoding='utf-8'))
    tables = {item['table'] for item in config['double_run']['tables']}
    assert {'st_intervals', 'limit_daily'} <= tables
    for item in config['double_run']['tables']:
        assert item['adapter'] in gate.ADAPTERS
        assert item.get('basis')
    asserted = {item['table'] for item in config['reconcile']['tables']}
    assert {'limit_daily', 'suspension_daily', 'st_intervals'} <= asserted
    for item in config['reconcile']['tables']:
        assert item.get('basis')
        for name in item.get('invariants') or []:
            assert name in gate.INVARIANTS


@pytest.mark.parametrize('mode', ['double-run', 'reconcile'])
def test_main_returns_nonzero_on_failure(tmp_path, monkeypatch, mode):
    root = _minimal_store(tmp_path)
    config_path = tmp_path / 'cfg.json'
    if mode == 'reconcile':
        config = _reconcile_config()
        root_limit = root / 'meta' / 'limit' / 'manifest.json'
        data = json.loads(root_limit.read_text(encoding='utf-8'))
        data['files'][0]['rows'] = 99
        root_limit.write_text(json.dumps(data), encoding='utf-8')
    else:
        config = _double_run_config(['meta/st/st_intervals.parquet'])
        monkeypatch.setitem(gate.ADAPTERS, 'st_intervals',
                            lambda store, tmp, spec: {
                                'meta/st/st_intervals.parquet': pl.DataFrame(
                                    {'ts_code': ['x'], 'start_date': [date(2020, 1, 1)],
                                     'end_date': [date(2020, 1, 1)], 'flag': ['ST'],
                                     'source': ['sz_official']})})
    config_path.write_text(json.dumps(config), encoding='utf-8')
    assert gate.main(['--mode', mode, '--root', str(root),
                      '--config', str(config_path)]) == 1
