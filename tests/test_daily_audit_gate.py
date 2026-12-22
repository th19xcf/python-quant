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
    assert {'st_intervals', 'limit_daily', 'quotes_daily', 'stock_dividend'} <= tables
    for item in config['double_run']['tables']:
        assert item['adapter'] in gate.ADAPTERS
        assert item.get('basis')
    asserted = {item['table'] for item in config['reconcile']['tables']}
    assert {'limit_daily', 'suspension_daily', 'st_intervals',
            'stock_dividend', 'etf_share_daily'} <= asserted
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


# ----------------------------------------------------------------------
# 2026-12-22 扩到其余核心表：日线行情（聚合）、分红派生列、份额对账
# ----------------------------------------------------------------------
_DAY_DTYPE = [
    ('date', '<u4'), ('open', '<u4'), ('high', '<u4'), ('low', '<u4'),
    ('close', '<u4'), ('amount', '<f4'), ('volume', '<u4'), ('reserved', '<u4'),
]


def _write_day_file(path, rows: list[tuple[date, float, float, float, float, float, int]]) -> None:
    """写一份通达信 32 字节定长 .day 文件（价格 ×100，成交量为股）。"""
    import numpy as np

    path.parent.mkdir(parents=True, exist_ok=True)
    records = [
        (int(day.strftime('%Y%m%d')), round(open_ * 100), round(high * 100),
         round(low * 100), round(close * 100), amount, volume, 0)
        for day, open_, high, low, close, amount, volume in rows]
    np.array(records, dtype=_DAY_DTYPE).tofile(path)


def _quotes_store(tmp_path, monkeypatch):
    """最小日线行情库：两份源 .day + 用官方 build_frame 落盘的正式件。"""
    from src.data.local_store.build import build_frame
    from src.data.local_store.session_guard import store_calendar_dates
    from src.data.local_store.store import LocalFactorStore
    from src.data.sources.base import DataSourceBase

    root = tmp_path / 'local_store'
    days = [date(2020, 1, 2), date(2020, 1, 3), date(2020, 1, 6)]
    _write(root / 'meta' / 'breadth' / 'breadth_daily.parquet',
           pl.DataFrame({'trade_date': days}, schema={'trade_date': pl.Date}))
    samples = {
        '600000.SH': [(day, 10.0 + i, 10.5 + i, 9.8 + i, 10.2 + i,
                       1.05e8, 1_000_00) for i, day in enumerate(days)],
        '000001.SZ': [(day, 15.0 + i, 15.6 + i, 14.9 + i, 15.3 + i,
                       2.05e8, 2_000_00) for i, day in enumerate(days)],
    }
    tdx = tmp_path / 'tdx'
    factor_store = LocalFactorStore(root, enabled=True)
    for ts_code, rows in samples.items():
        market = ts_code[-2:].lower()
        code = ts_code.split('.')[0]
        day_path = tdx / market / 'lday' / f'{market}{code}.day'
        _write_day_file(day_path, rows)
        frame = build_frame('stock', ts_code, day_path, factor_store)
        frame = DataSourceBase._fill_derived_nulls(frame)
        _write(root / 'quotes' / 'stock' / market / f'{ts_code}.parquet', frame)
    # 覆盖索引（build 判 stale 与门禁判缺失的同一份登记）
    _write(root / 'meta' / 'daily_index.parquet', pl.DataFrame({
        'ts_code': ['600000.SH', '000001.SZ'],
        'data_type': ['stock', 'stock'],
        'market': ['sh', 'sz'],
        'rows': [3, 3],
        'end': [days[-1], days[-1]]},
        schema={'ts_code': pl.Utf8, 'data_type': pl.Utf8, 'market': pl.Utf8,
                'rows': pl.Int64, 'end': pl.Date}))
    monkeypatch.setattr(gate, '_tdx_root', lambda: tdx)
    monkeypatch.setattr(
        'src.data.local_store.session_guard.store_calendar_dates',
        lambda store: None)
    assert store_calendar_dates is not None
    spec = {'table': 'quotes_daily', 'adapter': 'quotes_daily',
            'outputs': ['quotes/stock'], 'aggregate': True,
            'keys': ['ts_code', 'date'], 'date_column': 'date',
            'window_trading_days': 20, 'round_decimals': 6, 'workers': 2,
            'basis': 'unittest'}
    return root, spec


def test_quotes_daily_recompute_matches_store_and_red_on_tamper(tmp_path, monkeypatch):
    root, spec = _quotes_store(tmp_path, monkeypatch)
    payload = gate.run_double_run(root, {'double_run': {'tables': [spec]}})
    item = payload['results'][0]
    assert item['status'] == 'pass', item['detail']
    entry = item['outputs'][0]
    assert entry['stored_rows'] == entry['recomputed_rows'] == 6
    assert entry['diff_rows'] == 0

    # 人为篡改正式产物一行收盘价 → 与源端重算不一致，必须红
    target = root / 'quotes' / 'stock' / 'sh' / '600000.SH.parquet'
    frame = pl.read_parquet(target).with_columns(
        pl.when(pl.col('date') == date(2020, 1, 3))
        .then(pl.lit(99.0)).otherwise(pl.col('close')).alias('close'))
    frame.write_parquet(target)
    payload = gate.run_double_run(root, {'double_run': {'tables': [spec]}})
    item = payload['results'][0]
    assert item['status'] == 'fail'
    assert item['outputs'][0]['diff_rows'] == 2  # 篡改行 + 次行前收
    assert '600000.SH' in item['detail'] or '600000.SH' in json.dumps(
        item['outputs'][0]['samples_only_stored'], ensure_ascii=False)


def test_quotes_daily_leaves_store_untouched(tmp_path, monkeypatch):
    root, spec = _quotes_store(tmp_path, monkeypatch)
    target = root / 'quotes' / 'stock' / 'sh' / '600000.SH.parquet'
    before = (_sha(target), target.stat().st_mtime_ns)
    gate.run_double_run(root, {'double_run': {'tables': [spec]}})
    assert (_sha(target), target.stat().st_mtime_ns) == before
    assert not list((gate.ROOT / 'work' / '_scratch').glob('double_run_quotes_daily_*'))


def test_quotes_daily_covers_stopped_source_as_legit(tmp_path, monkeypatch):
    """源端末根早于窗口起点（停更/退市）→ 计入合法剔除，不判红，且给出依据日期。"""
    root, spec = _quotes_store(tmp_path, monkeypatch)
    stale_day = [date(2019, 12, 30), date(2019, 12, 31)]
    _write_day_file(gate._tdx_root() / 'sh' / 'lday' / 'sh600002.day', [
        (day, 8.0, 8.2, 7.9, 8.1, 5.0e7, 100_00) for day in stale_day])
    payload = gate.run_double_run(root, {'double_run': {'tables': [spec]}})
    item = payload['results'][0]
    assert item['status'] == 'pass', item['detail']
    coverage = item['coverage']
    assert coverage['source_codes'] == 3
    assert coverage['compared_codes'] == 2
    assert coverage['missing_codes'] == 0
    assert coverage['excluded']['source_stopped'] == 1
    assert '合法剔除 1' in item['detail'] and '真缺失 0' in item['detail']


def test_quotes_daily_red_when_source_fresh_but_store_missing(tmp_path, monkeypatch):
    """真缺失：源端窗口内有数据、正式件没有 → 判红并给代码/源端末根/正式件末日。"""
    root, spec = _quotes_store(tmp_path, monkeypatch)
    days = [date(2020, 1, 2), date(2020, 1, 3), date(2020, 1, 6)]
    _write_day_file(gate._tdx_root() / 'sh' / 'lday' / 'sh600003.day', [
        (day, 12.0, 12.3, 11.9, 12.1, 6.0e7, 100_00) for day in days])
    payload = gate.run_double_run(root, {'double_run': {'tables': [spec]}})
    item = payload['results'][0]
    assert item['status'] == 'fail'
    coverage = item['coverage']
    assert coverage['missing_codes'] == 1
    assert coverage['missing_samples'][0].startswith('600003.SH|')
    assert '真缺失 1 只' in item['detail'] and '600003.SH' in item['detail']


def test_aggregate_mode_excludes_rows_without_source(tmp_path, monkeypatch):
    """正式表多出的行（无源端对应）不参与双跑，只计入 excluded_rows。"""
    root, _ = _quotes_store(tmp_path, monkeypatch)
    extra = pl.DataFrame({
        'date': [date(2020, 1, 4)], 'ts_code': ['600000.SH'],
        'open': [1.0], 'high': [1.0], 'low': [1.0], 'close': [1.0],
        'pre_close': [1.0], 'volume': [1.0], 'amount': [1.0],
        'pct_chg': [0.0], 'change': [0.0],
        'qfq_factor': [1.0], 'hfq_factor': [1.0]})
    target = root / 'quotes' / 'stock' / 'sh' / '600000.SH.parquet'
    _write(target, pl.concat([pl.read_parquet(target), extra],
                             how='diagonal_relaxed'))
    root_spec = {'table': 'quotes_daily', 'adapter': 'quotes_daily',
                 'outputs': ['quotes/stock'], 'aggregate': True,
                 'keys': ['ts_code', 'date'], 'date_column': 'date',
                 'window_trading_days': 20, 'workers': 2, 'basis': 'unittest'}
    payload = gate.run_double_run(root, {'double_run': {'tables': [root_spec]}})
    item = payload['results'][0]
    assert item['status'] == 'pass', item['detail']
    assert item['outputs'][0]['excluded_rows'] == 1


def test_round_decimals_absorbs_float_representation_noise():
    """1e-8 级表示噪声不归一必红，round_decimals=6 归一后判一致。"""
    left = pl.DataFrame({'v': [98055400.0]}, schema={'v': pl.Float64})
    right = pl.DataFrame({'v': [98055400.00000001]}, schema={'v': pl.Float64})
    assert gate.frame_digest(left, ['v']) != gate.frame_digest(right, ['v'])
    assert gate.frame_digest(left, ['v'], 6) == gate.frame_digest(right, ['v'], 6)
    detail = gate.compare_frames(left, right, ['v'], ['v'], 6)
    assert detail['diff_rows'] == 0


def test_stock_dividend_adapter_passes_and_red_on_derived_tamper(tmp_path):
    from tools.derive_total_dividend import DERIVED_SCHEMA, derive

    root = tmp_path / 'local_store'
    shares = pl.DataFrame({
        'ts_code': ['600000.SH', '000001.SZ', '600000.SH', '000001.SZ'],
        'effective_date': [date(2019, 1, 1), date(2019, 1, 1),
                           date(2020, 1, 1), date(2020, 1, 1)],
        'total_share': [18_000_000_000, 9_000_000_000,
                        20_000_000_000, 10_000_000_000],
        'float_share': [16_000_000_000, 8_000_000_000,
                        17_000_000_000, 9_000_000_000]},
        schema={'ts_code': pl.Utf8, 'effective_date': pl.Date,
                'total_share': pl.Int64, 'float_share': pl.Int64})
    _write(root / 'meta' / 'factors' / 'stock_shares.parquet', shares)
    base = pl.DataFrame({
        'ts_code': ['600000.SH', '000001.SZ'],
        'ex_date': [date(2020, 6, 1), date(2020, 7, 1)],
        'record_date': [date(2020, 5, 29), date(2020, 6, 29)],
        'cash_div': [0.5, 0.3],
        'cash_div_fix': [None, 0.6],   # 第二行受影响：有效层覆盖原始值
        'share_div': [0.0, 0.0],
        'share_div_fix': [None, None],
        'no_ex_rights': [False, False]},
        schema={'ts_code': pl.Utf8, 'ex_date': pl.Date, 'record_date': pl.Date,
                'cash_div': pl.Float64, 'cash_div_fix': pl.Float64,
                'share_div': pl.Float64, 'share_div_fix': pl.Float64,
                'no_ex_rights': pl.Boolean})
    derived = derive(base, shares).select(list(DERIVED_SCHEMA))
    stored = pl.concat([base, derived], how='horizontal')
    _write(root / 'factors' / 'stock_dividend.parquet', stored)

    spec = {'table': 'stock_dividend', 'adapter': 'stock_dividend',
            'outputs': ['factors/stock_dividend.parquet'],
            'keys': ['ts_code', 'ex_date'], 'basis': 'unittest'}
    payload = gate.run_double_run(root, {'double_run': {'tables': [spec]}})
    assert payload['results'][0]['status'] == 'pass', payload['results'][0]['detail']

    # 篡改受影响行的派生列 → 重算按官方口径覆盖该值，必须红
    tampered = stored.with_columns(
        pl.when(pl.col('ts_code') == '000001.SZ')
        .then(pl.lit(1.0)).otherwise(pl.col('total_div_est_all'))
        .alias('total_div_est_all'))
    _write(root / 'factors' / 'stock_dividend.parquet', tampered)
    payload = gate.run_double_run(root, {'double_run': {'tables': [spec]}})
    item = payload['results'][0]
    assert item['status'] == 'fail'
    assert item['outputs'][0]['diff_rows'] == 2


def _share_store(tmp_path):
    root = _minimal_store(tmp_path)
    _write(root / 'meta' / 'breadth' / 'breadth_daily.parquet', pl.DataFrame(
        {'trade_date': [date(2026, 12, 18), date(2026, 12, 21), date(2026, 12, 22)]},
        schema={'trade_date': pl.Date}))
    rows = pl.DataFrame({
        'ts_code': ['510300.SH', '510300.SH'],
        'trade_date': [date(2026, 12, 18), date(2026, 12, 21)],
        'fd_share': [1.0e9, 1.1e9],
        'fund_type': ['ETF', 'ETF'], 'market': ['sh', 'sh'],
        'source': ['tushare.fund_share'] * 2},
        schema={'ts_code': pl.Utf8, 'trade_date': pl.Date, 'fd_share': pl.Float64,
                'fund_type': pl.Utf8, 'market': pl.Utf8, 'source': pl.Utf8})
    path = root / 'meta' / 'multi_asset' / 'etf_share_daily.parquet'
    _write(path, rows)
    (root / 'meta' / 'multi_asset' / 'etf_share_daily.manifest.json').write_text(
        json.dumps({'rows': rows.height, 'path': 'meta/multi_asset/etf_share_daily.parquet'},
                   ensure_ascii=False), encoding='utf-8')
    index_path = root / 'meta' / 'daily_index.parquet'
    _write(index_path, pl.concat([pl.read_parquet(index_path), pl.DataFrame({
        'ts_code': ['510300.SH'], 'data_type': ['fund'], 'market': ['sh'],
        'rows': [100], 'end': [date(2026, 12, 22)]},
        schema={'ts_code': pl.Utf8, 'data_type': pl.Utf8, 'market': pl.Utf8,
                'rows': pl.Int64, 'end': pl.Date})]))
    spec = {'table': 'etf_share_daily',
            'path': 'meta/multi_asset/etf_share_daily.parquet',
            'manifest': 'meta/multi_asset/etf_share_daily.manifest.json',
            'date_column': 'trade_date', 'code_column': 'ts_code',
            'upstream_data_type': ['fund'], 'source_lag_trading_days': 1,
            'invariants': ['unique_key'],
            'unique_key_columns': ['ts_code', 'trade_date'],
            'basis': 'unittest'}
    return root, path, rows, spec


def test_reconcile_allows_registered_source_lag_only(tmp_path):
    root, path, rows, spec = _share_store(tmp_path)
    payload = gate.run_reconcile(root, {'reconcile': {'tables': [spec]}},
                                 target=date(2026, 12, 22))
    item = payload['results'][0]
    assert item['status'] == 'pass', item['detail']
    assert '登记源端发布滞后 1 个交易日' in item['detail']

    # 落后两个交易日（12-18）→ 超过登记滞后，判我方少算
    _write(path, rows.head(1))
    manifest = root / 'meta' / 'multi_asset' / 'etf_share_daily.manifest.json'
    manifest.write_text(json.dumps({'rows': 1}), encoding='utf-8')
    payload = gate.run_reconcile(root, {'reconcile': {'tables': [spec]}},
                                 target=date(2026, 12, 22))
    item = payload['results'][0]
    assert item['status'] == 'fail'
    assert '我方少算/漏算' in item['detail']


def test_reconcile_unique_key_and_dict_manifest(tmp_path):
    root = _minimal_store(tmp_path)
    dividend = pl.DataFrame({
        'ts_code': ['600000.SH', '600000.SH'],
        'ex_date': [date(2020, 6, 1), date(2020, 6, 1)],
        'dividend_year': ['2019', '2019'],
        'report_date': ['20191231', '20191231'],
        'source': ['eastmoney', 'eastmoney']},
        schema={'ts_code': pl.Utf8, 'ex_date': pl.Date, 'dividend_year': pl.Utf8,
                'report_date': pl.Utf8, 'source': pl.Utf8})
    _write(root / 'factors' / 'stock_dividend.parquet', dividend)
    # 字典式登记（factors/manifest.json 的布局）
    (root / 'factors' / 'manifest.json').write_text(json.dumps({'files': {
        'stock_dividend.parquet': {'path': 'factors/stock_dividend.parquet',
                                   'rows': dividend.height}}}, ensure_ascii=False),
        encoding='utf-8')
    spec = {'table': 'stock_dividend', 'path': 'factors/stock_dividend.parquet',
            'manifest': 'factors/manifest.json', 'code_column': 'ts_code',
            'upstream_data_type': ['stock'], 'invariants': ['unique_key'],
            'unique_key_columns': ['ts_code', 'ex_date', 'dividend_year',
                                   'report_date', 'source'],
            'basis': 'unittest'}
    payload = gate.run_reconcile(root, {'reconcile': {'tables': [spec]}},
                                 target=date(2026, 12, 22))
    item = payload['results'][0]
    assert item['rows_manifest'] == dividend.height
    assert item['status'] == 'fail'
    assert 'unique_key 违规 1 条' in item['detail']
