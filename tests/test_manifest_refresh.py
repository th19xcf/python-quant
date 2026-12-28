"""写盘后必须回写 manifest 统计字段：不回写要能被 --check 判出，回写后必须 PASS。

覆盖 ``src/data/manifest_refresh.py`` 的三种现有布局与两种失败形态：

* 布局 A：``files`` 是 list，条目自带相对 store 根的 ``path``（meta/factors）；
* 布局 B：条目的 ``path`` 只有文件名、目录由顶层 ``dir`` 给出（meta/anomalies）；
* 布局 C：顶层自述 + ``sibling_tables.files``（meta/breadth）。

判「不一致」用 ``tools/manifest_tool.py`` 自己的核对函数，不另写一套口径——
否则测试与生产核对标准可能各说各话。
"""

import hashlib
import json
from datetime import date

import polars as pl
import pytest

from src.data.manifest_refresh import refresh_manifest_files, register_manifest_files
from tools.manifest_tool import FactsCache, check_manifest, register_missing

STALE = {'rows': 1, 'bytes': 1, 'sha256': '0' * 64}


def _sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _check(root, manifest_rel):
    return check_manifest(root / manifest_rel, root, FactsCache())


def _write_manifest(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding='utf-8')


def _frame(days):
    return pl.DataFrame({
        'ts_code': ['000001.SZ'] * days,
        'effective_date': [f'2020-01-{day:02d}' for day in range(1, days + 1)],
        'value': list(range(days)),
    }).with_columns(pl.col('effective_date').str.to_date('%Y-%m-%d'))


def _write_csv(path, header, records):
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [','.join(header)] + [','.join(rec) for rec in records]
    path.write_text('\n'.join(lines) + '\n', encoding='utf-8')


def test_register_csv_entry_with_date_column(tmp_path):
    """非 parquet 补登：CSV 按盘实测 rows/bytes/sha256/columns，并登记识别出的 date_range。"""
    root = tmp_path / 'store'
    target = root / 'meta' / 'macro' / 'cn_treasury_yield_10y.csv'
    _write_csv(target, ['date', 'y10'],
               [['2024-01-02', '2.5'], ['2024-01-03', '2.6']])
    manifest = root / 'meta' / 'macro' / 'manifest.json'
    _write_manifest(manifest, {'dataset': 'macro', 'files': []})

    added = register_manifest_files(manifest, root, [target])

    assert added == ['meta/macro/cn_treasury_yield_10y.csv']
    entry = json.loads(manifest.read_text(encoding='utf-8'))['files'][0]
    assert entry['rows'] == 2
    assert entry['bytes'] == target.stat().st_size
    assert entry['sha256'] == _sha(target)
    assert entry['columns'] == ['date', 'y10']
    assert entry['date_column'] == 'date'
    assert entry['date_range'] == ['2024-01-02', '2024-01-03']
    assert _check(root, 'meta/macro/manifest.json').bad == 0


def test_register_csv_without_date_column_leaves_date_range_empty(tmp_path):
    """认不出日期列时 date_range 留空并写 note，不按内容猜列。"""
    root = tmp_path / 'store'
    target = root / 'meta' / 'registry' / 'ledger.csv'
    _write_csv(target, ['kind', 'value'], [['a', '1'], ['b', '2']])
    manifest = root / 'meta' / 'registry' / 'manifest.json'
    _write_manifest(manifest, {'dataset': 'registry', 'files': []})

    register_manifest_files(manifest, root, [target])

    entry = json.loads(manifest.read_text(encoding='utf-8'))['files'][0]
    assert 'date_range' not in entry
    assert 'date_column' not in entry
    assert '日期列未识别' in entry['note']


def test_register_parquet_entry_keys_unchanged(tmp_path):
    """parquet 补登路径行为不变：条目仍只有 path/rows/bytes/sha256/columns/note。"""
    root = tmp_path / 'store'
    target = root / 'meta' / 'factors' / 'x.parquet'
    target.parent.mkdir(parents=True)
    _frame(2).write_parquet(target)
    manifest = root / 'meta' / 'factors' / 'manifest.json'
    _write_manifest(manifest, {'dataset': 'factors', 'files': []})

    register_manifest_files(manifest, root, [target])

    entry = json.loads(manifest.read_text(encoding='utf-8'))['files'][0]
    assert set(entry) == {'path', 'rows', 'bytes', 'sha256', 'columns', 'note'}
    assert entry['rows'] == 2


def test_register_missing_scans_csv_and_skips_exempt(tmp_path, monkeypatch):
    """--write 的扫描面覆盖 CSV；豁免表里的文件一律不动。"""
    root = tmp_path / 'store'
    _write_csv(root / 'meta' / 'macro' / 'a.csv', ['date', 'v'], [['2024-01-02', '1']])
    _write_csv(root / 'meta' / 'macro' / 'b.csv', ['k'], [['1']])
    _write_manifest(root / 'meta' / 'macro' / 'manifest.json',
                    {'dataset': 'macro', 'files': []})
    monkeypatch.setattr('tools.manifest_tool.load_coverage_exemptions',
                        lambda: {'meta/macro/b.csv': {'category': 'state'}})

    added, skipped = register_missing(root)

    assert added == ['meta/macro/a.csv']
    assert skipped == []


def test_sidecar_stats_block_refreshed_rows_start_end(tmp_path):
    """嵌套 ``stats`` 块的 rows/start/end 必须随盘面实测回写，质量字段原样保留。"""
    root = tmp_path / 'store'
    target = root / 'quotes' / 'stock' / 'sh' / '600000.SH.parquet'
    target.parent.mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['600000.SH'] * 3,
        'date': [date(2026, 12, 22), date(2026, 12, 24), date(2026, 12, 25)],
        'close': [10.0, 10.5, 10.8],
    }).write_parquet(target)
    sidecar = target.with_suffix('.manifest.json')
    rel = 'quotes/stock/sh/600000.SH.parquet'
    _write_manifest(sidecar, {
        'path': rel,
        'ts_code': '600000.SH',
        **STALE,
        'columns': ['ts_code', 'date', 'close'],
        'stats': {'rows': 1, 'start': '2026-11-01', 'end': '2026-11-13',
                  'dup_dates': 0, 'date_sorted': True, 'null_cells': 0},
        'note': '人工登记项不得被回写覆盖',
    })

    refreshed = refresh_manifest_files(sidecar, root, [target])
    assert refreshed == [rel]
    payload = json.loads(sidecar.read_text(encoding='utf-8'))
    assert payload['rows'] == 3
    assert payload['stats'] == {'rows': 3, 'start': '2026-12-22', 'end': '2026-12-25',
                               'dup_dates': 0, 'date_sorted': True, 'null_cells': 0}
    assert payload['note'] == '人工登记项不得被回写覆盖'
    # 幂等：第二次调用无改动即不重写文件。
    before = sidecar.read_bytes()
    assert refresh_manifest_files(sidecar, root, [target]) == [rel]
    assert sidecar.read_bytes() == before


def test_daily_resweep_fixes_only_stale_sidecar_stats(tmp_path):
    """日更 manifest 步的侧车收口：只改 rows 不符的件，已一致的件不重写（幂等）。"""
    from tools import daily_update as du

    root = tmp_path / 'store'
    stale = root / 'quotes' / 'stock' / 'sh' / '600000.SH.parquet'
    fresh = root / 'quotes' / 'stock' / 'sh' / '000001.SZ.parquet'
    for path, days in ((stale, 3), (fresh, 2)):
        path.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({
            'ts_code': [path.stem] * days,
            'date': [date(2026, 12, 22 + i) for i in range(days)],
            'close': [10.0 + i for i in range(days)],
        }).write_parquet(path)
        _write_manifest(path.with_suffix('.manifest.json'), {
            'path': path.relative_to(root).as_posix(), **STALE,
            'columns': ['ts_code', 'date', 'close'],
            'stats': {'rows': 1, 'start': '2026-11-01', 'end': '2026-11-13'},
        })
    fresh_side = fresh.with_suffix('.manifest.json')
    payload = json.loads(fresh_side.read_text(encoding='utf-8'))
    payload.update({'rows': 2, 'bytes': fresh.stat().st_size, 'sha256': _sha(fresh)})
    payload['stats'].update({'rows': 2, 'start': '2026-12-22', 'end': '2026-12-23'})
    _write_manifest(fresh_side, payload)
    before = fresh_side.read_bytes()

    assert du._resweep_quote_sidecars(root, None, 1) == 1
    fixed = json.loads(stale.with_suffix('.manifest.json').read_text(encoding='utf-8'))
    assert fixed['stats'] == {'rows': 3, 'start': '2026-12-22', 'end': '2026-12-24'}
    assert fresh_side.read_bytes() == before
    assert du._resweep_quote_sidecars(root, None, 1) == 0


def test_factors_layout_detects_drift_then_refresh_passes(tmp_path):
    """布局 A：写盘不回写 → --check 报不一致；回写后 PASS，人工字段不动。"""
    root = tmp_path / 'store'
    target = root / 'meta' / 'factors' / 'stock_shares.parquet'
    target.parent.mkdir(parents=True)
    manifest = target.parent / 'manifest.json'
    _write_manifest(manifest, {
        'dataset': '股本区间事实表',
        'authority': '清单 L39',
        'files': [{
            'path': 'meta/factors/stock_shares.parquet', **STALE,
            'columns': ['ts_code', 'effective_date', 'value'],
            'date_column': 'effective_date',
            'date_range': ['2020-01-01', '2020-01-01'],
            'note': '人工登记项不得被回写覆盖',
        }],
    })
    _frame(3).write_parquet(target)

    before = _check(root, 'meta/factors/manifest.json')
    assert before.bad >= 2, before.issues
    assert any(issue.kind == 'rows' for issue in before.issues)
    assert any(issue.kind == 'sha256' for issue in before.issues)

    refreshed = refresh_manifest_files(manifest, root, [target], required=True)
    assert refreshed == ['meta/factors/stock_shares.parquet']

    after = _check(root, 'meta/factors/manifest.json')
    assert after.bad == 0, after.issues
    assert after.ok_records == 1

    entry = json.loads(manifest.read_text(encoding='utf-8'))['files'][0]
    assert entry['rows'] == 3
    assert entry['bytes'] == target.stat().st_size
    assert entry['sha256'] == _sha(target)
    assert entry['date_range'] == ['2020-01-01', '2020-01-03']
    assert entry['note'] == '人工登记项不得被回写覆盖'


def test_refresh_csv_entry_recomputes_date_range(tmp_path):
    """CSV 条目回写：rows/bytes/sha256 与 date_range 一并按盘实测重算。

    2026-12-28 回归：treasury 10Y CSV 由 publish 追加 5 行后条目停在 5491 行，
    ``_date_bounds`` 只认 parquet 还会让 CSV 的 date_range 永远不更新。
    """
    root = tmp_path / 'store'
    target = root / 'meta' / 'macro' / 'cn_treasury_yield_10y.csv'
    _write_csv(target, ['date', 'y10'],
               [['2024-01-02', '2.1'], ['2024-01-03', '2.2']])
    manifest = target.parent / 'manifest.json'
    _write_manifest(manifest, {'files': {'cn_treasury_yield_10y.csv': {
        **STALE, 'columns': ['date', 'y10'], 'date_column': 'date',
        'date_range': ['2020-01-01', '2020-01-01']}}})

    assert refresh_manifest_files(manifest, root, [target], required=True) == [
        'meta/macro/cn_treasury_yield_10y.csv']
    after = _check(root, 'meta/macro/manifest.json')
    assert after.bad == 0, after.issues
    entry = json.loads(manifest.read_text(encoding='utf-8'))['files'][
        'cn_treasury_yield_10y.csv']
    assert entry['rows'] == 2
    assert entry['date_range'] == ['2024-01-02', '2024-01-03']


def test_csv_entry_with_top_level_dir(tmp_path):
    """布局 B：``dir`` + 裸文件名条目（meta/anomalies 的 CSV 台账）。"""
    root = tmp_path / 'store'
    target = root / 'meta' / 'anomalies' / 'fund_fake_bar_bars.csv'
    target.parent.mkdir(parents=True)
    manifest = target.parent / 'manifest.json'
    _write_manifest(manifest, {
        'dir': 'data/local_store/meta/anomalies',
        'dataset': '异常台账',
        'files': [{
            'path': 'fund_fake_bar_bars.csv', **STALE,
            'columns': ['ts_code', 'trade_date'],
            'level': 'A',
        }],
    })
    target.write_text('ts_code,trade_date\n588810.SH,2025-02-12\n', encoding='utf-8')

    before = _check(root, 'meta/anomalies/manifest.json')
    assert before.bad >= 2, before.issues

    assert refresh_manifest_files(manifest, root, [target], required=True) == [
        'meta/anomalies/fund_fake_bar_bars.csv']
    after = _check(root, 'meta/anomalies/manifest.json')
    assert after.bad == 0, after.issues
    entry = json.loads(manifest.read_text(encoding='utf-8'))['files'][0]
    assert entry['rows'] == 1
    assert entry['level'] == 'A'


def test_self_describing_and_sibling_entries(tmp_path):
    """布局 C：顶层自述 + ``sibling_tables.files`` 两条记录一并重算。"""
    root = tmp_path / 'store'
    breadth = root / 'meta' / 'breadth'
    breadth.mkdir(parents=True)
    ma = breadth / 'breadth_ma_daily.parquet'
    daily = breadth / 'breadth_daily.parquet'
    pl.DataFrame({'date': [date(2020, 1, 2)], 'pct': [1.0]}).write_parquet(ma)
    pl.DataFrame({'trade_date': [date(2020, 1, 2), date(2020, 1, 3)],
                  'up_count': [1, 2]}).write_parquet(daily)
    manifest = breadth / 'manifest.json'
    _write_manifest(manifest, {
        'path': 'data/local_store/meta/breadth/breadth_ma_daily.parquet',
        'dataset': '宽度两表',
        **STALE,
        'columns': ['date', 'pct'],
        'date_range': ['2020-01-01', '2020-01-01'],
        'sibling_tables': {'note': '同目录另一张表', 'files': [{
            'path': 'data/local_store/meta/breadth/breadth_daily.parquet',
            **STALE, 'cols': 1, 'columns': ['trade_date', 'up_count'],
            'date_column': 'trade_date', 'date_range': ['2020-01-01', '2020-01-01'],
        }]},
    })

    assert _check(root, 'meta/breadth/manifest.json').bad >= 2
    refreshed = refresh_manifest_files(manifest, root, [ma, daily], required=True)
    assert set(refreshed) == {'meta/breadth/breadth_ma_daily.parquet',
                              'meta/breadth/breadth_daily.parquet'}
    after = _check(root, 'meta/breadth/manifest.json')
    assert after.bad == 0, after.issues
    assert after.ok_records >= 2  # 顶层自述 1 条 + sibling 1 条（另含容器节点）

    payload = json.loads(manifest.read_text(encoding='utf-8'))
    assert payload['rows'] == 1
    assert payload['date_range'] == ['2020-01-02', '2020-01-02']
    sibling = payload['sibling_tables']['files'][0]
    assert sibling['rows'] == 2
    assert sibling['cols'] == 2
    assert sibling['date_range'] == ['2020-01-02', '2020-01-03']


def test_refresh_is_idempotent(tmp_path):
    """同一份磁盘内容重复回写不再产生字节变化（否则会刷出空台账记录）。"""
    root = tmp_path / 'store'
    target = root / 'meta' / 'events' / 'events.parquet'
    target.parent.mkdir(parents=True)
    manifest = target.parent / 'manifest.json'
    _write_manifest(manifest, {
        'files': [{'path': 'meta/events/events.parquet', **STALE,
                   'columns': ['event_id']}],
    })
    pl.DataFrame({'event_id': ['a', 'b']}).write_parquet(target)

    refresh_manifest_files(manifest, root, [target], required=True)
    first = manifest.read_bytes()
    refresh_manifest_files(manifest, root, [target], required=True)
    assert manifest.read_bytes() == first


def test_refresh_uses_provided_facts_without_recompute(tmp_path):
    """调用方已算好的 facts 直接复用：不再 stat + 重算磁盘，回写值与之逐项一致。"""
    root = tmp_path / 'store'
    target = root / 'meta' / 'events' / 'events.parquet'
    target.parent.mkdir(parents=True)
    manifest = target.parent / 'manifest.json'
    _write_manifest(manifest, {
        'files': [{'path': 'meta/events/events.parquet', **STALE,
                   'columns': ['event_id']}],
    })
    pl.DataFrame({'event_id': ['a']}).write_parquet(target)
    rel = 'meta/events/events.parquet'
    provided = {
        rel: {'rows': 7, 'bytes': 12345, 'sha256': 'c' * 64, 'columns': ['event_id']},
    }

    refreshed = refresh_manifest_files(
        manifest, root, [target], required=True, facts=provided)

    assert refreshed == [rel]
    entry = json.loads(manifest.read_text(encoding='utf-8'))['files'][0]
    assert entry['rows'] == 7
    assert entry['bytes'] == 12345
    assert entry['sha256'] == 'c' * 64


def test_required_raises_when_entry_missing(tmp_path):
    """漏登记不是「无需回写」：required=True 必须报错，不静默跳过。"""
    root = tmp_path / 'store'
    target = root / 'meta' / 'events' / 'events.parquet'
    target.parent.mkdir(parents=True)
    manifest = target.parent / 'manifest.json'
    _write_manifest(manifest, {'files': []})
    pl.DataFrame({'event_id': ['a']}).write_parquet(target)

    with pytest.raises(RuntimeError, match='没有 meta/events/events.parquet 的登记条目'):
        refresh_manifest_files(manifest, root, [target], required=True)


def test_missing_manifest_is_silent(tmp_path):
    """临时 store 没有 manifest 时直接跳过，不凭空造登记文件。"""
    root = tmp_path / 'store'
    target = root / 'meta' / 'events' / 'events.parquet'
    target.parent.mkdir(parents=True)
    pl.DataFrame({'event_id': ['a']}).write_parquet(target)

    assert refresh_manifest_files(target.parent / 'manifest.json', root,
                                  [target], required=True) == []
    assert not (target.parent / 'manifest.json').exists()


def test_register_missing_entry_writes_full_fields(tmp_path):
    """新表补登：manifest 出现完整条目，且 --check 直接 PASS。"""
    root = tmp_path / 'store'
    target = root / 'meta' / 'region_members.parquet'
    target.parent.mkdir(parents=True)
    manifest = target.parent / 'manifest.json'
    _write_manifest(manifest, {'dataset': 'meta', 'files': []})
    pl.DataFrame({'ts_code': ['000001.SZ'], 'sector_name': ['浙江省']}).write_parquet(target)

    added = register_manifest_files(manifest, root, [target])

    assert added == ['meta/region_members.parquet']
    entry = json.loads(manifest.read_text(encoding='utf-8'))['files'][0]
    assert entry['path'] == 'meta/region_members.parquet'
    assert entry['rows'] == 1
    assert entry['bytes'] == target.stat().st_size
    assert entry['sha256'] == _sha(target)
    assert entry['columns'] == ['ts_code', 'sector_name']
    assert entry['note']
    after = _check(root, 'meta/manifest.json')
    assert after.bad == 0, after.issues
    assert after.ok_records == 1


def test_register_is_idempotent(tmp_path):
    """重复补登不产生重复条目，也不改写文件（幂等）。"""
    root = tmp_path / 'store'
    target = root / 'meta' / 'region' / 'area_map.parquet'
    target.parent.mkdir(parents=True)
    manifest = root / 'meta' / 'manifest.json'
    _write_manifest(manifest, {'dataset': 'meta', 'files': []})
    pl.DataFrame({'area': ['浙江省'], 'province': ['浙江省']}).write_parquet(target)

    assert register_manifest_files(manifest, root, [target]) == ['meta/region/area_map.parquet']
    before = manifest.read_bytes()
    assert register_manifest_files(manifest, root, [target]) == []
    assert manifest.read_bytes() == before
    entries = json.loads(manifest.read_text(encoding='utf-8'))['files']
    assert [entry['path'] for entry in entries] == ['meta/region/area_map.parquet']


def test_register_skips_missing_file(tmp_path):
    """文件不存在时不写「登记了路径、磁盘上没有」的脏条目。"""
    root = tmp_path / 'store'
    root.mkdir()
    manifest = root / 'manifest.json'
    _write_manifest(manifest, {'dataset': 'meta', 'files': []})
    before = manifest.read_bytes()

    assert register_manifest_files(manifest, root, [root / 'meta' / 'ghost.parquet']) == []
    assert manifest.read_bytes() == before


def test_register_missing_scans_to_nearest_directory_manifest(tmp_path):
    """--write 扫描：未登记的 parquet 补到最近的目录级 manifest（无则跳过不造文件）。"""
    root = tmp_path / 'store'
    (root / 'meta' / 'region').mkdir(parents=True)
    _write_manifest(root / 'meta' / 'manifest.json', {'dataset': 'meta', 'files': []})
    pl.DataFrame({'a': [1, 2]}).write_parquet(root / 'meta' / 'region_members.parquet')
    pl.DataFrame({'a': [1]}).write_parquet(root / 'meta' / 'region' / 'area_map.parquet')

    added, skipped = register_missing(root)

    assert sorted(added) == ['meta/region/area_map.parquet', 'meta/region_members.parquet']
    assert skipped == []
    assert register_missing(root) == ([], [])


def test_register_missing_reports_files_without_target_manifest(tmp_path):
    """没有任何可追加 manifest 时不落盘，只列入跳过清单。"""
    root = tmp_path / 'store'
    (root / 'meta').mkdir(parents=True)
    pl.DataFrame({'a': [1]}).write_parquet(root / 'meta' / 'orphan.parquet')

    added, skipped = register_missing(root)

    assert added == []
    assert skipped == ['meta/orphan.parquet']
    assert not any(root.rglob('manifest.json'))
