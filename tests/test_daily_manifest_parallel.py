"""日更 manifest 侧车回写 / 逐件对账的并行化回归测试。

覆盖：
1. ``_refresh`` 串行与并行写出的 manifest 逐字节一致、回写计数一致；
2. ``_verify`` 串行与并行报告完全一致（含失败清单）；
3. 并行下单件失败不被吞掉（失败的件仍逐件报出）；
4. 对账摘要字段完整且真的落盘，并且并行度确实来自配置；
5. 并行度默认值 / 环境变量覆盖 / 下限行为。
"""

import json
import os
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from tools import daily_update as du


@pytest.fixture(autouse=True)
def _pin_sidecar_mode(monkeypatch):
    """钉住逐件侧车写入模式：本文件测的是 sidecar 回写链路的并行化。

    根 `.env` 若设 ``QUANT_QUOTES_SIDECAR_MODE=ledger``，``_refresh`` 会整批跳过
    行情侧车回写，这里的用例会以「没回写」变红——那是环境差异而非逻辑失败。
    需要 ledger 态的用例在自身用例体内 ``monkeypatch.setenv`` 覆盖即可。
    """
    monkeypatch.setenv('QUANT_QUOTES_SIDECAR_MODE', 'sidecar')


def _build_store(root: Path) -> dict[str, int]:
    """造一个含个股、基金 sidecar 与 meta 目录级 manifest 的最小 store。"""
    sh = root / 'quotes' / 'stock' / 'sh'
    sh.mkdir(parents=True)
    for code in ('600000.SH', '600001.SH', '600002.SH'):
        frame = pl.DataFrame({'date': [date(2026, 12, 4)], 'ts_code': [code],
                              'close': [10.0]})
        frame.write_parquet(sh / f'{code}.parquet')
        (sh / f'{code}.manifest.json').write_text(json.dumps({
            'path': f'quotes/stock/sh/{code}.parquet', 'ts_code': code,
            'rows': 0, 'bytes': 0, 'sha256': 'stale'}), encoding='utf-8')
    fund = root / 'quotes' / 'fund' / 'sh'
    fund.mkdir(parents=True)
    pl.DataFrame({'date': [date(2026, 12, 4)], 'ts_code': ['510300.SH'],
                  'close': [4.0]}).write_parquet(fund / '510300.SH.parquet')
    (fund / '510300.SH.manifest.json').write_text(json.dumps({
        'path': 'quotes/fund/sh/510300.SH.parquet', 'rows': 0,
        'bytes': 0, 'sha256': 'stale'}), encoding='utf-8')
    events = root / 'meta' / 'events'
    events.mkdir(parents=True)
    pl.DataFrame({'event_date': [date(2026, 12, 4)], 'ts_code': ['600000.SH']}
                 ).write_parquet(events / 'events.parquet')
    (events / 'manifest.json').write_text(json.dumps({
        'files': {'events.parquet': {'rows': 0, 'bytes': 0, 'sha256': 'stale'}}}
    ), encoding='utf-8')
    return {
        'quotes/stock/sh/600000.SH.parquet': 1,
        'quotes/stock/sh/600001.SH.parquet': 1,
        'quotes/stock/sh/600002.SH.parquet': 1,
        'quotes/fund/sh/510300.SH.parquet': 1,
        'meta/events/events.parquet': 1,
    }


def _manifest_bytes(root: Path) -> dict[str, bytes]:
    return {path.relative_to(root).as_posix(): path.read_bytes()
            for path in sorted(root.rglob('*.manifest.json'))}


def _candidate_manifests(root: Path, rels) -> list[Path]:
    """按 _step_manifest 的口径列出每件要解析的 sidecar / 目录 manifest。"""
    out: list[Path] = []
    for rel in rels:
        path = root / rel
        out.append(path.with_suffix('.manifest.json'))
        out.append(path.parent / 'manifest.json')
    return out


def test_refresh_parallel_matches_serial(tmp_path):
    serial = tmp_path / 'serial'
    parallel = tmp_path / 'parallel'
    changed_s = _build_store(serial)
    changed_p = _build_store(parallel)
    facts_s = du._changed_data_facts(serial, changed_s)
    facts_p = du._changed_data_facts(parallel, changed_p)

    n_serial = du._refresh(serial, changed_s, None, facts_s, workers=1)
    n_parallel = du._refresh(parallel, changed_p, None, facts_p, workers=8)

    assert n_serial == n_parallel == 5
    assert _manifest_bytes(serial) == _manifest_bytes(parallel)


def test_verify_parallel_matches_serial(tmp_path):
    root = tmp_path / 'store'
    changed = _build_store(root)
    facts = du._changed_data_facts(root, changed)
    du._refresh(root, changed, None, facts, workers=1)

    serial = du._verify(root, changed, set(changed), {}, {}, None, facts, workers=1)
    parallel = du._verify(root, changed, set(changed), {}, {}, None, facts, workers=8)

    assert serial == parallel
    assert serial['problems'] == []


def test_verify_parallel_does_not_swallow_single_failure(tmp_path):
    root = tmp_path / 'store'
    changed = _build_store(root)
    facts = du._changed_data_facts(root, changed)
    du._refresh(root, changed, None, facts, workers=1)
    # 只把 600001 的登记行数改错，其余正确
    side = root / 'quotes' / 'stock' / 'sh' / '600001.SH.manifest.json'
    payload = json.loads(side.read_text(encoding='utf-8'))
    payload['rows'] = 999
    side.write_text(json.dumps(payload), encoding='utf-8')

    report = du._verify(root, changed, set(changed), {}, {}, None, facts, workers=8)

    assert report['failed'] == 1
    assert any(item.startswith('quotes/stock/sh/600001.SH.parquet:rows')
               for item in report['mismatches'])


def test_step_manifest_writes_summary_and_uses_workers(tmp_path, monkeypatch):
    from tools import daily_update as mod

    root = tmp_path / 'store'
    _build_store(root)
    monkeypatch.setattr(mod, '_sync_disk_scan_ledger', lambda r: 'stub')
    monkeypatch.setattr(mod, 'MANIFEST_FACTS_CACHE', tmp_path / 'facts.json')
    summary_dir = tmp_path / 'work_logs'
    monkeypatch.setattr(mod, 'WORK_LOG_DIR', summary_dir)
    monkeypatch.setattr(mod, 'manifest_parallel_workers', lambda: 4)
    all_files = set(mod._walk(root, 0.0))

    plan = mod._Plan(
        root=root, config=None, store=None, factor_store=None,
        data_types=['stock'], codes=None, latest=date(2026, 12, 4),
        coverage={}, gaps=[], skipped=[], inputs={},
        expected=set(all_files), plan_quote=set(),
        range_label='', marker_ts=0.0)
    args = type('Args', (), {'manifest_full_hash': False,
                            'max_gap_days': mod.DEFAULT_MAX_GAP_DAYS})()

    ok, detail = mod._step_manifest(plan, args, {})

    summary_path = summary_dir / 'manifest_reconcile_summary_20261204.json'
    assert ok is True, detail
    assert summary_path.is_file()
    summary = json.loads(summary_path.read_text(encoding='utf-8'))
    assert set(summary) >= {
        'date', 'workers', 'changed_files', 'data_files', 'refresh', 'verify',
        'rows', 'gap', 'timings_s', 'cache', 'ok'}
    assert summary['workers'] == 4
    assert summary['changed_files'] == len(all_files)
    assert summary['verify']['checked'] > 0
    assert summary['verify']['failed'] == 0
    assert summary['ok'] is True
    assert set(summary['timings_s']) >= {
        'ledger_sync', 'walk', 'facts_hash', 'refresh', 'verify', 'total'}
    assert set(summary['cache']) >= {'path', 'hits', 'misses', 'recomputed'}


def test_manifest_parallel_workers_env(monkeypatch):
    from src.utils.env_settings import (
        MANIFEST_PARALLEL_WORKERS_MAX,
        manifest_parallel_workers,
    )

    monkeypatch.delenv('QUANT_MANIFEST_PARALLEL_WORKERS', raising=False)
    assert manifest_parallel_workers() == 4

    monkeypatch.setenv('QUANT_MANIFEST_PARALLEL_WORKERS', '3')
    assert manifest_parallel_workers() == 3

    monkeypatch.setenv('QUANT_MANIFEST_PARALLEL_WORKERS', '0')
    assert manifest_parallel_workers() == 1

    # 上限 16：调到 16 允许，超出按上限截断（防手滑写成几百路把句柄打满）
    assert MANIFEST_PARALLEL_WORKERS_MAX == 16
    monkeypatch.setenv('QUANT_MANIFEST_PARALLEL_WORKERS', '16')
    assert manifest_parallel_workers() == 16
    monkeypatch.setenv('QUANT_MANIFEST_PARALLEL_WORKERS', '99')
    assert manifest_parallel_workers() == 16


def test_refresh_skips_dump_and_write_when_nothing_changed(tmp_path):
    """侧车登记值与磁盘一致时既不序列化也不落盘（10k+ 件侧车的主开销在重复写）。"""
    from src.data import manifest_refresh as mr

    root = tmp_path / 'store'
    changed = _build_store(root)
    facts = du._changed_data_facts(root, changed)

    dumps: list[str] = []
    writes: list[Path] = []
    real_dump = mr._dump_payload
    real_write = mr.write_text_atomic

    def counting_dump(payload, original):
        dumps.append('dump')
        return real_dump(payload, original)

    def counting_write(text, target, *args, **kwargs):
        writes.append(Path(target))
        return real_write(text, target, *args, **kwargs)

    mr._dump_payload = counting_dump
    mr.write_text_atomic = counting_write
    try:
        first = du._refresh(root, changed, None, facts, workers=4)
        assert first == 5
        assert dumps and writes, '首次登记值滞后，必须序列化并回写'
        del dumps[:]
        del writes[:]
        second = du._refresh(root, changed, None, facts, workers=4)
        assert second == 5
        assert dumps == [], '登记值已一致时不该再序列化侧车'
        assert writes == [], '登记值已一致时不该再落盘'
    finally:
        mr._dump_payload = real_dump
        mr.write_text_atomic = real_write


def test_refresh_covers_meta_csv_not_only_parquet(tmp_path):
    """meta/ 下的 CSV 与 parquet 同批回写。

    2026-12-28 回归：``_refresh`` 只回写 parquet，treasury 10Y CSV 追加 5 行后
    条目停在 5491 行，日更 manifest 步判 rows/bytes/sha256 不符致命失败。
    """
    root = tmp_path / 'store'
    macro = root / 'meta' / 'macro'
    macro.mkdir(parents=True)
    target = macro / 'cn_treasury_yield_10y.csv'
    target.write_text('date,y10\n2026-12-24,1.80\n2026-12-25,1.81\n', encoding='utf-8')
    manifest = macro / 'manifest.json'
    manifest.write_text(json.dumps({'files': {'cn_treasury_yield_10y.csv': {
        'rows': 1, 'bytes': 1, 'sha256': 'stale',
        'columns': ['date', 'y10'], 'date_column': 'date',
        'date_range': ['2026-12-24', '2026-12-24']}}}, indent=2), encoding='utf-8')

    changed = {'meta/macro/cn_treasury_yield_10y.csv': target.stat().st_size}
    facts = du._changed_data_facts(root, changed)
    assert du._refresh(root, changed, None, facts, workers=1) == 1
    entry = json.loads(manifest.read_text(encoding='utf-8'))['files'][
        'cn_treasury_yield_10y.csv']
    assert entry['rows'] == 2
    assert entry['date_range'] == ['2026-12-24', '2026-12-25']


def test_manifest_index_hits_relative_case_and_filename_forms(tmp_path):
    """纯字符串归一的命中：相对声明、``.`` 段、大小写（Windows）与文件名键。"""
    root = tmp_path / 'store'
    changed = _build_store(root)
    index = du._ManifestIndex(root)
    index.preload(_candidate_manifests(root, changed), workers=4)

    node = index.find('quotes/stock/sh/600000.SH.parquet')
    assert node is not None and node['ts_code'] == '600000.SH'
    # 相对路径中的 ``.`` 段由 abspath 归一，仍应命中同一条目
    assert index.find('quotes/./stock/sh/600000.SH.parquet') is node
    # 大小写归一（Windows 文件系统不敏感，posix 上 normcase 不改写）
    if os.name == 'nt':
        assert index.find('QUOTES/Stock/SH/600000.SH.parquet') is node
    # 同目录以文件名为键的 manifest：{"files": {"events.parquet": {...}}}
    assert index.find('meta/events/events.parquet') is not None


def test_manifest_index_miss_and_fallback(tmp_path, monkeypatch):
    """不存在文件未命中；路径无法归一或索引无该件时回退旧 _find_entry。"""
    root = tmp_path / 'store'
    changed = _build_store(root)
    index = du._ManifestIndex(root)
    index.preload(_candidate_manifests(root, changed), workers=1)

    assert index.find('quotes/stock/sh/999999.SH.parquet') is None

    calls: list[str] = []
    sentinel = {'rows': 1, 'bytes': 2, 'sha256': 'x'}

    def fake_find(root_arg, rel, index_arg=None):
        calls.append(rel)
        return sentinel

    monkeypatch.setattr(du, '_find_entry', fake_find)
    assert index.find('quotes/stock/sh/999999.SH.parquet') is sentinel
    assert calls == ['quotes/stock/sh/999999.SH.parquet']

    # 目标路径归一失败（_path_key 返回 None）也必须走回退，而不是静默跳过
    monkeypatch.setattr(du, '_path_key', lambda _path: None)
    assert index.find('quotes/stock/sh/600000.SH.parquet') is sentinel
    assert len(calls) == 2


def test_manifest_index_layered_lookup_matches_full_candidates(tmp_path):
    """分层快路径与完整候选列表逐项一致；固定两级命中时不展开目录扫描。"""
    root = tmp_path / 'store'
    _build_store(root)
    stats = {'rows': 0, 'bytes': 1, 'sha256': 'stale'}
    # 祖父级 manifest（以文件名为键）
    stock = root / 'quotes' / 'stock'
    (stock / 'manifest.json').write_text(json.dumps({
        'files': {'sz/deep.parquet': dict(stats, path='quotes/stock/sz/deep.parquet')}
    }), encoding='utf-8')
    # 同目录其它 manifest
    sh = stock / 'sh'
    (sh / 'extra_manifest.json').write_text(json.dumps({
        'path': 'quotes/stock/sh/extra.parquet', 'rows': 0, 'bytes': 1,
        'sha256': 'x'}), encoding='utf-8')
    # 另一件的 sidecar 作为同目录 manifest 命中（缓存按目录复用后仍须可查）
    (sh / 'decl.manifest.json').write_text(json.dumps({
        'path': 'quotes/stock/sh/sib.parquet', 'rows': 0, 'bytes': 1,
        'sha256': 'x'}), encoding='utf-8')
    # 过期 sidecar（声明别的文件）应落到父目录 manifest
    (sh / '600004.SH.manifest.json').write_text(json.dumps({
        'path': 'quotes/stock/sh/none.parquet', 'rows': 0, 'bytes': 1,
        'sha256': 'x'}), encoding='utf-8')
    (sh / 'manifest.json').write_text(json.dumps({
        'files': {'600004.SH.parquet': dict(stats)}}), encoding='utf-8')

    rels = [
        'quotes/stock/sh/600000.SH.parquet',   # sidecar
        'meta/events/events.parquet',          # 父目录 manifest 文件名键
        'quotes/stock/sz/deep.parquet',        # 祖父级 manifest
        'quotes/stock/sh/extra.parquet',       # 同目录其它 manifest
        'quotes/stock/sh/sib.parquet',         # 另一件的 sidecar 作同目录 manifest
        'quotes/stock/sh/600004.SH.parquet',   # 过期 sidecar → 父目录 manifest
        'quotes/stock/sh/999999.SH.parquet',   # 全部未命中
    ]

    def legacy_find(index, rel):
        path = root / rel
        target = du._path_key(path)
        if target is not None:
            for manifest in du._manifest_candidates(path):
                key = du._path_key(manifest)
                if key is None or index.get(manifest) is None:
                    continue
                node = (index._declared.get(key) or {}).get(target)
                if node is not None:
                    return node
                if manifest.name == 'manifest.json':
                    node = (index._filename.get(key) or {}).get(target)
                    if node is not None:
                        return node
        return du._find_entry(index.root, rel)

    index = du._ManifestIndex(root)
    # 固定两级命中不展开目录扫描
    assert index.find('quotes/stock/sh/600000.SH.parquet') is not None
    assert index.find('meta/events/events.parquet') is not None
    assert index._siblings == {}
    # 与完整候选列表的旧算法逐项一致（含祖父级 / 同目录 / 过期 sidecar / 未命中）
    legacy = du._ManifestIndex(root)
    assert [index.find(rel) for rel in rels] == [legacy_find(legacy, rel) for rel in rels]
    # 目录清单按 parent 缓存且只在本索引对象内复用，invalidate 后失效
    cache_index = du._ManifestIndex(root)
    assert cache_index.find('quotes/stock/sh/extra.parquet') is not None
    assert len(cache_index._siblings) == 1
    snapshot = dict(cache_index._siblings)
    assert cache_index.find('quotes/stock/sh/extra.parquet') is not None
    assert cache_index._siblings == snapshot
    # 目录缓存已建后，另一件仍可借同目录的 sidecar 命中
    assert cache_index.find('quotes/stock/sh/sib.parquet') is not None
    assert cache_index._siblings == snapshot
    cache_index.invalidate(sh / 'extra_manifest.json')
    assert cache_index._siblings == {}


def test_manifest_index_symlink_falls_back_to_resolve(tmp_path):
    """软链：词法归一命中不了，必须回退 resolve 旧逻辑并保持原命中语义。"""
    root = tmp_path / 'store'
    changed = _build_store(root)
    real = root / 'quotes' / 'stock' / 'sh' / '600000.SH.parquet'
    link = root / 'quotes' / 'stock' / 'sh' / 'linked.SH.parquet'
    try:
        os.symlink(real, link)
    except (OSError, NotImplementedError):
        pytest.skip('当前环境不支持创建软链')
    # 软链自己的 sidecar 声明的是真实文件；旧逻辑按 resolve 判等命中
    (root / 'quotes' / 'stock' / 'sh' / 'linked.SH.manifest.json').write_text(
        json.dumps({'path': 'quotes/stock/sh/600000.SH.parquet',
                    'ts_code': 'linked.SH', 'rows': 0, 'bytes': 0,
                    'sha256': 'stale'}), encoding='utf-8')
    changed['quotes/stock/sh/linked.SH.parquet'] = 1
    index = du._ManifestIndex(root)
    index.preload(_candidate_manifests(root, changed), workers=1)

    node = index.find('quotes/stock/sh/linked.SH.parquet')
    assert node is not None and node['ts_code'] == 'linked.SH'


def test_verify_with_index_matches_legacy(tmp_path):
    """同一批 fixture 双跑：带索引（含回写就地更新）与旧实现逐项一致。"""
    root = tmp_path / 'store'
    changed = _build_store(root)
    facts = du._changed_data_facts(root, changed)
    index = du._ManifestIndex(root)
    index.preload(_candidate_manifests(root, changed), workers=4)

    assert du._refresh(root, changed, None, facts, workers=4, index=index) == 5
    indexed = du._verify(root, changed, set(changed), {}, {}, None, facts,
                         workers=4, index=index)
    legacy = du._verify(root, changed, set(changed), {}, {}, None, facts,
                        workers=4)
    assert indexed == legacy
    assert indexed['problems'] == []

    # 回写走索引与不走索引产出的 manifest 逐字节一致
    other = tmp_path / 'other'
    changed_o = _build_store(other)
    facts_o = du._changed_data_facts(other, changed_o)
    du._refresh(other, changed_o, None, facts_o, workers=4)
    assert _manifest_bytes(root) == _manifest_bytes(other)


def _write_quote(root: Path, rel: str, frame: pl.DataFrame) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(path)
    return path


def test_resweep_skips_ledger_mode(tmp_path, monkeypatch):
    """ledger 模式下侧车不再按日同步 stats：不写盘、mtime 不动、内容保持原样。"""
    root = tmp_path / 'store'
    path = _write_quote(root, 'quotes/stock/sh/600000.SH.parquet', pl.DataFrame({
        'date': [date(2026, 12, 4)], 'ts_code': ['600000.SH'], 'close': [10.0]}))
    sidecar = path.with_suffix('.manifest.json')
    sidecar.write_text(json.dumps({
        'path': 'quotes/stock/sh/600000.SH.parquet', 'rows': 0,
        'stats': {'rows': 0, 'start': '2026-01-01', 'end': '2026-01-01'}},
        ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    before_text = sidecar.read_text(encoding='utf-8')
    before_mtime = sidecar.stat().st_mtime_ns

    monkeypatch.setenv('QUANT_QUOTES_SIDECAR_MODE', 'ledger')
    assert du._resweep_quote_sidecars(root, None, 1) == 0
    assert sidecar.stat().st_mtime_ns == before_mtime
    assert sidecar.read_text(encoding='utf-8') == before_text

    # sidecar 模式仍按实测收口（行为不变），二次运行即零写盘（幂等）。
    monkeypatch.setenv('QUANT_QUOTES_SIDECAR_MODE', 'sidecar')
    assert du._resweep_quote_sidecars(root, None, 1) == 1
    assert json.loads(sidecar.read_text(encoding='utf-8'))['stats']['rows'] == 1
    settled = sidecar.stat().st_mtime_ns
    assert du._resweep_quote_sidecars(root, None, 1) == 0
    assert sidecar.stat().st_mtime_ns == settled


def test_create_missing_quote_sidecars_only_for_new_files(tmp_path):
    """新增行情件在同一步内补建侧车；既有侧车一字不动，二次调用零写盘。"""
    from src.data.manifest_refresh import file_facts

    root = tmp_path / 'store'
    new_path = _write_quote(root, 'quotes/fund/sh/563100.SH.parquet', pl.DataFrame({
        'date': [date(2026, 12, 4), date(2026, 12, 5)],
        'ts_code': ['563100.SH'] * 2, 'close': [1.0, 1.1]}))
    old_path = _write_quote(root, 'quotes/fund/sh/589670.SH.parquet', pl.DataFrame({
        'date': [date(2026, 12, 4)], 'ts_code': ['589670.SH'], 'close': [2.0]}))
    old_sidecar = old_path.with_suffix('.manifest.json')
    sentinel = '{"path": "quotes/fund/sh/589670.SH.parquet", "rows": 42}\n'
    old_sidecar.write_text(sentinel, encoding='utf-8')

    rels = ['quotes/fund/sh/563100.SH.parquet', 'quotes/fund/sh/589670.SH.parquet']
    facts = {rel: file_facts(root / rel) for rel in rels}
    assert du._create_missing_quote_sidecars(root, facts) == 1

    payload = json.loads(new_path.with_suffix('.manifest.json').read_text(encoding='utf-8'))
    assert payload['path'] == 'quotes/fund/sh/563100.SH.parquet'
    assert payload['rows'] == 2
    assert payload['sha256'] == facts['quotes/fund/sh/563100.SH.parquet']['sha256']
    assert payload['stats'] == {'rows': 2, 'start': '2026-12-04', 'end': '2026-12-05'}
    assert old_sidecar.read_text(encoding='utf-8') == sentinel
    assert du._create_missing_quote_sidecars(root, facts) == 0
