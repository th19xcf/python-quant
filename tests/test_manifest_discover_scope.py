"""全库核对范围：``backtest_runs/`` 与 ``_backup/`` 不进数据集核对。

背景（2026-12-12）：``manifest_tool --check`` 全库 176 条不一致里有 27 条来自
``_backup/**`` 的回滚快照（登记值描述「当时」，对照今天的磁盘必然全不一致），
另有 9 份 ``backtest_runs/strategy_lab_示例_*`` 运行归档各报 4 项「语义未登记」。
这两段在同文件的 ``coverage_gaps`` 与 ``daily_update.SKIP_DIRS`` 早已排除，
只有 ``discover`` 漏了，导致同一工具两处口径互相矛盾。本用例锁住口径一致。
"""

import json

from tools.manifest_tool import (
    FactsCache,
    check_manifest,
    coverage_gaps,
    discover,
    in_intermediate_dir,
)


def test_intermediate_dirs_are_skipped_anywhere_in_path():
    assert in_intermediate_dir('_staging/sw_index_20261128/801010.SH.parquet')
    assert in_intermediate_dir('_backup/quotes_000001_g079_20261112/x.parquet')
    assert in_intermediate_dir('factors/_backup/stock_dividend_20261211_pre.parquet')
    assert not in_intermediate_dir('quotes/stock/sz/000001.SZ.parquet')
    assert not in_intermediate_dir('meta/_staging_note.json')  # 只是同名前缀，不是目录


def _write(root, rel):
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('{}', encoding='utf-8')
    return path


def test_discover_skips_backtest_runs_and_backup(tmp_path):
    root = tmp_path / 'store'
    for rel in ('quotes/stock/sz/000001.SZ.manifest.json',
                'meta/manifest.json',
                '_backup/st_cov_ruling_20261207/manifest.json',
                '_backup/st_600745_20261207/meta/st/daily/manifest.json',
                'factors/_backup/stock_dividend_20261211_pre_TD-B-23.manifest.json',
                'backtest_runs/strategy_lab_示例_低估值低波月频_20261118-091919/manifest.json'):
        _write(root, rel)

    rels = [p.relative_to(root).as_posix() for p in discover(root)]
    assert rels == ['meta/manifest.json', 'quotes/stock/sz/000001.SZ.manifest.json']


def test_coverage_gaps_skip_intermediate_and_run_archives(tmp_path):
    root = tmp_path / 'store'
    for rel in ('quotes/stock/sz/000001.SZ.parquet',
                'quotes/stock/sz/000002.SZ.parquet',
                '_staging/sw_index_20261128/801010.SH.parquet',
                'factors/_backup/stock_dividend_20261211_pre.parquet',
                'backtest_runs/run1/positions.parquet'):
        _write(root, rel)
    gaps = coverage_gaps([], root)
    listed = [rel for bucket in gaps.values() for rels in bucket.values() for rel in rels]
    assert listed == ['quotes/stock/sz/000001.SZ.parquet', 'quotes/stock/sz/000002.SZ.parquet']


def test_check_manifest_path_filter_only_checks_matching_records(tmp_path):
    """``--path`` 记录级过滤：只核对命中的表，未命中的错误不进入结论。"""
    root = tmp_path / 'store'
    manifest_dir = root / 'limit'
    manifest_dir.mkdir(parents=True)
    (manifest_dir / 'fund_limit.parquet').write_bytes(b'abc')
    (manifest_dir / 'other.parquet').write_bytes(b'def')
    manifest = {
        'dir': 'limit',
        'files': {
            'fund_limit.parquet': {'bytes': 3},
            'other.parquet': {'bytes': 999},
        },
    }
    manifest_path = manifest_dir / 'manifest.json'
    manifest_path.write_text(json.dumps(manifest), encoding='utf-8')

    cache = FactsCache()
    full = check_manifest(manifest_path, root, cache)
    assert [i.kind for i in full.issues] == ['bytes']

    scoped = check_manifest(manifest_path, root, cache, ('fund_limit.parquet',))
    assert scoped.issues == []
    assert len(scoped.records) == 1
    assert scoped.ok_records == 1
