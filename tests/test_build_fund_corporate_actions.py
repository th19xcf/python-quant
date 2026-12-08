"""``--no-write`` 语义回归：只算候选与对拍，磁盘不得新增任何文件。

背景：2026-11-13 复现文档口径时，``--no-write`` 仍在
``_staging/ca_rebuild_<日期>/`` 下落了 ``old_vs_new_diff.csv`` 与
``summary.json``——触发字面是「不落盘」而实际建了目录、写了两个文件。
本用例把「整棵树前后文件集合相同」固定成断言。
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl
import pytest

from tools import build_fund_corporate_actions as bca


def _table() -> pl.DataFrame:
    return pl.DataFrame({
        'ts_code': ['150008.SZ', '150009.SZ'],
        'date': [date(2020, 1, 2), date(2020, 3, 4)],
        'prev_close': [1.0, 1.0],
        'close': [1.0, 1.0],
        'gap': [0.0, 0.0],
        'adj_prev': [1.0, 1.0],
        'adj_now': [1.0, 1.0],
        'basis': ['test', 'test'],
    }, schema=bca.SCHEMA)


def _files(root: Path) -> set[str]:
    return {str(p.relative_to(root)) for p in root.rglob('*') if p.is_file()}


def test_no_write_keeps_file_set_unchanged(tmp_path, monkeypatch):
    store = tmp_path / 'local_store'
    target = store / bca.REL_PATH
    target.parent.mkdir(parents=True)
    _table().write_parquet(target)
    (store / 'meta' / bca.MANIFEST_NAME).write_text('{}', encoding='utf-8')

    stage_root = tmp_path / 'staging'
    stage_root.mkdir()
    monkeypatch.setattr(bca, 'get_config', lambda: object())
    monkeypatch.setattr(bca, 'resolve_store_root', lambda _cfg: store)
    monkeypatch.setattr(bca, 'resolve_universe_codes', lambda _root: ['150008.SZ'])
    monkeypatch.setattr(
        bca, 'staging_dir', lambda name, with_date=True: stage_root / name)
    monkeypatch.setattr(bca, 'build_events', lambda _root, _codes: _table())
    monkeypatch.setattr(
        bca, 'sub_threshold_stats', lambda *_a, **_k: {'count': 0})

    before = _files(tmp_path)
    assert bca.main(['--no-write']) == 0
    assert _files(tmp_path) == before
    assert not (stage_root / 'ca_rebuild').exists()


def test_promote_rejected_write_keeps_target(tmp_path, monkeypatch):
    """promote 被契约/落盘拒绝时正式表必须仍在且内容不变（旧写法先 unlink 会丢表）。"""
    from src.data.dataset_contracts import ContractViolation

    store = tmp_path / 'data' / 'local_store'
    target = store / bca.REL_PATH
    target.parent.mkdir(parents=True)
    _table().write_parquet(target)
    before = target.read_bytes()
    stage = tmp_path / 'ca_rebuild'
    stage.mkdir()
    monkeypatch.setattr(bca, 'ROOT', tmp_path)   # 备份落 tmp，不碰仓库 _backup

    def reject(*_args, **_kwargs):
        raise ContractViolation('模拟契约校验拒绝')

    monkeypatch.setattr(bca, 'write_parquet_atomic', reject)
    with pytest.raises(ContractViolation):
        bca.promote(store, _table(), stage, codes=['150008.SZ'])

    assert target.is_file(), '被拒写入后正式表消失'
    assert target.read_bytes() == before, '正式表内容被改动'
    backups = list((tmp_path / '_backup').rglob(target.name))
    assert backups and backups[0].is_file(), '旧表副本应留在备份目录'


def test_default_universe_is_all_fund_basic_codes(tmp_path):
    store = tmp_path / 'local_store'
    (store / 'meta').mkdir(parents=True)
    pl.DataFrame({
        'ts_code': ['150008.SZ', '510050.SH', '159919.SZ'],
    }).write_parquet(store / 'meta' / 'fund_basic.parquet')
    assert bca.resolve_universe_codes(store) == [
        '150008.SZ', '159919.SZ', '510050.SH']


def test_legacy_scope_freezes_193_codes():
    codes = bca.resolve_legacy_codes()
    assert len(codes) == 193
    assert codes == sorted(set(codes))
    assert '150008.SZ' in codes and '159919.SZ' not in codes


def test_legacy_scope_cannot_promote():
    with pytest.raises(SystemExit):
        bca.main(['--legacy-scope', '--promote'])
