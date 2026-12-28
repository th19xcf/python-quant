#!/usr/bin/env python3

"""critical_assets 增量备份回归：枚举全量、未变件跳过、变更件重算、verify 仍全量。"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from tools import backup_critical_assets as ca


def _stats() -> dict[str, int]:
    return {'enumerated': 0, 'copied': 0, 'skipped': 0, 'hashed': 0}


@pytest.fixture()
def sample(tmp_path: Path) -> tuple[Path, Path, Path]:
    root = tmp_path / 'repo'
    dest = tmp_path / 'backup'
    source = root / 'data' / 'a.parquet'
    source.parent.mkdir(parents=True)
    source.write_bytes(b'payload-1')
    return root, dest, source


def test_second_copy_skips_unchanged_and_reuses_sha256(
        sample: tuple[Path, Path, Path]) -> None:
    _, dest, source = sample
    first = _stats()
    entries = ca._copy_assets([(source, 'data/a.parquet')], dest, stats=first)
    assert first == {'enumerated': 1, 'copied': 1, 'skipped': 0, 'hashed': 1}
    baseline = entries[0]

    second = _stats()
    entries = ca._copy_assets([(source, 'data/a.parquet')], dest,
                              previous={'data/a.parquet': baseline}, stats=second)
    assert second == {'enumerated': 1, 'copied': 0, 'skipped': 1, 'hashed': 0}
    assert entries[0]['sha256'] == baseline['sha256']
    assert entries[0]['bytes'] == len(b'payload-1')


def test_missing_target_is_copied_even_if_manifest_matches(
        sample: tuple[Path, Path, Path]) -> None:
    _, dest, source = sample
    entries = ca._copy_assets([(source, 'data/a.parquet')], dest)
    (dest / 'data' / 'a.parquet').unlink()

    stats = _stats()
    ca._copy_assets([(source, 'data/a.parquet')], dest,
                    previous={'data/a.parquet': entries[0]}, stats=stats)
    assert stats['copied'] == 1 and stats['skipped'] == 0
    assert (dest / 'data' / 'a.parquet').read_bytes() == b'payload-1'


def test_changed_mtime_or_size_is_copied_and_rehashed(
        sample: tuple[Path, Path, Path]) -> None:
    _, dest, source = sample
    entries = ca._copy_assets([(source, 'data/a.parquet')], dest)
    baseline = entries[0]

    # 内容不变、只改 mtime：rsync 口径按「变了」处理，重拷并重算
    stamp = source.stat().st_mtime + 10
    os.utime(source, (stamp, stamp))
    stats = _stats()
    entries = ca._copy_assets([(source, 'data/a.parquet')], dest,
                              previous={'data/a.parquet': baseline}, stats=stats)
    assert stats == {'enumerated': 1, 'copied': 1, 'skipped': 0, 'hashed': 1}
    after_mtime = entries[0]

    # 内容变化：sha256 必须跟着变
    source.write_bytes(b'payload-2-longer')
    entries = ca._copy_assets([(source, 'data/a.parquet')], dest,
                              previous={'data/a.parquet': after_mtime})
    assert entries[0]['sha256'] != baseline['sha256']


def test_backup_keeps_full_enumeration_and_skips_copy2_on_rerun(
        sample: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch) -> None:
    root, dest, source = sample
    other = root / 'data' / 'b.parquet'
    other.write_bytes(b'payload-b')
    assets = sorted([(source, 'data/a.parquet'), (other, 'data/b.parquet')],
                    key=lambda item: item[1])
    monkeypatch.setattr(ca, 'collect_assets', lambda _root: list(assets))

    first = ca.backup(root, dest)
    assert first['file_count'] == 2

    copied: list[tuple[object, ...]] = []
    real_copy2 = ca.shutil.copy2

    def _record(*args, **kwargs):
        copied.append(args)
        return real_copy2(*args, **kwargs)

    monkeypatch.setattr(ca.shutil, 'copy2', _record)
    second = ca.backup(root, dest)

    assert copied == []  # 未变件不复制
    assert second['file_count'] == 2  # 枚举与 manifest 登记仍是全量
    assert [item['relative_path'] for item in second['files']] == [
        'data/a.parquet', 'data/b.parquet']
    assert [item['sha256'] for item in second['files']] == [
        item['sha256'] for item in first['files']]
    assert ca.verify(root, dest)[:2] == (2, 0)


def test_verify_still_rehashes_target_with_same_size_and_mtime(
        sample: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch) -> None:
    """增量只作用于复制；verify 仍逐件全量复算，同 size + mtime 的篡改必须报出。"""
    root, dest, source = sample
    monkeypatch.setattr(ca, 'collect_assets',
                        lambda _root: [(source, 'data/a.parquet')])
    ca.backup(root, dest)

    target = dest / 'data' / 'a.parquet'
    stat = target.stat()
    target.write_bytes(b'X' * stat.st_size)
    os.utime(target, ns=(stat.st_atime_ns, stat.st_mtime_ns))

    passed, failed, problems = ca.verify(root, dest)
    assert (passed, failed) == (0, 1)
    assert problems == ['备份哈希不符: data/a.parquet']
