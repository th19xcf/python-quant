#!/usr/bin/env python3

"""critical_assets 归档区回归测试：归档件不计入在役统计、移入后 SHA256 不变。"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from tools import backup_critical_assets as ca


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_manifest(dest: Path, files: list[dict[str, object]]) -> None:
    (dest / ca.MANIFEST_NAME).write_text(
        json.dumps({'files': files}, ensure_ascii=False), encoding='utf-8'
    )


def test_archive_orphans_preserves_path_and_sha256(tmp_path: Path) -> None:
    dest = tmp_path / 'ca'
    source = dest / 'meta' / 'st' / 'old_snapshot.parquet'
    source.parent.mkdir(parents=True)
    source.write_bytes(b'orphan-bytes')
    before = _sha256(source)

    entries = ca.archive_orphans(dest, ['meta/st/old_snapshot.parquet'])

    archived = dest / ca.ARCHIVED_DIRNAME / 'meta' / 'st' / 'old_snapshot.parquet'
    assert archived.is_file()
    assert not source.exists()  # 只移动，不复制、不删除
    assert _sha256(archived) == before
    assert entries == [{
        'relative_path': 'meta/st/old_snapshot.parquet',
        'bytes': len(b'orphan-bytes'),
        'sha256': before,
    }]


def test_verify_ignores_archived_entries(tmp_path: Path) -> None:
    """归档件不参与在役通过数，也不进入缺失判定。"""
    dest = tmp_path / 'ca'
    live = dest / 'meta' / 'st' / 'live.parquet'
    live.parent.mkdir(parents=True)
    live.write_bytes(b'live')
    stale = dest / 'meta' / 'st' / 'stale.parquet'
    stale.write_bytes(b'stale')
    _write_manifest(dest, [{
        'relative_path': 'meta/st/live.parquet',
        'bytes': 4,
        'sha256': _sha256(live),
    }])

    ca.archive_orphans(dest, ['meta/st/stale.parquet'])
    passed, failed, problems = ca.verify(tmp_path, dest)

    assert (passed, failed, problems) == (1, 0, [])
    assert ca.archived_summary(dest) == {
        'file_count': 1,
        'total_bytes': len(b'stale'),
    }


def test_verify_flags_in_service_file_only_in_archive(tmp_path: Path) -> None:
    """manifest 内的在役件被移入归档区后必须报问题，不得算作已归档而放过。"""
    dest = tmp_path / 'ca'
    live = dest / 'meta' / 'st' / 'live.parquet'
    live.parent.mkdir(parents=True)
    live.write_bytes(b'live')
    _write_manifest(dest, [{
        'relative_path': 'meta/st/live.parquet',
        'bytes': 4,
        'sha256': _sha256(live),
    }])

    ca.archive_orphans(dest, ['meta/st/live.parquet'])
    passed, failed, problems = ca.verify(tmp_path, dest)

    assert passed == 0
    assert failed == 1
    assert problems == ['在役件仅存在于归档区: meta/st/live.parquet']


def test_archive_orphans_refuses_overwrite(tmp_path: Path) -> None:
    dest = tmp_path / 'ca'
    source = dest / 'meta' / 'old.parquet'
    source.parent.mkdir(parents=True)
    source.write_bytes(b'new')
    existing = dest / ca.ARCHIVED_DIRNAME / 'meta' / 'old.parquet'
    existing.parent.mkdir(parents=True)
    existing.write_bytes(b'old')

    with pytest.raises(FileExistsError):
        ca.archive_orphans(dest, ['meta/old.parquet'])
    assert source.is_file() and existing.read_bytes() == b'old'
