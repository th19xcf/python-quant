"""work/ 备份同步：默认不删除、归档留痕、哈希不一致报错。"""

from __future__ import annotations

from pathlib import Path

from tools.sync_work_backup import archive_extras, plan_extra, verify_tree


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8')


def test_backup_only_files_are_listed_not_deleted(tmp_path: Path) -> None:
    """备份侧独有文件默认只列清单，不删除。"""
    src, dst = tmp_path / 'work', tmp_path / 'backup' / 'work'
    _write(src / 'a.md', 'a')
    _write(dst / 'only_in_backup.md', 'backup-only')

    extras = plan_extra(dst, src)

    assert extras == ['only_in_backup.md']
    assert (dst / 'only_in_backup.md').read_text(encoding='utf-8') == 'backup-only'


def test_archive_extra_moves_to_isolated_dir_with_manifest_and_log(
    tmp_path: Path,
) -> None:
    """清理必须先把独有文件归档，并留下清单与日志。"""
    dst = tmp_path / 'backup' / 'work'
    _write(dst / 'keep' / 'old.parquet', 'payload')
    archive_dir = tmp_path / 'backup' / '_backup' / '_archived_extra' / 'work_1'
    log_path = tmp_path / 'logs' / 'sync_work_backup.log'

    archive_extras(dst, ['keep/old.parquet'], archive_dir=archive_dir,
                   log_path=log_path)

    assert not (dst / 'keep' / 'old.parquet').exists(), '归档后应从原位置移除'
    assert (archive_dir / 'keep' / 'old.parquet').read_text(encoding='utf-8') == 'payload'
    manifest = (archive_dir / 'manifest.txt').read_text(encoding='utf-8')
    assert 'keep/old.parquet' in manifest
    assert 'archive_extra' in log_path.read_text(encoding='utf-8')


def test_verify_tree_reports_missing_and_hash_mismatch(tmp_path: Path) -> None:
    """结构/哈希校验：缺失、同大小但内容不同都必须报出。"""
    src, dst = tmp_path / 'work', tmp_path / 'backup' / 'work'
    _write(src / 'x.csv', 'aaaa')
    _write(dst / 'x.csv', 'bbbb')
    _write(src / 'missing.md', 'm')

    assert verify_tree(src, dst) == ['missing.md', 'x.csv']

    _write(dst / 'x.csv', 'aaaa')
    _write(dst / 'missing.md', 'm')
    assert verify_tree(src, dst) == []


def test_verify_tree_skips_excluded_cache_dirs(tmp_path: Path) -> None:
    """__pycache__ 不参与校验，避免缓存差异造成假失败。"""
    src, dst = tmp_path / 'work', tmp_path / 'backup' / 'work'
    _write(src / 'a.md', 'a')
    _write(dst / 'a.md', 'a')
    _write(dst / '__pycache__' / 'stale.pyc', 'stale')

    assert verify_tree(src, dst) == []
