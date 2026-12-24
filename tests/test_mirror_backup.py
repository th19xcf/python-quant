"""备份镜像工具的只增不删约束（红线回归用例）。"""

from __future__ import annotations

from pathlib import Path

import tools.mirror_backup as mirror_backup
from tools.backup_lock import acquire, release
from tools.mirror_backup import (
    is_bytecode_artifact,
    main,
    mirror_subdir,
    plan,
    rel_files,
    verify_subdir,
)


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8')


def test_backup_only_file_is_never_deleted(tmp_path: Path) -> None:
    """备份端存在、源端没有的文件：只登记，跑完后必须仍然存在且内容不变。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'reports' / 'keep' / 'a.csv', 'src-a')
    _write(dst / 'reports' / 'keep' / 'a.csv', 'src-a')
    only_backup = dst / 'reports' / 'keep' / 'only_in_backup.parquet'
    _write(only_backup, 'backup-only-payload')

    result = mirror_subdir('reports', src_base=src, dst_base=dst)

    assert only_backup.is_file(), '备份侧独有文件被删除，违反只增不删红线'
    assert only_backup.read_text(encoding='utf-8') == 'backup-only-payload'
    assert result.extra == ['keep/only_in_backup.parquet']


def test_backup_only_directory_files_all_survive(tmp_path: Path) -> None:
    """整个目录都只存在于备份端时，目录内每个文件都必须留下。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'data' / 'local_store' / 'meta' / 'm.json', '{}')
    for name in ('README.md', 'parts/p1.parquet', 'parts/p2.parquet'):
        _write(dst / 'data' / 'local_store' / '_staging' / name, name)

    result = mirror_subdir('data/local_store', src_base=src, dst_base=dst)

    for name in ('README.md', 'parts/p1.parquet', 'parts/p2.parquet'):
        assert (dst / 'data' / 'local_store' / '_staging' / name).is_file()
    assert len(result.extra) == 3


def test_missing_source_file_is_copied(tmp_path: Path) -> None:
    """仅源端存在的文件要被补齐，且补齐后两份内容一致。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'reports' / 'r' / 'new.csv', 'payload')
    (dst / 'reports' / 'r').mkdir(parents=True, exist_ok=True)

    result = mirror_subdir('reports', src_base=src, dst_base=dst)

    assert (dst / 'reports' / 'r' / 'new.csv').read_text(encoding='utf-8') == 'payload'
    assert result.copied == ['r/new.csv']
    assert result.mismatch == []


def test_dry_run_copies_nothing(tmp_path: Path) -> None:
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'reports' / 'r' / 'new.csv', 'payload')
    (dst / 'reports').mkdir(parents=True, exist_ok=True)

    result = mirror_subdir('reports', src_base=src, dst_base=dst, dry_run=True)

    assert result.copied == ['r/new.csv']
    assert not (dst / 'reports' / 'r' / 'new.csv').exists()


def test_plan_reports_both_directions(tmp_path: Path) -> None:
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'x' / 'only_src.txt', '1')
    _write(dst / 'x' / 'only_dst.txt', '2')

    missing, extra = plan(src, dst)

    assert missing == ['x/only_src.txt']
    assert extra == ['x/only_dst.txt']
    assert rel_files(src) == {'x/only_src.txt'}


def test_rel_files_skips_bytecode_artifacts(tmp_path: Path) -> None:
    """字节码产物不进集合差：不补缺、不算「仅备份存在」、也不被删除。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'reports' / 'r' / 'keep.csv', 'k')
    _write(src / 'reports' / 'r' / '__pycache__' / 'keep.cpython-314.pyc', 'src-pyc')
    _write(src / 'reports' / 'r' / 'loose.pyc', 'src-pyc')
    _write(dst / 'reports' / 'r' / '__pycache__' / 'stale.cpython-314.pyc', 'dst-pyc')
    _write(dst / 'reports' / 'r' / 'old.pyo', 'dst-pyo')

    assert is_bytecode_artifact('r/__pycache__/a.cpython-314.pyc')
    assert is_bytecode_artifact('r/loose.PYO')
    assert not is_bytecode_artifact('r/keep.csv')
    assert rel_files(src / 'reports') == {'r/keep.csv'}, '__pycache__ 或 *.pyc 进了 rel_files() 结果'
    assert not any(x.endswith(('.pyc', '.pyo')) for x in rel_files(src))

    missing, extra = plan(src / 'reports', dst / 'reports')
    assert missing == ['r/keep.csv']
    assert extra == [], '备份侧字节码被当成「仅备份存在」，会污染核对清单'

    result = mirror_subdir('reports', src_base=src, dst_base=dst)
    assert result.copied == ['r/keep.csv']
    assert not (dst / 'reports' / 'r' / 'loose.pyc').exists(), '源侧 *.pyc 被复制进备份'
    assert (dst / 'reports' / 'r' / '__pycache__' / 'stale.cpython-314.pyc').is_file(), \
        '过滤不得导致备份侧既有字节码被删除'


def test_module_has_no_delete_calls() -> None:
    """静态守护：镜像模块不得出现任何删除实现。"""
    source = Path(__file__).resolve().parents[1] / 'tools' / 'mirror_backup.py'
    text = source.read_text(encoding='utf-8')
    for token in ('unlink(', 'rmtree(', 'os.remove(', '.remove(', 'git clean'):
        assert token not in text, f'mirror_backup.py 出现删除调用 {token}'


def test_verify_subdir_reports_hash_mismatch(tmp_path: Path) -> None:
    """同步后复核必须能发现内容不一致（同大小也算）。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'reports' / 'r' / 'same_size.csv', 'aaaa')
    _write(dst / 'reports' / 'r' / 'same_size.csv', 'bbbb')
    _write(src / 'reports' / 'r' / 'missing.csv', 'x')

    assert verify_subdir('reports', src_base=src, dst_base=dst) == [
        'r/missing.csv', 'r/same_size.csv']
    _write(dst / 'reports' / 'r' / 'same_size.csv', 'aaaa')
    _write(dst / 'reports' / 'r' / 'missing.csv', 'x')
    assert verify_subdir('reports', src_base=src, dst_base=dst) == []


def _spy_verify_files(monkeypatch) -> dict[str, list[str]]:
    """把 verify_files 包一层，记录收尾校验实际覆盖的相对路径。"""
    seen: dict[str, list[str]] = {}
    original = mirror_backup.verify_files

    def spy(rels, **kwargs):
        seen['rels'] = sorted(rels)
        return original(rels, **kwargs)

    monkeypatch.setattr(mirror_backup, 'verify_files', spy)
    return seen


def test_default_verify_covers_only_written_files(tmp_path: Path, monkeypatch) -> None:
    """默认只校验本次写入的文件：未改动的同名文件不进收尾哈希范围。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'reports' / 'a.csv', 'new-a')
    _write(dst / 'reports' / 'a.csv', 'old-a')
    _write(src / 'reports' / 'b.csv', 'b')
    _write(src / 'reports' / 'same.csv', 'same')
    _write(dst / 'reports' / 'same.csv', 'same')
    seen = _spy_verify_files(monkeypatch)

    result = mirror_subdir('reports', src_base=src, dst_base=dst)

    assert seen['rels'] == ['a.csv', 'b.csv'], '默认模式出现全量重哈希'
    assert result.overwritten == ['a.csv']
    assert result.copied == ['b.csv']
    assert result.verified == 2
    assert result.full_verify is False
    assert result.mismatch == []


def test_full_verify_restores_full_hash_scope(tmp_path: Path, monkeypatch) -> None:
    """--full-verify 回到全量：收尾哈希范围等于源侧全部文件。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'reports' / 'a.csv', 'new-a')
    _write(dst / 'reports' / 'a.csv', 'old-a')
    _write(src / 'reports' / 'b.csv', 'b')
    _write(src / 'reports' / 'same.csv', 'same')
    _write(dst / 'reports' / 'same.csv', 'same')
    seen = _spy_verify_files(monkeypatch)

    result = mirror_subdir('reports', src_base=src, dst_base=dst, full_verify=True)

    assert seen['rels'] == ['a.csv', 'b.csv', 'same.csv']
    assert result.verified == 3
    assert result.full_verify is True
    assert result.mismatch == []


def test_corrupted_copy_is_reported(tmp_path: Path, monkeypatch) -> None:
    """拷贝后内容与源不一致时必须报出来，不得静默通过。"""
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'reports' / 'r' / 'x.csv', 'payload')
    (dst / 'reports' / 'r').mkdir(parents=True, exist_ok=True)

    def broken_copy(source, target):
        Path(target).write_text('corrupted', encoding='utf-8')

    monkeypatch.setattr(mirror_backup.shutil, 'copy2', broken_copy)

    result = mirror_subdir('reports', src_base=src, dst_base=dst)

    assert result.mismatch == ['r/x.csv']
    assert result.copied == []


def test_concurrent_run_exits_busy(tmp_path: Path, monkeypatch, capsys) -> None:
    """已有备份持锁时，第二个触发者退出码 3，且不写备份侧。"""
    monkeypatch.setenv('QUANT_BACKUP_LOCK_PATH', str(tmp_path / '_locks' / 'backup.lock'))
    src, dst = tmp_path / 'src', tmp_path / 'dst'
    _write(src / 'reports' / 'r' / 'a.csv', 'payload')
    holder = acquire('other_session')
    assert holder is not None
    try:
        rc = main(['--src', str(src), '--dst', str(dst), '--sub', 'reports'])
    finally:
        release(holder)

    assert rc == 3
    assert '已有备份在进行' in capsys.readouterr().err
    assert not (dst / 'reports' / 'r' / 'a.csv').exists(), '撞锁时禁止写备份侧'
