#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/maintenance_entry.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""把主仓 ``work/`` 同步到备份仓根目录下的 ``work/``（磁盘副本，不入库）。

与 ``data/`` 同属「磁盘副本、不入库」范围：``work/`` 在两侧都被 .gitignore 忽略，
本工具只做文件系统同步，不会产生任何暂存项。

只增不删：robocopy 用 ``/E``（复制目录树）而非 ``/MIR``，备份侧独有文件（源侧已删）
默认只列清单、不删除。确需清理时显式加 ``--archive-extra``：先把这些文件连同
``manifest.txt``（路径 / 字节数 / SHA256）归档到 ``_backup/_archived_extra/work_<时间戳>/``，
再移动出原位置，并向 ``logs/sync_work_backup.log`` 追加一行，清理动作全程留痕。

同步过程持有备份互斥锁（:mod:`tools.backup_lock`），并发触发时后到者直接退出
（退出码 3）。同步后做结构 + 哈希校验：小文件全量 SHA256，大文件按排序等距抽样；
大文件抽样是因为 ``work/`` 含大体积中间产物（parquet / 压缩包），全量哈希耗时过长，
等距抽样可在固定成本下覆盖各目录。任一不一致即返回非零，不静默通过。

用法::

    python tools/sync_work_backup.py --dry-run        # 只列会变动的文件
    python tools/sync_work_backup.py                  # 全量同步（不删除备份侧独有文件）
    python tools/sync_work_backup.py --archive-extra  # 独有文件先归档再清理
    python tools/sync_work_backup.py --only-docs      # 只同步 .md/.csv/.json/.parquet
"""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tools.backup_lock import EXIT_LOCK_BUSY, acquire, release  # noqa: E402
from tools.backup_root import resolve_backup_root  # noqa: E402
from tools.mirror_backup import sha256  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
DOC_EXT = ' *.md *.csv *.json *.parquet *.txt'
EXCLUDE_DIRS = ('__pycache__', '.ipynb_checkpoints')
LOG_PATH = ROOT / 'logs' / 'sync_work_backup.log'

#: 小于等于该体积的文件全量哈希；更大的文件按排序等距抽样（见模块 docstring）。
HASH_FULL_LIMIT = 1 << 20
#: 大文件哈希抽样上限（等距抽取，结果确定、可复现）。
LARGE_SAMPLE_LIMIT = 100


def _collect(root: Path) -> set[str]:
    """返回 root 下文件的相对路径集合（posix），跳过排除目录。"""
    if not root.is_dir():
        return set()
    out: set[str] = set()
    for path in root.rglob('*'):
        if not path.is_file():
            continue
        rel = path.relative_to(root)
        if any(part in EXCLUDE_DIRS for part in rel.parts):
            continue
        out.add(rel.as_posix())
    return out


def plan_extra(dst_root: Path, src_root: Path) -> list[str]:
    """返回仅备份侧存在的文件相对路径清单（排序），不做任何删除。"""
    return sorted(_collect(dst_root) - _collect(src_root))


def verify_tree(src_root: Path, dst_root: Path) -> list[str]:
    """结构 + 哈希校验，返回缺失 / 大小或哈希不一致的相对路径清单。"""
    bad: list[str] = []
    large: list[str] = []
    for rel in sorted(_collect(src_root)):
        source = src_root / rel
        target = dst_root / rel
        if not target.is_file():
            bad.append(rel)
            continue
        src_size = source.stat().st_size
        if src_size != target.stat().st_size:
            bad.append(rel)
            continue
        if src_size <= HASH_FULL_LIMIT:
            if sha256(source) != sha256(target):
                bad.append(rel)
        else:
            large.append(rel)
    step = max(1, len(large) // LARGE_SAMPLE_LIMIT) if large else 1
    for rel in large[::step]:
        if sha256(src_root / rel) != sha256(dst_root / rel):
            bad.append(rel)
    return bad


def archive_extras(
    dst_root: Path, extras: list[str], *, archive_dir: Path, log_path: Path,
) -> Path:
    """把备份侧独有文件移入隔离目录，写 manifest 与日志后返回归档目录。"""
    archive_dir.mkdir(parents=True, exist_ok=True)
    lines: list[str] = []
    moved = 0
    for rel in extras:
        source = dst_root / rel
        if not source.is_file():
            continue
        target = archive_dir / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        size = source.stat().st_size
        digest = sha256(source)
        shutil.move(str(source), str(target))
        lines.append(f'{rel}\t{size}\t{digest}')
        moved += 1
    (archive_dir / 'manifest.txt').write_text(
        '\n'.join(lines) + ('\n' if lines else ''), encoding='utf-8')
    log_path.parent.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().isoformat(timespec='seconds')
    with log_path.open('a', encoding='utf-8') as handle:
        handle.write(f'{stamp} archive_extra dst={dst_root} count={moved} '
                     f'archive={archive_dir}\n')
    return archive_dir


def _robocopy(
    src: Path, dst: Path, *, only_docs: bool, dry_run: bool = False,
) -> subprocess.CompletedProcess:
    cmd = ['robocopy', str(src), str(dst), '/E', '/MT:16', '/NFL', '/NDL',
           '/R:1', '/W:1']
    for d in EXCLUDE_DIRS:
        cmd += ['/XD', d]
    if only_docs:
        cmd += ['/IF', *DOC_EXT.split()]
    if dry_run:
        cmd += ['/L']
    return subprocess.run(cmd, capture_output=True, text=True, encoding='gbk',
                          errors='replace')


def main() -> int:
    ap = argparse.ArgumentParser(description='work/ 目录磁盘同步到备份仓（默认不删除）')
    ap.add_argument('--dry-run', action='store_true', help='只列出变动，不复制')
    ap.add_argument('--only-docs', action='store_true',
                    help='只同步文档类 .md/.csv/.json/.parquet/.txt，跳过缓存与二进制')
    ap.add_argument('--archive-extra', action='store_true',
                    help='把备份侧独有文件归档到隔离目录后再清理（写清单与日志）')
    args = ap.parse_args()

    src = ROOT / 'work'
    dst = resolve_backup_root() / 'work'
    if not src.is_dir():
        print(f'错误：源目录不存在 {src}')
        return 2
    dst.mkdir(parents=True, exist_ok=True)

    lock = None
    if not args.dry_run:
        lock = acquire('sync_work_backup')
        if lock is None:
            print('已有备份在进行（backup.lock），本次退出，避免并发写同一备份仓',
                  file=sys.stderr)
            return EXIT_LOCK_BUSY

    try:
        print(f'源：{src}\n目标：{dst}\n模式：{"DRY-RUN" if args.dry_run else "APPLY"}'
              f'{" + ONLY-DOCS" if args.only_docs else ""}')
        started = time.time()
        proc = _robocopy(src, dst, only_docs=args.only_docs, dry_run=args.dry_run)
        elapsed = time.time() - started
        # robocopy 0~7 为成功（1=有复制、2=有额外文件、3=1+2、4/5/6/7 为 dry-run 结果）
        ok = proc.returncode < 8
        tail = [ln for ln in proc.stdout.splitlines() if ln.strip()][-6:]
        print('\n'.join(tail))
        print(f'robocopy 退出码 {proc.returncode}（{"成功" if ok else "失败"}），'
              f'耗时 {elapsed:.1f}s')
        if proc.returncode >= 8:
            print(proc.stderr[-500:])
            return 1

        extras = plan_extra(dst, src)
        for rel in extras:
            print(f'  仅备份存在（未删除）: work/{rel}')
        if extras and args.archive_extra:
            if args.dry_run:
                print(f'DRY-RUN：将归档 {len(extras)} 个备份侧独有文件')
            else:
                archive_dir = (dst.parent / '_backup' / '_archived_extra'
                               / f'work_{datetime.now():%Y%m%d%H%M%S}')
                archive_extras(dst, extras, archive_dir=archive_dir, log_path=LOG_PATH)
                print(f'已归档 {len(extras)} 个独有文件 → {archive_dir}')

        if not args.dry_run:
            bad = verify_tree(src, dst)
            if bad:
                print(f'哈希/结构校验失败：{len(bad)} 个文件不一致', file=sys.stderr)
                for rel in bad[:20]:
                    print(f'  MISMATCH work/{rel}', file=sys.stderr)
                return 1
            print(f'校验通过：{len(_collect(src))} 个文件存在且哈希一致'
                  f'（小于 {HASH_FULL_LIMIT} 字节全量，其余等距抽样）')
        return 0
    finally:
        if lock is not None:
            release(lock)


if __name__ == '__main__':
    raise SystemExit(main())
