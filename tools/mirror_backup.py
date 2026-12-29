#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/maintenance_entry.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""备份镜像：只增不删。

备份范围覆盖代码与文档目录 ``src/``、``tests/``、``tools/``、``docs/``，以及数据资产
``data/local_store/**``、``_backup/snapshots/**`` 与报告 ``reports/**``，全部按「相对路径集合差」
做镜像，判定口径：

- 仅源侧存在 → ``copy2`` 补齐，并逐文件 SHA256 校验；
- 仅备份侧存在 → **只输出清单，绝不删除**。

字节码产物（``__pycache__`` 目录下的任何文件、``*.pyc``、``*.pyo``）不参与集合差：
两侧都不计入存量与补缺，也不进「仅备份存在」清单。依据是项目规则「比对与 ``copy2``
一律跳过 ``__pycache__/``、``*.pyc``、``*.pyo``」——这类文件由解释器重新生成，进备份
只占体积、并会在完整性核对里制造假差异（实测备份侧曾因此累积 12 个目录 / 66 个 ``.pyc``）。

红线约束：本模块不含任何删除实现（无 ``unlink`` / ``remove`` / ``rmtree``），也不调用
git-clean 之类的外部清理命令。备份侧独有文件意味着「源侧已删、备份侧还在」，
必须由人工核对是否为唯一副本后另行裁定，工具不得替代该判断。

同步过程持有备份互斥锁（:mod:`tools.backup_lock`）：并发会话同时触发时后到者
不等待、直接退出（退出码 3）并提示「已有备份在进行」，不得并行写同一备份仓。

**校验范围（默认只校验本次写入）**：收尾复核默认只对**本次实际写入的文件**（补缺拷贝的
+ 同名但内容不同被覆盖的）复算 SHA256，不再对源侧全部文件重哈希——全量哈希约 29.7k 项，
是 ``_locks/backup.lock`` 被长期占用的主因。任一被写入文件不一致即返回非零，不静默通过。

**全量安全网不丢**：全量哈希由 :mod:`tools.backup_consistency_check` 独立承担（它按
「两仓并集」逐文件比对，``--full`` 强制忽略增量基线全量重算；链尾 ``--sync`` 一次遍历
完成补齐 + 校验）。因此「每次镜像只需校验本次写入、全量哈希由对账脚本负责」。
需要镜像内自证全量时加 ``--full-verify``，恢复旧行为（对源侧全部文件重哈希）。

备份仓根目录不写死盘符，一律经 :func:`tools.backup_root.resolve_backup_root` 解析并
校验（``QUANT_BACKUP_ROOT`` → ``.trae/backup.local.json`` → 报错）。

用法::

    python tools/mirror_backup.py --dry-run
    python tools/mirror_backup.py                  # 默认：只校验本次写入的文件
    python tools/mirror_backup.py --full-verify    # 全量重哈希（旧行为）
    python tools/backup_consistency_check.py --full  # 全量哈希安全网（独立对账）
"""

from __future__ import annotations

import argparse
import hashlib
import shutil
import sys
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.backup_lock import (  # noqa: E402
    EXIT_LOCK_BUSY,
    BackupBusy,
    acquire,
    release,
)
from tools.backup_root import BackupRootError, resolve_backup_root  # noqa: E402
from tools.backup_tiers import MIRROR_ROOTS  # noqa: E402

#: 默认范围：代码与文档（src/tests/tools/docs）+ 数据资产 + 报告。
#: 源码目录纳入默认范围，避免每次提交后还要手工补拷；只增不删与 SHA256 校验不变。
#: 数据侧的三个根来自 :mod:`tools.backup_tiers`（tier 唯一清单），不再各写一份。
DEFAULT_SUBDIRS = (
    'src', 'tests', 'tools', 'docs',
    *MIRROR_ROOTS,
)
EXCLUDED_DIR = '__pycache__'
EXCLUDED_SUFFIXES = ('.pyc', '.pyo')


def is_bytecode_artifact(rel: str) -> bool:
    """相对路径（posix）是否属于字节码产物：``__pycache__`` 目录内，或 ``.pyc`` / ``.pyo``。"""
    if EXCLUDED_DIR in rel.split('/'):
        return True
    return rel.lower().endswith(EXCLUDED_SUFFIXES)


def sha256(path: Path) -> str:
    """分块计算文件 SHA256（大文件不整体读入内存）。"""
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b''):
            digest.update(chunk)
    return digest.hexdigest()


def rel_files(root: Path) -> set[str]:
    """返回 root 下所有文件的相对路径（posix 分隔），跳过字节码产物。"""
    if not root.is_dir():
        return set()
    out: set[str] = set()
    for path in root.rglob('*'):
        if not path.is_file():
            continue
        rel = path.relative_to(root).as_posix()
        if is_bytecode_artifact(rel):
            continue
        out.add(rel)
    return out


@dataclass
class MirrorResult:
    """单个子目录的镜像结果。"""

    subdir: str
    src_count: int = 0
    dst_count: int = 0
    copied: list[str] = field(default_factory=list)
    #: 同名但内容不同、本次被覆盖的文件（与 ``copied`` 一起构成收尾校验范围）。
    overwritten: list[str] = field(default_factory=list)
    extra: list[str] = field(default_factory=list)
    mismatch: list[str] = field(default_factory=list)
    #: 收尾校验的文件数与哈希字节数（用于对照默认 / 全量两种模式的成本）。
    verified: int = 0
    verify_bytes: int = 0
    #: 是否走了 ``--full-verify`` 全量重哈希。
    full_verify: bool = False

    @property
    def ok(self) -> bool:
        return not self.mismatch


def plan(src_root: Path, dst_root: Path) -> tuple[list[str], list[str]]:
    """返回 (仅源侧存在, 仅备份侧存在) 两个相对路径清单，均为排序后的列表。"""
    src_set = rel_files(src_root)
    dst_set = rel_files(dst_root)
    return sorted(src_set - dst_set), sorted(dst_set - src_set)


def mirror_subdir(
    subdir: str, *, src_base: Path, dst_base: Path, dry_run: bool = False,
    full_verify: bool = False,
) -> MirrorResult:
    """镜像一个子目录：补缺 + SHA256 校验；备份侧独有文件只登记不删除。

    收尾校验范围默认只覆盖**本次实际写入的文件**（补缺拷贝 + 同名覆盖），
    ``full_verify=True`` 时恢复旧行为（源侧全部文件重哈希）。
    """
    src_root = src_base / subdir
    dst_root = dst_base / subdir
    missing, extra = plan(src_root, dst_root)
    result = MirrorResult(
        subdir=subdir,
        src_count=len(rel_files(src_root)),
        dst_count=len(rel_files(dst_root)),
        extra=extra,
        full_verify=full_verify,
    )

    written: list[str] = []
    for rel in missing:
        if dry_run:
            result.copied.append(rel)
            continue
        target = dst_root / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src_root / rel, target)
        if sha256(src_root / rel) != sha256(target):
            result.mismatch.append(rel)
        else:
            result.copied.append(rel)
            written.append(rel)

    if not dry_run:
        for rel in sorted(rel_files(src_root) & rel_files(dst_root)):
            if sha256(src_root / rel) != sha256(dst_root / rel):
                target = dst_root / rel
                shutil.copy2(src_root / rel, target)
                result.overwritten.append(rel)
                written.append(rel)
        # 同步后复核：默认只复核本次写入的文件（拷贝后复算，确保落盘内容与源一致）；
        # 全量哈希由 tools/backup_consistency_check.py 独立负责，--full-verify 可在此内证。
        # 这里只读校验、不涉及删除，不会扩大影响面。
        rels = sorted(rel_files(src_root)) if full_verify else sorted(set(written))
        result.mismatch, result.verify_bytes = verify_files(
            rels, subdir=subdir, src_base=src_base, dst_base=dst_base)
        result.verified = len(rels)
    return result


def verify_files(
    rels, *, subdir: str, src_base: Path, dst_base: Path
) -> tuple[list[str], int]:
    """逐个校验给定相对路径：返回 (备份侧缺失或 SHA256 不一致的清单, 已哈希字节数)。"""
    src_root = src_base / subdir
    dst_root = dst_base / subdir
    bad: list[str] = []
    hashed_bytes = 0
    for rel in sorted(rels):
        source = src_root / rel
        target = dst_root / rel
        hashed_bytes += source.stat().st_size
        if not target.is_file() or sha256(source) != sha256(target):
            bad.append(rel)
    return bad, hashed_bytes


def verify_subdir(subdir: str, *, src_base: Path, dst_base: Path) -> list[str]:
    """全量复核：返回源侧文件在备份侧缺失或 SHA256 不一致的相对路径清单。"""
    bad, _ = verify_files(rel_files(src_base / subdir), subdir=subdir,
                          src_base=src_base, dst_base=dst_base)
    return bad


def run(
    *, src_base: Path = ROOT, dst_base: Path | None = None,
    subdirs: tuple[str, ...] = DEFAULT_SUBDIRS, dry_run: bool = False,
    use_lock: bool = True, full_verify: bool = False,
) -> list[MirrorResult]:
    if dst_base is None:
        dst_base = resolve_backup_root()
    lock = None
    if use_lock and not dry_run:
        lock = acquire('mirror_backup')
        if lock is None:
            raise BackupBusy('已有备份在进行（backup.lock），本次不执行')
    try:
        results = []
        for subdir in subdirs:
            result = mirror_subdir(subdir, src_base=src_base, dst_base=dst_base,
                                   dry_run=dry_run, full_verify=full_verify)
            results.append(result)
            scope = '全量' if result.full_verify else '本次写入'
            print(
                f'{subdir}: 源 {result.src_count} 备份 {result.dst_count} '
                f'补缺 {len(result.copied)} 覆盖 {len(result.overwritten)} '
                f'仅备份存在 {len(result.extra)} '
                f'校验({scope}) {result.verified} 个 / {result.verify_bytes} bytes '
                f'SHA256 不一致 {len(result.mismatch)}'
            )
            for rel in result.extra:
                print(f'  仅备份存在（未删除，需人工裁定）: {subdir}/{rel}')
            for rel in result.mismatch:
                print(f'  MISMATCH {subdir}/{rel}')
        return results
    finally:
        if lock is not None:
            release(lock)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='备份镜像（只增不删）')
    parser.add_argument('--src', type=Path, default=ROOT, help='源仓库根')
    parser.add_argument(
        '--dst', type=Path, default=None,
        help='备份仓库根（缺省经 QUANT_BACKUP_ROOT / .trae/backup.local.json 解析并校验）')
    parser.add_argument('--sub', action='append', dest='subdirs', help='待镜像子目录，可重复')
    parser.add_argument('--dry-run', action='store_true', help='只输出计划，不复制')
    parser.add_argument(
        '--full-verify', action='store_true',
        help='收尾对源侧全部文件重哈希（旧行为，持锁更久）；缺省只校验本次写入的文件，'
             '全量哈希由 tools/backup_consistency_check.py --full 负责')
    args = parser.parse_args(argv)

    try:
        results = run(
            src_base=args.src,
            dst_base=args.dst,
            subdirs=tuple(args.subdirs) if args.subdirs else DEFAULT_SUBDIRS,
            dry_run=args.dry_run,
            full_verify=args.full_verify,
        )
    except BackupBusy:
        print('已有备份在进行（backup.lock），本次退出，避免并发写同一备份仓', file=sys.stderr)
        return EXIT_LOCK_BUSY
    except BackupRootError as exc:
        print(f'备份仓解析失败：{exc}', file=sys.stderr)
        return 2
    return 0 if all(r.ok for r in results) else 1


if __name__ == '__main__':
    sys.exit(main())
