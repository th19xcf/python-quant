#!/usr/bin/env python3
"""两仓一致性对账：主仓与备份仓逐文件 SHA256 比对（只读，只告警不删除）。

对账范围 = 两仓 ``git ls-files`` 的并集 + 主仓未被跟踪但应入库的文件，再按规则排除项
过滤（``data/``、``work/``、``_locks/``、``_backup/``、``_staging/``、``.env``、
``.trae/attachments/``、``docs/evidence/summary/`` 等磁盘副本与运行产物）。

**外加磁盘镜像范围**（``MIRROR_SUBDIRS``）：``data/local_store/``、``reports/``、
``_backup/snapshots/`` 在备份仓是 ``.gitignore`` 掉的磁盘副本，不经过 git，
``git ls-files`` 看不到；规则要求它们按「只增不删」全量镜像，所以必须单独按文件系统
枚举比对，否则「镜像没跑完 / 落后」在这道闸门上完全不可见（2026-12-13 实测：对账报
两仓一致，同一时刻 ``data/local_store/meta`` 有 6 个文件落后、``reports`` 缺 2 个）。
``--no-mirror`` 可跳过这部分（口径之外的快速自查）。

``--sync``（链尾备份步用）把「镜像补齐」与「逐文件校验」合成**一次遍历**：源侧与备份侧
每个文件至多读一次算 SHA256，镜像范围内（``tools.mirror_backup.DEFAULT_SUBDIRS``）遇到
缺失或落后当场 ``copy2`` 并复算补齐后的备份侧哈希；范围外（如 ``config/``）只读比对，
仍按 ``missing`` / ``behind`` 报错、不做任何写入。这样替代「先 ``mirror_backup`` 全量哈希
一遍、再由本工具全量哈希一遍」的两轮扫描，判定口径与覆盖面不变。

**增量比对 + 滚动全量复核**（2026-12-16）：全量对账每次要把 29k+ 文件两侧各哈希一遍
（实测 411s）。现改为两级：

1. 增量：``work/cache/.backup_verify_manifest.json`` 记录每个相对路径的
   ``size`` / ``mtime_ns`` / ``sha256`` / ``verified_at``；下一次源、备两侧 ``size`` 与
   ``mtime_ns`` 都与记录一致即跳过哈希（``copy2`` 保留 mtime，正常镜像后两侧一致），
   任一不同、缺记录、条目损坏一律重算——绝不拿旧值顶替。
2. 滚动复核：每天按 ``sha256(rel) % 7 == 当天天序`` 选一个分片强制全部重算，
   保证**任意文件最多 7 天必被哈希复核一次**，不存在「今天没变更就完全不校验」的日子。
3. 覆盖率保险：当天实际哈希数低于 ``总数 / 7 × 0.9`` 时自动降级为全量哈希，并在输出里
   写明降级原因（系数 0.9 只吸收 sha 分片大小的统计波动，避免「分片天生偏小」被误判）。
4. ``--full-hash``：强制全量哈希，行为与引入增量前一致。

**权衡（本次唯一削弱点）**：同尺寸且 mtime 被保留的静默改写，发现窗口从「当日」变为
「最多 7 天」；尺寸变化、mtime 变化、新增、缺失、只在备份侧这几类仍在当日发现。

判定口径：

- 主仓有、备份仓无 → ``missing``（备份缺失）；
- 两侧都有但 SHA256 不同 → ``behind``（备份落后）；
- 备份仓有、主仓无 → ``extra``（只在备份侧，**只登记不删除**，需人工裁定）。

返回码按「git 跟踪文件」与「磁盘镜像文件」两类分开判定（2026-12-20）：

- git 跟踪文件（``collect_scope``：两仓 ``git ls-files`` 并集 + 主仓未跟踪应入库文件）
  的 ``missing`` / ``behind`` / ``extra`` 任一非零 → 退出码 1（红灯）。这类差异
  ``--sync`` 也不修（``_under_sync_scope`` 只覆盖镜像子目录），必须走提交/备份仓提交；
- 磁盘镜像文件（``data/local_store/``、``reports/``、``_backup/snapshots/`` 及
  ``mirror_backup.DEFAULT_SUBDIRS`` 内其它子目录）的 ``missing`` / ``behind`` 带
  ``--sync`` 时当场 ``copy2`` 补齐（计入 ``copied``），补齐后仍不一致（拷贝失败或
  复算不等）才算失败，并按文件清单逐条打印；不带 ``--sync`` 时只读报错，不做任何写入；
- ``extra`` 一律不删除（只增不删红线），只在 git 范围时判红灯，镜像范围只登记。

不一致清单写 ``work/logs/backup_consistency_<时间戳>.json``，由日更与收尾的非致命
巡检步骤按 ``ledger_gate`` 同一 warning 通道告警。

用法::

    python tools/backup_consistency_check.py
    python tools/backup_consistency_check.py --json
    python tools/backup_consistency_check.py --no-mirror
    python tools/backup_consistency_check.py --json --sync
    python tools/backup_consistency_check.py --json --sync --full-hash   # 强制全量
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.backup_lock import EXIT_LOCK_BUSY, acquire, release  # noqa: E402
from tools.backup_root import BackupRootError, resolve_backup_root  # noqa: E402
from tools.mirror_backup import DEFAULT_SUBDIRS as SYNC_SUBDIRS  # noqa: E402

#: 规则排除项：磁盘副本、本地配置、上传附件与运行产物，不参与对账。
EXCLUDED_PREFIXES = (
    'data/', 'work/', '_locks/', '_backup/', '_staging/', '.venv/',
    'tmp/', 'artifacts/', 'logs/', '.trae/attachments/',
    'docs/evidence/summary/',
)
EXCLUDED_NAMES = ('.env',)
EXCLUDED_PARTS = ('__pycache__',)
EXCLUDED_SUFFIXES = ('.pyc', '.pyo')

#: 磁盘镜像范围：备份仓里被 .gitignore 忽略、只按 copy2 镜像的数据资产与报告。
#: 与 :data:`tools.mirror_backup.DEFAULT_SUBDIRS` 中的非 git 部分保持一致
#: （``src``/``tests``/``tools``/``docs`` 已由 git 范围覆盖，不重复枚举）。
MIRROR_SUBDIRS = ('data/local_store', 'reports', '_backup/snapshots')

REPORT_DIR = ROOT / 'work' / 'logs'

#: 增量校验清单：落 ``work/cache/``（运行侧车数据，不是交付物，也不进两仓对账范围）。
DEFAULT_MANIFEST = ROOT / 'work' / 'cache' / '.backup_verify_manifest.json'
MANIFEST_VERSION = 1
#: 滚动复核分片数：任意文件最多 ``SHARD_COUNT`` 天被强制重算一次。
SHARD_COUNT = 7
#: 覆盖率下限 = ``总数 / SHARD_COUNT × 本系数``。sha 分片大小有统计波动（29k 文件时
#: σ≈1.4%），留 10% 余量，避免把「分片天生偏小」误判为「覆盖率不足」而天天回退全量。
COVERAGE_TOLERANCE = 0.9


def is_excluded(rel: str) -> bool:
    """相对路径（posix）是否属于规则排除项（不参与两仓对账）。"""
    if rel in EXCLUDED_NAMES:
        return True
    if any(part in EXCLUDED_PARTS for part in rel.split('/')):
        return True
    if rel.lower().endswith(EXCLUDED_SUFFIXES):
        return True
    return any(rel.startswith(prefix) for prefix in EXCLUDED_PREFIXES)


def sha256(path: Path) -> str:
    """分块计算文件 SHA256（大文件不整体读入内存）。"""
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b''):
            digest.update(chunk)
    return digest.hexdigest()


def shard_index(rel: str, *, count: int = SHARD_COUNT) -> int:
    """相对路径的滚动分片号（``sha256(rel) % count``），与文件内容无关、长期稳定。"""
    digest = hashlib.sha256(rel.encode('utf-8')).digest()
    return int.from_bytes(digest[:8], 'big') % count


def today_shard(*, count: int = SHARD_COUNT, day: date | None = None) -> int:
    """当天天序对应的分片号；连续 ``count`` 天恰好把全部分片各覆盖一次。"""
    return (day or date.today()).toordinal() % count


class VerifyManifest:
    """``rel → size / mtime_ns / sha256 / verified_at`` 的增量校验清单。

    只登记「两侧哈希已确认相等」的路径。命中要求源、备两侧的 ``size`` 与 ``mtime_ns``
    都与记录一致；条目缺失、字段损坏、任一侧 stat 不同，一律重算——绝不拿旧值顶替。
    ``mtime`` 取 ``st_mtime_ns`` 纳秒精度，避免粗粒度时间戳把两次改写并成一条记录。
    """

    def __init__(self, path: Path | str | None = None):
        self.path = Path(path) if path is not None else None
        self.entries: dict[str, dict] = {}
        self.load()

    def load(self) -> None:
        if self.path is None or not self.path.is_file():
            return
        try:
            payload = json.loads(self.path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return
        if not isinstance(payload, dict) or payload.get('version') != MANIFEST_VERSION:
            return
        entries = payload.get('entries')
        if isinstance(entries, dict):
            self.entries = {key: value for key, value in entries.items()
                            if isinstance(value, dict)}

    def match(self, rel: str, src_stat: os.stat_result, dst_stat: os.stat_result) -> bool:
        """两侧 ``size`` 与 ``mtime_ns`` 都与记录一致才算命中（可跳过哈希）。"""
        entry = self.entries.get(rel)
        if entry is None or not entry.get('sha256'):
            return False
        try:
            size = int(entry['size'])
            mtime_ns = int(entry['mtime_ns'])
        except (KeyError, TypeError, ValueError):
            return False
        return (size == src_stat.st_size == dst_stat.st_size
                and mtime_ns == src_stat.st_mtime_ns == dst_stat.st_mtime_ns)

    def record(self, rel: str, stat: os.stat_result, digest: str) -> None:
        self.entries[rel] = {
            'size': int(stat.st_size),
            'mtime_ns': int(stat.st_mtime_ns),
            'sha256': digest,
            'verified_at': datetime.now().isoformat(timespec='seconds'),
        }

    def drop(self, rel: str) -> None:
        self.entries.pop(rel, None)

    def prune(self, src_root: Path) -> int:
        """清掉源侧已不存在的条目；不按本次范围裁剪（``--no-mirror`` 只查 git 范围）。"""
        gone = [rel for rel in self.entries if not (src_root / rel).is_file()]
        for rel in gone:
            self.entries.pop(rel, None)
        return len(gone)

    def save(self) -> None:
        if self.path is None:
            return
        text = json.dumps({'version': MANIFEST_VERSION, 'entries': self.entries},
                          ensure_ascii=False, sort_keys=True)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + '.tmp')
        tmp.write_text(text, encoding='utf-8')
        os.replace(tmp, self.path)


@dataclass
class ConsistencyReport:
    """一次两仓对账的结果；``extra`` 不删除，只有 git 范围的 extra 判红灯。"""

    checked: int = 0
    missing: list[str] = field(default_factory=list)
    behind: list[str] = field(default_factory=list)
    extra: list[str] = field(default_factory=list)
    #: ``--sync`` 本次实际补齐（``copy2`` 且复算一致）的文件数。
    copied: int = 0
    #: 本次对账范围里属于 git 跟踪的路径集合；为空时按「全部视为 git 范围」判定，
    #: 使直接调用 :func:`compare` / :func:`verify` 的调用方仍拿到旧的红灯语义。
    git_scope: set[str] = field(default_factory=set)
    #: 本次实际哈希文件数（含变更重算与滚动分片强制重算）。
    hashed: int = 0
    #: 增量清单命中（size 与 mtime 两侧一致）而跳过哈希的文件数。
    skipped: int = 0
    #: 当日滚动分片的文件总数与其中实算数。
    shard_total: int = 0
    shard_checked: int = 0
    #: 覆盖率不足时是否降级为全量哈希，以及降级原因。
    degraded: bool = False
    degrade_reason: str = ''
    elapsed_sec: float = 0.0

    @property
    def ok(self) -> bool:
        return not self.missing and not self.behind

    def _in_git(self, rel: str) -> bool:
        return not self.git_scope or rel in self.git_scope

    @property
    def missing_git(self) -> list[str]:
        return [rel for rel in self.missing if self._in_git(rel)]

    @property
    def behind_git(self) -> list[str]:
        return [rel for rel in self.behind if self._in_git(rel)]

    @property
    def extra_git(self) -> list[str]:
        return [rel for rel in self.extra if self._in_git(rel)]

    @property
    def mirror_residual(self) -> list[str]:
        """镜像范围（非 git 跟踪）里补齐后仍不一致的路径。"""
        return [rel for rel in (*self.missing, *self.behind) if not self._in_git(rel)]

    @property
    def blocking(self) -> bool:
        """红灯判定：任何 ``missing`` / ``behind``，或 git 跟踪范围的 ``extra``。"""
        return bool(self.missing or self.behind or self.extra_git)

    def as_dict(self) -> dict:
        return {
            'checked': self.checked,
            'ok': self.ok,
            'blocking': self.blocking,
            'copied': self.copied,
            'missing_count': len(self.missing),
            'behind_count': len(self.behind),
            'extra_count': len(self.extra),
            'missing': self.missing,
            'behind': self.behind,
            'extra': self.extra,
            'git_missing_count': len(self.missing_git),
            'git_behind_count': len(self.behind_git),
            'git_extra_count': len(self.extra_git),
            'git_extra': self.extra_git,
            'mirror_residual_count': len(self.mirror_residual),
            'mirror_residual': self.mirror_residual,
            'hashed': self.hashed,
            'skipped': self.skipped,
            'shard_total': self.shard_total,
            'shard_checked': self.shard_checked,
            'degraded': self.degraded,
            'degrade_reason': self.degrade_reason,
            'elapsed_sec': self.elapsed_sec,
        }


def _under_sync_scope(rel: str) -> bool:
    """相对路径是否落在镜像补齐范围（与 ``mirror_backup.DEFAULT_SUBDIRS`` 一致）。"""
    return any(rel == sub or rel.startswith(f'{sub}/') for sub in SYNC_SUBDIRS)


def _drop_manifest(manifest: VerifyManifest | None, rel: str) -> None:
    """把路径从增量清单里删掉（下次必重算）；无清单时为空操作。"""
    if manifest is not None:
        manifest.drop(rel)


def _record_manifest(manifest: VerifyManifest | None, rel: str,
                     src_stat: os.stat_result, src_hash: str) -> None:
    """两侧哈希已确认相等，登记进增量清单；无清单时为空操作。"""
    if manifest is not None:
        manifest.record(rel, src_stat, src_hash)


def _manifest_hit(manifest: VerifyManifest | None, rel: str,
                  src_stat: os.stat_result, target: Path) -> bool:
    """清单命中（目标存在且两侧 size/mtime 与记录一致）即为可跳过哈希。"""
    return (manifest is not None and target.is_file()
            and manifest.match(rel, src_stat, target.stat()))


def _copy_and_verify(source: Path, target: Path, rel: str, src_stat: os.stat_result,
                     src_hash: str, manifest: VerifyManifest | None,
                     report: ConsistencyReport) -> None:
    """``copy2`` 后复算目标侧哈希：仍不一致记落后，一致则登记增量清单。"""
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source, target)
    if sha256(target) != src_hash:
        report.behind.append(rel)
        _drop_manifest(manifest, rel)
    else:
        report.copied += 1
        _record_manifest(manifest, rel, src_stat, src_hash)


def _verify_pass(src_root: Path, dst_root: Path, rels: list[str], *,
                 manifest: VerifyManifest | None, shard: int | None,
                 force_hash: bool, write: bool, dry_run: bool = False) -> ConsistencyReport:
    """一趟遍历：按「增量命中跳过 / 变更重算 / 分片强制重算」决定是否算哈希。

    ``write=False`` 为只读对账（缺失与落后只报错），``write=True`` 为 ``--sync``
    （镜像范围内缺失或落后当场 ``copy2`` 并复算，范围外仍只读报错）。凡是两侧哈希
    确认相等的路径都登记进清单；报缺失/落后的路径从清单里删除，下次必重算。
    """
    report = ConsistencyReport()
    for rel in rels:
        source = src_root / rel
        target = dst_root / rel
        if not source.is_file():
            if target.is_file():
                report.extra.append(rel)
            _drop_manifest(manifest, rel)
            continue
        report.checked += 1
        src_stat = source.stat()
        in_shard = shard is not None and shard_index(rel) == shard
        if not (force_hash or in_shard) and _manifest_hit(manifest, rel, src_stat, target):
            report.skipped += 1
            continue
        src_hash = sha256(source)
        report.hashed += 1
        if in_shard:
            report.shard_checked += 1
        writable = write and not dry_run and _under_sync_scope(rel)
        if not target.is_file():
            if not writable:
                report.missing.append(rel)
                _drop_manifest(manifest, rel)
                continue
            _copy_and_verify(source, target, rel, src_stat, src_hash, manifest, report)
            continue
        if target.stat().st_size == src_stat.st_size and sha256(target) == src_hash:
            _record_manifest(manifest, rel, src_stat, src_hash)
            continue
        if not writable:
            report.behind.append(rel)
            _drop_manifest(manifest, rel)
            continue
        _copy_and_verify(source, target, rel, src_stat, src_hash, manifest, report)
    return report


def verify(src_root: Path, dst_root: Path, rels: list[str], *, write: bool = False,
           manifest: VerifyManifest | None = None, force_full: bool = False,
           day: date | None = None, dry_run: bool = False,
           count: int = SHARD_COUNT,
           git_scope: set[str] | None = None) -> ConsistencyReport:
    """增量比对 + 滚动全量复核 + 覆盖率保险，返回带统计字段的对账结果。

    - 增量：清单命中（两侧 size/mtime 与记录一致）跳过哈希；
    - 滚动：``shard_index(rel) == today_shard(day)`` 的分片一律强制重算；
    - 保险：当日哈希数低于 ``总数 / count × 0.9`` 时整趟重跑全量，并记降级原因；
    - ``force_full=True`` 直接全量（等价旧版逐件两侧 SHA256）；
    - ``git_scope``：本次范围里属于 git 跟踪的路径集合，供 :attr:`ConsistencyReport.blocking`
      与 git / 镜像两类清单分流；缺省为空集，此时按旧口径（全部视为 git 范围）。

    清单只在跑完后落盘一次（含 ``prune``：源侧已不存在的条目删除）。
    """
    started = time.perf_counter()
    total = len(rels)
    shard = None if force_full else today_shard(count=count, day=day)
    report = _verify_pass(src_root, dst_root, rels, manifest=manifest, shard=shard,
                          force_hash=force_full, write=write, dry_run=dry_run)
    if shard is not None:
        report.shard_total = sum(1 for rel in rels if shard_index(rel, count=count) == shard)
    floor = total * COVERAGE_TOLERANCE / count
    # 总数不足一个分片宽度（<count）时下限不到 1 个文件，判定无意义，只按增量+分片照常跑。
    if shard is not None and total >= count and report.hashed < floor:
        reason = (f'当日哈希 {report.hashed} 个 < 覆盖率下限 {floor:.0f} 个'
                  f'（总数 {total} × {COVERAGE_TOLERANCE} / {count}）')
        copied = report.copied
        report = _verify_pass(src_root, dst_root, rels, manifest=manifest, shard=None,
                              force_hash=True, write=write, dry_run=dry_run)
        # 降级重跑会重新遍历：首次已补齐的文件不再触发 copy2，补齐数需累加。
        report.copied += copied
        report.shard_total = sum(1 for rel in rels if shard_index(rel, count=count) == shard)
        report.degraded = True
        report.degrade_reason = reason
    report.git_scope = set(git_scope or ())
    report.elapsed_sec = round(time.perf_counter() - started, 1)
    if manifest is not None:
        manifest.prune(src_root)
        manifest.save()
    return report


def compare(src_root: Path, dst_root: Path, rels: list[str], *,
            manifest: VerifyManifest | None = None, shard: int | None = None,
            force_hash: bool = False) -> ConsistencyReport:
    """按给定相对路径清单逐文件比对 SHA256，返回对账结果（只读）。"""
    return _verify_pass(src_root, dst_root, rels, manifest=manifest, shard=shard,
                        force_hash=force_hash, write=False)


def sync_and_verify(src_root: Path, dst_root: Path, rels: list[str], *,
                    dry_run: bool = False, manifest: VerifyManifest | None = None,
                    shard: int | None = None,
                    force_hash: bool = False) -> ConsistencyReport:
    """一次遍历完成「补齐 + 校验」：镜像范围内缺失/落后即 ``copy2`` 并复算。

    判定口径与 :func:`compare` 完全一致（``missing`` / ``behind`` / ``extra`` 同类，
    同退出语义），差别只在镜像范围（``SYNC_SUBDIRS``）内遇到缺失或落后时先 ``copy2``
    补齐、再复算补齐后的备份侧哈希：补齐成功不计差异，复算不一致仍记 ``behind``。
    范围外的 git 文件（如 ``config/``）只读比对、绝不写入，缺失/落后照样报错。
    """
    return _verify_pass(src_root, dst_root, rels, manifest=manifest, shard=shard,
                        force_hash=force_hash, write=True, dry_run=dry_run)


def _git(root: Path, args: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(
        ['git', '-C', str(root), *args],
        capture_output=True, text=True, encoding='utf-8', errors='replace', check=False,
    )


def _tracked(root: Path) -> list[str]:
    proc = _git(root, ['ls-files', '-z'])
    if proc.returncode != 0:
        raise RuntimeError(f'git ls-files 失败：{root}（{proc.stderr.strip()[:200]}）')
    return [item for item in proc.stdout.split('\0') if item]


def _untracked(root: Path) -> list[str]:
    proc = _git(root, ['status', '--porcelain', '-z', '--untracked-files=all'])
    if proc.returncode != 0:
        raise RuntimeError(f'git status 失败：{root}（{proc.stderr.strip()[:200]}）')
    out: list[str] = []
    for entry in proc.stdout.split('\0'):
        if len(entry) > 3 and entry[:2] == '??':
            out.append(entry[3:])
    return out


def collect_scope(src_root: Path, dst_root: Path) -> list[str]:
    """对账范围：两仓已跟踪文件并集 + 主仓应入库的未跟踪文件，过滤规则排除项。"""
    rels = set(_tracked(src_root)) | set(_tracked(dst_root)) | set(_untracked(src_root))
    return sorted(rel for rel in rels if not is_excluded(rel))


def _walk_files(base: Path, subdir: str) -> set[str]:
    """枚举 ``base/subdir`` 下的普通文件（相对路径，posix），跳过字节码产物。"""
    root = base / subdir
    if not root.is_dir():
        return set()
    out: set[str] = set()
    for path in root.rglob('*'):
        if not path.is_file():
            continue
        rel = path.relative_to(base).as_posix()
        if any(part in EXCLUDED_PARTS for part in rel.split('/')):
            continue
        if rel.lower().endswith(EXCLUDED_SUFFIXES):
            continue
        out.add(rel)
    return out


def collect_mirror_scope(src_root: Path, dst_root: Path,
                         subdirs: tuple[str, ...] = MIRROR_SUBDIRS) -> list[str]:
    """镜像范围：``MIRROR_SUBDIRS`` 在两仓的文件并集（不走 git，直接枚举文件系统）。

    这些路径在备份仓被 ``.gitignore`` 忽略，``git ls-files`` 与 ``git status``
    都看不到，只能按目录枚举；枚举两侧并集，才能同时暴露「备份缺失」「备份落后」
    与「只在备份侧」三类差异。
    """
    rels: set[str] = set()
    for subdir in subdirs:
        rels |= _walk_files(src_root, subdir)
        rels |= _walk_files(dst_root, subdir)
    return sorted(rels)


def write_report(report: ConsistencyReport, out_dir: Path = REPORT_DIR) -> Path:
    """把不一致清单写 ``out_dir/backup_consistency_<时间戳>.json``，返回路径。"""
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f'backup_consistency_{datetime.now():%Y%m%d_%H%M%S}.json'
    payload = {'generated_at': datetime.now().isoformat(timespec='seconds'), **report.as_dict()}
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding='utf-8')
    return path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='两仓一致性对账（逐文件 SHA256，只读）')
    parser.add_argument('--src', type=Path, default=ROOT, help='主仓根')
    parser.add_argument('--dst', type=Path, default=None, help='备份仓根（缺省经 backup_root 解析）')
    parser.add_argument('--out-dir', type=Path, default=REPORT_DIR, help='不一致清单输出目录')
    parser.add_argument('--json', action='store_true', help='stdout 输出机读 JSON')
    parser.add_argument('--no-mirror', action='store_true',
                        help='跳过磁盘镜像范围（data/local_store、reports、_backup/snapshots）')
    parser.add_argument('--sync', action='store_true',
                        help='镜像补齐与逐文件校验合并为一次遍历（链尾备份步用，持备份锁）')
    parser.add_argument('--manifest', type=Path, default=DEFAULT_MANIFEST,
                        help='增量校验清单路径（缺省 work/cache/.backup_verify_manifest.json）')
    parser.add_argument('--full-hash', action='store_true',
                        help='强制全量哈希（不读增量清单、不做滚动分片，行为同旧版）')
    args = parser.parse_args(argv)

    try:
        dst_root = args.dst or resolve_backup_root()
    except BackupRootError as exc:
        print(f'备份仓解析失败：{exc}', file=sys.stderr)
        return 2

    try:
        rels = collect_scope(args.src, dst_root)
    except RuntimeError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    git_rels = set(rels)
    if not args.no_mirror:
        # ``--sync`` 的枚举范围取 mirror_backup 的完整镜像范围（含 src/tests/tools/docs），
        # 这样被 .gitignore 忽略、git 范围看不到的文件也不会从校验面里消失。
        subdirs = SYNC_SUBDIRS if args.sync else MIRROR_SUBDIRS
        rels = sorted(set(rels) | set(collect_mirror_scope(args.src, dst_root, subdirs)))
    manifest = VerifyManifest(args.manifest)
    if args.sync:
        lock = acquire('backup_consistency_sync')
        if lock is None:
            print('已有备份在进行（backup.lock），本次不执行，避免并发写同一备份仓',
                  file=sys.stderr)
            return EXIT_LOCK_BUSY
        try:
            report = verify(args.src, dst_root, rels, write=True, manifest=manifest,
                            force_full=args.full_hash, git_scope=git_rels)
        finally:
            release(lock)
    else:
        report = verify(args.src, dst_root, rels, manifest=manifest,
                        force_full=args.full_hash, git_scope=git_rels)
    path = write_report(report, args.out_dir)

    if args.json:
        payload = report.as_dict()
        payload['report_path'] = str(path)
        payload['manifest_path'] = str(args.manifest)
        print(json.dumps(payload, ensure_ascii=False))
    else:
        print(f'对账 {report.checked} 个文件：缺失 {len(report.missing)} / '
              f'落后 {len(report.behind)} / 只在备份侧 {len(report.extra)}')
        print(f'分类：git 跟踪 缺失 {len(report.missing_git)} / 落后 {len(report.behind_git)} / '
              f'只在备份侧 {len(report.extra_git)}；镜像补齐 {report.copied} 个 / '
              f'补齐后仍不一致 {len(report.mirror_residual)} 个')
        shard = '全量强制（--full-hash）' if args.full_hash else (
            f'{report.shard_checked}/{report.shard_total}')
        degraded = f'是：{report.degrade_reason}' if report.degraded else '否'
        print(f'增量校验：哈希 {report.hashed} / 跳过 {report.skipped} / '
              f'滚动分片 {shard} / 降级 {degraded} / 耗时 {report.elapsed_sec:.1f}s')
        for rel in report.missing:
            print(f'  MISSING {rel}')
        for rel in report.behind:
            print(f'  BEHIND  {rel}')
        for rel in report.extra[:20]:
            print(f'  EXTRA   {rel}（未删除，需人工裁定）')
        print(f'清单：{path}（增量清单：{args.manifest}）')
    return 1 if report.blocking else 0


if __name__ == '__main__':
    sys.exit(main())
