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

判定口径：

- 主仓有、备份仓无 → ``missing``（备份缺失）；
- 两侧都有但 SHA256 不同 → ``behind``（备份落后）；
- 备份仓有、主仓无 → ``extra``（只在备份侧，**只登记不删除**，需人工裁定）。

任何 ``missing`` 或 ``behind`` 即返回退出码 1，并由日更维护档的非致命巡检步骤按
``ledger_gate`` 同一 warning 通道告警；不一致清单写 ``work/logs/backup_consistency_<时间戳>.json``。

用法::

    python tools/backup_consistency_check.py
    python tools/backup_consistency_check.py --json
    python tools/backup_consistency_check.py --no-mirror
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.backup_root import BackupRootError, resolve_backup_root  # noqa: E402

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


@dataclass
class ConsistencyReport:
    """一次两仓对账的结果；只有 ``extra`` 不判失败（只增不删红线）。"""

    checked: int = 0
    missing: list[str] = field(default_factory=list)
    behind: list[str] = field(default_factory=list)
    extra: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.missing and not self.behind

    def as_dict(self) -> dict:
        return {
            'checked': self.checked,
            'ok': self.ok,
            'missing_count': len(self.missing),
            'behind_count': len(self.behind),
            'extra_count': len(self.extra),
            'missing': self.missing,
            'behind': self.behind,
            'extra': self.extra,
        }


def compare(src_root: Path, dst_root: Path, rels: list[str]) -> ConsistencyReport:
    """按给定相对路径清单逐文件比对 SHA256，返回对账结果（只读）。"""
    report = ConsistencyReport()
    for rel in rels:
        source = src_root / rel
        target = dst_root / rel
        if not source.is_file():
            if target.is_file():
                report.extra.append(rel)
            continue
        report.checked += 1
        if not target.is_file():
            report.missing.append(rel)
            continue
        if source.stat().st_size != target.stat().st_size or sha256(source) != sha256(target):
            report.behind.append(rel)
    return report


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
    if not args.no_mirror:
        rels = sorted(set(rels) | set(collect_mirror_scope(args.src, dst_root)))
    report = compare(args.src, dst_root, rels)
    path = write_report(report, args.out_dir)

    if args.json:
        payload = report.as_dict()
        payload['report_path'] = str(path)
        print(json.dumps(payload, ensure_ascii=False))
    else:
        print(f'对账 {report.checked} 个文件：缺失 {len(report.missing)} / '
              f'落后 {len(report.behind)} / 只在备份侧 {len(report.extra)}')
        for rel in report.missing:
            print(f'  MISSING {rel}')
        for rel in report.behind:
            print(f'  BEHIND  {rel}')
        for rel in report.extra[:20]:
            print(f'  EXTRA   {rel}（未删除，需人工裁定）')
        print(f'清单：{path}')
    return 0 if report.ok else 1


if __name__ == '__main__':
    sys.exit(main())
