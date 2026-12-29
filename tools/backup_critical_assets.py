#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/maintenance_entry.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md

r"""不可重建数据资产备份 + SHA256 校验。

项目里有一批资产**代码无法重建**（见 ``docs/主机迁移本地数据清单.md``）：
名称码表、分红快照、ST/行业历史日快照、推荐状态，以及 P0-1 新增的
契约巡检基线。它们全部落在被 ``.gitignore`` 排除的目录里，此前只依赖
手工 ``robocopy`` 全量镜像，存在单点丢失风险。

本工具把它们按原相对路径复制到一个独立目录，并生成 ``manifest.json``
（路径 / 字节数 / sha256 / mtime）；``--verify`` 逐项复算哈希。
只做复制与校验，**绝不删除任何文件**。

复制采用 rsync 式增量：清单枚举仍是全量，但目标端已存在且 size + mtime 一致、
且旧 manifest 已有该键 sha256 时跳过复制与源侧哈希，只对新增/变更件复制并重算；
``--verify`` 不受影响，仍对 manifest 内每件全量复算。

源端已删除 / 改名 / 退役的副本不再属于在役清单，但可能是某份数据的唯一
留存，只能归档：``archive_orphans`` 把它们整体移入备份目录下的
``_archived_orphans/``（保留相对路径、逐件比对移入前后 sha256）。
``--verify`` 只核对 manifest 内的在役件，归档区由 ``archived_summary``
单独统计，不计入在役件数，也不参与缺失判定。

典型用法::

    python tools/backup_critical_assets.py --dest G:/git/python-quant-critical
    python tools/backup_critical_assets.py --dest G:/git/python-quant-critical --verify
    python tools/backup_critical_assets.py --dry-run   # 只看清单与体积

生产环境请把 ``--dest`` 指向**另一块物理盘或另一台机器**；默认的
``backups/critical_assets`` 只是同盘副本，用于本地快速回滚。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sys
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path
from typing import Any

from loguru import logger

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from tools.backup_tiers import RAW_DIRS, RAW_FILES  # noqa: E402

DEFAULT_DEST = PROJECT_ROOT / 'backups' / 'critical_assets'

#: 不可重建资产清单唯一来源 = :mod:`tools.backup_tiers` 的原始件 tier
#: （2026-12-29 D 方案前置①：``CRITICAL_FILES`` 与 ``MIRROR_SUBDIRS`` 不再各写一套）。
#: 本模块只消费、不再维护第二份清单；新增/调整原始件一律改 ``backup_tiers``。
CRITICAL_FILES: tuple[str, ...] = RAW_FILES

#: 整目录（相对项目根），保留目录内相对结构；同样来自 tier 唯一清单。
CRITICAL_DIRS: tuple[str, ...] = RAW_DIRS

#: 项目外的不可重建源数据：(相对通达信安装目录, 备份目录内相对键)。
#: ``names.json`` 只能由这三份 .tnf 码表（tools/build_names_json.py）重建。
#: 安装目录按 ``QUANT_TDX_ROOT`` → 项目配置 ``data.tdx_data_path``（vipdoc 的
#: 父目录）解析，不再写死盘符；两者都读不到时直接报错。
#: 备份键统一放 external/ 前缀，避免与项目内相对路径混淆。
EXTERNAL_ASSET_KEYS: tuple[tuple[str, str], ...] = (
    ('T0002/hq_cache/shs.tnf', 'external/tdx_hq_cache/shs.tnf'),
    ('T0002/hq_cache/szs.tnf', 'external/tdx_hq_cache/szs.tnf'),
    ('T0002/hq_cache/bjs.tnf', 'external/tdx_hq_cache/bjs.tnf'),
)


def _resolve_tdx_root() -> Path:
    """通达信安装目录：环境变量优先，其次取配置 ``tdx_data_path`` 的父目录。

    两者都读不到时抛错（由 ``resolve_tdx_install_dir`` 给出明确报错）。
    """
    override = os.environ.get('QUANT_TDX_ROOT')
    if override:
        return Path(override)
    if str(PROJECT_ROOT) not in sys.path:
        sys.path.insert(0, str(PROJECT_ROOT))
    from src.utils.config import resolve_tdx_install_dir  # noqa: PLC0415

    return resolve_tdx_install_dir()

MANIFEST_NAME = 'manifest.json'
#: 归档区目录名（相对备份根）：源已不存在的孤儿副本移入此处，保留原相对路径。
#: 归档件不计入在役件数、不参与 ``--verify`` 的缺失判定，只做单独统计。
ARCHIVED_DIRNAME = '_archived_orphans'


def external_assets() -> list[tuple[Path, str]]:
    """展开项目外源数据清单，返回 (源绝对路径, 备份键)。"""
    root = _resolve_tdx_root()
    return [(root / source, key) for source, key in EXTERNAL_ASSET_KEYS]


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def collect_assets(root: Path) -> list[tuple[Path, str]]:
    """展开清单，返回 (源绝对路径, 备份键)，按备份键稳定排序。"""
    found: dict[str, Path] = {}
    for relative in CRITICAL_FILES:
        path = root / relative
        if path.is_file():
            found[relative] = path
        else:
            logger.warning(f'不可重建资产缺失: {relative}')
    for relative in CRITICAL_DIRS:
        directory = root / relative
        if not directory.is_dir():
            logger.warning(f'不可重建资产目录缺失: {relative}')
            continue
        for path in directory.rglob('*'):
            if path.is_file():
                found[path.relative_to(root).as_posix()] = path
    for path, key in external_assets():
        if path.is_file():
            found[key] = path
        else:
            logger.warning(f'外部不可重建资产缺失: {path}')
    return sorted(((path, key) for key, path in found.items()),
                  key=lambda item: item[1])


def _mtime_iso(stat: os.stat_result) -> str:
    return datetime.fromtimestamp(stat.st_mtime).isoformat(timespec='seconds')


def _entry(path: Path, key: str) -> dict[str, Any]:
    stat = path.stat()
    return {
        'relative_path': key,
        'source_path': str(path),
        'bytes': stat.st_size,
        'sha256': _sha256(path),
        'mtime': _mtime_iso(stat),
    }


def _load_previous_entries(dest: Path) -> dict[str, dict[str, Any]]:
    """读旧 manifest 的条目（备份键 → 条目），供增量跳过复用 sha256。

    缺失或不可解析时返回空表（退化为全量复制，不跳过任何件）。
    """
    manifest_path = dest / MANIFEST_NAME
    if not manifest_path.is_file():
        return {}
    try:
        payload = json.loads(manifest_path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        logger.warning(f'旧 manifest 不可读，按全量复制处理: {manifest_path}')
        return {}
    return {
        str(item['relative_path']).replace('\\', '/'): item
        for item in payload.get('files', [])
        if item.get('relative_path')
    }


def _can_skip_copy(previous: dict[str, Any] | None, path: Path,
                   source_stat: os.stat_result, target: Path) -> bool:
    """rsync 式判等：源/旧清单/目标三侧的 size 与 mtime 均一致才跳过。

    旧清单没有 sha256（无法填充 manifest）或源路径换了（同键不同源）时一律重算。
    """
    if not previous or not previous.get('sha256'):
        return False
    if int(previous.get('bytes', -1)) != source_stat.st_size:
        return False
    if str(previous.get('mtime', '')) != _mtime_iso(source_stat):
        return False
    previous_source = previous.get('source_path')
    if previous_source and str(previous_source) != str(path):
        return False
    if not target.is_file():
        return False
    target_stat = target.stat()
    return (target_stat.st_size == source_stat.st_size
            and abs(target_stat.st_mtime - source_stat.st_mtime) < 1.0)


def _is_archived(relative: str) -> bool:
    """判断备份键是否落在归档区（``_archived_orphans/``）内。"""
    normalized = str(relative).replace('\\', '/')
    return normalized == ARCHIVED_DIRNAME or normalized.startswith(f'{ARCHIVED_DIRNAME}/')


def archived_summary(dest: Path) -> dict[str, Any]:
    """归档区单独统计（件数 / 字节），不计入在役件数。"""
    base = dest / ARCHIVED_DIRNAME
    if not base.is_dir():
        return {'file_count': 0, 'total_bytes': 0}
    files = [path for path in base.rglob('*') if path.is_file()]
    return {
        'file_count': len(files),
        'total_bytes': sum(path.stat().st_size for path in files),
    }


def archive_orphans(dest: Path, relatives: Iterable[str]) -> list[dict[str, Any]]:
    """把备份目录内的孤儿副本移入 ``_archived_orphans/``，保留相对路径。

    只移动、不删除、不改写内容：逐件比较移入前后 sha256，不一致即抛错。
    目标已存在或源不存在时抛错，不做覆盖（避免两份不同内容相互顶替）。
    """
    base = dest / ARCHIVED_DIRNAME
    entries: list[dict[str, Any]] = []
    for raw in relatives:
        relative = str(raw).replace('\\', '/').strip()
        if not relative:
            continue
        if _is_archived(relative):
            raise ValueError(f'已在归档区内: {relative}')
        source = dest / relative
        if not source.is_file():
            raise FileNotFoundError(f'待归档文件不存在: {relative}')
        target = base / relative
        if target.exists():
            raise FileExistsError(f'归档目标已存在: {relative}')
        before = _sha256(source)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(source), str(target))
        after = _sha256(target)
        if before != after:
            raise RuntimeError(f'移入后 SHA256 不一致: {relative}')
        entries.append({
            'relative_path': relative,
            'bytes': target.stat().st_size,
            'sha256': after,
        })
    return entries


def _copy_assets(assets: Iterable[tuple[Path, str]],
                 dest: Path, *,
                 previous: dict[str, dict[str, Any]] | None = None,
                 stats: dict[str, int] | None = None) -> list[dict[str, Any]]:
    """按 (源, 备份键) 复制到 dest 并返回 manifest 条目；复制逻辑唯一实现。

    增量口径：旧 manifest 条目与源、目标两侧 size + mtime 均一致时跳过复制与
    源侧哈希，沿用旧 sha256；其余件 ``copy2`` 后重算。枚举不因此减少，manifest
    仍登记传入的每一件。``stats`` 可选，累计「枚举 / 实际拷贝 / 跳过 / 校验」四数。
    """
    dest.mkdir(parents=True, exist_ok=True)
    if previous is None:
        previous = {}
    if stats is None:
        stats = {'enumerated': 0, 'copied': 0, 'skipped': 0, 'hashed': 0}
    entries: list[dict[str, Any]] = []
    for path, key in assets:
        stats['enumerated'] += 1
        target = dest / key
        target.parent.mkdir(parents=True, exist_ok=True)
        source_stat = path.stat()
        old = previous.get(key)
        if _can_skip_copy(old, path, source_stat, target):
            stats['skipped'] += 1
            entries.append({
                'relative_path': key,
                'source_path': str(path),
                'bytes': source_stat.st_size,
                'sha256': str(old['sha256']),
                'mtime': _mtime_iso(source_stat),
            })
            continue
        shutil.copy2(path, target)
        stats['copied'] += 1
        entries.append(_entry(path, key))
        stats['hashed'] += 1
    return entries


def backup(root: Path, dest: Path) -> dict[str, Any]:
    """复制资产并写 manifest，返回清单载荷（枚举全量、复制增量）。"""
    assets = collect_assets(root)
    if not assets:
        raise RuntimeError('没有找到任何不可重建资产，拒绝生成空备份')
    stats = {'enumerated': 0, 'copied': 0, 'skipped': 0, 'hashed': 0}
    entries = _copy_assets(assets, dest,
                           previous=_load_previous_entries(dest), stats=stats)
    logger.info(
        f'增量备份: 枚举 {stats["enumerated"]} 件 / 实际拷贝 {stats["copied"]} 件 / '
        f'跳过 {stats["skipped"]} 件 / 校验 {stats["hashed"]} 件'
    )
    payload = {
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'source_root': str(root),
        'file_count': len(entries),
        'total_bytes': sum(item['bytes'] for item in entries),
        'files': entries,
    }
    (dest / MANIFEST_NAME).write_text(
        json.dumps(payload, ensure_ascii=False, indent=2), encoding='utf-8'
    )
    return payload


#: 门禁产物备份键前缀：``artifacts`` 已在 ``CRITICAL_DIRS`` 内，但 ``gate`` 步是在
#: 整仓备份之后才写当日报告，故由日更在门禁之后按同一口径单独补备一次。
GATE_ARTIFACT_PREFIX = 'artifacts/data_gate/'


def gate_artifacts(root: Path) -> list[tuple[Path, str]]:
    """门禁产物（``artifacts/data_gate/**``）→ (源绝对路径, 备份键)，按键稳定排序。"""
    directory = root / GATE_ARTIFACT_PREFIX
    if not directory.is_dir():
        return []
    return sorted(
        ((path, path.relative_to(root).as_posix())
         for path in directory.rglob('*') if path.is_file()),
        key=lambda item: item[1],
    )


def backup_gate_artifacts(root: Path, dest: Path) -> dict[str, Any]:
    """只补备 ``artifacts/data_gate/**``，就地更新 manifest 的对应条目。

    沿用整仓备份的复制与清单口径（``_copy_assets`` / ``_entry``），其余条目原样
    保留、不重写整个目录。manifest 缺失时直接报错，不生成只含门禁产物的半截清单。
    """
    assets = gate_artifacts(root)
    if not assets:
        raise RuntimeError(f'门禁产物为空: {root / GATE_ARTIFACT_PREFIX}')
    manifest_path = dest / MANIFEST_NAME
    if not manifest_path.is_file():
        raise RuntimeError(f'备份 manifest 缺失，拒绝生成不完整清单: {manifest_path}')
    payload = json.loads(manifest_path.read_text(encoding='utf-8'))
    entries = {str(item['relative_path']).replace('\\', '/'): item
               for item in payload.get('files', [])}
    fresh = _copy_assets(assets, dest, previous=entries)
    entries.update({item['relative_path']: item for item in fresh})
    payload['files'] = sorted(entries.values(),
                              key=lambda item: item['relative_path'])
    payload['file_count'] = len(payload['files'])
    payload['total_bytes'] = sum(int(item['bytes']) for item in payload['files'])
    payload['generated_at'] = datetime.now().isoformat(timespec='seconds')
    manifest_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2), encoding='utf-8')
    return {
        'file_count': len(fresh),
        'total_bytes': sum(int(item['bytes']) for item in fresh),
        'keys': [item['relative_path'] for item in fresh],
    }


def verify(root: Path, dest: Path, *,
           ignore: Iterable[str] = ()) -> tuple[int, int, list[str]]:
    """按 manifest 复算哈希；返回 (通过数, 问题数, 问题描述)。

    ``ignore`` 为不参与比对的备份键（相对路径）：供调用方排除「会在校验后
    立即被自己重写」的产物，如门禁自身的当日报告。

    只核对 manifest 内的在役件：归档区（``_archived_orphans/``）的条目跳过，
    既不参与通过数也不参与缺失判定，由 :func:`archived_summary` 单独统计。
    """
    manifest = dest / MANIFEST_NAME
    if not manifest.is_file():
        return 0, 1, [f'manifest 缺失: {manifest}']
    payload = json.loads(manifest.read_text(encoding='utf-8'))
    skip = {str(item).replace('\\', '/') for item in ignore}
    problems: list[str] = []
    passed = 0
    for item in payload.get('files', []):
        relative = str(item['relative_path']).replace('\\', '/')
        if relative in skip or _is_archived(relative):
            continue
        # 新 manifest 带 source_path（支持项目外源数据）；旧 manifest 回退到项目内路径
        raw_source = item.get('source_path')
        source = Path(raw_source) if raw_source else root / relative
        target = dest / relative
        if not target.is_file():
            if (dest / ARCHIVED_DIRNAME / relative).is_file():
                problems.append(f'在役件仅存在于归档区: {relative}')
            else:
                problems.append(f'备份文件缺失: {relative}')
            continue
        actual = _sha256(target)
        if actual != item['sha256']:
            problems.append(f'备份哈希不符: {relative}')
            continue
        if source.is_file() and _sha256(source) != actual:
            problems.append(f'源与备份不一致（源已更新，需重跑备份）: {relative}')
            continue
        passed += 1
    return passed, len(problems), problems


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description='不可重建数据资产备份与校验')
    parser.add_argument('--dest', default=str(DEFAULT_DEST),
                        help='备份目标目录（建议指向另一块盘）')
    parser.add_argument('--source-root', default=str(PROJECT_ROOT))
    parser.add_argument('--verify', action='store_true', help='只校验，不复制')
    parser.add_argument('--dry-run', action='store_true', help='只列出清单与体积')
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    root = Path(args.source_root).resolve()
    dest = Path(args.dest).resolve()

    if args.verify:
        passed, failed, problems = verify(root, dest)
        archived = archived_summary(dest)
        logger.info(
            f'校验完成: 在役通过 {passed} 项，问题 {failed} 项；'
            f'归档区 {archived["file_count"]} 件 / {archived["total_bytes"]} B'
            '（单独统计，不计入在役）'
        )
        for problem in problems:
            logger.error(problem)
        return 1 if failed else 0

    assets = collect_assets(root)
    total = sum(path.stat().st_size for path, _ in assets)
    logger.info(f'不可重建资产 {len(assets)} 个文件，合计 {total / 1e6:.2f} MB → {dest}')
    if args.dry_run:
        for _, key in assets:
            logger.info(f'  {key}')
        logger.info('dry-run：未复制')
        return 0

    payload = backup(root, dest)
    logger.info(f'备份完成: {payload["file_count"]} 个文件，manifest: {dest / MANIFEST_NAME}')
    passed, failed, problems = verify(root, dest)
    for problem in problems:
        logger.warning(problem)
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())
