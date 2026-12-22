#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/daily_update.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md

r"""为分区数据集生成目录级 ``manifest.json``（分区清单 + 总行数 + max_date + 生成时间）。

格式与 ``meta/st/daily/manifest.json`` 一致：``range`` / ``max_date`` / ``rows`` /
``files[]``（path / rows / start / end / bytes），并补 ``trading_days`` 与 ``dir``。
顶层 ``rows`` / ``range`` / ``max_date`` / ``trading_days`` 只统计契约 pattern 命中的
主要数据分片；同目录的 sidecar（``completeness.parquet`` 等）仍进 ``files`` 段、
保留各自 ``rows`` 供追溯，但 ``role=auxiliary`` 且不参与任何顶层合计（2026-12-22
两融明细目录即因 sidecar 计入 ``files`` 合计而账实不符）。
``files[].path`` 只写裸文件名，``dir`` 给出相对列存根的目录，两条一起才能被
任何消费方解析（缺 ``dir`` 时裸文件名会被按仓库根解析成假 ``file_missing``）。
幂等：内容（文件清单、行数、日期边界）未变时不重写，保留原 ``built_at``。

用法::

    .venv\\Scripts\\python.exe tools\\build_partition_manifest.py --only limit_daily
    .venv\\Scripts\\python.exe tools\\build_partition_manifest.py --only limit_daily,margin_detail
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.data.atomic_write import write_text_atomic  # noqa: E402
from src.data.dataset_contracts import (  # noqa: E402
    contract_keys,
    iter_contracts,
    resolve_files,
)

DEFAULT_ROOT = ROOT / 'data' / 'local_store'

#: 非主要数据分片（完整性／覆盖等 sidecar）条目上打的角色标记。
AUXILIARY_ROLE = 'auxiliary'
#: 与 :data:`AUXILIARY_ROLE` 配套的说明，写进条目 ``note``。
AUXILIARY_NOTE = '辅助文件（完整性／覆盖等 sidecar）：rows 仅供追溯，不计入顶层 rows / max_date'


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    return str(value)[:10]


def auxiliary_files(contract: Any, root: Path, primary: list[Path]) -> list[Path]:
    """同目录内不属主要数据分片的 ``*.parquet``（sidecar / 完整性表）。"""
    dir_path = root / Path(str(contract.manifest)).parent
    if not dir_path.is_dir():
        return []
    known = {p.resolve() for p in primary}
    return sorted(p for p in dir_path.glob('*.parquet')
                  if p.is_file() and p.resolve() not in known)


def build_payload(contract: Any, root: Path) -> dict[str, Any]:
    files = sorted(resolve_files(contract, root))
    if not files:
        raise FileNotFoundError(f'{contract.key} 无分区文件：{contract.pattern}')
    # ``files[].path`` 只写裸文件名，必须同时落 ``dir``（相对列存根的目录），
    # 否则消费方只能按仓库根解析裸名，全部判成 file_missing（2026-12-11 实测 729 条假缺失）。
    dir_rel = Path(str(contract.manifest)).parent.as_posix()
    entries: list[dict[str, Any]] = []
    total = 0
    start: str | None = None
    end: str | None = None
    for path in files:
        stats = pl.scan_parquet(str(path)).select(
            pl.len().alias('rows'),
            pl.col(contract.date_column).min().alias('start'),
            pl.col(contract.date_column).max().alias('end'),
        ).collect().row(0, named=True)
        rows = int(stats['rows'])
        part_start, part_end = _iso(stats['start']), _iso(stats['end'])
        entries.append({
            'path': path.name,
            'rows': rows,
            'start': part_start,
            'end': part_end,
            'bytes': path.stat().st_size,
        })
        total += rows
        if part_start and (start is None or part_start < start):
            start = part_start
        if part_end and (end is None or part_end > end):
            end = part_end
    trading_days = int(pl.scan_parquet([str(p) for p in files]).select(
        pl.col(contract.date_column).n_unique()).collect().item())
    # sidecar 只记账不入合计：entries 里保留条数供追溯，顶层统计量仍按主要分片算。
    for path in auxiliary_files(contract, root, files):
        entries.append({
            'path': path.name,
            'rows': int(pl.scan_parquet(str(path)).select(pl.len()).collect().item()),
            'bytes': path.stat().st_size,
            'role': AUXILIARY_ROLE,
            'note': AUXILIARY_NOTE,
        })
    return {
        'mode': 'full',
        'dir': dir_rel,
        'range': {'start': start, 'end': end},
        'max_date': end,
        'trading_days': trading_days,
        'rows': total,
        'files': entries,
    }


def write_manifest(contract: Any, root: Path, *, dry_run: bool = False) -> str:
    target = root / str(contract.manifest)
    payload = build_payload(contract, root)
    from src.data.manifest_semantics import apply_semantics  # noqa: PLC0415
    payload = apply_semantics(payload, Path(str(contract.manifest)).as_posix())
    old: dict[str, Any] = {}
    if target.is_file():
        try:
            old = json.loads(target.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            old = {}
    # 幂等：去掉生成时间后完全一致即视为未变，保留原 built_at、不重写文件
    if {k: v for k, v in old.items() if k != 'built_at'} == payload:
        return f'{contract.key} 未变（保留 built_at={old.get("built_at")}）'
    payload['built_at'] = datetime.now().isoformat(timespec='seconds')
    payload = {'mode': payload.pop('mode'), 'built_at': payload.pop('built_at'), **payload}
    if dry_run:
        return f'{contract.key} 将重写（rows={payload["rows"]:,}，max_date={payload["max_date"]}）'
    write_text_atomic(json.dumps(payload, ensure_ascii=False, indent=2) + '\n', target)
    return f'{contract.key} 已写 {contract.manifest}（{len(payload["files"])} 分区，{payload["rows"]:,} 行，max_date={payload["max_date"]}）'


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='生成分区数据集目录级 manifest')
    parser.add_argument('--root', type=Path, default=DEFAULT_ROOT)
    parser.add_argument('--only', required=True, help='逗号分隔的数据集键')
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args(argv)

    keys = [k.strip() for k in args.only.split(',') if k.strip()]
    unknown = [k for k in keys if k not in contract_keys()]
    if unknown:
        print(f'未注册的数据集：{unknown}', file=sys.stderr)
        return 2
    for contract in iter_contracts(keys):
        if not contract.manifest:
            print(f'[跳过] {contract.key} 契约未声明目录级 manifest', file=sys.stderr)
            continue
        print(f'[manifest] {write_manifest(contract, args.root, dry_run=args.dry_run)}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
