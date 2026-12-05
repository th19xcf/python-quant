#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/maintenance_entry.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""把主仓 ``work/`` 镜像到备份仓根目录下的 ``work/``（磁盘副本，不入库）。

与 ``data/`` 同属「磁盘副本、不入库」范围：``work/`` 在两侧都被 .gitignore 忽略，
本工具只做文件系统同步（robocopy /MIR），不会产生任何暂存项。

用法::

    python tools/sync_work_backup.py --dry-run        # 只列会变动的文件
    python tools/sync_work_backup.py                  # 全量镜像
    python tools/sync_work_backup.py --only-docs      # 只同步 .md/.csv/.json/.parquet
"""
from __future__ import annotations

import argparse
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tools.backup_root import resolve_backup_root  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
DOC_EXT = ' *.md *.csv *.json *.parquet *.txt'
EXCLUDE_DIRS = ('__pycache__', '.ipynb_checkpoints')


def main() -> int:
    ap = argparse.ArgumentParser(description='work/ 目录磁盘镜像到备份仓（不入库）')
    ap.add_argument('--dry-run', action='store_true', help='只列出变动，不复制')
    ap.add_argument('--only-docs', action='store_true',
                    help='只同步文档类 .md/.csv/.json/.parquet/.txt，跳过缓存与二进制')
    args = ap.parse_args()

    src = ROOT / 'work'
    dst = resolve_backup_root() / 'work'
    if not src.is_dir():
        print(f'错误：源目录不存在 {src}')
        return 2
    dst.mkdir(parents=True, exist_ok=True)

    cmd = ['robocopy', str(src), str(dst), '/MIR', '/MT:16', '/NFL', '/NDL',
           '/R:1', '/W:1']
    for d in EXCLUDE_DIRS:
        cmd += ['/XD', d]
    if args.only_docs:
        cmd += ['/IF', *DOC_EXT.split()]

    print(f'源：{src}\n目标：{dst}\n模式：{"DRY-RUN" if args.dry_run else "APPLY"}'
          f'{" + ONLY-DOCS" if args.only_docs else ""}')
    started = time.time()
    proc = subprocess.run(cmd, capture_output=True, text=True, encoding='gbk', errors='replace')
    elapsed = time.time() - started
    # robocopy 0~7 为成功（1=有复制、2=有额外文件、3=1+2、4/5/6/7 为 dry-run 结果）
    ok = proc.returncode < 8
    tail = [ln for ln in proc.stdout.splitlines() if ln.strip()][-6:]
    print('\n'.join(tail))
    print(f'robocopy 退出码 {proc.returncode}（{"成功" if ok else "失败"}），耗时 {elapsed:.1f}s')
    if proc.returncode >= 8:
        print(proc.stderr[-500:])
    return 0 if ok else 1


if __name__ == '__main__':
    raise SystemExit(main())
