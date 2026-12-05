#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/dataset_health_check.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md

"""单日 ±50% 跳空扫描与归因（只读，独立脚本入口）。

口径与实现见 :mod:`src.data.quality.price_jumps`；本脚本只是命令行包装，
等价于 ``python -m src.data.quality jump-scan``。

用法::

    python tools/scan_price_jumps.py
    python tools/scan_price_jumps.py --output-dir work --json
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.data.local_store import resolve_store_root  # noqa: E402
from src.data.quality.price_jumps import (  # noqa: E402
    scan_price_jumps,
    write_report,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog='python tools/scan_price_jumps.py',
        description='扫描全市场单日 >50% 跳空并按除权/停复牌/更名归因（只读）')
    parser.add_argument('--root', type=Path, default=None,
                        help='列存根目录，缺省按配置解析')
    parser.add_argument('--output-dir', type=Path, default=ROOT / 'work')
    parser.add_argument('--json', action='store_true', help='额外以 JSON 打印汇总')
    args = parser.parse_args(argv)

    root = args.root
    if root is None:
        from src.utils.config import Config  # noqa: PLC0415

        root = Path(resolve_store_root(Config()))

    report = scan_price_jumps(root)
    summary = report.summary()
    files = write_report(report, args.output_dir, datetime.now().strftime('%Y%m%d'))
    if args.json:
        print(json.dumps({'summary': summary, 'report_files': files},
                         ensure_ascii=False, indent=2))
    else:
        print(f'[跳空扫描] {summary}')
        for name, path in files.items():
            print(f'  报告 {name}: {path}')
        for row in report.unexplained.head(20).iter_rows(named=True):
            print(f'  未归因: {row["ts_code"]} {row["trade_date"]} '
                  f'{row["prev_close"]}->{row["close"]} ({row["pct_chg"]:+.2%})')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
