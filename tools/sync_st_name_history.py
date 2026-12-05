#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/daily_update.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""补全 A 股 ST 历史覆盖的长期入口。

用法（在项目根目录）::

    .venv\\Scripts\\python.exe tools\\sync_st_name_history.py sync-em
    .venv\\Scripts\\python.exe tools\\sync_st_name_history.py sync-candidates
    .venv\\Scripts\\python.exe tools\\sync_st_name_history.py apply
    .venv\\Scripts\\python.exe tools\\sync_st_name_history.py verify

等价于 ``python -m src.data.st_name_history <子命令>``，所有幂等 / 断点续跑逻辑
都在 :mod:`src.data.st_name_history` 内。
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.data.st_name_history import main  # noqa: E402

if __name__ == '__main__':
    raise SystemExit(main())
