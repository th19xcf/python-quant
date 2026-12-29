#!/usr/bin/env python3

r"""兼容层：技术信号历史宽表 builder 已归位到 ``src/quant/signal_wide.py``。

本文件只做公开接口重导出与 CLI 转发，既有用法保持不变::

    python -m src.data.signal_wide --start 2025-01-01 --apply

归位原因：原实现反向依赖 ``src.backtest.strategies.multi_resonance_timing_v3``
与 ``src.tech_analysis.indicators``，在 ``src/data`` 侧形成上游反向依赖的包级
环内边；builder 属消费信号定义的派生层，归位到 ``src.quant`` 后 ``src/data``
不再反向依赖上层，原登记的两条分层豁免随之收回。
"""

from __future__ import annotations

import sys

from src.quant.signal_wide import (  # noqa: F401 —— 原公开接口原样重导出
    DATASET_DIR,
    DEFAULT_STORE,
    METHOD_VERSION,
    OUTPUT_COLUMNS,
    SIGNAL_COLUMNS,
    TECH_FACTORS,
    apply,
    build,
    compute_symbol,
    main,
    verify_samples,
    write_manifest,
    write_partitions,
)

if __name__ == '__main__':
    sys.exit(main())
