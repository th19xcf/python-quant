"""回测结果可复现层：产物指纹、manifest、窗口滚动、并行一致性与参数网格。

本包只做「调用现有 runner + 比对/汇总」，不改引擎与撮合口径：
``src/backtest/runner`` 仍是唯一的规格解析与执行入口，这里不复制任何
风控、成本或记账逻辑。所有函数都允许注入 ``runner``（默认
:func:`src.backtest.repro.execution.run_spec`），便于在没有本地行情的
环境里用替身验证窗口切分、指纹与失败隔离本身。
"""
from __future__ import annotations

from .execution import (
    Outcome,
    check_consistency,
    compare_results,
    run_spec,
    run_specs,
)
from .fingerprint import (
    MANIFEST_SCHEMA,
    artifact_digests,
    build_manifest,
    canonical_bytes,
    verify_manifest,
)
from .grid import expand_grid, parse_grid, run_grid
from .neighborhood import (
    BOOT_SCHEMA,
    NEIGHBOR_SCHEMA,
    bootstrap_ci,
    bootstrap_report,
    build_neighbor_points,
    load_returns_file,
    load_run_returns,
    load_run_seed,
    neighbor_values,
    run_neighborhood,
    summarize_returns,
    write_neighbor_csv,
)
from .reconcile import DEFAULT_REL_TOLERANCE, METRIC_ITEMS, ReconcileError
from .windows import build_windows, run_walk_forward, window_spec

__all__ = [
    'BOOT_SCHEMA',
    'DEFAULT_REL_TOLERANCE',
    'MANIFEST_SCHEMA',
    'METRIC_ITEMS',
    'NEIGHBOR_SCHEMA',
    'Outcome',
    'ReconcileError',
    'artifact_digests',
    'build_manifest',
    'build_windows',
    'bootstrap_ci',
    'bootstrap_report',
    'build_neighbor_points',
    'canonical_bytes',
    'check_consistency',
    'compare_results',
    'expand_grid',
    'load_returns_file',
    'load_run_returns',
    'load_run_seed',
    'neighbor_values',
    'parse_grid',
    'run_grid',
    'run_neighborhood',
    'run_spec',
    'run_specs',
    'run_walk_forward',
    'summarize_returns',
    'verify_manifest',
    'window_spec',
    'write_neighbor_csv',
]
