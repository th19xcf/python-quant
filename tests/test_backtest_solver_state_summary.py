#!/usr/bin/env python3
"""回测结果顶层收敛摘要与门禁：全收敛归零、未放行判失败、放行只告警。

全部使用合成 ``solver_state`` 字典，不读 ``data/local_store``。
"""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.backtest.runner import pipeline  # noqa: E402
from src.portfolio import OptimizationFailedError  # noqa: E402
from src.portfolio.optimizers import (  # noqa: E402
    require_solver_convergence,
    summarize_solver_states,
)


def _spec(method: str = 'equal') -> dict:
    return {'_resolved': {'extensions': {'weighting': {
        'effective': method, 'parameters': {}}}}}


def test_all_converged_summary_zero_and_old_fields_unchanged() -> None:
    """全部收敛：计数全 0、failed=False；等权旧返回值逐值不变且不产记录。"""
    records = [
        {'solver': 'max_sharpe', 'success': True, 'allow_nonconverged': False},
        {'solver': 'max_sharpe', 'success': True, 'allow_nonconverged': False},
    ]
    summary = summarize_solver_states(records)
    assert summary == {
        'solves': 2, 'nonconverged': 0, 'blocked': 0,
        'allow_nonconverged': 0, 'rebalance_dates': [], 'failed': False}
    require_solver_convergence(summary)

    solver_records: list[dict] = []
    path = {date(2026, 1, 5): ['A', 'B']}
    weights, fallback = pipeline._weight_maps(
        None, _spec('equal'), path, None, solver_records)
    assert fallback == 0
    assert weights == {date(2026, 1, 5): {'A': 0.5, 'B': 0.5}}
    assert solver_records == []


def test_blocked_nonconverged_marks_failed() -> None:
    """不收敛且未放行：计入 blocked、标 failed，门禁抛 not_converged。"""
    summary = summarize_solver_states([
        {'success': True, 'allow_nonconverged': False, 'date': '2026-01-05'},
        {'success': False, 'allow_nonconverged': False, 'date': '2026-02-05'},
    ])
    assert summary['nonconverged'] == 1
    assert summary['blocked'] == 1
    assert summary['rebalance_dates'] == ['2026-02-05']
    assert summary['failed'] is True
    with pytest.raises(OptimizationFailedError) as excinfo:
        require_solver_convergence(summary)
    assert excinfo.value.code == 'not_converged'


def test_allowed_nonconverged_only_warns() -> None:
    """显式放行的不收敛只计数（allow_nonconverged）并留日期，不判失败。"""
    summary = summarize_solver_states([
        {'success': False, 'allow_nonconverged': True, 'date': '2026-03-05'},
    ])
    assert summary['nonconverged'] == 1
    assert summary['blocked'] == 0
    assert summary['allow_nonconverged'] == 1
    assert summary['rebalance_dates'] == ['2026-03-05']
    assert summary['failed'] is False
    require_solver_convergence(summary)
