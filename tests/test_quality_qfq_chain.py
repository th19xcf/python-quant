"""qfq 价链自洽：qfq_close=close×快照因子，再除以事件重算因子必须还原原始价。

同时守三项：价链还差 / 末日因子归一为 1 / hfq/qfq 逐票恒定；以及
``qfq_factor_invalid`` 规则（因子非零有限正数）。
"""
from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from src.data.quality.factors import (
    QFQ_CHAIN_REL_TOL,
    _scan_qfq_chain,
    _ScanStats,
)
from src.data.quality.rules import RuleContext, rule_qfq_factor_invalid

DATES = [date(2024, 1, 2), date(2024, 6, 3), date(2024, 12, 2)]


def _snap(qfq: list[float], hfq: list[float]) -> pl.DataFrame:
    return pl.DataFrame({'trade_date': DATES, 'qfq_factor': qfq,
                         'hfq_factor': hfq})


def _joined(close: list[float], qfq: list[float],
            expected: list[float]) -> pl.DataFrame:
    return pl.DataFrame({
        'trade_date': DATES, 'close': close,
        'qfq_factor': qfq, 'qfq_factor_exp': expected,
    })


def test_consistent_chain_passes():
    stats = _ScanStats()
    snap = _snap([0.9, 0.95, 1.0], [1.8, 1.9, 2.0])
    joined = _joined([10.0, 10.0, 10.0], [0.9, 0.95, 1.0], [0.9, 0.95, 1.0])
    _scan_qfq_chain('600000.SH', snap, joined, stats)
    assert stats.chain_rows == 3
    assert stats.chain_rows_over_tol == 0
    assert stats.chain_codes_over_tol == 0
    assert stats.chain_anchor_codes == 0
    assert stats.chain_ratio_codes == 0


def test_tampered_factor_breaks_chain():
    """事件重算因子被改动 1%：价链相对误差约 1%，远超 1e-6。"""
    stats = _ScanStats()
    snap = _snap([0.9, 0.95, 1.0], [1.8, 1.9, 2.0])
    joined = _joined([10.0, 10.0, 10.0], [0.9, 0.95, 1.0],
                     [0.909, 0.9595, 1.01])
    _scan_qfq_chain('600000.SH', snap, joined, stats)
    assert stats.chain_rows_over_tol == 3
    assert stats.chain_codes_over_tol == 1
    assert stats.chain_max_rel > QFQ_CHAIN_REL_TOL
    assert any(row['kind'] == 'qfq_chain_mismatch' for row in stats.gap_rows)


def test_anchor_must_be_one_at_tail():
    stats = _ScanStats()
    snap = _snap([0.9, 0.95, 0.98], [1.8, 1.9, 1.96])
    joined = _joined([10.0, 10.0, 10.0], [0.9, 0.95, 0.98], [0.9, 0.95, 0.98])
    _scan_qfq_chain('600000.SH', snap, joined, stats)
    assert stats.chain_anchor_codes == 1
    assert any(row['kind'] == 'qfq_anchor_not_one' for row in stats.gap_rows)


def test_hfq_qfq_ratio_must_be_constant():
    stats = _ScanStats()
    snap = _snap([0.9, 0.9, 1.0], [0.9, 0.5, 1.0])
    joined = _joined([10.0, 10.0, 10.0], [0.9, 0.9, 1.0], [0.9, 0.9, 1.0])
    _scan_qfq_chain('600000.SH', snap, joined, stats)
    assert stats.chain_ratio_codes == 1


@pytest.mark.parametrize('value', [0.0, -1.0, float('nan'), float('inf')])
def test_factor_rule_flags_non_positive_or_non_finite(value):
    frame = pl.DataFrame({
        'date': [date(2024, 1, 2)], 'close': [10.0],
        'qfq_factor': [value], 'hfq_factor': [1.0],
    })
    bad = rule_qfq_factor_invalid(frame, RuleContext())
    assert bad.height == 1
    assert bad['field'][0] == 'qfq_factor'


def test_factor_rule_allows_null_factor():
    """指数/部分基金无因子（空值）是合法状态，不能报错。"""
    frame = pl.DataFrame({
        'date': [date(2024, 1, 2)], 'close': [10.0],
        'qfq_factor': [None], 'hfq_factor': [None],
    })
    assert rule_qfq_factor_invalid(frame, RuleContext()).is_empty()
