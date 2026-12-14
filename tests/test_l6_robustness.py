"""L6 稳健性判据真实跑通回归用例（施工图 v2 L6）。

覆盖：自检、月度聚合、基准对齐、真实 DSR/PBO 出数、以及判据不编造
（DSR 未达标如实记 false，不调数字凑过）。
"""
from __future__ import annotations

import math
from datetime import date

from tools import l6_robustness as l6


def test_selfcheck_all_pass():
    rows = l6.selfcheck()
    assert all(r['pass'] for r in rows), rows


def test_monthly_returns_uses_month_end():
    months, rets = l6._monthly_returns([
        {'date': date(2023, 1, 3), 'equity': 100.0},
        {'date': date(2023, 1, 20), 'equity': 105.0},
        {'date': date(2023, 1, 31), 'equity': 110.0},
        {'date': date(2023, 2, 28), 'equity': 121.0},
    ])
    assert months == ['2023-02']
    assert len(rets) == 1 and abs(rets[0] - 0.10) < 1e-9


def test_benchmark_monthly_finite_after_first():
    r = l6._bench_monthly('510300.SH', ['2023-01', '2023-02', '2023-03'])
    assert len(r) == 3
    assert math.isnan(r[0])  # 起点无前值
    assert all(math.isfinite(x) for x in r[1:])


def test_real_report_has_dsr_and_pbo():
    report = l6.build_report()
    assert report['state'] == 'executed'
    assert report['aligned_months'] >= 24
    assert report['excess_dsr'] is not None  # 真实出数，不是 not_executed
    assert report['pbo'] is not None
    assert 0.0 <= report['pbo'] <= 1.0
    # 判据如实反映：不因「未过」而篡改数字
    assert report['acceptance']['excess_dsr']['pass'] == (
        report['excess_dsr'] >= 0.95)
