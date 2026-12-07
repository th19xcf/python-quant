"""信用债 staging 重复收敛：值一致去重、值冲突必须人工。"""

import polars as pl

from tools.build_credit_yield_curve import _reconcile_duplicates


def _frame(rows):
    return pl.DataFrame(rows, schema={
        '日期': pl.Utf8, '曲线名称': pl.Utf8, '3月': pl.Float64, '1年': pl.Float64},
        orient='row')


def test_consistent_duplicates_are_collapsed():
    df = _frame([
        ('2026-11-12', '中债国债收益率曲线', 1.1, 1.2),
        ('2026-11-12', '中债国债收益率曲线', 1.1, 1.2),
        ('2026-11-13', '中债国债收益率曲线', 1.3, 1.4),
    ])
    deduped, removed, conflicts = _reconcile_duplicates(
        df, key=['日期', '曲线名称'], value_cols=['3月', '1年'])
    assert removed == 1
    assert conflicts == []
    assert deduped.height == 2


def test_conflicting_values_are_reported_not_dropped():
    df = _frame([
        ('2026-11-12', '中债国债收益率曲线', 1.1, 1.2),
        ('2026-11-12', '中债国债收益率曲线', 1.1, 1.9),
    ])
    _, _, conflicts = _reconcile_duplicates(
        df, key=['日期', '曲线名称'], value_cols=['3月', '1年'])
    assert len(conflicts) == 1
    assert conflicts[0]['字段'] == '1年'
    assert conflicts[0]['值'] == [1.2, 1.9]


def test_null_vs_value_is_treated_as_conflict():
    df = _frame([
        ('2026-11-12', '中债国债收益率曲线', None, 1.2),
        ('2026-11-12', '中债国债收益率曲线', 1.1, 1.2),
    ])
    _, _, conflicts = _reconcile_duplicates(
        df, key=['日期', '曲线名称'], value_cols=['3月', '1年'])
    assert [item['字段'] for item in conflicts] == ['3月']
