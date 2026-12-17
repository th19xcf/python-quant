"""TD-B-23：stock_dividend 结构化送转口径（scope/basis/effective）测试。"""
from __future__ import annotations

from datetime import date

import polars as pl

from src.data.dataset_contracts import CONTRACTS
from src.data.dividend_effective import (
    BASIS_HOLDERS,
    SCOPE_ALL,
    SCOPE_NONE,
    SCOPE_PARTIAL,
    apply_effective_columns,
    normalize_share_div_fields,
    validate_share_div_fields,
)


def _frame(**overrides) -> pl.DataFrame:
    base = {
        'ts_code': ['000536.SZ'],
        'ex_date': [date(2014, 9, 25)],
        'cash_div': [0.0],
        'share_div': [0.45],
        'share_div_fix': [None],
        'no_ex_rights': [False],
        'progress': ['实施分配'],
        'source': ['test'],
    }
    base.update(overrides)
    return pl.DataFrame(base)


def test_normalize_defaults_to_all_holders_total_basis():
    out = normalize_share_div_fields(_frame())
    row = out.row(0, named=True)
    assert row['share_div_scope'] == SCOPE_ALL
    assert row['share_div_basis'] == 'total_shares'
    assert row['share_div_effective'] == 0.45
    assert validate_share_div_fields(out) == []


def test_normalize_uses_fix_and_no_ex_rights_zero():
    fixed = normalize_share_div_fields(_frame(share_div_fix=[0.11222]))
    assert fixed['share_div_effective'][0] == 0.11222
    none = normalize_share_div_fields(_frame(no_ex_rights=[True]))
    assert none['share_div_scope'][0] == SCOPE_NONE
    assert none['share_div_effective'][0] == 0.0


def test_apply_effective_prefers_structured_column():
    frame = _frame(share_div_effective=[0.11222], share_div_fix=[0.11222])
    out = apply_effective_columns(frame, expect=(), context='test')
    assert out['share_div'][0] == 0.11222
    # 没有结构化列时退回 fix > 原始，保持旧行为
    legacy = apply_effective_columns(_frame(share_div_fix=[0.2]), expect=(), context='test')
    assert legacy['share_div'][0] == 0.2


def test_stale_effective_snapshot_does_not_shadow_newer_fix():
    """旧快照的 share_div_effective 不得盖掉后来写入的 share_div_fix。"""
    frame = _frame(share_div_effective=[0.45], share_div_fix=[0.2])
    out = apply_effective_columns(frame, expect=(), context='test')
    assert out['share_div'][0] == 0.2
    normalized = normalize_share_div_fields(frame)
    assert normalized['share_div_effective'][0] == 0.2


def test_validate_flags_partial_total_basis_without_fix():
    frame = normalize_share_div_fields(_frame()).with_columns(
        pl.lit(SCOPE_PARTIAL).alias('share_div_scope'),
        pl.lit('total_shares').alias('share_div_basis'))
    kinds = {item['_rule'] for item in validate_share_div_fields(frame)}
    assert 'partial_total_basis_without_fix' in kinds


def test_validate_flags_effective_gt_nominal_on_holder_basis():
    frame = normalize_share_div_fields(_frame(share_div_fix=[0.5])).with_columns(
        pl.lit(SCOPE_PARTIAL).alias('share_div_scope'),
        pl.lit(BASIS_HOLDERS).alias('share_div_basis'))
    kinds = {item['_rule'] for item in validate_share_div_fields(frame)}
    assert 'effective_gt_nominal' in kinds


def test_contract_declares_structured_columns():
    contract = next(c for c in CONTRACTS if c.key == 'stock_dividend')
    assert {'share_div_scope', 'share_div_basis',
            'share_div_effective'} <= set(contract.columns)


def test_r8_wired_into_self_consistency_and_daily_health():
    """R8 必须注册进自洽规则表，且体检入口确实调用 run_rules（日常自动执行）。"""
    import inspect

    from src.data.quality import self_consistency
    from tools import dataset_health_check

    assert 'share_div_scope_conflict' in self_consistency.RULE_TITLES
    assert 'share_div_scope_conflict' in inspect.getsource(
        self_consistency.run_rules)
    assert 'run_rules' in inspect.getsource(
        dataset_health_check._self_consistency_entry)
