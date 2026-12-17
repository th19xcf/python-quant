"""L9 归因层的回归用例（施工图新增层）。"""

from tools.l9_attribution import (
    attribute_base,
    attribute_dividend,
    build_verdict,
    selfcheck,
)


def test_selfcheck_all_pass():
    assert all(r['pass'] for r in selfcheck())


def test_empty_records_produce_not_executed():
    v = build_verdict([])
    assert v['state'] == 'not_executed'
    assert v['acceptance']['evaluated'] is False
    # 关键：不得编造归因数字
    assert 'etf_base' not in v
    assert 'dividend' not in v


def test_base_split_and_tolerance():
    rows = [
        {'ts_code': '510300.SH', 'sleeve': 'etf_base', 'weight': '0.333333', 'actual_return': '0.03'},
        {'ts_code': '511010.SH', 'sleeve': 'etf_base', 'weight': '0.333333', 'actual_return': '0.005'},
        {'ts_code': '518880.SH', 'sleeve': 'etf_base', 'weight': '0.333333', 'actual_return': '0.01'},
    ]
    b = attribute_base(rows)
    assert set(b['contributions']) == {'equity', 'bond', 'gold'}
    assert abs(b['sum'] - 0.333333 * 0.045) < 1e-4
    assert b['rows'] == 3
    v = build_verdict(rows)
    assert v['reconciliation_gap_pp'] == 0.0
    # 总收益退回 Σ(权重×实际收益)，与分项同源：只算自洽，不判验收通过
    assert v['self_verifiable'] is False
    assert v['acceptance']['pass'] is None
    assert v['acceptance']['status'] == 'not_independently_verifiable'


def test_unexplained_rows_show_as_gap():
    """归因分项之外还有 5pp 未解释收益时，gap 必须报 5pp 而不是恒 0。"""
    rows = [
        {'ts_code': '510300.SH', 'sleeve': 'etf_base', 'weight': '0.333333', 'actual_return': '0.03'},
        {'ts_code': '511010.SH', 'sleeve': 'etf_base', 'weight': '0.333333', 'actual_return': '0.005'},
        {'ts_code': '518880.SH', 'sleeve': 'etf_base', 'weight': '0.333333', 'actual_return': '0.01'},
        {'ts_code': '999999.SH', 'sleeve': 'other', 'weight': '0.5', 'actual_return': '0.10'},
    ]
    v = build_verdict(rows)
    assert v['reconciliation_gap_pp'] == 5.0
    assert v['acceptance']['pass'] is None
    assert v['total'] > v['attributed_sum']


def test_halved_returns_expose_self_reference():
    """两侧同源于 actual_return 时 gap 恒 0，必须标不可自证而非判通过。"""
    rows = [
        {'ts_code': '510300.SH', 'sleeve': 'etf_base', 'weight': '0.5', 'actual_return': '0.04'},
        {'ts_code': '511010.SH', 'sleeve': 'etf_base', 'weight': '0.5', 'actual_return': '0.01'},
    ]
    halved = [dict(r, actual_return=str(float(r['actual_return']) * 0.5))
              for r in rows]
    v = build_verdict(rows)
    vh = build_verdict(halved)
    assert v['reconciliation_gap_pp'] == vh['reconciliation_gap_pp'] == 0.0
    assert v['acceptance']['pass'] is None
    assert vh['acceptance']['pass'] is None


def test_portfolio_return_column_enables_independent_acceptance():
    """记录出现组合级 portfolio_return 列时，才按 2pp 容差独立验收。"""
    rows = [
        {'ts_code': '510300.SH', 'sleeve': 'etf_base', 'weight': '0.5', 'actual_return': '0.03'},
        {'ts_code': '511010.SH', 'sleeve': 'etf_base', 'weight': '0.5', 'actual_return': '0.01'},
        {'date': '2026-10-31', 'portfolio_return': '0.05'},
    ]
    v = build_verdict(rows)
    assert v['self_verifiable'] is True
    assert v['total_source'] == 'records.portfolio_return'
    assert v['reconciliation_gap_pp'] > 2.0
    assert v['acceptance']['pass'] is False
    assert v['acceptance']['status'] == 'fail'


def test_dividend_v2_timing_not_inferred():
    rows = [
        {'ts_code': '510880.SH', 'sleeve': 'dividend', 'sleeve_version': 'v2',
         'weight': '0.000000', 'actual_return': '0.000000'},
    ]
    d = attribute_dividend(rows)
    assert d['status'] == 'disabled_v2_only'
    assert d['timing_contribution'] is None  # 不可从加权收益反推择时贡献


def test_not_executed_verdict_has_readiness():
    """未回填时 verdict 带 readiness 说明回填时点，不编造归因。"""
    from tools import l9_attribution as l9
    v = l9.build_verdict([])
    assert v['state'] == 'not_executed'
    assert v['readiness']['filled_rows'] == 0
    assert '2027-01' in v['readiness']['earliest_eval']
    assert v['acceptance']['evaluated'] is False
