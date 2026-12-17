"""L9 归因层的回归用例（施工图新增层 + 独立总收益对账基准）。"""

from tools.l9_attribution import (
    TOLERANCE_PP,
    attribute_base,
    attribute_dividend,
    build_verdict,
    load_portfolio_nav,
    portfolio_total_return,
    selfcheck,
)

BASE_ROWS = [
    {'ts_code': '510300.SH', 'sleeve': 'etf_base', 'weight': '0.5', 'actual_return': '0.03'},
    {'ts_code': '511010.SH', 'sleeve': 'etf_base', 'weight': '0.5', 'actual_return': '0.01'},
]
# 组合净值：1.00 → 1.02，即组合总收益 2%，与加权和 0.5*3%+0.5*1% 对齐
NAV_ALIGNED = [('2026-10-31', 1.0), ('2026-11-30', 1.02)]
# 组合净值：1.00 → 1.05，即 5%，比加权和多 3pp
NAV_DIVERGENT = [('2026-10-31', 1.0), ('2026-11-30', 1.05)]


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
    b = attribute_base(BASE_ROWS)
    assert set(b['contributions']) == {'equity', 'bond', 'gold'}
    assert b['contributions']['gold'] == 0.0
    assert abs(b['sum'] - 0.02) < 1e-9
    assert b['rows'] == 2


def test_no_independent_benchmark_reports_null_gap():
    """无 live 净值 / 组合级收益列时，不得退回 Σ(权重×收益) 自证。"""
    v = build_verdict(BASE_ROWS, nav=[])
    assert v['state'] == 'partial'
    assert v['total'] is None
    assert v['total_source'] == 'unavailable'
    assert v['benchmark_independent'] is False
    assert v['reconciliation_gap_pp'] is None
    assert v['acceptance']['pass'] is None
    assert v['acceptance']['evaluated'] is False
    assert v['acceptance']['status'] == 'not_independently_verifiable'


def test_aligned_nav_gives_zero_gap():
    """独立净值与资产类加权和一致时 gap≈0 并判通过。"""
    v = build_verdict(BASE_ROWS, nav=NAV_ALIGNED)
    assert v['total_source'] == 'live_portfolio_nav'
    assert v['benchmark_independent'] is True
    assert abs(v['reconciliation_gap_pp']) < 1e-6
    assert v['acceptance']['pass'] is True
    assert v['acceptance']['status'] == 'pass'


def test_divergent_nav_exposes_gap():
    """独立净值与加权和差 3pp 时，gap 必须报 3pp 并判 fail。"""
    v = build_verdict(BASE_ROWS, nav=NAV_DIVERGENT)
    assert abs(v['reconciliation_gap_pp'] - 3.0) < 1e-6
    assert abs(v['reconciliation_gap_pp']) > TOLERANCE_PP
    assert v['acceptance']['pass'] is False
    assert v['acceptance']['status'] == 'fail'


def test_gap_not_self_referential():
    """固定独立净值、只改分项收益：gap 必须随之变化，证明两侧不同源。"""
    v1 = build_verdict(BASE_ROWS, nav=NAV_ALIGNED)
    halved = [dict(r, actual_return=str(float(r['actual_return']) * 0.5)) for r in BASE_ROWS]
    v2 = build_verdict(halved, nav=NAV_ALIGNED)
    assert abs(v2['reconciliation_gap_pp'] - 1.0) < 1e-6  # 分项少 1pp，净值不变
    assert v1['reconciliation_gap_pp'] != v2['reconciliation_gap_pp']
    assert v2['acceptance']['pass'] is True  # 1pp 仍在容差内


def test_unsymmetric_weights_still_reconciled():
    """分项按权重加权；权重不满仓时未解释部分必须落进 gap。"""
    rows = [
        {'ts_code': '510300.SH', 'sleeve': 'etf_base', 'weight': '0.4', 'actual_return': '0.03'},
        {'ts_code': '511010.SH', 'sleeve': 'etf_base', 'weight': '0.4', 'actual_return': '0.01'},
    ]
    v = build_verdict(rows, nav=NAV_ALIGNED)
    # 加权和 = 0.4*0.03+0.4*0.01 = 1.6%，净值 2% → gap 0.4pp
    assert abs(v['reconciliation_gap_pp'] - 0.4) < 1e-6
    assert v['acceptance']['pass'] is True


def test_portfolio_return_column_is_independent_benchmark():
    """前向记录的组合级收益列按日期链式累乘，作为独立来源之一。"""
    rows = [*BASE_ROWS, {'date': '2026-10-31', 'portfolio_return': '0.02'}]
    v = build_verdict(rows, nav=[])
    assert v['total_source'] == 'records.portfolio_return'
    assert v['benchmark_independent'] is True
    assert abs(v['reconciliation_gap_pp']) < 1e-6
    assert v['acceptance']['pass'] is True


def test_portfolio_return_column_compounds():
    rows = [*BASE_ROWS,
            {'date': '2026-10-31', 'portfolio_return': '0.02'},
            {'date': '2026-11-30', 'portfolio_return': '0.02'}]
    total, source = 0.0404, 'records.portfolio_return'
    v = build_verdict(rows, nav=[])
    assert v['total_source'] == source
    assert abs(v['total'] - total) < 1e-6


def test_load_portfolio_nav_reads_equity_column(tmp_path):
    p = tmp_path / 'nav.csv'
    p.write_text('date,equity\n2026-10-31,1000000\n2026-11-30,1020000\n', encoding='utf-8')
    nav = load_portfolio_nav(p)
    assert nav == [('2026-10-31', 1000000.0), ('2026-11-30', 1020000.0)]
    assert abs(portfolio_total_return(nav) - 0.02) < 1e-9


def test_load_portfolio_nav_missing_file_is_empty(tmp_path):
    assert load_portfolio_nav(tmp_path / 'nope.csv') == []
    assert portfolio_total_return([]) is None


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
    v = build_verdict([])
    assert v['state'] == 'not_executed'
    assert v['readiness']['filled_rows'] == 0
    assert '2027-01' in v['readiness']['earliest_eval']
    assert 'nav.csv' in v['readiness']['required_for_acceptance']
    assert v['acceptance']['evaluated'] is False
