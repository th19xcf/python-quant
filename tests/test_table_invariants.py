"""核心表级硬不变量守卫的单测：违反样本判 fail、空表判 unknown。"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import polars as pl
import pytest

from tools.table_invariants import CHECKS, evaluate

D1 = dt.date(2026, 12, 18)
D2 = dt.date(2026, 12, 17)


def _write(root: Path, rel: str, data: dict) -> None:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(data).write_parquet(path)


def _quotes(root: Path, rows: dict) -> None:
    _write(root, 'quotes/stock/sh/000001.SZ.parquet', rows)


def _clean_store(tmp_path: Path) -> Path:
    root = tmp_path / 'store'
    _quotes(root, {
        'date': [D1], 'ts_code': ['000001.SZ'], 'open': [10.0], 'high': [11.0],
        'low': [9.0], 'close': [10.5], 'volume': [1000.0],
        'qfq_factor': [1.0], 'hfq_factor': [1.0],
    })
    _write(root, 'quotes/index/sh/000001.SH.parquet', {
        'date': [D1], 'ts_code': ['000001.SH'], 'open': [3000.0],
        'high': [3050.0], 'low': [2990.0], 'close': [3040.0],
        'volume': [1e9], 'qfq_factor': [1.0], 'hfq_factor': [1.0],
    })
    _write(root, 'factors/stock_adj_factor.parquet', {
        'ts_code': ['000001.SZ'], 'trade_date': [D1],
        'qfq_factor': [1.0], 'hfq_factor': [1.0],
    })
    _write(root, 'factors/stock_dividend.parquet', {
        'ts_code': ['000001.SZ'], 'dividend_year': ['2026'], 'progress': ['实施'],
        'cash_div': [0.5], 'share_div': [0.0], 'ex_date': ['2026-06-01'],
        'pay_date': ['2026-06-10'],
    })
    _write(root, 'meta/industry_pit/industry_pit_sw.parquet', {
        'ts_code': ['000001.SZ'], 'in_date': [dt.date(1991, 4, 3)],
        'out_date': pl.Series([None], dtype=pl.Date),
    })
    for table in ('income', 'balance', 'cashflow'):
        _write(root, f'meta/financials/{table}.parquet', {
            'ts_code': ['000001.SZ'], 'end_date': [dt.date(2026, 9, 30)],
            'ann_date': [dt.date(2026, 10, 20)],
        })
    _write(root, 'meta/margin_detail/margin_detail_202612.parquet', {
        'trade_date': [D1], 'ts_code': ['000001.SZ'], 'rzye': [1e8],
        'rzmre': [1e6], 'rzche': [1e6], 'rqye': [1e5], 'rzrqye': [1e8],
        'rqyl': [100.0],
    })
    _write(root, 'meta/suspension/suspension_daily.parquet', {
        'ts_code': ['000002.SZ'], 'trade_date': [D2], 'is_suspended': [True],
    })
    _write(root, 'meta/trading_calendar/official_future.parquet', {
        'trade_date': [dt.date(2026, 12, 21)],
    })
    return root


def _by_key(root: Path, baseline: Path | None = None) -> dict:
    return {item.key: item for item in evaluate(root, baseline)}


def test_empty_store_is_unknown_not_pass(tmp_path: Path) -> None:
    results = evaluate(tmp_path / 'store', None)
    assert len(results) == len(CHECKS)
    assert {item.status for item in results} == {'unknown'}
    assert all(item.denominator == 0 for item in results)


def test_clean_store_has_no_fail(tmp_path: Path) -> None:
    statuses = _by_key(_clean_store(tmp_path))
    assert not [item for item in statuses.values() if item.status == 'fail']
    for key in ('quotes_stock.required_not_null', 'quotes_stock.price_coherent',
                'quotes_stock.zero_volume_covered', 'quotes_index.price_coherent',
                'stock_adj_factor.covers_quotes', 'stock_adj_factor.key_unique',
                'stock_dividend.implemented_has_ex',
                'stock_dividend.pay_after_ex',
                'financials_income.ann_before_period',
                'margin_detail.amount_non_negative',
                'margin_detail.dates_on_calendar',
                'suspension_daily.only_suspended',
                'suspension_daily.no_positive_volume',
                'trading_calendar.no_weekend'):
        assert statuses[key].status == 'pass', key


def test_quotes_violations_fail(tmp_path: Path) -> None:
    root = tmp_path / 'store'
    _quotes(root, {
        'date': [D1, D1, D2], 'ts_code': ['000001.SZ'] * 3,
        'open': [10.0, 11.0, 10.0], 'high': [9.0, 10.0, 11.0],
        'low': [9.5, 12.0, 9.0], 'close': [-1.0, 10.0, 10.5],
        'volume': [1000.0, 1000.0, 0.0],
        'qfq_factor': [1.0, None, 1.0], 'hfq_factor': [1.0, 1.0, 1.0],
    })
    statuses = _by_key(root)
    assert statuses['quotes_stock.price_coherent'].observed == 2
    assert statuses['quotes_stock.price_coherent'].status == 'fail'
    assert statuses['quotes_stock.factor_present'].observed == 1
    assert statuses['quotes_stock.factor_present'].status == 'fail'
    assert statuses['quotes_stock.key_unique'].observed == 1
    # 无停牌表时无从判断「零成交是否被停牌覆盖」，必须记 unknown 而非 pass
    assert statuses['quotes_stock.zero_volume_covered'].status == 'unknown'
    _write(root, 'meta/suspension/suspension_daily.parquet', {
        'ts_code': ['000009.SZ'], 'trade_date': [D2], 'is_suspended': [True],
    })
    uncovered = _by_key(root)['quotes_stock.zero_volume_covered']
    assert (uncovered.status, uncovered.observed) == ('fail', 1)


def test_zero_volume_covered_by_suspension_passes(tmp_path: Path) -> None:
    root = tmp_path / 'store'
    _quotes(root, {
        'date': [D1], 'ts_code': ['000001.SZ'], 'open': [10.0], 'high': [10.0],
        'low': [10.0], 'close': [10.0], 'volume': [0.0],
        'qfq_factor': [1.0], 'hfq_factor': [1.0],
    })
    _write(root, 'meta/suspension/suspension_daily.parquet', {
        'ts_code': ['000001.SZ'], 'trade_date': [D1], 'is_suspended': [True],
    })
    item = _by_key(root)['quotes_stock.zero_volume_covered']
    assert (item.status, item.observed) == ('pass', 0)


def test_dividend_violations_fail(tmp_path: Path) -> None:
    root = tmp_path / 'store'
    _write(root, 'factors/stock_dividend.parquet', {
        'ts_code': ['A', 'B', 'C', 'C'],
        'dividend_year': ['2026', '2026', '2026', '2026'],
        'progress': ['实施', '实施', '实施', '实施'],
        'cash_div': [0.5, 0.3, 0.2, 0.2],
        'share_div': [0.0, 0.0, 0.0, 0.0],
        'ex_date': [None, '2026-06-01', '2026-05-01', '2026-05-01'],
        'pay_date': [None, '2026-05-20', '2026-07-01', '2026-07-01'],
    })
    statuses = _by_key(root)
    assert statuses['stock_dividend.implemented_has_ex'].observed == 1
    assert statuses['stock_dividend.implemented_has_ex'].status == 'fail'
    assert statuses['stock_dividend.pay_after_ex'].observed == 1
    assert statuses['stock_dividend.no_exact_dup'].observed == 1


def test_dividend_terminal_states_excluded_from_ex_assertion(tmp_path: Path) -> None:
    """结构性无 ex_date 的状态必须排除；'未实施（终态）' 曾被 '实施' 子串误判。"""
    root = tmp_path / 'store'
    _write(root, 'factors/stock_dividend.parquet', {
        'ts_code': ['A', 'B', 'C', 'D', 'E'],
        'dividend_year': ['2013', '2014', '2026', '2026', '2019'],
        'progress': ['未实施（终态）', '股东大会否决（终态）', '取消分配',
                     '股东大会决议通过', None],
        'cash_div': [0.1, 0.2, 0.3, 0.4, 0.5],
        'share_div': [0.0, 0.0, 0.0, 0.0, 0.0],
        'ex_date': [None, None, None, None, None],
        'pay_date': [None, None, None, None, None],
    })
    statuses = _by_key(root)
    assert statuses['stock_dividend.implemented_has_ex'].observed == 0
    assert statuses['stock_dividend.implemented_has_ex'].status == 'pass'
    # 2019 的未标注存量行放行，2020 起的新行必须带 progress/ex_date
    assert statuses['stock_dividend.unlabeled_has_ex_recent'].observed == 0


def test_dividend_unlabeled_recent_row_fails(tmp_path: Path) -> None:
    root = tmp_path / 'store'
    _write(root, 'factors/stock_dividend.parquet', {
        'ts_code': ['A'], 'dividend_year': ['2026'], 'progress': [None],
        'cash_div': [0.5], 'share_div': [0.0], 'ex_date': [None],
        'pay_date': [None],
    })
    statuses = _by_key(root)
    assert statuses['stock_dividend.unlabeled_has_ex_recent'].observed == 1
    assert statuses['stock_dividend.unlabeled_has_ex_recent'].status == 'fail'


def test_dividend_dup_key_excludes_cross_year_rows(tmp_path: Path) -> None:
    """ex_date 为空时，同金额不同年度是不同事件，不得判为完全重复。"""
    root = tmp_path / 'store'
    _write(root, 'factors/stock_dividend.parquet', {
        'ts_code': ['A', 'A'], 'dividend_year': ['2012', '2013'],
        'progress': ['股东大会否决（终态）', '股东大会否决（终态）'],
        'cash_div': [0.1, 0.1], 'share_div': [0.0, 0.0],
        'ex_date': [None, None], 'pay_date': [None, None],
    })
    statuses = _by_key(root)
    assert statuses['stock_dividend.no_exact_dup'].observed == 0


def test_industry_pit_overlap_on_equal_boundary_fails(tmp_path: Path) -> None:
    """out_date 含末日：等于下一段 in_date 即同日双覆盖。"""
    root = tmp_path / 'store'
    _write(root, 'meta/industry_pit/industry_pit_sw.parquet', {
        'ts_code': ['000001.SZ', '000001.SZ'],
        'in_date': [dt.date(2020, 1, 1), dt.date(2020, 6, 1)],
        'out_date': [dt.date(2020, 6, 1), None],
    })
    statuses = _by_key(root)
    assert statuses['industry_pit_sw.intervals_disjoint'].observed == 1
    assert statuses['industry_pit_sw.intervals_disjoint'].status == 'fail'


def test_industry_pit_overlap_and_shrink_fail(tmp_path: Path) -> None:
    root = tmp_path / 'store'
    _write(root, 'meta/industry_pit/industry_pit_sw.parquet', {
        'ts_code': ['000001.SZ', '000001.SZ'],
        'in_date': [dt.date(2020, 1, 1), dt.date(2020, 6, 1)],
        'out_date': [dt.date(2021, 1, 1), None],
    })
    statuses = _by_key(root)
    assert statuses['industry_pit_sw.intervals_disjoint'].observed == 1
    assert statuses['industry_pit_sw.intervals_disjoint'].status == 'fail'

    baseline = tmp_path / 'baseline.json'
    baseline.write_text(json.dumps(
        {'industry_pit_sw.coverage_not_shrink': 2}), encoding='utf-8')
    shrink = _by_key(root, baseline)['industry_pit_sw.coverage_not_shrink']
    assert (shrink.status, shrink.observed) == ('fail', 1)


def test_financials_violations_fail(tmp_path: Path) -> None:
    root = tmp_path / 'store'
    _write(root, 'meta/financials/income.parquet', {
        'ts_code': ['A', 'B', 'B', 'C'],
        'end_date': [dt.date(2026, 9, 30), dt.date(2026, 9, 30),
                     dt.date(2026, 9, 30), dt.date(2026, 8, 31)],
        'ann_date': [dt.date(2026, 9, 1), dt.date(2026, 10, 1),
                     dt.date(2026, 10, 1), dt.date(2099, 1, 1)],
    })
    statuses = _by_key(root)
    assert statuses['financials_income.ann_before_period'].observed == 1
    assert statuses['financials_income.dup_key'].observed == 1
    assert statuses['financials_income.period_bad'].observed == 1
    assert statuses['financials_income.ann_future'].observed == 1

    _write(root, 'meta/financials/balance.parquet', {
        'ts_code': ['A'], 'end_date': [dt.date(2026, 9, 30)],
        'ann_date': pl.Series([None], dtype=pl.Date),
    })
    assert _by_key(root)['financials_balance.ann_null'].status == 'fail'


def test_margin_violations_fail(tmp_path: Path) -> None:
    root = tmp_path / 'store'
    _write(root, 'meta/margin_detail/margin_detail_202612.parquet', {
        'trade_date': [D1, D1, D2], 'ts_code': ['A', 'A', 'B'],
        'rzye': [-1.0, 1.0, 2.0], 'rzmre': [1.0, 1.0, 1.0],
        'rzche': [1.0, 1.0, 1.0], 'rqye': [1.0, 1.0, 1.0],
        'rzrqye': [1.0, 1.0, 1.0], 'rqyl': [1.0, 1.0, 1.0],
    })
    _write(root, 'quotes/index/sh/000001.SH.parquet', {
        'date': [D1], 'ts_code': ['000001.SH'], 'open': [1.0], 'high': [1.0],
        'low': [1.0], 'close': [1.0], 'volume': [1.0],
    })
    statuses = _by_key(root)
    assert statuses['margin_detail.amount_non_negative'].observed == 1
    assert statuses['margin_detail.key_unique'].observed == 1
    assert statuses['margin_detail.dates_on_calendar'].observed == 1


def test_suspension_and_calendar_violations_fail(tmp_path: Path) -> None:
    root = tmp_path / 'store'
    _quotes(root, {
        'date': [D1], 'ts_code': ['000001.SZ'], 'open': [10.0], 'high': [10.0],
        'low': [10.0], 'close': [10.0], 'volume': [100.0],
        'qfq_factor': [1.0], 'hfq_factor': [1.0],
    })
    _write(root, 'meta/suspension/suspension_daily.parquet', {
        'ts_code': ['000001.SZ', '000001.SZ', '000003.SZ'],
        'trade_date': [D1, D1, D2],
        'is_suspended': [True, True, False],
    })
    _write(root, 'meta/trading_calendar/official_future.parquet', {
        'trade_date': [dt.date(2026, 12, 19), dt.date(2026, 12, 19)],
    })
    statuses = _by_key(root)
    assert statuses['suspension_daily.only_suspended'].observed == 1
    assert statuses['suspension_daily.no_positive_volume'].observed == 2
    assert statuses['suspension_daily.key_unique'].observed == 1
    assert statuses['trading_calendar.no_weekend'].observed == 2
    assert statuses['trading_calendar.key_unique'].observed == 1


def test_adj_factor_missing_coverage_fails(tmp_path: Path) -> None:
    root = tmp_path / 'store'
    _quotes(root, {
        'date': [D1], 'ts_code': ['000001.SZ'], 'open': [10.0], 'high': [10.0],
        'low': [10.0], 'close': [10.0], 'volume': [100.0],
        'qfq_factor': [1.0], 'hfq_factor': [1.0],
    })
    _write(root, 'factors/stock_adj_factor.parquet', {
        'ts_code': ['999999.SZ'], 'trade_date': [D1],
        'qfq_factor': [0.0], 'hfq_factor': [1.0],
    })
    statuses = _by_key(root)
    assert statuses['stock_adj_factor.covers_quotes'].observed == 1
    assert statuses['stock_adj_factor.covers_quotes'].status == 'fail'
    assert statuses['stock_adj_factor.factor_positive'].observed == 1


def test_margin_rzche_negative_in_allowlist_passes(tmp_path: Path) -> None:
    """源端原值为负的 rzche：清单内放行，清单外照旧 fail（不放宽整体断言）。"""
    root = tmp_path / 'store'
    _write(root, 'meta/margin_detail/margin_detail_202612.parquet', {
        'trade_date': [D1, D1], 'ts_code': ['A', 'B'],
        'rzye': [1.0, 1.0], 'rzmre': [1.0, 1.0], 'rzche': [-1.0, -5.0],
        'rqye': [1.0, 1.0], 'rzrqye': [1.0, 1.0], 'rqyl': [1.0, 1.0],
    })
    _write(root, 'quotes/index/sh/000001.SH.parquet', {
        'date': [D1], 'ts_code': ['000001.SH'], 'open': [1.0], 'high': [1.0],
        'low': [1.0], 'close': [1.0], 'volume': [1.0],
    })
    allow = tmp_path / 'allow.json'
    allow.write_text(json.dumps({'rows': [
        {'trade_date': str(D1), 'ts_code': 'A', 'rzche': -1.0},
        {'trade_date': str(D1), 'ts_code': 'B', 'rzche': -5.0},
    ]}), encoding='utf-8')
    statuses = {item.key: item for item in evaluate(
        root, None, margin_allowlist=allow)}
    assert statuses['margin_detail.amount_non_negative'].observed == 0
    assert statuses['margin_detail.amount_non_negative'].status == 'pass'
    assert statuses['margin_detail.rzche_allowlist_not_drift'].status == 'pass'


def test_margin_rzche_negative_outside_allowlist_fails(tmp_path: Path) -> None:
    root = tmp_path / 'store'
    _write(root, 'meta/margin_detail/margin_detail_202612.parquet', {
        'trade_date': [D1], 'ts_code': ['A'], 'rzye': [1.0], 'rzmre': [1.0],
        'rzche': [-3.0], 'rqye': [1.0], 'rzrqye': [1.0], 'rqyl': [1.0],
    })
    allow = tmp_path / 'allow.json'
    allow.write_text(json.dumps({'rows': [
        {'trade_date': '2020-01-02', 'ts_code': 'Z', 'rzche': -1.0},
    ]}), encoding='utf-8')
    statuses = {item.key: item for item in evaluate(
        root, None, margin_allowlist=allow)}
    assert statuses['margin_detail.amount_non_negative'].observed == 1
    assert statuses['margin_detail.amount_non_negative'].status == 'fail'
    # 清单一行都没命中 → unknown，不得静默判 pass
    drift = statuses['margin_detail.rzche_allowlist_not_drift']
    assert (drift.status, drift.observed) == ('unknown', -1)


def test_margin_allowlist_drift_fails(tmp_path: Path) -> None:
    """清单内行已改为非负说明清单腐化，必须 fail 提醒重核。"""
    root = tmp_path / 'store'
    _write(root, 'meta/margin_detail/margin_detail_202612.parquet', {
        'trade_date': [D1], 'ts_code': ['A'], 'rzye': [1.0], 'rzmre': [1.0],
        'rzche': [2.0], 'rqye': [1.0], 'rzrqye': [1.0], 'rqyl': [1.0],
    })
    allow = tmp_path / 'allow.json'
    allow.write_text(json.dumps({'rows': [
        {'trade_date': str(D1), 'ts_code': 'A', 'rzche': -1.0},
    ]}), encoding='utf-8')
    statuses = {item.key: item for item in evaluate(
        root, None, margin_allowlist=allow)}
    drift = statuses['margin_detail.rzche_allowlist_not_drift']
    assert (drift.status, drift.observed) == ('fail', 1)


def test_zero_volume_allowlist_only_covers_pre_1992(tmp_path: Path) -> None:
    """逐行登记的早期例外只在 1992-10-04 前生效，晚于该日的条目不得放行。"""
    root = tmp_path / 'store'
    _quotes(root, {
        'date': [dt.date(1991, 9, 30), D1], 'ts_code': ['000001.SZ'] * 2,
        'open': [14.55, 10.0], 'high': [14.65, 11.0], 'low': [14.5, 9.0],
        'close': [14.6, 10.5], 'volume': [0.0, 0.0],
        'qfq_factor': [1.0, 1.0], 'hfq_factor': [1.0, 1.0],
    })
    _write(root, 'meta/suspension/suspension_daily.parquet', {
        'ts_code': ['000009.SZ'], 'trade_date': [D1], 'is_suspended': [True],
    })
    allow = tmp_path / 'allow.json'
    allow.write_text(json.dumps({'rows': [
        {'ts_code': '000001.SZ', 'date': '1991-09-30'},
        {'ts_code': '000001.SZ', 'date': str(D1)},
    ]}, ensure_ascii=False), encoding='utf-8')
    statuses = {item.key: item for item in evaluate(
        root, None, margin_allowlist=None, zero_volume_allowlist=allow)}
    assert statuses['quotes_stock.zero_volume_covered'].observed == 1
    assert statuses['quotes_stock.zero_volume_allowlist_not_drift'].status == 'pass'


def test_zero_volume_allowlist_drift_fails(tmp_path: Path) -> None:
    """清单行若已非零成交（数据被修复或清单腐化）必须 fail，不得静默沿用。"""
    root = tmp_path / 'store'
    _quotes(root, {
        'date': [dt.date(1991, 9, 30)], 'ts_code': ['000001.SZ'],
        'open': [14.55], 'high': [14.65], 'low': [14.5], 'close': [14.6],
        'volume': [100.0], 'qfq_factor': [1.0], 'hfq_factor': [1.0],
    })
    _write(root, 'meta/suspension/suspension_daily.parquet', {
        'ts_code': ['000009.SZ'], 'trade_date': [D1], 'is_suspended': [True],
    })
    allow = tmp_path / 'allow.json'
    allow.write_text(json.dumps({'rows': [
        {'ts_code': '000001.SZ', 'date': '1991-09-30'},
    ]}, ensure_ascii=False), encoding='utf-8')
    statuses = {item.key: item for item in evaluate(
        root, None, margin_allowlist=None, zero_volume_allowlist=allow)}
    drift = statuses['quotes_stock.zero_volume_allowlist_not_drift']
    assert (drift.status, drift.observed) == ('fail', 1)


def test_daily_update_wires_step() -> None:
    import tools.daily_update as du

    critical = {key: flag for key, _, flag in du.STEP_PLAN}
    assert critical['table_invariants'] is True
    assert callable(du._run_table_invariants)
    keys = [key for key, _, _ in du.STEP_PLAN]
    assert keys.index('table_invariants') > keys.index('dataset_health')


def _qfq_quotes(root: Path, rows: dict) -> None:
    _quotes(root, {
        'open': [10.0] * len(rows['date']), 'high': [11.0] * len(rows['date']),
        'low': [9.0] * len(rows['date']), 'close': [10.0] * len(rows['date']),
        'volume': [100.0] * len(rows['date']), 'hfq_factor': [1.0] * len(rows['date']),
        'ts_code': ['000001.SZ'] * len(rows['date']), **rows,
    })


def _dividend(root: Path, codes: list[str], ex_dates: list[str | None]) -> None:
    _write(root, 'factors/stock_dividend.parquet', {
        'ts_code': codes, 'dividend_year': ['2026'] * len(codes),
        'progress': ['实施'] * len(codes), 'cash_div': [0.1] * len(codes),
        'share_div': [0.0] * len(codes), 'ex_date': ex_dates,
        'pay_date': [None] * len(codes),
    })


def test_qfq_dev_explained_by_later_ex_date_passes(tmp_path: Path) -> None:
    root = tmp_path / 'store'
    _qfq_quotes(root, {'date': [D2, D1], 'qfq_factor': [0.9, 0.8]})
    _dividend(root, ['000001.SZ'], ['2026-12-20'])
    item = _by_key(root)['quotes_stock.qfq_dev_explained']
    assert (item.status, item.observed) == ('pass', 0)


def test_qfq_dev_after_last_ex_date_fails(tmp_path: Path) -> None:
    root = tmp_path / 'store'
    _qfq_quotes(root, {'date': [D1], 'qfq_factor': [0.9]})
    _dividend(root, ['000001.SZ'], ['2026-12-01'])
    item = _by_key(root)['quotes_stock.qfq_dev_explained']
    assert (item.status, item.observed) == ('fail', 1)


def test_qfq_dev_ex_date_day_explained_next_day_fails(tmp_path: Path) -> None:
    """差一天边界：除权日当天因子尚未跳变仍可解释，T+1 起无后续记录即 fail。"""
    root = tmp_path / 'store'
    _qfq_quotes(root, {'date': [dt.date(2026, 6, 1)], 'qfq_factor': [0.9]})
    _dividend(root, ['000001.SZ'], ['2026-06-01'])
    assert _by_key(root)['quotes_stock.qfq_dev_explained'].status == 'pass'
    _qfq_quotes(root, {'date': [dt.date(2026, 6, 2)], 'qfq_factor': [0.9]})
    item = _by_key(root)['quotes_stock.qfq_dev_explained']
    assert (item.status, item.observed) == ('fail', 1)


def test_qfq_dev_zero_dividend_coverage_is_unknown(tmp_path: Path) -> None:
    root = tmp_path / 'store'
    _qfq_quotes(root, {'date': [D1], 'qfq_factor': [0.9]})
    _dividend(root, ['600000.SH'], ['2026-12-01'])
    item = _by_key(root)['quotes_stock.qfq_dev_explained']
    assert (item.status, item.observed) == ('unknown', -1)
    assert '零分红覆盖 1 行 / 1 只' in item.detail


def test_qfq_dev_zero_or_missing_factor_not_counted(tmp_path: Path) -> None:
    """qfq_factor 为 0 或空由复权因子类不变量负责，不重复计入本条。"""
    root = tmp_path / 'store'
    _qfq_quotes(root, {'date': [D2, D1], 'qfq_factor': [0.0, None]})
    _dividend(root, ['000001.SZ'], ['2026-12-01'])
    item = _by_key(root)['quotes_stock.qfq_dev_explained']
    assert (item.status, item.observed) == ('pass', 0)
