"""A5 越界归因：逐类判据与优先级（tools/a5_limit_reconcile.py）。"""
from __future__ import annotations

from datetime import date

import polars as pl

from tools.a5_limit_reconcile import _original_primary, classify_rows

_SCHEMA = {
    'trade_date': pl.Date, 'ts_code': pl.Utf8, 'board': pl.Utf8,
    'st_status': pl.Utf8, 'listing_days': pl.Int64, 'prev_close': pl.Float64,
    'limit_pct': pl.Float64, 'limit_up_price': pl.Float64,
    'limit_down_price': pl.Float64, 'close': pl.Float64,
    'pre_close': pl.Float64, 'pct_chg': pl.Float64, 'prev_date': pl.Date,
    'actual_name': pl.Utf8,
}


def _ctx(**over) -> dict:
    base = {'div': {}, 'st_switch': set(), 'delist': {}, 'g_codes': set(),
            'names': {}, 'susp': set()}
    base.update(over)
    return base


def _row(**over) -> dict:
    base = {
        'trade_date': date(2015, 3, 23), 'ts_code': '000001.SZ',
        'board': '深市主板', 'st_status': 'non_st', 'listing_days': 1000,
        'prev_close': 10.0, 'limit_pct': 0.10, 'limit_up_price': 11.0,
        'limit_down_price': 9.0, 'close': 11.20, 'pre_close': 10.0,
        'pct_chg': 12.0, 'prev_date': date(2015, 3, 20), 'actual_name': '平安银行',
    }
    base.update(over)
    return base


def _classify(rows: list[dict], ctx: dict | None = None) -> str:
    frame = pl.DataFrame(rows, schema=_SCHEMA)
    out = classify_rows(frame, ctx or _ctx())
    return out['category'][0]


def test_closure_categories_stay_whitelisted():
    """TD-B-01 收口依赖：越界三类必须留在 META 的 whitelist 处置。"""
    from tools.a5_limit_reconcile import META
    for cat in ('g_share_reform', 'resume_long_suspension',
                'prev_close_rounding', 'ex_rights'):
        assert META[cat][1] == 'whitelist', cat


def test_g_share_reform_by_name():
    assert _classify([_row(actual_name='G金牛', pct_chg=-21.5,
                           close=5.84, limit_down_price=6.70)]) == 'g_share_reform'


def test_g_share_reform_by_history_window():
    ctx = _ctx(g_codes={'600028.SH'})
    assert _classify([_row(ts_code='600028.SH', trade_date=date(2006, 10, 10),
                           actual_name='中国石化', pct_chg=-21.0,
                           close=5.36, limit_down_price=6.11)], ctx) == 'g_share_reform'


def test_bse_neeq_before_opening():
    assert _classify([_row(ts_code='833994.BJ', trade_date=date(2017, 4, 7),
                           board='北交所', pct_chg=49.98, close=40.30,
                           limit_up_price=34.93)]) == 'bse_neeq_era'


def test_delist_name_star_non_st():
    assert _classify([_row(actual_name='*欣泰', ts_code='300372.SZ',
                           trade_date=date(2016, 7, 12), st_status='st',
                           pct_chg=-9.97, close=13.10, limit_pct=0.05,
                           limit_up_price=15.28, limit_down_price=13.82,
                           pre_close=14.55)]) == 'delist_consolidation'


def test_prev_close_rounding_half_cent():
    """前收 47.145、收盘 51.87 恰为按分位前收算出的涨停价，差一分。"""
    assert _classify([_row(ts_code='002657.SZ', prev_close=47.145,
                           pre_close=47.145, close=51.87,
                           limit_up_price=51.86, pct_chg=10.022272,
                           prev_date=date(2015, 3, 5))]) == 'prev_close_rounding'


def test_resume_long_suspension():
    assert _classify([_row(prev_date=date(2014, 10, 1), pct_chg=-30.0,
                           close=7.0, limit_down_price=9.0)]) == \
        'resume_long_suspension'


def test_short_suspension_requires_evidence():
    row = _row(prev_date=date(2015, 3, 18), pct_chg=-20.0, close=8.0,
               limit_down_price=9.0)  # gap=5
    assert _classify([row], _ctx()) == 'ex_rights_unrecorded'
    ctx = _ctx(susp={('000001.SZ', date(2015, 3, 19))})
    assert _classify([row], ctx) == 'resume_short_suspension'


def test_ex_rights_recorded():
    ctx = _ctx(div={'600000.SH': {date(2015, 3, 23)}})
    assert _classify([_row(ts_code='600000.SH', pct_chg=-33.9, close=18.3,
                           limit_down_price=24.93)], ctx) == 'ex_rights'


def test_st_band_mismatch():
    assert _classify([_row(st_status='st', limit_pct=0.05, pct_chg=-10.7,
                           close=4.84, limit_up_price=5.69,
                           limit_down_price=5.15)]) == 'st_band_mismatch'


def test_original_primary_priority():
    assert _original_primary('st_label_mismatch|limit_pct_wrong') == \
        'st_label_mismatch'
    assert _original_primary('') == 'unexplained'


def test_classify_empty_frame_keeps_category_column():
    """全量无越界时也必须带 category 列，否则 attribute 取列会抛 ColumnNotFoundError。"""
    out = classify_rows(pl.DataFrame(schema=_SCHEMA), _ctx())
    assert out.height == 0
    assert 'category' in out.columns
    assert out['category'].to_list() == []


def test_run_attribute_empty_scan_returns_zero(tmp_path, monkeypatch):
    """数据全量无越界时归因应正常收口 total=0，而不是抛错退 1。"""
    import tools.a5_limit_reconcile as mod

    monkeypatch.setattr(mod, 'scan_a5_violations',
                        lambda root: (0, 0, pl.DataFrame()))
    summary = mod.run_attribute(tmp_path, tmp_path, _ctx())
    assert summary['total'] == 0
    assert summary['composition'] == {}
    assert (tmp_path / 'attribute.json').exists()
    assert (tmp_path / 'attribute.md').exists()
