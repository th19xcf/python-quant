"""2015–2017 估值空段回退用例。

覆盖两层：
1. 补丁读取/合并的纯逻辑（合成帧）：``bp`` 倒数 → ``pb``、``dp`` → ``dv_ratio``、
   只填空值、2018 起不参与；
2. 四条生产链路确实接上了回退（合成 parquet + monkeypatch）：
   ``style_rotation_local._load_valuation``、``industry_heat_local._valuation_daily``、
   ``strategy_lab.panels.FieldPanels`` 的 ``pb``/``bp``、``backtest`` 的 ``bp_panel``；
3. 真实数据对拍（本地有补丁时才跑）：2015–2017 主表 100% 空、回填后 >90% 有值、
   2018-01-01 起与主表逐值一致。
"""
from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl
import pytest

from src.data.financials import pre2018_backfill as pb

REAL_STORE = Path('data/local_store')
HAS_REAL = (REAL_STORE / 'meta' / 'financials' /
            'valuation_pre2018_patch.parquet').exists()


def _write_patch(root: Path) -> Path:
    """写一份最小补丁：1 条 2016、1 条 2018（应被截掉）、1 条 bp<=0。"""
    fin = root / 'meta' / 'financials'
    fin.mkdir(parents=True, exist_ok=True)
    path = fin / 'valuation_pre2018_patch.parquet'
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000001.SZ', '000002.SZ'],
        'trade_date': [date(2016, 6, 30), date(2018, 6, 29), date(2016, 6, 30)],
        'bp': [0.5, 0.25, -0.1],
        'dp': [1.2, 2.0, 0.0],
    }).write_parquet(path)
    return path


def _write_valuation(root: Path) -> Path:
    fin = root / 'meta' / 'financials'
    fin.mkdir(parents=True, exist_ok=True)
    path = fin / 'valuation_daily.parquet'
    pl.DataFrame({
        'ts_code': ['000001.SZ', '000001.SZ'],
        'trade_date': [date(2016, 6, 30), date(2018, 6, 29)],
        'pe': [10.0, 12.0],
        'pb': [None, 1.5],
        'ps': [2.0, 2.0],
        'dv_ratio': [None, None],
        'total_mv': [1.0, 1.0],
        'circ_mv': [1.0, 1.0],
    }).write_parquet(path)
    return path


# ---------------------------------------------------------------------------
# 1. 补丁读取与合并
# ---------------------------------------------------------------------------

def test_load_patch_converts_bp_and_cuts_2018(tmp_path):
    _write_patch(tmp_path)
    patch = pb.load_pre2018_patch(tmp_path)
    assert patch.height == 2                                    # 2018-06-29 行被截掉
    row = patch.filter(pl.col('ts_code') == '000001.SZ').row(0, named=True)
    assert row['pb'] == pytest.approx(2.0)                      # 1 / 0.5
    assert row['dv_ratio'] == pytest.approx(1.2)                # dp 同量纲直用
    neg = patch.filter(pl.col('ts_code') == '000002.SZ').row(0, named=True)
    assert neg['pb'] is None                                    # bp<=0 不算 pb


def test_load_patch_missing_file_returns_empty(tmp_path):
    patch = pb.load_pre2018_patch(tmp_path)
    assert patch.is_empty()
    assert list(patch.columns) == list(pb.PATCH_SCHEMA)


def test_merge_patch_fills_nulls_only_and_keeps_2018():
    frame = pl.DataFrame({
        'ts_code': ['000001.SZ', '000001.SZ'],
        'trade_date': [date(2016, 6, 30), date(2018, 6, 29)],
        'pb': [None, 1.5],
        'dv_ratio': [None, None],
    })
    patch = pl.DataFrame({
        'ts_code': ['000001.SZ'],
        'trade_date': [date(2016, 6, 30)],
        'pb': [2.0],
        'dv_ratio': [1.2],
        'bp': [0.5],
    })
    out = pb.merge_patch(frame, patch).sort('trade_date')
    assert out['pb'].to_list() == [pytest.approx(2.0), pytest.approx(1.5)]
    assert out['dv_ratio'].to_list() == [pytest.approx(1.2), None]


def test_coverage_gap_counts_empty_segment_only():
    frame = pl.DataFrame({
        'trade_date': [date(2016, 1, 4), date(2019, 1, 2)],
        'pb': [-1.0, None],                       # 段内已有值、段外空值都不该计入
    })
    assert pb.coverage_gap(frame) == {'pb': 0}
    frame = pl.DataFrame({
        'trade_date': [date(2016, 1, 4), date(2019, 1, 2)],
        'pb': [None, None],
    })
    assert pb.coverage_gap(frame) == {'pb': 1}


# ---------------------------------------------------------------------------
# 2. 四条生产链路接上回退（合成数据）
# ---------------------------------------------------------------------------

def test_style_rotation_backfills_2015_2017(tmp_path):
    from src.quant.analysis import style_rotation_local as mod

    _write_valuation(tmp_path)
    _write_patch(tmp_path)
    out = mod._load_valuation(tmp_path).sort('date')
    assert out['pb'].to_list() == [pytest.approx(2.0), pytest.approx(1.5)]


def test_industry_heat_backfills_pb_median(tmp_path):
    from src.quant.analysis import industry_heat_local as mod

    _write_valuation(tmp_path)
    _write_patch(tmp_path)
    pit = pl.DataFrame({
        'ts_code': ['000001.SZ'],
        'industry_code': ['801010'],
        'in_date': [date(2014, 1, 1)],
        'out_date': [None],
    }).with_columns(pl.col('out_date').cast(pl.Date))
    out = mod._valuation_daily(tmp_path, pit).sort('date')
    assert out['pb_med'].to_list() == [pytest.approx(2.0), pytest.approx(1.5)]
    assert out['pe_med'].to_list() == [pytest.approx(10.0), pytest.approx(12.0)]


def test_field_panels_backfills_pb_bp_dv(monkeypatch, tmp_path):
    from src.backtest.runner.compute import Context
    from src.quant.strategy_lab import panels as mod

    val = _write_valuation(tmp_path)
    _write_patch(tmp_path)
    monkeypatch.setattr(mod, 'VALUATION', val)
    monkeypatch.setattr(mod, 'load_pre2018_patch',
                        lambda *a, **k: pb.load_pre2018_patch(tmp_path))
    d16, d18 = date(2016, 6, 30), date(2018, 6, 29)
    ctx = Context(data={}, days=[d16, d18],
                  quoted={d16: {'000001.SZ'}, d18: {'000001.SZ'}}, st_status={})
    panels = mod.FieldPanels(ctx)
    assert panels.values('pb')[d16]['000001.SZ'] == pytest.approx(2.0)
    assert panels.values('pb')[d18]['000001.SZ'] == pytest.approx(1.5)   # 2018 不变
    assert panels.values('bp')[d16]['000001.SZ'] == pytest.approx(0.5)
    assert panels.values('dv_ratio')[d16]['000001.SZ'] == pytest.approx(1.2)


def test_backtest_bp_panel_backfills_2015_2017(monkeypatch, tmp_path):
    from src.backtest.runner import compute as mod

    val = _write_valuation(tmp_path)
    _write_patch(tmp_path)
    monkeypatch.setattr(mod, 'VALUATION', val)
    monkeypatch.setattr(mod, 'load_pre2018_patch',
                        lambda *a, **k: pb.load_pre2018_patch(tmp_path))
    d16, d18 = date(2016, 6, 30), date(2018, 6, 29)
    ctx = mod.Context(data={}, days=[d16, d18],
                      quoted={d16: {'000001.SZ'}, d18: {'000001.SZ'}}, st_status={})
    panel = mod.bp_panel(ctx, {})
    assert panel[d16]['000001.SZ'] == pytest.approx(0.5)
    assert panel[d18]['000001.SZ'] == pytest.approx(1 / 1.5)


# ---------------------------------------------------------------------------
# 3. 真实数据对拍
# ---------------------------------------------------------------------------

@pytest.mark.skipif(not HAS_REAL, reason='本地 2018 年前估值补丁不存在')
def test_real_data_backfill_and_2018_unchanged():
    lo, hi = date(2015, 1, 5), date(2018, 3, 31)
    raw = (pl.scan_parquet(REAL_STORE / 'meta' / 'financials' / 'valuation_daily.parquet')
           .filter((pl.col('trade_date') >= lo) & (pl.col('trade_date') <= hi))
           .select('ts_code', 'trade_date', 'pb').collect())
    seg = raw.filter(pl.col('trade_date') <= date(2017, 12, 29))
    assert seg.height > 0
    assert seg['pb'].is_null().all(), '缺陷已不存在，本用例需重写'

    merged = pb.merge_patch(raw, pb.load_pre2018_patch(REAL_STORE))
    seg_m = merged.filter(pl.col('trade_date') <= date(2017, 12, 29))
    filled = 1.0 - seg_m['pb'].is_null().mean()
    assert filled > 0.9, f'2015–2017 回填后覆盖率仅 {filled:.1%}'

    a = merged.filter(pl.col('trade_date') >= date(2018, 1, 1)).sort(['ts_code', 'trade_date'])
    b = raw.filter(pl.col('trade_date') >= date(2018, 1, 1)).sort(['ts_code', 'trade_date'])
    assert a['ts_code'].to_list() == b['ts_code'].to_list()
    assert a['pb'].to_list() == b['pb'].to_list(), '2018 起 pb 被改动'
