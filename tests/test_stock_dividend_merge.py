"""分红事件表合并与冲突仲裁单元测试。

覆盖 ``tools/collect_stock_dividend.py`` 方案 A 的三条规则：
1. ``(ts_code, ex_date)`` 已有存量事件时，源端同日的未配对行不再补录，只记冲突；
2. 同日同键的源端重复披露按 (每股现金, 每股送转) 去重；
3. 采纳源端金额前用交易所除权参考价复核，反推现金与源端不符则保留本地值。
"""

import sys
from datetime import date
from pathlib import Path

import polars as pl
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / 'tools'))

import collect_stock_dividend as csd  # noqa: E402
from collect_stock_dividend import (  # noqa: E402
    FINAL_SCHEMA,
    merge_frames,
    reconcile_conflicts,
)

from src.data.quality.dividend_superseded import (  # noqa: E402
    apply_superseded,
    scan_superseded,
)
from src.data.quality.self_consistency import run_rules  # noqa: E402


def _row(code: str, ex: date, cash: float, share: float, **overrides: object) -> dict:
    row = dict.fromkeys(FINAL_SCHEMA)
    row.update({
        'ts_code': code,
        'symbol': code.split('.')[0],
        'name': code,
        'dividend_year': str(ex.year),
        'report_date': ex.isoformat(),
        'record_date': ex,
        'ex_date': ex,
        'cash_div': cash,
        'share_div': share,
        'rights_issue_ratio': 0.0,
        'source': 'test',
        'report_period': date(ex.year - 1, 12, 31),
        'progress': '实施',
    })
    row.update(overrides)
    return row


def _frame(rows: list[dict]) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame(schema=FINAL_SCHEMA)
    return pl.DataFrame(rows).select(
        [pl.col(name).cast(dtype, strict=False) for name, dtype in FINAL_SCHEMA.items()])


def _plan_row(code: str, report: date, cash: float, share: float,
              progress: str = '取消分配', *, source: str = 'em_fhps_bulk',
              plan: date | None = None) -> dict:
    """已公告未除权（ex_date 为空）的取消/否决行。"""
    row = dict.fromkeys(FINAL_SCHEMA)
    row.update({
        'ts_code': code,
        'symbol': code.split('.')[0],
        'name': code,
        'dividend_year': str(report.year),
        'cash_div': cash,
        'share_div': share,
        'rights_issue_ratio': 0.0,
        'source': source,
        'report_period': report,
        'plan_notice_date': plan or report,
        'progress': progress,
    })
    return row


def test_same_day_relanded_report_period_not_appended():
    """源端同日两行不同报告期 + 存量一行：不新增行，重复披露进 conflict。"""
    ex = date(2025, 5, 29)
    existing = _frame([_row('300760.SZ', ex, 1.41, 0.0, report_period=date(2024, 12, 31))])
    new = _frame([
        _row('300760.SZ', ex, 1.41, 0.0, report_period=date(2025, 3, 31)),
        _row('300760.SZ', ex, 0.56, 0.0, report_period=date(2024, 12, 31)),
    ])
    final, stats, conflicts = merge_frames(existing, new)
    assert final.height == 1
    assert stats['appended_same_day'] == 0
    assert len(conflicts) == 1
    assert conflicts[0]['src_cash'] == pytest.approx(0.56)
    assert conflicts[0]['local_cash'] == pytest.approx(1.41)


def test_quote_mismatch_keeps_local(tmp_path, monkeypatch):
    """源端金额与交易所参考价不符：记 unresolved，保留本地值。"""
    code = '600000.SH'
    ex = date(2024, 5, 21)
    cache_dir = tmp_path / 'cache'
    (cache_dir / 'cninfo').mkdir(parents=True)
    pl.DataFrame({
        'ex_date': [ex],
        'cash_div': [0.20],
        'share_div': [0.0],
        'pay_date': ['2024-05-25'],
        'notice_date': [date(2024, 5, 10)],
    }).write_parquet(cache_dir / 'cninfo' / '600000.parquet')

    quote_dir = tmp_path / 'quotes' / 'sh'
    quote_dir.mkdir(parents=True)
    # 除权日参考价 = 上一交易日收盘 * 0.97 → 反推现金 0.30，与源端 0.20 不符
    pl.DataFrame({
        'date': [date(2024, 5, 20), ex],
        'close': [10.0, 9.7],
        'pre_close': [9.8, 9.7],
        'qfq_factor': [1.0, 1.0 / 0.97],
    }).write_parquet(quote_dir / f'{code}.parquet')
    monkeypatch.setattr(csd, '_QUOTE_ROOT', tmp_path / 'quotes')

    frame = _frame([_row(code, ex, 0.30, 0.0)])
    conflicts = [{'ts_code': code, 'ex_date': ex, 'local_cash': 0.30,
                  'local_share': 0.0, 'src_cash': 0.20, 'src_share': 0.0,
                  'local_rights': 0.0, 'src_rights': 0.0}]
    out, stats = reconcile_conflicts(frame, conflicts, cache_dir)
    assert stats['quote_checked'] == 1
    assert stats['quote_mismatch'] == 1
    assert stats['corrected_to_source'] == 0
    assert out['cash_div'].to_list() == [pytest.approx(0.30)]
    assert stats['unresolved_rows'][0]['quote_cash'] == pytest.approx(0.30)


def test_same_day_cash_and_share_both_appended():
    """同日现金 + 送转两条不同类型：判重不吞掉，两条都正常入库。"""
    ex = date(2024, 7, 15)
    new = _frame([
        _row('000002.SZ', ex, 0.5, 0.0, report_period=date(2023, 12, 31)),
        _row('000002.SZ', ex, 0.0, 0.1, report_period=date(2023, 12, 31)),
    ])
    final, stats, _ = merge_frames(_frame([]), new)
    assert final.height == 2
    assert stats['duplicate_source_rows'] == 0
    assert stats['appended_same_day'] == 2


def test_duplicate_source_rows_deduped():
    """同日同键金额完全相同的重复披露：只保留一行并计数。"""
    ex = date(2024, 5, 21)
    new = _frame([
        _row('600000.SH', ex, 0.3, 0.0, report_period=date(2023, 12, 31)),
        _row('600000.SH', ex, 0.3, 0.0, report_period=date(2024, 3, 31)),
    ])
    final, stats, _ = merge_frames(_frame([]), new)
    assert final.height == 1
    assert stats['duplicate_source_rows'] == 1


def test_plan_placeholder_claimed_within_quote_cash_tol():
    """两阶段披露每股现金差 ≤ QUOTE_CASH_TOL(1e-3) 时占位行应被认领而非双行。

    601800.SH 2026-09-30 实例：决议 0.08976 → 实施 0.09016（差 4e-4），
    旧认领容差 AMOUNT_TOL(1e-4) 匹配失败，实施行当新事件追加，占位行残留
    成「实施行已存在」的冗余空 ex_date 占位（快照守卫测试实测命中）。
    """
    report = date(2026, 9, 30)
    ex = date(2026, 12, 25)
    existing = _frame([_plan_row('601800.SH', report, 0.08976, 0.0,
                                 progress='董事会决议通过')])
    new = _frame([_row('601800.SH', ex, 0.09016, 0.0)])
    final, stats, conflicts = merge_frames(existing, new)
    assert final.height == 1
    assert stats['claimed_placeholder'] == 1
    assert stats['appended_same_day'] == 0
    assert conflicts == []
    row = final.row(0, named=True)
    assert row['ex_date'] == ex
    assert row['progress'] == '实施'


def test_plan_placeholder_not_claimed_across_quote_cash_tol():
    """金额差超 1e-3 属不同事件：占位行保留，实施行追加（不误并真不同方案）。"""
    report = date(2026, 9, 30)
    ex = date(2026, 12, 25)
    existing = _frame([_plan_row('601800.SH', report, 0.08976, 0.0,
                                 progress='董事会决议通过')])
    new = _frame([_row('601800.SH', ex, 0.0950, 0.0)])
    final, stats, _ = merge_frames(existing, new)
    assert final.height == 2
    assert stats['claimed_placeholder'] == 0
    assert stats['appended_same_day'] == 1


def _cninfo(cache_dir: Path, code: str, rows: list[tuple[date, float, float]]) -> None:
    (cache_dir / 'cninfo').mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        'ex_date': [r[0] for r in rows],
        'cash_div': [r[1] for r in rows],
        'share_div': [r[2] for r in rows],
        'pay_date': [str(r[0]) for r in rows],
        'notice_date': [r[0] for r in rows],
    }).write_parquet(cache_dir / 'cninfo' / f'{code.split(".")[0]}.parquet')


def test_special_dividend_total_keeps_announced_local(tmp_path, monkeypatch):
    """巨潮同日 0.46 + 特别股息 2.51：合计 2.97 与本地公告口径一致，不降级。"""
    code = '601088.SH'
    ex = date(2017, 7, 10)
    cache_dir = tmp_path / 'cache'
    _cninfo(cache_dir, code, [(ex, 0.46, 0.0), (ex, 2.51, 0.0)])
    monkeypatch.setattr(csd, '_QUOTE_ROOT', tmp_path / 'quotes')

    frame = _frame([_row(code, ex, 2.97, 0.0, source='cash=交易所公告:test.pdf')])
    conflicts = [{'ts_code': code, 'ex_date': ex, 'local_cash': 2.97,
                  'local_share': 0.0, 'src_cash': 0.46, 'src_share': 0.0,
                  'local_rights': 0.0, 'src_rights': 0.0,
                  'local_source': 'cash=交易所公告:test.pdf'}]
    out, stats = reconcile_conflicts(frame, conflicts, cache_dir)
    assert stats['kept_local'] == 1
    assert stats['special_cash_merged'] == 1
    assert stats['corrected_to_source'] == 0
    assert out['cash_div'].to_list() == [pytest.approx(2.97)]


def test_special_dividend_total_fills_partial_local(tmp_path, monkeypatch):
    """本地只记了年度股息 0.46：按巨潮同日合计 2.97 补齐。"""
    code = '601088.SH'
    ex = date(2017, 7, 10)
    cache_dir = tmp_path / 'cache'
    _cninfo(cache_dir, code, [(ex, 0.46, 0.0), (ex, 2.51, 0.0)])
    monkeypatch.setattr(csd, '_QUOTE_ROOT', tmp_path / 'quotes')

    frame = _frame([_row(code, ex, 0.46, 0.0)])
    conflicts = [{'ts_code': code, 'ex_date': ex, 'local_cash': 0.46,
                  'local_share': 0.0, 'src_cash': 0.46, 'src_share': 0.0,
                  'local_rights': 0.0, 'src_rights': 0.0, 'local_source': 'em_fhps_bulk'}]
    out, stats = reconcile_conflicts(frame, conflicts, cache_dir)
    assert stats['special_cash_merged'] == 1
    assert stats['corrected_to_source'] == 1
    assert out['cash_div'].to_list() == [pytest.approx(2.97)]


def test_announced_row_merged_with_special_dividend(tmp_path, monkeypatch):
    """公告行只记常规股息 0.46：巨潮同日 0.46 + 2.51 合计 2.97 应补齐。"""
    code = '601088.SH'
    ex = date(2017, 7, 10)
    cache_dir = tmp_path / 'cache'
    _cninfo(cache_dir, code, [(ex, 0.46, 0.0), (ex, 2.51, 0.0)])
    monkeypatch.setattr(csd, '_QUOTE_ROOT', tmp_path / 'quotes')

    frame = _frame([_row(code, ex, 0.46, 0.0, source='cash=交易所公告:test.pdf')])
    conflicts = [{'ts_code': code, 'ex_date': ex, 'local_cash': 0.46,
                  'local_share': 0.0, 'src_cash': 0.46, 'src_share': 0.0,
                  'local_rights': 0.0, 'src_rights': 0.0,
                  'local_source': 'cash=交易所公告:test.pdf'}]
    out, stats = reconcile_conflicts(frame, conflicts, cache_dir)
    assert stats['special_cash_merged'] == 1
    assert stats['corrected_to_source'] == 1
    assert out['cash_div'].to_list() == [pytest.approx(2.97)]


def test_announced_row_not_downgraded_by_cninfo_single_row(tmp_path, monkeypatch):
    """公告修正行遇到巨潮单行低值：保留公告口径，不覆盖。"""
    code = '600600.SH'
    ex = date(2024, 7, 16)
    cache_dir = tmp_path / 'cache'
    _cninfo(cache_dir, code, [(ex, 1.30, 0.0)])
    monkeypatch.setattr(csd, '_QUOTE_ROOT', tmp_path / 'quotes')

    frame = _frame([_row(code, ex, 1.80, 0.0, source='cash=交易所公告:test.pdf')])
    conflicts = [{'ts_code': code, 'ex_date': ex, 'local_cash': 1.80,
                  'local_share': 0.0, 'src_cash': 1.30, 'src_share': 0.0,
                  'local_rights': 0.0, 'src_rights': 0.0,
                  'local_source': 'cash=交易所公告:test.pdf'}]
    out, stats = reconcile_conflicts(frame, conflicts, cache_dir)
    assert stats['kept_announcement'] == 1
    assert out['cash_div'].to_list() == [pytest.approx(1.80)]


def test_extra_columns_preserved_through_merge():
    """存量里的非 FINAL_SCHEMA 列（*_fix / no_ex_rights 等）必须原样带出。

    2026-11-10 事故：采集脚本只按 FINAL_SCHEMA 重建表，一次采集把
    cash_div_fix / share_div_fix / no_ex_rights 与 11 个派生列全部丢掉，
    因子计算因缺列走 fill_null 兜底，静默退回未修正值。
    """
    ex = date(2024, 6, 20)
    existing = _frame([_row('601258.SH', ex, 0.0, 0.56416)]).with_columns(
        pl.lit(0.04).alias('cash_div_fix'),
        pl.lit(0.0).alias('share_div_fix'),
        pl.lit(False).alias('no_ex_rights'),
        pl.lit('orig').alias('share_div_source'),
        pl.lit(1.23).alias('total_div_est_all'),
        pl.lit(ex, dtype=pl.Date).alias('est_effective_date'))
    new = _frame([_row('600000.SH', date(2024, 7, 1), 0.3, 0.0,
                       report_period=date(2023, 12, 31))])
    final, _, _ = merge_frames(existing, new)

    for col in ('cash_div_fix', 'share_div_fix', 'no_ex_rights',
                'share_div_source', 'total_div_est_all', 'est_effective_date'):
        assert col in final.columns, col
    kept = final.filter(pl.col('ts_code') == '601258.SH')
    assert kept['cash_div_fix'].to_list() == [pytest.approx(0.04)]
    assert kept['share_div_source'].to_list() == ['orig']
    assert kept['total_div_est_all'].to_list() == [pytest.approx(1.23)]
    appended = final.filter(pl.col('ts_code') == '600000.SH')
    assert appended['cash_div_fix'].to_list() == [None]



# ----------------------------------------------------------------------
# 「已被替代」终态标注：合并/重写后的自动保真
# ----------------------------------------------------------------------
def test_merge_keeps_superseded_annotation_when_source_resets_progress():
    """源端回填 progress 不得冲掉 source 里已固化的「已被替代」标注。"""
    existing = _frame([
        _plan_row('000048.SZ', date(2018, 12, 31), 0.0, 0.03, '已被替代',
                  source='mysql_remote|superseded_by=2019-08-31@2019-11-08',
                  plan=date(2019, 4, 15)),
        _row('000048.SZ', date(2019, 11, 8), 0.0, 0.03, progress='实施分配',
             report_period=date(2019, 8, 31)),
    ])
    new = _frame([
        _plan_row('000048.SZ', date(2018, 12, 31), 0.0, 0.03, '股东大会否决',
                  plan=date(2019, 4, 15)),
    ])
    final, _, _ = merge_frames(existing, new)
    cancel = final.filter((pl.col('ts_code') == '000048.SZ')
                          & pl.col('ex_date').is_null())
    assert cancel['progress'].to_list() == ['已被替代']
    assert cancel['source'].to_list() == [
        'mysql_remote|superseded_by=2019-08-31@2019-11-08']


def test_merge_auto_marks_new_cancel_row_and_keeps_implemented_row():
    """新增合规取消行按 R3 判据自动标「已被替代」，实施行原样不动。"""
    existing = _frame([
        _plan_row('920075.BJ', date(2018, 12, 31), 0.189, 0.0, '取消分配',
                  plan=date(2019, 1, 10)),
    ])
    new = _frame([
        _row('920075.BJ', date(2019, 11, 20), 0.189, 0.0, progress='实施分配',
             report_period=date(2019, 6, 30)),
    ])
    final, stats, _ = merge_frames(existing, new)
    assert stats['superseded_marked'] == 1
    cancel = final.filter(pl.col('ex_date').is_null())
    assert cancel['progress'].to_list() == ['已被替代']
    assert cancel['cash_div'].to_list() == [pytest.approx(0.189)]
    impl = final.filter(pl.col('ex_date').is_not_null())
    assert impl['progress'].to_list() == ['实施分配']
    assert impl['ex_date'].to_list() == [date(2019, 11, 20)]
    assert impl['cash_div'].to_list() == [pytest.approx(0.189)]


def test_cancel_outside_window_not_marked():
    """920023 形态：取消与实施相隔 376 天 > 366，规则不得误标。"""
    frame = _frame([
        _plan_row('920023.BJ', date(2016, 12, 31), 0.02, 0.0, '取消分配',
                  plan=date(2017, 5, 18)),
        _row('920023.BJ', date(2018, 5, 29), 0.02, 0.0, progress='实施分配',
             report_period=date(2018, 3, 31)),
    ])
    out, stats = apply_superseded(frame)
    assert stats['marked'] == 0
    assert out.filter(pl.col('progress') == '已被替代').height == 0
    assert out.filter(pl.col('progress') == '取消分配').height == 1


def test_apply_superseded_restores_from_source_marker():
    """progress 被重写冲掉后，按 source 里的 superseded_by 凭据补回终态。"""
    frame = _frame([
        _plan_row('920023.BJ', date(2016, 12, 31), 0.02, 0.0, '取消分配',
                  source='mysql_remote|superseded_by=2018-04-16@2018-05-29',
                  plan=date(2017, 5, 18)),
    ])
    out, stats = apply_superseded(frame)
    assert stats['reapplied'] == 1
    assert out['progress'].to_list() == ['已被替代']
    assert out['source'].to_list() == [
        'mysql_remote|superseded_by=2018-04-16@2018-05-29']


def test_rebuilt_table_r3_zero(tmp_path):
    """重建后的表直接过 R3：自动重标后不再命中取消/实施并存。"""
    rows = _frame([
        _plan_row('000958.SZ', date(2020, 12, 31), 0.06, 0.0, '取消分配',
                  plan=date(2021, 4, 27)),
        _row('000958.SZ', date(2021, 11, 15), 0.06, 0.0, progress='实施分配',
             report_period=date(2021, 8, 27)),
    ])
    final, stats, _ = merge_frames(rows, _frame([]))
    assert stats['superseded_marked'] == 1
    assert scan_superseded(final).hits == []
    path = tmp_path / 'factors'
    path.mkdir(parents=True)
    final.write_parquet(path / 'stock_dividend.parquet')
    result = run_rules(tmp_path, date(2026, 12, 11),
                       enabled=['dividend_status_conflict'])[0]
    assert result.hits == 0
