"""涨跌停残差 / 缺除权日检测的单元测试。"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl

from src.data.quality.limit_residual import (
    EXDATE_STATUS_UNUSABLE,
    VIOLATION_BASIS_MISSING,
    VIOLATION_CONFIRMED_MISMATCH,
    VIOLATION_CONFIRMED_MISSING_LOCAL,
    VIOLATION_NULL_PCT_UNLABELED,
    VIOLATION_PRICE_MISSING,
    VIOLATION_SOURCE_MISSING,
    build_unresolved_registry,
    load_registered_exdate_keys,
    load_source_confirmations,
    scan_corporate_action_trace,
    scan_limit_consistency,
    scan_missing_exdate,
)


def _limit_frame(rows: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema={
        'trade_date': pl.Date, 'ts_code': pl.Utf8, 'limit_basis': pl.Utf8,
        'limit_pct': pl.Float64, 'limit_up_price': pl.Float64,
        'limit_down_price': pl.Float64,
    })


def test_scan_limit_consistency_clean() -> None:
    frame = _limit_frame([
        {'trade_date': date(2026, 1, 5), 'ts_code': '600000.SH',
         'limit_basis': 'board', 'limit_pct': 0.10,
         'limit_up_price': 11.0, 'limit_down_price': 9.0},
        {'trade_date': date(2026, 1, 6), 'ts_code': '600001.SH',
         'limit_basis': 'resume_reference_reset', 'limit_pct': None,
         'limit_up_price': None, 'limit_down_price': None},
    ])
    assert scan_limit_consistency(frame).height == 0


def test_scan_limit_consistency_flags_three_classes() -> None:
    frame = pl.DataFrame({
        'trade_date': [date(2026, 1, 5)] * 3,
        'ts_code': ['600000.SH', '600001.SH', '600002.SH'],
        'limit_basis': [None, 'board', 'board'],
        'limit_pct': [0.10, None, 0.10],
        'limit_up_price': [11.0, 11.0, None],
        'limit_down_price': [9.0, 9.0, 9.0],
    })
    reasons = set(scan_limit_consistency(frame)['violation'].to_list())
    assert reasons == {
        VIOLATION_BASIS_MISSING, VIOLATION_NULL_PCT_UNLABELED,
        VIOLATION_PRICE_MISSING,
    }


def test_scan_limit_consistency_ignores_no_limit_bases() -> None:
    # no-limit 口径允许幅度为空、价格为空，不应误报
    frame = pl.DataFrame({
        'trade_date': [date(2026, 1, 5)] * 3,
        'ts_code': ['600000.SH'] * 3,
        'limit_basis': ['new_stock_exempt', 'g_share_unresolved',
                        'new_stock_legacy_no_limit'],
        'limit_pct': [None, None, 0.10],
        'limit_up_price': [None, None, None],
        'limit_down_price': [None, None, None],
    })
    assert scan_limit_consistency(frame).height == 0


def test_scan_limit_consistency_known_listing_day_not_reported() -> None:
    # 已定性的上市首日（本地无前收）在默认名单内，不报 price_missing
    frame = _limit_frame([{
        'trade_date': date(2019, 1, 8), 'ts_code': '601975.SH',
        'limit_basis': 'st', 'limit_pct': 0.05,
        'limit_up_price': None, 'limit_down_price': None,
    }])
    assert scan_limit_consistency(frame).height == 0


def test_scan_limit_consistency_unknown_price_missing_reported() -> None:
    # 名单之外的缺价格行必须报警（同一 basis / 幅度口径）
    frame = _limit_frame([{
        'trade_date': date(2026, 1, 5), 'ts_code': '601975.SH',
        'limit_basis': 'st', 'limit_pct': 0.05,
        'limit_up_price': None, 'limit_down_price': None,
    }])
    out = scan_limit_consistency(frame)
    assert out.height == 1
    assert out['violation'][0] == VIOLATION_PRICE_MISSING


def test_scan_limit_consistency_known_list_can_be_disabled() -> None:
    # 传空集即关闭豁免：名单内的行也照报，证明豁免来自名单比对而非口径放行
    frame = _limit_frame([{
        'trade_date': date(2015, 1, 26), 'ts_code': '000166.SZ',
        'limit_basis': 'board', 'limit_pct': 0.10,
        'limit_up_price': None, 'limit_down_price': None,
    }])
    out = scan_limit_consistency(frame, known_price_missing=frozenset())
    assert out.height == 1
    assert out['violation'][0] == VIOLATION_PRICE_MISSING


def _dividend_frame(rows: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema={
        'ts_code': pl.Utf8, 'report_date': pl.Utf8, 'ex_date': pl.Date,
        'progress': pl.Utf8, 'cash_div': pl.Float64, 'share_div': pl.Float64,
    })


def test_scan_missing_exdate_flags_unregistered_old_event() -> None:
    frame = _dividend_frame([{
        'ts_code': '603435.SH', 'report_date': '2020-06-30', 'ex_date': None,
        'progress': '董事会决议通过', 'cash_div': 0.13, 'share_div': 0.0,
    }])
    out = scan_missing_exdate(frame, set(), date(2026, 12, 6))
    assert out.height == 1
    assert out['ts_code'][0] == '603435.SH'


def test_scan_missing_exdate_skips_registered_recent_and_no_div() -> None:
    registered = {('603435.SH', '2020-06-30')}
    frame = _dividend_frame([
        # 已登记兜底
        {'ts_code': '603435.SH', 'report_date': '2020-06-30', 'ex_date': None,
         'progress': '董事会决议通过', 'cash_div': 0.13, 'share_div': 0.0},
        # 报告期太新（未满 90 天）
        {'ts_code': '688835.SH', 'report_date': '2026-12-01', 'ex_date': None,
         'progress': '董事会决议通过', 'cash_div': 0.4, 'share_div': 0.0},
        # 仅预披露，不算已宣告
        {'ts_code': '920138.BJ', 'report_date': '2020-06-30', 'ex_date': None,
         'progress': '预披露', 'cash_div': 0.35, 'share_div': 0.0},
        # ex_date 已存在
        {'ts_code': '600000.SH', 'report_date': '2020-06-30',
         'ex_date': date(2020, 8, 1), 'progress': '实施',
         'cash_div': 0.10, 'share_div': 0.0},
        # 无分红也无送转
        {'ts_code': '600001.SH', 'report_date': '2020-06-30', 'ex_date': None,
         'progress': '董事会决议通过', 'cash_div': 0.0, 'share_div': 0.0},
    ])
    out = scan_missing_exdate(frame, registered, date(2026, 12, 6))
    assert out.height == 0


def test_load_registered_exdate_keys(tmp_path: Path) -> None:
    path = tmp_path / 'registry.csv'
    path.write_text(
        'ts_code,report_date,cash_div\n603435.SH,2026-09-30,0.13\n',
        encoding='utf-8')
    assert load_registered_exdate_keys(path) == {('603435.SH', '2026-09-30')}
    assert load_registered_exdate_keys(tmp_path / 'missing.csv') == set()


def _trace_frame(rows: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema={
        'ts_code': pl.Utf8, 'ex_date': pl.Date, 'cash_div': pl.Float64,
        'share_div': pl.Float64, 'source': pl.Utf8,
    })


def test_scan_corporate_action_trace_flags_blank_source() -> None:
    frame = _trace_frame([
        {'ts_code': '600000.SH', 'ex_date': date(2026, 5, 11), 'cash_div': 0.0,
         'share_div': 0.3, 'source': ''},
        {'ts_code': '600001.SH', 'ex_date': date(2026, 5, 11), 'cash_div': 0.1,
         'share_div': 0.0, 'source': 'akshare_fhps'},
    ])
    out = scan_corporate_action_trace(frame, {})
    assert out['violation'].to_list() == [VIOLATION_SOURCE_MISSING]


def test_scan_corporate_action_trace_mismatch_and_missing_local() -> None:
    frame = _trace_frame([
        # 与确认源一致
        {'ts_code': '600000.SH', 'ex_date': date(2026, 5, 11), 'cash_div': 0.0,
         'share_div': 0.3, 'source': 'akshare_fhps'},
        # 与确认源不一致
        {'ts_code': '600001.SH', 'ex_date': date(2026, 6, 9), 'cash_div': 1.0,
         'share_div': 0.4, 'source': 'mysql_remote'},
    ])
    confirmations = {
        ('600000.SH', '2026-05-11'): (0.0, 0.3),
        ('600001.SH', '2026-06-09'): (0.63, 0.4),
        ('600002.SH', '2026-07-01'): (0.33, 0.4),
    }
    out = scan_corporate_action_trace(frame, confirmations)
    reasons = dict(zip(out['ts_code'].to_list(), out['violation'].to_list(),
                       strict=True))
    assert reasons == {
        '600001.SH': VIOLATION_CONFIRMED_MISMATCH,
        '600002.SH': VIOLATION_CONFIRMED_MISSING_LOCAL,
    }


def test_load_source_confirmations_missing_and_present(tmp_path: Path) -> None:
    assert load_source_confirmations(tmp_path / 'missing.csv') == {}
    path = tmp_path / 'confirmed.csv'
    path.write_text(
        'ts_code,ex_date,cash_div,share_div\n600000.SH,2026-05-11,0.0,0.3\n',
        encoding='utf-8')
    assert load_source_confirmations(path) == {('600000.SH', '2026-05-11'): (0.0, 0.3)}


def test_limit_check_entry_wires_residual_scan() -> None:
    base = Path(__file__).resolve().parents[1]
    bounds_src = (base / 'src' / 'data' / 'quality' / 'limit_bounds.py').read_text(
        encoding='utf-8')
    main_src = (base / 'src' / 'data' / 'quality' / '__main__.py').read_text(
        encoding='utf-8')
    daily_src = (base / 'tools' / 'daily_update.py').read_text(encoding='utf-8')
    # 残差口径与公司行为可追溯性都挂在涨跌停契约校验里，且日更会调用该入口
    assert 'scan_limit_consistency' in bounds_src
    assert 'scan_missing_exdate_from_store' in main_src
    assert 'scan_corporate_action_trace_from_store' in main_src
    assert "'limit-check'" in daily_src or '"limit-check"' in daily_src


def test_build_unresolved_registry_rolling_asof() -> None:
    # as-of 前移（报告期未满 90 天）→ 不进表；后移到满 90 天 → 进表
    frame = _dividend_frame([{
        'ts_code': '600036.SH', 'report_date': '2026-06-30', 'ex_date': None,
        'progress': '董事会决议通过', 'cash_div': 1.2, 'share_div': 0.0,
    }])
    assert build_unresolved_registry(frame, date(2026, 9, 20)).height == 0
    assert build_unresolved_registry(frame, date(2026, 10, 1)).height == 1


def test_scan_missing_exdate_hits_late_notice_rows() -> None:
    # 600036.SH / 601077.SH 公告晚于 11-30 固定快照；按当日 as-of 必须命中并进表
    frame = _dividend_frame([
        {'ts_code': '600036.SH', 'report_date': '2026-06-30', 'ex_date': None,
         'progress': '董事会决议通过', 'cash_div': 1.0, 'share_div': 0.0},
        {'ts_code': '601077.SH', 'report_date': '2026-06-30', 'ex_date': None,
         'progress': '董事会决议通过', 'cash_div': 0.5, 'share_div': 0.0},
    ])
    asof = date(2026, 12, 24)
    hit = scan_missing_exdate(frame, set(), asof)
    assert sorted(hit['ts_code'].to_list()) == ['600036.SH', '601077.SH']
    reg = build_unresolved_registry(frame, asof)
    assert reg.height == 2
    assert list(reg.columns) == ['ts_code', 'dividend_year', 'report_date',
                                 'cash_div', 'share_div', 'source', 'progress',
                                 'status']
    assert set(reg['status'].to_list()) == {EXDATE_STATUS_UNUSABLE}
