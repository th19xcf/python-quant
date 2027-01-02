"""数据新鲜度自检回归测试。

覆盖判定：
1. 滞后 1 个交易日不报错；
2. 滞后 6 个交易日报 error 且命令行退出码非零；
3. 正式表缺失报 error，而不是静默跳过；
4. 行情有而名录无 / 行情有而估值无；
5. 名录刷新日期陈旧、事件表滞后、ST 区间水位滞后；
6. 正常时只输出一行汇总。

另覆盖基础信息表的「新增标的」口径与权威清单登记校验。
"""

import json
import os
from datetime import date, datetime, time, timedelta

import polars as pl
import pytest

from src.data.quality import freshness as fc


def test_coverage_severity_uncomputable_is_unknown() -> None:
    """已配覆盖门禁但分母/计数不可得时判 unknown，不得静默按通过。"""
    coverage = {'min_ratio': 0.95, 'critical_ratio': 0.95}
    assert fc._coverage_severity(None, 5000, coverage) == (None, 'unknown')
    assert fc._coverage_severity(5000, None, coverage) == (None, 'unknown')
    assert fc._coverage_severity(5000, 0, coverage) == (None, 'unknown')


def test_coverage_severity_not_configured_is_not_applicable() -> None:
    """没有 coverage 段或显式 gate=false = 不做覆盖门禁，仍是 (None, None)。"""
    assert fc._coverage_severity(None, None, {}) == (None, None)
    assert fc._coverage_severity(None, None, {'gate': False}) == (None, None)


def _biz_days(count: int, end: date = date(2026, 11, 9)) -> list[date]:
    days: list[date] = []
    cursor = end
    while len(days) < count:
        if cursor.weekday() < 5:
            days.append(cursor)
        cursor -= timedelta(days=1)
    return sorted(days)


def _write_quotes(store, code: str, days: list[date]) -> None:
    path = store / 'quotes' / 'stock' / 'sh' / f'{code}.parquet'
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({'date': days, 'close': [1.0] * len(days)}).write_parquet(path)


def _write_date_table(path, column: str, value: date) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({column: [value]}).write_parquet(path)


def _write_basic(path, codes: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({'ts_code': codes}).write_parquet(path)


def _write_fund_basic(path, rows: list[tuple[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({'ts_code': [row[0] for row in rows],
                  'fund_type': [row[1] for row in rows]}).write_parquet(path)


def _write_quotes_dir(store, kind: str, codes: list[str]) -> None:
    for code in codes:
        path = store / 'quotes' / kind / 'sh' / f'{code}.parquet'
        path.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({'date': [date(2026, 11, 9)]}).write_parquet(path)


def _write_daily_index(store, rows: list[tuple[str, str, date]]) -> None:
    """数据层全集登记表：行情文件必须在这里，日更缺口计划才看得见。"""
    path = store / 'meta' / 'daily_index.parquet'
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({'ts_code': [row[0] for row in rows],
                  'data_type': [row[1] for row in rows],
                  'end': [row[2] for row in rows]}).write_parquet(path)


def _write_stale_status(store, rows: list[tuple[str, str, bool]]) -> None:
    path = store / 'meta' / 'universe' / 'stale_status.parquet'
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({'ts_code': [row[0] for row in rows],
                  'asset_class': [row[1] for row in rows],
                  'is_stale': [row[2] for row in rows]}).write_parquet(path)


def _write_doc(tmp_path, skip: str = '') -> object:
    paths = [spec.rel_path for spec in fc.TABLE_SPECS if spec.rel_path != skip]
    body = '\n'.join(f'| 语义 | `{path}` | 消费者 | 理由 |' for path in paths)
    doc = tmp_path / '权威清单.md'
    doc.write_text('# 数据权威路径清单\n\n' + body + '\n', encoding='utf-8')
    return doc


def _touch(path, day: date) -> None:
    """把文件刷新日期固定到指定日（名录陈旧判定用）。"""
    stamp = datetime.combine(day, time(12, 0)).timestamp()
    os.utime(path, (stamp, stamp))


def _build_store(tmp_path, *, daily_end: date, coverage_end: date, event_end: date):
    store = tmp_path / 'local_store'
    calendar = _biz_days(12)
    _write_quotes(store, '600000.SH', calendar)
    _write_date_table(store / 'factors' / 'stock_dividend.parquet', 'notice_date', event_end)
    _write_date_table(store / 'factors' / 'stock_adj_factor.parquet', 'trade_date', daily_end)
    _write_date_table(store / 'meta' / 'breadth' / 'breadth_daily.parquet',
                      'trade_date', daily_end)
    _write_date_table(store / 'meta' / 'st' / 'st_coverage.parquet', 'coverage_end', coverage_end)
    pool = store / 'meta' / 'multi_asset' / 'etf_pool.parquet'
    pool.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({'ts_code': ['510300.SH'], 'coverage_end': [coverage_end]}).write_parquet(pool)
    valuation = store / 'meta' / 'financials' / 'valuation_daily.parquet'
    valuation.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({'ts_code': ['600000.SH'], 'trade_date': [daily_end]}).write_parquet(valuation)
    events = store / 'meta' / 'events' / 'events.parquet'
    events.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({'event_id': ['e1'], 'ts_code': ['600000.SH'],
                  'publish_time': [datetime.combine(event_end, time(9, 0))]}).write_parquet(events)
    coverage = store / 'meta' / 'st' / 'coverage.json'
    coverage.write_text(f'{{"snapshot_date": "{coverage_end.isoformat()}"}}', encoding='utf-8')
    pl.DataFrame({'code': ['600000.SH'], 'start_date': [daily_end],
                  'end_date': [None]}).write_parquet(store / 'meta' / 'st' / 'st_intervals.parquet')
    _write_basic(store / 'meta' / 'fund_basic.parquet', ['510300.SH'])
    _write_basic(store / 'meta' / 'index_basic.parquet', ['000001.SH'])
    _write_basic(store / 'meta' / 'stock_basic.parquet', ['600000.SH'])
    for rel in ('meta/fund_basic.parquet', 'meta/index_basic.parquet',
                'meta/stock_basic.parquet'):
        _touch(store / rel, daily_end)
    # 事件表的滞后基准是文件刷新日期，必须把 mtime 固定到 event_end
    for rel in ('factors/stock_dividend.parquet', 'meta/events/events.parquet'):
        _touch(store / rel, event_end)
    _write_quotes_dir(store, 'fund', ['510300.SH'])
    _write_quotes_dir(store, 'index', ['000001.SH'])
    _write_date_table(store / 'factors' / 'fund_dividend.parquet', 'ex_date', daily_end)
    _write_daily_index(store, [('600000.SH', 'stock', daily_end),
                               ('510300.SH', 'fund', daily_end),
                               ('000001.SH', 'index', daily_end)])
    _write_stale_status(store, [])
    return store, calendar


def _row(report, rel_path):
    return next(row for row in report.rows if row.rel_path == rel_path)


def test_lag_one_trading_day_is_ok(tmp_path):
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-2],
                                   coverage_end=calendar[-1], event_end=calendar[-2])
    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    assert report.ok is True
    assert report.errors == []
    assert _row(report, 'factors/stock_adj_factor.parquet').lag == 1
    assert _row(report, 'factors/stock_adj_factor.parquet').verdict == 'ok'


def test_lag_six_trading_days_reports_error_and_nonzero_exit(tmp_path, monkeypatch):
    calendar = _biz_days(12)
    stale = calendar[-7]
    store, calendar = _build_store(tmp_path, daily_end=stale,
                                   coverage_end=stale, event_end=stale)

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))
    row = _row(report, 'factors/stock_adj_factor.parquet')
    assert row.lag == 6
    assert row.verdict == 'error'
    assert report.ok is False

    class _Calendar:
        def authoritative_dates(self):
            return calendar

    monkeypatch.setattr('src.data.trading_calendar.get_calendar',
                        lambda *_args, **_kwargs: _Calendar())
    monkeypatch.setattr('src.data.local_store.paths.resolve_store_root',
                        lambda _config: store)
    monkeypatch.setattr('src.utils.config.get_config', lambda: object())

    assert fc.main([]) == 1


def test_missing_table_reports_error_instead_of_skipping(tmp_path):
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    (store / 'meta' / 'breadth' / 'breadth_daily.parquet').unlink()

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/breadth/breadth_daily.parquet')
    assert row.verdict == 'error'
    assert '正式表不存在' in row.detail
    assert len(report.rows) == len(fc.TABLE_SPECS) + 1


def test_base_info_uses_new_code_count_not_date_threshold(tmp_path):
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    _write_quotes_dir(store, 'fund', ['510300.SH', '506000.SH'])

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/fund_basic.parquet')
    assert row.data_end == calendar[-1]
    assert row.lag == 0
    assert row.gap == 1
    assert row.verdict == 'warning'
    assert '506000.SH' in row.detail


def test_base_info_weekly_refresh_is_not_a_warning(tmp_path):
    """滞后仍在 5+2 告警线内（含正常周更窗口）不误报。"""
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    _touch(store / 'meta' / 'index_basic.parquet', calendar[-6])

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/index_basic.parquet')
    assert row.data_end == calendar[-6]
    assert row.lag == 5
    assert row.verdict == 'ok'
    assert '最后检查' in row.detail
    assert '滞后 5 个交易日' in row.detail


def test_base_info_beyond_buffer_reports_warning(tmp_path):
    """超过 5+2 缓冲但仍在两周内：转黄。"""
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    _touch(store / 'meta' / 'index_basic.parquet', calendar[-9])

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/index_basic.parquet')
    assert row.data_end == calendar[-9]
    assert row.lag == 8
    assert row.verdict == 'warning'
    assert '最后检查' in row.detail


def test_base_info_over_two_weeks_reports_error(tmp_path):
    """超过两周年（10 交易日）直接判红：名录停更是静默漏票。"""
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    _touch(store / 'meta' / 'index_basic.parquet', calendar[-12])

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/index_basic.parquet')
    assert row.data_end == calendar[-12]
    assert row.lag == 11
    assert row.verdict == 'error'
    assert report.ok is False


def test_base_info_freshness_uses_last_checked_date_not_mtime(tmp_path):
    """每日检查无变更时 mtime 不动，新鲜度必须按 manifest 的最后检查日期判。"""
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    _touch(store / 'meta' / 'index_basic.parquet', calendar[-12])
    manifest = store / 'meta' / 'index_basic.manifest.json'
    manifest.write_text(
        json.dumps({'last_checked_at': f'{calendar[-1].isoformat()}T09:30:00'}),
        encoding='utf-8')

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/index_basic.parquet')
    assert row.data_end == calendar[-1]
    assert row.lag == 0
    assert row.verdict == 'ok'
    assert '最后检查' in row.detail
    assert '上次落盘' in row.detail


def test_base_info_unparsable_last_checked_date_reports_warning(tmp_path):
    """manifest 日期串解析失败不得静默回退：判 warning 并在明细写明回退原因。"""
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    manifest = store / 'meta' / 'index_basic.manifest.json'
    manifest.write_text(json.dumps({'last_checked_at': 'not-a-date'}), encoding='utf-8')

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/index_basic.parquet')
    assert row.data_end == calendar[-1]  # 回退文件 mtime
    assert row.verdict == 'warning'
    assert '无法解析' in row.detail


def test_base_info_manifest_without_checked_field_is_not_warning(tmp_path):
    """manifest 缺 last_checked_at 键属「确实没有该数据」：回退 mtime，不加告警。"""
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    manifest = store / 'meta' / 'index_basic.manifest.json'
    manifest.write_text(json.dumps({'rows': 1}), encoding='utf-8')

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/index_basic.parquet')
    assert row.data_end == calendar[-1]
    assert row.verdict == 'ok'
    assert '回退' not in row.detail


def test_valuation_missing_active_code_reports_warning(tmp_path):
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    pl.DataFrame({'ts_code': ['600000.SH'], 'trade_date': [calendar[-1]]}).write_parquet(
        store / 'meta' / 'financials' / 'valuation_daily.parquet')
    _write_quotes(store, '000001.SZ', calendar)

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/financials/valuation_daily.parquet')
    assert row.gap == 1
    assert row.verdict == 'warning'
    assert '000001.SZ' in row.detail


def test_event_stale_refresh_file_reports_error(tmp_path):
    calendar = _biz_days(12)
    old = calendar[-1] - timedelta(days=100)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=old)

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/events/events.parquet')
    assert row.lag == 100
    assert row.verdict == 'error'


def test_event_old_data_but_fresh_file_is_ok(tmp_path):
    """连续无公告是合法状态：事件末日很旧，但表已随日更刷新就不算缺口。"""
    calendar = _biz_days(12)
    old = calendar[-1] - timedelta(days=100)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=old)
    _touch(store / 'meta' / 'events' / 'events.parquet', calendar[-1])

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/events/events.parquet')
    assert row.refresh_date == calendar[-1]
    assert row.lag == 0
    assert row.verdict == 'ok'


def test_universe_covers_full_market_and_counts(tmp_path):
    """数据层按全集：行情目录里每只标的都计入，并报全集只数。"""
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    assert report.universe == {'stock': 1, 'fund': 1, 'index': 1}
    assert report.universe_total == 3
    row = _row(report, 'quotes/{stock,fund,index}')
    assert row.kind == fc.KIND_UNIVERSE
    assert row.verdict == 'ok'
    assert '全集 3 只' in row.detail
    assert '合集' not in row.detail


def test_excluded_code_data_break_is_caught(tmp_path):
    """未被池收录的标的一旦行情断裂，数据层全集判据仍要抓到。"""
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    # 159001.SZ 不在候选池，但属于全市场 ETF；其末根停在 9 个交易日前
    _write_quotes_dir(store, 'fund', ['510300.SH', '159001.SZ'])
    _write_daily_index(store, [('600000.SH', 'stock', calendar[-1]),
                               ('510300.SH', 'fund', calendar[-1]),
                               ('159001.SZ', 'fund', calendar[-10]),
                               ('000001.SH', 'index', calendar[-1])])

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    assert '159001.SZ' not in _row(report, 'meta/multi_asset/etf_pool.parquet').detail
    row = _row(report, 'quotes/{stock,fund,index}')
    assert row.verdict == 'warning'
    assert row.gap == 1
    assert '159001.SZ' in row.detail
    assert '未登记断裂 1 只' in row.detail


def test_registered_stale_is_not_a_break(tmp_path):
    """已登记停更台账（数据源无新增/退市）的断裂属已知合法状态，不计缺口。"""
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    _write_quotes_dir(store, 'fund', ['510300.SH', '159001.SZ'])
    _write_daily_index(store, [('600000.SH', 'stock', calendar[-1]),
                               ('510300.SH', 'fund', calendar[-1]),
                               ('159001.SZ', 'fund', calendar[-10]),
                               ('000001.SH', 'index', calendar[-1])])
    _write_stale_status(store, [('159001.SZ', 'fund', True)])

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'quotes/{stock,fund,index}')
    assert row.verdict == 'ok'
    assert row.gap == 0
    assert '已知停更 1 只' in row.detail


def test_index_declared_source_lag_is_not_a_break(tmp_path):
    """指数侧车声明的连续尾部缺口（源端只更新到此）属已知源端滞后，不计断裂。"""
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    _write_quotes_dir(store, 'index', ['801010.SH'])
    _write_daily_index(store, [('600000.SH', 'stock', calendar[-1]),
                               ('510300.SH', 'fund', calendar[-1]),
                               ('000001.SH', 'index', calendar[-1]),
                               ('801010.SH', 'index', calendar[-10])])
    sidecar = store / 'quotes' / 'index' / 'sh' / '801010.SH.manifest.json'
    sidecar.write_text(json.dumps(
        {'tail_gap': {'start': calendar[-9].isoformat(),
                      'end': calendar[-1].isoformat(), 'rows': 9}},
        ensure_ascii=False), encoding='utf-8')

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'quotes/{stock,fund,index}')
    assert row.verdict == 'ok'
    assert row.gap == 0
    assert '源端滞后 1 只' in row.detail


def test_index_internal_hole_still_reported_as_break(tmp_path):
    """tail_gap 起点不是本地末根的下一交易日（分片内部缺日）仍按断裂处理。"""
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    _write_quotes_dir(store, 'index', ['801010.SH'])
    _write_daily_index(store, [('600000.SH', 'stock', calendar[-1]),
                               ('510300.SH', 'fund', calendar[-1]),
                               ('000001.SH', 'index', calendar[-1]),
                               ('801010.SH', 'index', calendar[-10])])
    sidecar = store / 'quotes' / 'index' / 'sh' / '801010.SH.manifest.json'
    sidecar.write_text(json.dumps(
        {'tail_gap': {'start': calendar[-8].isoformat(),
                      'end': calendar[-1].isoformat(), 'rows': 8}},
        ensure_ascii=False), encoding='utf-8')

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'quotes/{stock,fund,index}')
    assert row.gap == 1
    assert '未登记断裂 1 只' in row.detail


def test_index_one_day_lag_is_break_but_stock_is_not(tmp_path):
    """指数末根断裂更严：指数落后 1 个交易日即断裂，股票同日仅告警不误红。"""
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    _write_daily_index(store, [('600000.SH', 'stock', calendar[-1]),
                               ('510300.SH', 'fund', calendar[-1]),
                               ('000001.SH', 'index', calendar[-2])])

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'quotes/{stock,fund,index}')
    assert row.gap == 1
    assert '000001.SH' in row.detail
    assert '未登记断裂 1 只' in row.detail


def test_pool_stale_coverage_reports_warning(tmp_path):
    # 口径：候选池按周视图容忍 5 个交易日（POOL_LAG_WARN_MAX，来自 549d99d
    # 「候选池改周视图容忍度」）。lag=6 才越过阈值报 warning；改阈值时须同步
    # 修改本用例与 test_pool_lag_at_warn_threshold_is_ok。
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-7], event_end=calendar[-1])

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/multi_asset/etf_pool.parquet')
    assert row.lag == 6
    assert row.verdict == 'warning'


def test_pool_lag_at_warn_threshold_is_ok(tmp_path):
    """lag=5 正好等于 POOL_LAG_WARN_MAX：周视图容忍范围内，判 ok。"""
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-6], event_end=calendar[-1])

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/multi_asset/etf_pool.parquet')
    assert row.lag == 5
    assert row.verdict == 'ok'


def test_pool_member_without_quotes_reports_warning(tmp_path):
    """视图层只判池内标的是否有行情；未入池不算缺口。"""
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    pl.DataFrame({'ts_code': ['510300.SH', '159001.SZ'],
                  'coverage_end': [calendar[-1]] * 2}).write_parquet(
        store / 'meta' / 'multi_asset' / 'etf_pool.parquet')

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/multi_asset/etf_pool.parquet')
    assert row.gap == 1
    assert row.verdict == 'warning'
    assert '159001.SZ' in row.detail


def test_pool_excluded_by_rule_is_not_a_gap(tmp_path):
    """按入池规则排除的标的只登记原因与评估日期，不计入数据缺口。"""
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    _write_fund_basic(store / 'meta' / 'fund_basic.parquet',
                      [('510300.SH', 'ETF'), ('159001.SZ', 'ETF')])
    _touch(store / 'meta' / 'fund_basic.parquet', calendar[-1])
    _write_quotes_dir(store, 'fund', ['510300.SH', '159001.SZ'])
    excluded = store / 'meta' / 'multi_asset' / 'etf_pool_excluded.json'
    excluded.write_text(json.dumps(
        {'rule': 'equity_watch_no_candidate', 'count': 1, 'codes': ['159001.SZ'],
         'evaluated_at': calendar[-1].isoformat(),
         'items': [{'ts_code': '159001.SZ', 'reason': 'equity_watch_no_candidate',
                    'evaluated_at': calendar[-1].isoformat()}]}), encoding='utf-8')

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/multi_asset/etf_pool.parquet')
    assert row.gap == 0
    assert row.verdict == 'ok'
    assert '按入池规则排除 1 只' in row.detail
    assert '159001.SZ' not in row.detail.split('按入池规则排除')[0]


def test_st_interval_watermark_lag_reports_error(tmp_path):
    calendar = _biz_days(12)
    stale = calendar[-7]
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    (store / 'meta' / 'st' / 'coverage.json').write_text(
        f'{{"snapshot_date": "{stale.isoformat()}"}}', encoding='utf-8')

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/st/st_intervals.parquet')
    assert row.lag == 6
    assert row.verdict == 'error'


def test_summary_is_single_line_when_normal(tmp_path):
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    summary = fc.format_summary(report)
    assert '\n' not in summary
    assert summary.startswith('[保鲜]')
    assert '全集 3 只' in summary
    assert '名录 3 张最大滞后 0 天' in summary
    assert '全部正常' in summary


def test_known_exception_is_listed_but_not_counted_as_warning(tmp_path):
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    _write_quotes_dir(store, 'fund', ['510300.SH', '505888.SH'])
    _write_daily_index(store, [('600000.SH', 'stock', calendar[-1]),
                               ('510300.SH', 'fund', calendar[-1]),
                               ('505888.SH', 'fund', calendar[-1]),
                               ('000001.SH', 'index', calendar[-1])])

    report = fc.run_check(store, calendar=calendar, doc_path=_write_doc(tmp_path))

    row = _row(report, 'meta/fund_basic.parquet')
    assert row.verdict == 'known_exception'
    assert '505888.SH' in row.detail
    assert '封闭式基金' in row.detail
    assert report.warnings == []
    assert [item.rel_path for item in report.known_exceptions] == ['meta/fund_basic.parquet']
    assert report.ok is True
    assert 'known_exception 1 条' in fc.format_report(report)


def test_unregistered_spec_raises(tmp_path):
    calendar = _biz_days(12)
    store, calendar = _build_store(tmp_path, daily_end=calendar[-1],
                                   coverage_end=calendar[-1], event_end=calendar[-1])
    doc = _write_doc(tmp_path, skip='meta/stock_basic.parquet')

    with pytest.raises(ValueError, match='未在权威清单登记') as excinfo:
        fc.run_check(store, calendar=calendar, doc_path=doc)

    assert 'meta/stock_basic.parquet' in str(excinfo.value)


@pytest.mark.parametrize(('lag', 'verdict'), [
    (0, 'ok'), (1, 'ok'), (2, 'warning'), (5, 'warning'), (6, 'error'),
])
def test_classify_lag_thresholds(lag, verdict):
    assert fc.classify_lag(lag) == verdict
