"""ST 构建层旧码/新码同事件去重规则的离线单测（不联网、不碰 data/）。"""

from datetime import date, datetime

import polars as pl

from src.data import st_history as ST

STAMP = datetime(2025, 1, 1)


def _rows(items: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(items, schema=ST._INTERVAL_SCHEMA)


def _row(code: str, start: date, end: date | None, flag: str, source: str,
         precision: str = 'announcement') -> dict:
    return {'ts_code': code, 'start_date': start, 'end_date': end, 'flag': flag,
            'source': source, 'precision': precision, 'fetched_at': STAMP}


def test_dual_code_same_event_marks_old_code_and_keeps_new():
    """双码同事件：保留现用代码那条，旧码行只加标记，行与区间值都不删。"""
    frame = _rows([
        _row('839680.BJ', date(2025, 4, 30), date(2025, 12, 31), '*st',
             'cninfo_notice', precision='inferred'),
        _row('920680.BJ', date(2025, 4, 30), date(2025, 12, 31), '*st',
             'cninfo_notice_dated'),
    ])
    out, marked = ST.mark_superseded_legacy_events(
        frame, [('839680.BJ', '920680.BJ')])
    assert marked == 1 and out.height == 2
    by_code = {row['ts_code']: row for row in out.to_dicts()}
    assert by_code['920680.BJ']['source'] == 'cninfo_notice_dated'
    old = by_code['839680.BJ']
    assert old['source'] == 'cninfo_notice|superseded_by:920680.BJ'
    assert (old['start_date'], old['end_date']) == (date(2025, 4, 30), date(2025, 12, 31))

    # 幂等：重复执行不再叠加标记
    again, marked_again = ST.mark_superseded_legacy_events(
        out, [('839680.BJ', '920680.BJ')])
    assert marked_again == 0
    assert again.to_dicts() == out.to_dicts()


def test_single_code_event_is_untouched():
    """单码单事件：无对应新码（或只有新码）时原样保留，不标记。"""
    pairs = [('839680.BJ', '920680.BJ')]
    only_old = _rows([
        _row('839680.BJ', date(2025, 4, 30), date(2025, 12, 31), '*st',
             'cninfo_notice'),
    ])
    out, marked = ST.mark_superseded_legacy_events(only_old, pairs)
    assert marked == 0 and out.to_dicts() == only_old.to_dicts()

    only_new = _rows([
        _row('920680.BJ', date(2025, 4, 30), date(2025, 12, 31), '*st',
             'cninfo_notice_dated'),
    ])
    out, marked = ST.mark_superseded_legacy_events(only_new, pairs)
    assert marked == 0 and out.to_dicts() == only_new.to_dicts()


def test_same_code_distinct_events_and_unrelated_codes_not_merged():
    """同码不同事件、以及无迁移关系的不同公司，即使日期相同也不得误合并。"""
    distinct = _rows([
        _row('600000.SH', date(2020, 1, 2), date(2020, 12, 31), 'st',
             'cninfo_notice'),
        _row('600000.SH', date(2022, 1, 4), date(2022, 12, 30), '*st',
             'cninfo_notice'),
    ])
    out, marked = ST.mark_superseded_legacy_events(
        distinct, [('600000.SH', '600001.SH')])
    assert marked == 0 and out.to_dicts() == distinct.to_dicts()

    # 两公司区间键完全相同，但 code_migration 没有登记旧→新关系：不标记
    unrelated = _rows([
        _row('000001.SZ', date(2025, 4, 30), date(2025, 12, 31), '*st',
             'cninfo_notice'),
        _row('000002.SZ', date(2025, 4, 30), date(2025, 12, 31), '*st',
             'cninfo_notice'),
    ])
    out, marked = ST.mark_superseded_legacy_events(unrelated, [])
    assert marked == 0 and out.to_dicts() == unrelated.to_dicts()


def test_superseded_rows_are_not_counted_in_st_scale():
    """按代码计 ST 规模时跳过旧码标记行，避免同一事件重复计 1 只。"""
    frame = _rows([
        _row('839680.BJ', date(2025, 4, 30), date(2025, 12, 31), '*st',
             'cninfo_notice'),
        _row('920680.BJ', date(2025, 4, 30), date(2025, 12, 31), '*st',
             'cninfo_notice_dated'),
    ])
    marked, _ = ST.mark_superseded_legacy_events(
        frame, [('839680.BJ', '920680.BJ')])
    series, _ = ST._daily_series(marked, [date(2025, 5, 1)])
    assert series == [{'date': '2025-05-01', 'st_count': 1}]


def test_post_migration_event_is_marked_and_not_counted():
    """旧码区间起点晚于新码首个交易日：迁移后事件不承接，打标且只计 1 只。"""
    frame = _rows([
        _row('839680.BJ', date(2025, 4, 30), date(2025, 12, 31), '*st',
             'cninfo_notice'),
        _row('920680.BJ', date(2025, 4, 30), date(2025, 12, 31), '*st',
             'cninfo_notice_dated'),
    ])
    out, marked = ST.mark_superseded_legacy_events(
        frame, [('839680.BJ', '920680.BJ', date(2021, 11, 15))])
    assert marked == 1 and out.height == 2
    by_code = {row['ts_code']: row for row in out.to_dicts()}
    assert by_code['839680.BJ']['source'] == 'cninfo_notice|superseded_by:920680.BJ'
    assert by_code['920680.BJ']['source'] == 'cninfo_notice_dated'
    series, _ = ST._daily_series(out, [date(2025, 5, 1)])
    assert series == [{'date': '2025-05-01', 'st_count': 1}]


def test_pre_migration_event_is_kept_without_mark():
    """旧码区间起点早于新码首个交易日：迁移前事件由新码承接，旧码行照常计入。"""
    frame = _rows([
        _row('601268.SH', date(2019, 1, 8), date(2019, 3, 28), 'st',
             'cninfo_notice'),
        _row('601399.SH', date(2019, 1, 8), date(2019, 3, 28), 'st',
             'cninfo_notice_dated'),
    ])
    out, marked = ST.mark_superseded_legacy_events(
        frame, [('601268.SH', '601399.SH', date(2020, 6, 8))])
    assert marked == 0 and out.to_dicts() == frame.to_dicts()
    series, _ = ST._daily_series(out, [date(2019, 1, 9)])
    assert series == [{'date': '2019-01-09', 'st_count': 2}]


def test_unknown_new_first_trade_keeps_legacy_marking():
    """新码首个交易日缺失（第三项 None）时无法判迁移后，按既有规则打标。"""
    frame = _rows([
        _row('839680.BJ', date(2025, 4, 30), date(2025, 12, 31), '*st',
             'cninfo_notice'),
        _row('920680.BJ', date(2025, 4, 30), date(2025, 12, 31), '*st',
             'cninfo_notice_dated'),
    ])
    out, marked = ST.mark_superseded_legacy_events(
        frame, [('839680.BJ', '920680.BJ', None)])
    assert marked == 1
    by_code = {row['ts_code']: row for row in out.to_dicts()}
    assert by_code['839680.BJ']['source'] == 'cninfo_notice|superseded_by:920680.BJ'


def test_load_code_migration_pairs_reads_new_first_trade(tmp_path):
    """映射表读取带出新码首个交易日；缺该列时第三项退化为 None。"""
    meta = tmp_path / 'meta'
    meta.mkdir()
    pl.DataFrame({
        'old_ts_code': ['839680.BJ'],
        'new_ts_code': ['920680.BJ'],
        'new_first_trade': [date(2021, 11, 15)],
    }).write_parquet(meta / 'code_migration.parquet')
    assert ST.load_code_migration_pairs(tmp_path) == [
        ('839680.BJ', '920680.BJ', date(2021, 11, 15))]

    pl.DataFrame({
        'old_ts_code': ['839680.BJ'],
        'new_ts_code': ['920680.BJ'],
    }).write_parquet(meta / 'code_migration.parquet')
    assert ST.load_code_migration_pairs(tmp_path) == [
        ('839680.BJ', '920680.BJ', None)]
