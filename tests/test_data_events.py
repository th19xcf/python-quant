#!/usr/bin/env python3

"""公告事件本地表契约测试：规范化、导入、冷却边界与覆盖语义。"""

from __future__ import annotations

import hashlib
from datetime import date, datetime
from pathlib import Path

import polars as pl
import pytest

from src.data.events import (
    RISK_EVENT_COOLDOWNS,
    STATUS_CLEAR,
    STATUS_COOLING,
    STATUS_UNKNOWN,
    EventStore,
    _assert_replace_conservation,
    _coerce_events,
    backfill_pit_columns,
    cooldown_range,
    dedup_events,
    get_event_status,
    import_file,
    load_coverage,
    load_events,
    normalize_announcements,
)

#: 2025-01-02 起连续 10 个交易日（含周末跳过）
TRADING = [
    date(2025, 1, 2), date(2025, 1, 3),
    date(2025, 1, 6), date(2025, 1, 7), date(2025, 1, 8),
    date(2025, 1, 9), date(2025, 1, 10),
    date(2025, 1, 13), date(2025, 1, 14), date(2025, 1, 15),
]


class TestPitDualTimestamps:
    """``ann_date`` / ``report_period`` 双时间戳与 PIT 过滤契约。"""

    def test_normalize_fills_ann_date_and_leaves_report_period_blank(self):
        events = normalize_announcements(_raw_frame(), source='cninfo')
        assert events['ann_date'].null_count() == 0
        assert set(events['ann_date'].to_list()) == {date(2025, 1, 3)}
        # 原始公告没有报告期字段：一律留空，不从标题猜
        assert events['report_period'].null_count() == events.height

    def test_report_period_only_from_explicit_field(self):
        frame = _coerce_events(pl.DataFrame({
            'event_id': ['e1'], 'ts_code': ['600000.SH'],
            'event_type': ['分红送转'],
            'publish_time': [datetime(2025, 1, 3, 16, 0)],
            'report_period': [date(2024, 12, 31)],
            'title': ['2024年年度权益分派实施公告'], 'source': ['cninfo'],
        }))
        assert frame['report_period'].to_list() == [date(2024, 12, 31)]
        assert frame['ann_date'].to_list() == [date(2025, 1, 3)]

    def test_load_events_pit_filter_defaults_off(self, tmp_path):
        path = tmp_path / 'meta' / 'events' / 'events.parquet'
        path.parent.mkdir(parents=True)
        _coerce_events(pl.DataFrame({
            'event_id': ['e1', 'e2'], 'ts_code': ['600000.SH', '000001.SZ'],
            'event_type': ['减持', '减持'],
            'publish_time': [datetime(2025, 1, 3, 16, 0),
                             datetime(2025, 1, 10, 16, 0)],
            'title': ['减持', '减持'], 'source': ['test', 'test'],
        })).write_parquet(path)
        assert load_events(tmp_path).height == 2
        assert load_events(tmp_path, ann_date_lte='2025-01-05').height == 1
        assert EventStore(tmp_path).events.height == 2
        assert EventStore(tmp_path, pit_as_of='2025-01-05').events.height == 1

    def test_backfill_is_idempotent(self, tmp_path):
        path = tmp_path / 'meta' / 'events' / 'events.parquet'
        path.parent.mkdir(parents=True)
        # 旧表：没有 ann_date / report_period 两列
        pl.DataFrame({
            'event_id': ['e1'], 'ts_code': ['600000.SH'],
            'event_type': ['减持'],
            'publish_time': [datetime(2025, 1, 3, 16, 0)],
            'title': ['减持'], 'source': ['test'],
        }).write_parquet(path)
        first = backfill_pit_columns(tmp_path)
        assert first['changed'] == 1
        assert first['ann_date_blank'] == 0
        assert first['report_period_filled'] == 0
        stored = pl.read_parquet(path)
        assert stored['ann_date'].to_list() == [date(2025, 1, 3)]
        second = backfill_pit_columns(tmp_path)
        assert second['changed'] == 0

    def test_cooldown_chain_unchanged_by_default(self, tmp_path):
        seed = tmp_path / 'seed.parquet'
        _coerce_events(pl.DataFrame({
            'event_id': ['e1'], 'ts_code': ['600000.SH'],
            'event_type': ['并购重组'],
            'publish_time': [datetime(2025, 1, 3, 16, 0)],
            'title': ['重组'], 'source': ['test'],
        })).write_parquet(seed)
        import_file(seed, tmp_path, source='test',
                    coverage_start=date(2025, 1, 1),
                    coverage_end=date(2025, 1, 31))
        status = get_event_status('600000.SH', date(2025, 1, 6),
                                  trading_dates=TRADING, store_root=tmp_path)
        assert status['status'] == STATUS_COOLING
        assert status['publish_date'] == '2025-01-03'


def _raw_frame() -> pl.DataFrame:
    return pl.DataFrame({
        'keyword': ['并购', '中标', '处罚', '减持', '并购'],
        'stock_code': ['600000', '600000', '600000', '600000', '600000'],
        'art_code': ['a1', 'a2', 'a3', 'a4', 'a5'],
        'title': ['重大资产重组公告', '重大合同中标公告', '行政处罚决定书',
                  '股东减持公告', '重组进展公告'],
        'display_time': [
            datetime(2025, 1, 3, 16, 0),
            datetime(2025, 1, 3, 16, 5),
            datetime(2025, 1, 3, 16, 10),
            datetime(2025, 1, 3, 16, 15),
            datetime(2025, 1, 10, 16, 0),   # 同类型 30 日内重复 → 去重丢弃
        ],
    })


class TestNormalize:
    def test_keyword_and_title_filters(self):
        events = normalize_announcements(_raw_frame(), source='cninfo')
        assert set(events['event_type'].to_list()) == {
            '并购重组', '重大合同/中标', '监管处罚', '减持'}
        # 第 5 条与第 1 条同类型同标的，30 日内去重丢弃
        assert events.height == 4

    def test_follow_up_announcement_dropped(self):
        events = normalize_announcements(_raw_frame(), source='cninfo')
        ids = events['event_id'].to_list()
        assert 'a5-600000' not in ids

    def test_ts_code_converted(self):
        events = normalize_announcements(_raw_frame(), source='cninfo')
        assert set(events['ts_code'].to_list()) == {'600000.SH'}


class TestImport:
    def test_csv_import_and_coverage(self, tmp_path):
        csv = tmp_path / 'events.csv'
        pl.DataFrame({
            'ts_code': ['600000.SH', '000001.SZ'],
            'event_type': ['并购重组', '监管处罚'],
            'publish_time': ['2025-01-03 16:00:00', '2025-03-05 16:00:00'],
            'title': ['重组', '处罚'],
            'event_id': ['e1', 'e2'],
        }).write_csv(csv)
        info = import_file(csv, tmp_path, source='test')
        assert info['rows'] == 2
        frame = load_events(tmp_path)
        assert frame.height == 2
        coverage = load_coverage(tmp_path)
        assert coverage['start'] == '2025-01-03'
        assert coverage['end'] == '2025-03-05'
        assert coverage['complete'] is True

    def test_append_dedup_by_event_id(self, tmp_path):
        csv = tmp_path / 'first.csv'
        pl.DataFrame({
            'ts_code': ['600000.SH'], 'event_type': ['并购重组'],
            'publish_time': ['2025-01-03 16:00:00'],
            'title': ['重组'], 'event_id': ['e1'],
        }).write_csv(csv)
        import_file(csv, tmp_path, source='test')
        import_file(csv, tmp_path, mode='append', source='test')
        assert load_events(tmp_path).height == 1

    def test_raw_file_needs_keyword_columns(self, tmp_path):
        csv = tmp_path / 'bad.csv'
        pl.DataFrame({'a': [1]}).write_csv(csv)
        with pytest.raises(ValueError, match='无法识别'):
            import_file(csv, tmp_path)


def _normalized_csv(path: Path, rows: list[dict]) -> Path:
    pl.DataFrame(rows).write_csv(path)
    return path


def _inject_write_crash(monkeypatch, *, fail_on_call: int = 1) -> None:
    """让第 N 次 parquet 写入先落半截字节再抛异常，模拟写盘中断。"""
    calls = {'count': 0}
    original = pl.DataFrame.write_parquet

    def _crashing(self, file, *args, **kwargs):
        calls['count'] += 1
        if calls['count'] == fail_on_call:
            target = Path(file)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(b'PARTIAL-PARQUET')
            raise OSError(f'注入写盘中断（第 {calls["count"]} 次写入）')
        return original(self, file, *args, **kwargs)

    monkeypatch.setattr(pl.DataFrame, 'write_parquet', _crashing)


def _leftover_tmp(directory: Path) -> list[str]:
    return sorted(p.name for p in directory.iterdir() if p.name.endswith('.tmp'))


class TestAppendSafety:
    """append 语义：既有行零丢失，30 日去重只在本次新批次内部生效。"""

    def test_existing_rows_never_evicted(self, tmp_path):
        seed = _normalized_csv(tmp_path / 'seed.csv', [{
            'ts_code': '600000.SH', 'event_type': '并购重组',
            'publish_time': '2024-01-02 16:00:00',
            'title': '重组', 'event_id': 'e1',
        }])
        import_file(seed, tmp_path, source='test')

        # 新批次里出现同一标的同一类型的更早公告（2023-11-01，距既有行 62 天，
        # 不在 30 日窗口内），旧逻辑会在全表 30 日去重时把 2024-01-02 的既有行挤掉
        batch = _normalized_csv(tmp_path / 'batch.csv', [{
            'ts_code': '600000.SH', 'event_type': '并购重组',
            'publish_time': '2023-11-01 16:00:00',
            'title': '重组预案', 'event_id': 'e0',
        }])
        info = import_file(batch, tmp_path, mode='append', source='test')

        frame = load_events(tmp_path)
        ids = set(frame['event_id'].to_list())
        assert ids == {'e0', 'e1'}
        assert info['existing_affected'] == 0
        # 既有行时间戳与标题一字未改
        kept = frame.filter(pl.col('event_id') == 'e1').to_dicts()[0]
        assert kept['publish_time'] == datetime(2024, 1, 2, 16, 0)
        assert kept['title'] == '重组'

    def test_dedup_only_inside_new_batch(self, tmp_path):
        seed = _normalized_csv(tmp_path / 'seed.csv', [{
            'ts_code': '000001.SZ', 'event_type': '监管处罚',
            'publish_time': '2025-01-03 16:00:00',
            'title': '处罚', 'event_id': 'e9',
        }])
        import_file(seed, tmp_path, source='test')

        batch = _normalized_csv(tmp_path / 'batch.csv', [
            {'ts_code': '600000.SH', 'event_type': '并购重组',
             'publish_time': '2025-02-10 16:00:00',
             'title': '重组', 'event_id': 'n1'},
            {'ts_code': '600000.SH', 'event_type': '并购重组',
             'publish_time': '2025-02-20 16:00:00',
             'title': '重组进展', 'event_id': 'n2'},
        ])
        info = import_file(batch, tmp_path, mode='append', source='test')

        frame = load_events(tmp_path)
        assert frame.height == 2
        assert set(frame['event_id'].to_list()) == {'e9', 'n1'}
        assert info['added'] == 1
        assert info['dropped_in_batch'] == 1

    def test_repeated_import_is_idempotent(self, tmp_path):
        csv = _normalized_csv(tmp_path / 'batch.csv', [{
            'ts_code': '600000.SH', 'event_type': '并购重组',
            'publish_time': '2025-02-10 16:00:00',
            'title': '重组', 'event_id': 'n1',
        }])
        import_file(csv, tmp_path, source='test')
        first = load_events(tmp_path)
        info = import_file(csv, tmp_path, mode='append', source='test')
        second = load_events(tmp_path)
        assert first.equals(second)
        assert info['added'] == 0
        assert info['dropped_existing_conflict'] == 1

    def test_dedup_is_order_independent(self):
        """同一天多份同类型公告时，代表行不能随输入行序漂移。"""
        rows = [
            {'event_id': f'a{i}-600000', 'ts_code': '600000.SH',
             'event_type': '股权激励',
             'publish_time': datetime(2025, 3, 5, 16, 0),
             'title': f'激励计划公告 {i}', 'source': 'test'}
            for i in range(6)
        ]
        base = dedup_events(_coerce_events(pl.DataFrame(rows)))
        for shift in range(1, 6):
            rolled = rows[shift:] + rows[:shift]
            frame = dedup_events(_coerce_events(pl.DataFrame(rolled)))
            assert frame['event_id'].to_list() == base['event_id'].to_list()

    def test_same_day_alternate_not_added_again(self, tmp_path):
        """同日同类型但不同 art_code 的替代件，重复导入不得再次写入。"""
        seed = _normalized_csv(tmp_path / 'seed.csv', [
            {'ts_code': '600000.SH', 'event_type': '股权激励',
             'publish_time': '2025-03-05 16:00:00',
             'title': '激励计划草案', 'event_id': 'a1-600000'},
        ])
        import_file(seed, tmp_path, source='test')

        # 同一事件的律所意见书（不同 art_code，同日同类型），应被 30 日窗口挡掉
        batch = _normalized_csv(tmp_path / 'batch.csv', [
            {'ts_code': '600000.SH', 'event_type': '股权激励',
             'publish_time': '2025-03-05 16:00:00',
             'title': '律所意见书', 'event_id': 'a2-600000'},
        ])
        info = import_file(batch, tmp_path, mode='append', source='test')

        assert info['added'] == 0
        assert info['dropped_near_existing'] == 1
        assert info['existing_affected'] == 0
        frame = load_events(tmp_path)
        assert frame['event_id'].to_list() == ['a1-600000']

    def test_dry_run_writes_nothing(self, tmp_path):
        csv = _normalized_csv(tmp_path / 'batch.csv', [
            {'ts_code': '600000.SH', 'event_type': '并购重组',
             'publish_time': '2025-02-10 16:00:00',
             'title': '重组', 'event_id': 'n1'},
        ])
        info = import_file(csv, tmp_path, mode='append', source='test',
                           dry_run=True)
        assert info['dry_run'] is True
        assert info['added'] == 1
        assert not (tmp_path / 'meta' / 'events' / 'events.parquet').exists()
        assert load_events(tmp_path).is_empty()

        import_file(csv, tmp_path, mode='append', source='test')
        before = (tmp_path / 'meta' / 'events' / 'events.parquet').read_bytes()
        preview = import_file(csv, tmp_path, mode='append', source='test',
                              dry_run=True)
        after = (tmp_path / 'meta' / 'events' / 'events.parquet').read_bytes()
        assert before == after
        assert preview['added'] == 0

    def test_write_crash_keeps_existing_table(self, tmp_path, monkeypatch):
        """append 写盘中断时，既有事件表的字节、行数与内容必须原样保留。"""
        seed = _normalized_csv(tmp_path / 'seed.csv', [{
            'ts_code': '600000.SH', 'event_type': '并购重组',
            'publish_time': '2025-01-03 16:00:00',
            'title': '重组', 'event_id': 'e1',
        }])
        import_file(seed, tmp_path, source='test')
        target = tmp_path / 'meta' / 'events' / 'events.parquet'
        before_bytes = target.read_bytes()
        before_sha = hashlib.sha256(before_bytes).hexdigest()
        before_frame = load_events(tmp_path)

        batch = _normalized_csv(tmp_path / 'batch.csv', [{
            'ts_code': '600000.SH', 'event_type': '监管处罚',
            'publish_time': '2025-03-05 16:00:00',
            'title': '处罚', 'event_id': 'e2',
        }])
        _inject_write_crash(monkeypatch, fail_on_call=1)
        with pytest.raises(OSError, match='注入写盘中断'):
            import_file(batch, tmp_path, mode='append', source='test')

        assert target.read_bytes() == before_bytes
        assert hashlib.sha256(target.read_bytes()).hexdigest() == before_sha
        frame = load_events(tmp_path)
        assert frame.height == before_frame.height
        assert frame.equals(before_frame)
        assert _leftover_tmp(target.parent) == []


class TestCooldown:
    def test_range_starts_at_t_plus_one(self):
        span = cooldown_range(datetime(2025, 1, 3, 16, 0), TRADING, 5)
        assert span == (date(2025, 1, 6), date(2025, 1, 10))

    def test_range_skips_weekend_announcement(self):
        span = cooldown_range(datetime(2025, 1, 4, 10, 0), TRADING, 5)
        assert span == (date(2025, 1, 6), date(2025, 1, 10))

    def test_range_none_when_calendar_exhausted(self):
        assert cooldown_range(datetime(2025, 1, 15), TRADING, 5) is None

    def test_zone_semantics(self, tmp_path):
        pl.DataFrame({
            'ts_code': ['600000.SH'], 'event_type': ['监管处罚'],
            'publish_time': [datetime(2025, 1, 3, 16, 0)],
            'title': ['处罚'], 'event_id': ['e1'],
        }).write_parquet(tmp_path / 'org.parquet')
        import_file(tmp_path / 'org.parquet', tmp_path, source='test',
                    coverage_start='2025-01-02', coverage_end='2025-01-15')
        store = EventStore(tmp_path)

        # T 当天不冷却（区间从 T+1 开始）
        assert store.status('600000.SH', date(2025, 1, 3), TRADING)['status'] \
            == STATUS_CLEAR
        # T+1 进入冷却，T+N 最后一天仍在冷却，T+N+1 解除
        assert store.status('600000.SH', date(2025, 1, 6), TRADING)['status'] \
            == STATUS_COOLING
        assert store.status('600000.SH', date(2025, 1, 10), TRADING)['status'] \
            == STATUS_COOLING
        assert store.status('600000.SH', date(2025, 1, 13), TRADING)['status'] \
            == STATUS_CLEAR

    def test_coverage_outside_is_unknown(self, tmp_path):
        pl.DataFrame({
            'ts_code': ['600000.SH'], 'event_type': ['监管处罚'],
            'publish_time': [datetime(2025, 1, 3, 16, 0)],
            'title': ['处罚'], 'event_id': ['e1'],
        }).write_parquet(tmp_path / 'org.parquet')
        import_file(tmp_path / 'org.parquet', tmp_path, source='test')
        store = EventStore(tmp_path)
        assert store.status('600000.SH', date(2024, 12, 31), TRADING)['status'] \
            == STATUS_UNKNOWN
        assert store.status('600000.SH', date(2025, 2, 1), TRADING)['status'] \
            == STATUS_UNKNOWN

    def test_missing_table_is_unknown(self, tmp_path):
        store = EventStore(tmp_path)
        assert not store.available
        assert store.status('600000.SH', date(2025, 1, 6), TRADING)['status'] \
            == STATUS_UNKNOWN

    def test_get_event_status_requires_calendar(self, tmp_path):
        with pytest.raises(ValueError, match='交易日历'):
            get_event_status('600000.SH', date(2025, 1, 6), trading_dates=[],
                             store_root=tmp_path)

    def test_blocked_map_matches_status(self, tmp_path: Path):
        pl.DataFrame({
            'ts_code': ['600000.SH'], 'event_type': ['监管处罚'],
            'publish_time': [datetime(2025, 1, 3, 16, 0)],
            'title': ['处罚'], 'event_id': ['e1'],
        }).write_parquet(tmp_path / 'org.parquet')
        import_file(tmp_path / 'org.parquet', tmp_path, source='test',
                    coverage_start='2025-01-02', coverage_end='2025-01-15')
        blocked = EventStore(tmp_path).blocked_map(TRADING)
        assert blocked[date(2025, 1, 6)]['600000.SH']['event_type'] == '监管处罚'
        assert date(2025, 1, 3) not in blocked
        assert date(2025, 1, 10) in blocked
        assert date(2025, 1, 13) not in blocked


class TestReplaceConservation:
    """replace 分支的守恒断言（DG-31）：行数 / 改动行数 / 空值计数。"""

    def test_replace_accounts_for_every_existing_row(self, tmp_path: Path):
        seed = _normalized_csv(tmp_path / 'seed.csv', [
            {'ts_code': '600000.SH', 'event_type': '并购重组',
             'publish_time': '2025-01-03 16:00:00',
             'title': '重组', 'event_id': 'e1'},
            {'ts_code': '000001.SZ', 'event_type': '监管处罚',
             'publish_time': '2025-03-05 16:00:00',
             'title': '处罚', 'event_id': 'e2'},
        ])
        import_file(seed, tmp_path, source='test')
        # e1 内容改写，e2 被替换掉，e3 为新增
        replacement = _normalized_csv(tmp_path / 'new.csv', [
            {'ts_code': '600000.SH', 'event_type': '并购重组',
             'publish_time': '2025-01-03 16:00:00',
             'title': '重组（修订）', 'event_id': 'e1'},
            {'ts_code': '600051.SH', 'event_type': '减持',
             'publish_time': '2025-04-01 16:00:00',
             'title': '减持', 'event_id': 'e3'},
        ])
        info = import_file(replacement, tmp_path, mode='replace', source='test')
        assert info['existing_rows'] == 2
        assert info['existing_retained'] == 0
        assert info['existing_affected'] == 1
        assert info['existing_replaced_out'] == 1
        assert info['rows'] == 2
        frame = load_events(tmp_path)
        assert set(frame['event_id'].to_list()) == {'e1', 'e3'}
        assert frame.filter(pl.col('event_id') == 'e1')['title'][0] == '重组（修订）'

    def test_replace_matches_dry_run_counts(self, tmp_path: Path):
        seed = _normalized_csv(tmp_path / 'seed.csv', [{
            'ts_code': '600000.SH', 'event_type': '并购重组',
            'publish_time': '2025-01-03 16:00:00',
            'title': '重组', 'event_id': 'e1'}])
        import_file(seed, tmp_path, source='test')
        preview = import_file(seed, tmp_path, mode='replace', source='test',
                              dry_run=True)
        assert preview['existing_retained'] == 1
        assert preview['existing_affected'] == 0
        assert load_events(tmp_path).height == 1

    def test_null_count_assertion_fails_when_write_path_makes_nulls(self):
        """反例自测：写路径把 0 个空值变成 N 个，断言必须真的抛错（DG-31）。"""
        existing = _coerce_events(pl.DataFrame({
            'ts_code': ['600000.SH'], 'event_type': ['并购重组'],
            'publish_time': [datetime(2025, 1, 3, 16, 0)],
            'title': ['重组'], 'source': ['test'], 'event_id': ['e1'],
        }))
        incoming = existing.clone()
        # 先证明未篡改时通过
        _assert_replace_conservation(existing, incoming, incoming.clone())
        # 反例一：待写数据没有空值，写盘帧凭空造出 null（pl.coalesce 无兜底）
        tampered = incoming.with_columns(pl.lit(None, dtype=pl.String).alias('title'))
        with pytest.raises(RuntimeError, match='为 title 造出了空值'):
            _assert_replace_conservation(existing, incoming, tampered)
        # 反例二：待写数据自带 null，替换后既有行空值从 0 变成 1
        with_null = incoming.with_columns(pl.lit(None, dtype=pl.String).alias('title'))
        with pytest.raises(RuntimeError, match='空值从 0 行增加到 1 行'):
            _assert_replace_conservation(existing, with_null, with_null.clone())

    def test_row_conservation_assertion_fails_on_lost_rows(self):
        existing = _coerce_events(pl.DataFrame({
            'ts_code': ['600000.SH', '000001.SZ'], 'event_type': ['并购重组', '减持'],
            'publish_time': [datetime(2025, 1, 3, 16, 0), datetime(2025, 3, 5, 16, 0)],
            'title': ['重组', '减持'], 'source': ['test', 'test'],
            'event_id': ['e1', 'e2'],
        }))
        incoming = existing.head(1)
        # 写盘帧凭空多出一行 → 行数不守恒
        with pytest.raises(RuntimeError, match='写盘行数不守恒'):
            _assert_replace_conservation(existing, incoming,
                                        pl.concat([incoming, incoming]))


def _seed_events_for_coverage(root: Path, coverage_end: str) -> None:
    root.mkdir(parents=True, exist_ok=True)
    csv = _normalized_csv(root / '_seed.csv', [{
        'ts_code': '600000.SH', 'event_type': '并购重组',
        'publish_time': '2025-01-06 16:00:00',
        'title': '重组', 'event_id': 'e1',
    }])
    import_file(csv, root, source='test', coverage_start='2025-01-02',
                coverage_end=coverage_end)


class TestCoverageFollowsData:
    """日更覆盖声明必须随数据前移；缺分片时保持原值让巡检继续报错。"""

    def test_end_advances_when_workday_shards_complete(self, tmp_path):
        from tools import update_events as ue

        root = tmp_path / 'store'
        _seed_events_for_coverage(root, coverage_end='2025-01-02')
        shard_dir = tmp_path / 'shards'
        shard_dir.mkdir()
        # 2025-01-04/05 是周末，不要求分片；01-03 与 01-06 必须有
        for day in ('20250103', '20250106'):
            (shard_dir / f'{day}.parquet').write_bytes(b'')

        sync = ue._sync_coverage_end(
            root, load_events(root), shard_dir, [date(2025, 1, 6)], [])

        assert sync['advanced'] is True
        assert sync['end'] == '2025-01-06'
        assert load_coverage(root)['end'] == '2025-01-06'

    def test_end_stays_when_workday_shard_missing(self, tmp_path):
        from tools import update_events as ue

        root = tmp_path / 'store'
        _seed_events_for_coverage(root, coverage_end='2025-01-02')
        shard_dir = tmp_path / 'shards'
        shard_dir.mkdir()
        (shard_dir / '20250106.parquet').write_bytes(b'')

        sync = ue._sync_coverage_end(
            root, load_events(root), shard_dir, [date(2025, 1, 6)], [])

        assert sync['advanced'] is False
        assert sync['missing_shards'] == ['2025-01-03']
        assert load_coverage(root)['end'] == '2025-01-02'

    def test_declaration_lag_still_reported_by_freshness(self, tmp_path):
        """自动前移只消除「声明没跟上」；声明真的滞后时巡检仍判 critical。"""
        from src.data.quality.freshness import _declaration_issues

        root = tmp_path / 'store'
        _seed_events_for_coverage(root, coverage_end='2025-01-02')
        issues = _declaration_issues(root, {
            'path': 'meta/events/coverage.json', 'end_field': 'end',
            'complete_field': 'complete', 'max_lag_days': 30,
        }, date(2025, 2, 15))
        assert any('滞后 44 天' in item for item in issues)

