"""交易日历方案 B：并集 + 台账（日期级例外）回归测试。"""
from __future__ import annotations

import os
import time
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from src.data import trading_calendar
from src.data.trading_calendar import (
    SESSION_LEDGER_REL,
    filter_nontrading_bars,
    get_calendar,
    reset_calendar_cache,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def _clear_cache() -> None:
    reset_calendar_cache()
    yield
    reset_calendar_cache()


def _write_index(root: Path, code: str, days: tuple[date, ...]) -> Path:
    market = code.rsplit('.', 1)[-1].lower()
    path = root / 'quotes' / 'index' / market / f'{code}.parquet'
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({'date': list(days)}, schema={'date': pl.Date}).write_parquet(path)
    return path


def _write_ledger(root: Path, sessions: tuple[date, ...] = (),
                  closed: tuple[date, ...] = ()) -> Path:
    path = root / SESSION_LEDGER_REL
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = ([{'date': d, 'status': 'session'} for d in sessions]
            + [{'date': d, 'status': 'closed'} for d in closed])
    pl.DataFrame(rows, schema={'date': pl.Date, 'status': pl.String}).write_parquet(path)
    return path


def test_union_of_benchmark_members(tmp_path: Path) -> None:
    """并集：两个成员各自的独有日期都必须进日历（不再「第一个非空就停」）。"""
    _write_index(tmp_path, '000001.SH', (date(1991, 9, 27), date(1991, 9, 30)))
    _write_index(tmp_path, '399001.SZ', (date(1991, 9, 30), date(1991, 10, 5)))
    _write_ledger(tmp_path, closed=(date(1991, 10, 12),))

    cal = get_calendar(tmp_path, as_of=date(1991, 10, 20))
    assert cal.authoritative_dates() == (
        date(1991, 9, 27), date(1991, 9, 30), date(1991, 10, 5))
    assert cal.source == 'local_index:union(2)+ledger1'


def test_ledger_session_fills_calendar_gap(tmp_path: Path) -> None:
    """台账 session 补齐指数并集给不出的日期（1991 深市周六 / 1992 漏输出）。"""
    _write_index(tmp_path, '000001.SH', (date(1991, 9, 27), date(1991, 9, 30)))
    _write_ledger(tmp_path, sessions=(date(1991, 9, 28),))

    cal = get_calendar(tmp_path, as_of=date(1991, 10, 5))
    assert date(1991, 9, 28) in cal.dates
    assert cal.authoritative_end == date(1991, 9, 30)
    assert cal.source == 'local_index:union(1)+ledger1'


def test_ledger_closed_beats_index_bar(tmp_path: Path) -> None:
    """台账 closed 优先级最高：指数当日有 bar 也必须剔除（排除表唯一特权）。"""
    _write_index(tmp_path, '000001.SH',
                 (date(1991, 9, 27), date(1991, 9, 30), date(1991, 10, 5)))
    _write_ledger(tmp_path, closed=(date(1991, 9, 30),))

    cal = get_calendar(tmp_path, as_of=date(1991, 10, 10))
    assert date(1991, 9, 30) not in cal.dates
    assert cal.authoritative_dates() == (date(1991, 9, 27), date(1991, 10, 5))


def test_missing_ledger_raises_instead_of_falling_back(tmp_path: Path) -> None:
    """台账缺失不得回落成「只读 000001.SH」（DG-2）。"""
    _write_index(tmp_path, '000001.SH', (date(1991, 9, 27),))
    with pytest.raises(RuntimeError) as excinfo:
        get_calendar(tmp_path, as_of=date(1991, 10, 5))
    assert '台账缺失或为空' in str(excinfo.value)


def test_empty_ledger_raises(tmp_path: Path) -> None:
    _write_index(tmp_path, '000001.SH', (date(1991, 9, 27),))
    path = tmp_path / SESSION_LEDGER_REL
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(schema={'date': pl.Date, 'status': pl.String}).write_parquet(path)
    with pytest.raises(RuntimeError) as excinfo:
        get_calendar(tmp_path, as_of=date(1991, 10, 5))
    assert '台账缺失或为空' in str(excinfo.value)


def test_cache_invalidates_when_ledger_changes(tmp_path: Path) -> None:
    """缓存 key 必须含台账 mtime：台账比指数晚写入时旧日历不得命中。"""
    _write_index(tmp_path, '000001.SH', (date(2026, 9, 29), date(2026, 9, 30)))
    path = _write_ledger(tmp_path, closed=(date(2026, 10, 3),))
    first = get_calendar(tmp_path, as_of=date(2026, 11, 6))
    assert first.authoritative_end == date(2026, 9, 30)

    path = _write_ledger(tmp_path, closed=(date(2026, 10, 3),),
                         sessions=(date(2026, 10, 8),))
    bumped = time.time() + 2
    os.utime(path, (bumped, bumped))
    second = get_calendar(tmp_path, as_of=date(2026, 11, 6))
    assert second.authoritative_end == date(2026, 10, 8)


def test_weekday_fallback_needs_no_ledger(tmp_path: Path) -> None:
    """全无指数文件时仍走工作日近似（退化的是「所有源都不可用」）。"""
    cal = get_calendar(tmp_path, as_of=date(2026, 11, 6))
    assert cal.source == 'weekday_fallback'
    assert cal.authoritative_end is None


def test_filter_falls_back_to_single_index_without_ledger(tmp_path: Path) -> None:
    """台账缺失时派生层过滤改用单指数日历兜底（权威口径仍按 DG-2 报错）。"""
    _write_index(tmp_path, '000001.SH', (date(2026, 1, 5), date(2026, 1, 7)))
    frame = pl.DataFrame({
        'ts_code': ['600000.SH', '600000.SH'],
        'trade_date': [date(2026, 1, 5), date(2026, 1, 6)],
    })
    out = filter_nontrading_bars(frame, tmp_path)
    assert out['trade_date'].to_list() == [date(2026, 1, 5)]
    with pytest.raises(RuntimeError):
        get_calendar(tmp_path, as_of=date(2026, 1, 7))


def test_filter_fallback_keeps_dates_outside_index_span(tmp_path: Path) -> None:
    """兜底日历只覆盖指数首末日之间：区间外无证据，一律保留。"""
    _write_index(tmp_path, '000001.SH', (date(2026, 1, 5), date(2026, 1, 7)))
    frame = pl.DataFrame({
        'ts_code': ['600000.SH', '600000.SH'],
        'trade_date': [date(2025, 12, 31), date(2026, 1, 6)],
    })
    out = filter_nontrading_bars(frame, tmp_path)
    # 2025-12-31 在指数首日之前（区间外）保留；2026-01-06 在区间内且非交易日剔除
    assert out['trade_date'].to_list() == [date(2025, 12, 31)]


def test_filter_reads_index_only_once(tmp_path: Path, monkeypatch) -> None:
    """历法按 root 缓存：逐 code 过滤不再重复读基准指数文件。"""
    _write_index(tmp_path, '000001.SH', (date(2026, 1, 5), date(2026, 1, 6)))
    calls: list[str] = []
    original = trading_calendar._read_index_dates

    def _counted(root: Path, code: str):
        calls.append(code)
        return original(root, code)

    monkeypatch.setattr(trading_calendar, '_read_index_dates', _counted)

    def _filter_once() -> None:
        filter_nontrading_bars(pl.DataFrame({
            'ts_code': ['600000.SH'],
            'trade_date': [date(2026, 1, 5)],
        }), tmp_path)

    _filter_once()
    first_round = len(calls)
    _filter_once()
    _filter_once()
    assert len(calls) == first_round


def test_registry_has_no_runtime_consumer() -> None:
    """DG-1：registry 退役后运行期零引用，台账是唯一一份日期级裁定。"""
    offenders = [
        path.relative_to(PROJECT_ROOT).as_posix()
        for path in (PROJECT_ROOT / 'src').rglob('*.py')
        if 'weekend_calendar_registry' in path.read_text(encoding='utf-8')
    ]
    assert offenders == [], offenders


def test_session_ledger_read_only_by_calendar_module() -> None:
    """台账运行期读取方只有日历模块与只读消费方 l0_health。

    ``src/data/dataset_contracts.py`` / ``src/data/quality/dataset_cadence.py``
    只登记写入契约与频率元数据（路径/列/dtype/命令字符串），不读取台账内容，
    故不计为读取方（2026-11-22 契约接入、2026-11-29 频率登记后出现）。
    ``src/data/quality/l0_health.py`` 的 A12（日期覆盖无洞）只读台账的
    session/kind 用于解释差异日，不写台账（2026-11-23 随 A11-A14 固化接入）。
    ``src/data/manifest_semantics.py`` 只在语义侧车文本里引用台账路径，是
    纯字符串常量表，不读取台账内容（2026-12-12 随 trading_calendar 语义四项接入）。
    ``src/data/industry_pit_probe.py`` 只定义路径常量 ``SESSION_LEDGER_REL`` 并
    在 docstring 说明台账仅记例外日，交易日实际经 ``trading_calendar.get_calendar``
    取得，全程不读写台账文件（2026-12-22 行业 PIT 月末快照修正时接入）。
    """
    #: 只登记契约/频率/语义文本、不读内容的元数据模块
    registry_only = {
        'src/data/dataset_contracts.py',
        'src/data/quality/dataset_cadence.py',
        'src/data/manifest_semantics.py',
        'src/data/industry_pit_probe.py',
    }
    consumers = [
        path.relative_to(PROJECT_ROOT).as_posix()
        for path in (PROJECT_ROOT / 'src').rglob('*.py')
        if 'session_ledger' in path.read_text(encoding='utf-8')
    ]
    readers = [rel for rel in consumers if rel not in registry_only]
    assert readers == ['src/data/trading_calendar.py',
                       'src/data/quality/l0_health.py'], consumers
    #: 新白名单条目自证：只定义路径常量、经 get_calendar 取交易日，不读写台账
    probe_src = (PROJECT_ROOT / 'src/data/industry_pit_probe.py').read_text(encoding='utf-8')
    assert 'SESSION_LEDGER_REL = Path(' in probe_src
    assert 'read_parquet(SESSION_LEDGER_REL' not in probe_src
    assert 'write_parquet(SESSION_LEDGER_REL' not in probe_src
    assert 'get_calendar' in probe_src
