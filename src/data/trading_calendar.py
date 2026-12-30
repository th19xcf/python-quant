#!/usr/bin/env python3

r"""统一 A 股交易日历（本地基准指数为权威来源）。

背景
====
项目里此前至少有四套互不相干的「交易日」口径：

- ``quality/freshness.py``：周一至周五近似，手工在
  ``freshness_config.json`` 的 ``defaults.holidays`` 里排除法定节假日；
- ``quality/clean_set.py``：直接读 ``quotes/index/sh/000001.SH.parquet`` 的
  ``date`` 列；
- ``quality/tradable_universe.py``：读 ``000001.SH`` / ``000300.SH`` 并转成
  ``np.datetime64[D]`` 的 int64 天数；
- ``data/events.py``：要求调用方显式传入交易日历，否则直接抛错。

结果同一天在不同模块里可能是/不是交易日，节假日还要靠人工维护。本模块把
口径收口到一处：**以本地基准指数的实际交易日为权威**，只有在基准文件
缺失/不可读时才退化为「工作日 − 配置节假日」近似，并显式暴露退化状态。

口径（方案 B，2026-11-13）
==========================
日期集 = ``∪ BENCHMARK_CODES``（5 个指数）的实际日期 ``∪`` 台账
``status=session`` ``−`` 台账 ``status=closed``。

台账 ``meta/trading_calendar/session_ledger.parquet`` 只登记「指数并集给不出的
裁定」——1991 深市周六开市、1992 上游漏输出的 session、基金净值占位周末、
1992-02-01 未决日，共 73 行；普通交易日由并集规则给出，不落表。台账缺失时
直接报错，不回落成「只读 000001.SH」。日期级与行级职责分开：该 ``(ts_code, date)``
bar 是否可用另由 ``docs/evidence/g112_nontrading_bars/nontrading_bars_verdict.csv``
裁定——**日历含该日 ≠ 该 bar 有效**。

约定
====
- ``count(start, end)`` 统计半开区间 ``(start, end]`` 的交易日数——与
  ``freshness._count_trading_days`` 的历史口径一致；
- ``between(start, end)`` 返回闭区间 ``[start, end]`` 的交易日；
- 权威日历末端之后**不再用工作日近似补齐**：该段只能由官方未来交易日历
  ``meta/trading_calendar/official_future.parquet``（``tools/build_trading_calendar.py``
  生成）补齐。官方日历也未覆盖的日期判为「未覆盖」，``is_trading_day`` 返回
  ``False``、``trading_status`` 返回未覆盖且告警，两档编排走保守分支（维护档），
  不再把未来工作日节假日静默当成交易日。
- 官方来源尚未发布时，可由 ``src/data/provisional_calendar.py`` 生成
  ``meta/trading_calendar/provisional_future.json``（``provisional=true`` +
  ``source``）补在官方覆盖终点之后；provisional 段每日告警，且其中的
  ``uncertain_dates`` 一律按休市处理，不默认成交易日。官方来源覆盖同一日期后
  provisional 自动让位。
- 全退化（本地基准指数缺失）时仍退化为「工作日 − 配置节假日」近似，并在
  ``source='weekday_fallback'`` 与告警里显式标明，不影响既有巡检行为。

只读：不写 ``data/**``，缓存按基准文件 ``st_mtime_ns`` + 观察日 + 节假日集合
失效，不会把过期日历一直留在内存里。
"""

from __future__ import annotations

import argparse
import contextlib
import json
import sys
from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Iterable

import numpy as np
import polars as pl
from loguru import logger
from polars.exceptions import PolarsError

from src.data.local_store.paths import default_store_root, quote_symbol_paths

#: 权威日历成员指数（取**并集**，不再「第一个非空就停」）。
#: 单取 000001.SH 会漏掉深市 1991 年的周六 session 与 1992 年上游漏输出日。
BENCHMARK_CODES: tuple[str, ...] = (
    '000001.SH', '399001.SZ', '399002.SZ', '399003.SZ', '000300.SH')
#: 日期级例外台账（唯一一份裁定；普通交易日不落表）。见 tools/build_session_ledger.py。
SESSION_LEDGER_REL = Path('meta') / 'trading_calendar' / 'session_ledger.parquet'
#: 官方未来交易日历（唯一未来覆盖来源）。见 tools/build_trading_calendar.py。
OFFICIAL_FUTURE_REL = (
    Path('meta') / 'trading_calendar' / 'official_future.parquet')
#: 临时未来交易日历（provisional）。官方公告/接口未发布前的过渡来源，
#: 表内 ``provisional=true`` 与 ``source`` 必须能与官方日历区分。见
#: src/data/provisional_calendar.py。
PROVISIONAL_FUTURE_REL = (
    Path('meta') / 'trading_calendar' / 'provisional_future.json')
#: 近似日历的起点（覆盖沪深交易所开市）。
FALLBACK_START = date(1990, 1, 1)
#: 近似尾部向前延伸的天数（覆盖未来一年的巡检/回测窗口）。
FUTURE_HORIZON_DAYS = 366
#: 节假日配置沿用 freshness registry，避免维护两份节假日清单。
HOLIDAY_CONFIG = Path(__file__).parent / 'quality' / 'freshness_config.json'
#: 官方未来日历剩余覆盖告警阈值：交易日与自然日取小值，低于该值按 A 类告警。
COVERAGE_WARN_DAYS = 30
#: 权威段停滞阈值：权威段末日（基准指数实际交易日）距今超过该天数仍无推进，
#: 覆盖报告里的 provisional 提示升级为 warning。取 30 天的理由：交易所年度休市
#: 安排通常在上一年 12 月中下旬发布（国务院 2027 年节假日安排 2026-11-05 已发布），
#: 一个自然月内权威段应有推进；超过一个月即说明采集侧停更或官方安排缺位。
AUTHORITATIVE_STALE_WARN_DAYS = 30

_CACHE: dict[tuple[str, tuple[int, ...], int, str], TradingCalendar] = {}


# 刻意保留：与 utils.dates.as_date 不同——np.datetime64/非字符串一律返回 None且不 strip（映射输入口径），故不合并。
def _as_date(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        with contextlib.suppress(ValueError):
            return date.fromisoformat(value[:10])
    return None


def _weekday_dates(start: date, end: date,
                   holidays: frozenset[date]) -> tuple[date, ...]:
    """闭区间 [start, end] 内的工作日，剔除 holidays。"""
    if end < start:
        return ()
    out: list[date] = []
    cursor = start
    while cursor <= end:
        if cursor.weekday() < 5 and cursor not in holidays:
            out.append(cursor)
        cursor += timedelta(days=1)
    return tuple(out)


def _index_paths(root: Path, ts_code: str) -> tuple[Path, ...]:
    """基准指数行情的读路径（深度随布局开关：旧布局单件，新布局 history + current）。"""
    market = ts_code.rsplit('.', 1)[-1].lower() if '.' in ts_code else 'sh'
    return quote_symbol_paths(root, 'index', market, ts_code)


def _read_index_dates(root: Path, ts_code: str) -> tuple[date, ...]:
    """读取基准指数实际交易日；文件缺失/损坏返回空元组。"""
    paths = [path for path in _index_paths(root, ts_code) if path.is_file()]
    if not paths:
        return ()
    values: list[date | None] = []
    try:
        for path in paths:
            frame = pl.read_parquet(path, columns=['date'])
            values.extend(_as_date(v) for v in frame['date'].to_list())
        parsed = sorted({v for v in values if v is not None})
    except (OSError, ValueError, TypeError, PolarsError) as exc:
        logger.warning(f'[calendar] 基准指数日历读取失败 {paths}: {exc}')
        return ()
    return tuple(parsed)


def configured_holidays(path: Path | None = None) -> frozenset[date]:
    """从 freshness registry 读取 ``defaults.holidays``（单一节假日来源）。"""
    target = path or HOLIDAY_CONFIG
    try:
        raw = json.loads(target.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        logger.debug(f'[calendar] 节假日配置不可读，按空集合处理: {exc}')
        return frozenset()
    items = raw.get('defaults', {}).get('holidays', []) or []
    parsed = {_as_date(item) for item in items}
    return frozenset(d for d in parsed if d is not None)


def _read_official_future(root: Path) -> tuple[date, ...]:
    """读取官方未来交易日历；缺失/损坏/为空返回空元组（不静默近似）。"""
    path = root / OFFICIAL_FUTURE_REL
    if not path.is_file():
        return ()
    try:
        frame = pl.read_parquet(path, columns=['trade_date'])
        values = [_as_date(v) for v in frame['trade_date'].to_list()]
        parsed = sorted({v for v in values if v is not None})
    except (OSError, ValueError, TypeError, PolarsError) as exc:
        logger.warning(f'[calendar] 官方未来交易日历读取失败 {path}: {exc}')
        return ()
    return tuple(parsed)


def _read_provisional_future(
        root: Path) -> tuple[tuple[date, ...], frozenset[date], str | None]:
    """读取 provisional 临时日历；缺失/损坏/未标记 ``provisional=true`` 返回空。

    临时日历不是官方数据：文件内必须显式 ``provisional=true`` 且带 ``source``
    来源标识，否则整份拒绝，避免把推测结果当成官方覆盖。
    """
    path = root / PROVISIONAL_FUTURE_REL
    if not path.is_file():
        return (), frozenset(), None
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        logger.warning(f'[calendar] provisional 日历不可读 {path}: {exc}')
        return (), frozenset(), None
    if not isinstance(payload, dict) or not payload.get('provisional'):
        logger.warning(
            f'[calendar] provisional 日历缺少 provisional=true 标记，拒绝采用: {path}')
        return (), frozenset(), None

    def _parse(items: Any) -> set[date]:
        picked: set[date] = set()
        for item in items or []:
            raw = item.get('date') if isinstance(item, dict) else item
            day = _as_date(raw)
            if day is not None:
                picked.add(day)
        return picked

    dates = _parse(payload.get('trading_dates'))
    uncertain = _parse(payload.get('uncertain_dates'))
    source = str(payload.get('source') or 'provisional:unknown')
    return tuple(sorted(dates)), frozenset(uncertain), source


@dataclass(frozen=True)
class TradingCalendar:
    """升序交易日序列 + 来源与置信度标记。"""

    dates: tuple[date, ...]
    source: str
    authoritative_end: date | None
    approx_from: date | None
    holidays: frozenset[date] = frozenset()
    #: 日历确认覆盖的最后一天；``None`` 表示全退化近似、不做覆盖上限限制。
    coverage_end: date | None = None
    #: 官方来源确认覆盖的最后一天（不含 provisional 段）。
    official_coverage_end: date | None = None
    #: 是否仍在使用 provisional 临时日历。
    provisional: bool = False
    #: provisional 来源标识（如 ``provisional:gov_cn_2027_notice``）。
    provisional_source: str | None = None
    #: provisional 中无法确定、按休市处理的工作日（不得默认成交易日）。
    uncertain_dates: frozenset[date] = frozenset()

    @property
    def is_authoritative(self) -> bool:
        """是否至少有一段来自本地基准指数的真实交易日。"""
        return self.authoritative_end is not None

    def covers(self, day: date) -> bool:
        """日期是否落在日历覆盖范围内（全退化近似时不设上限）。"""
        return self.coverage_end is None or day <= self.coverage_end

    def authoritative_dates(self) -> tuple[date, ...]:
        """只返回权威段（不含近似尾部）。全退化时返回空元组。"""
        if self.authoritative_end is None:
            return ()
        return tuple(d for d in self.dates if d <= self.authoritative_end)

    def between(self, start: date, end: date) -> tuple[date, ...]:
        """闭区间 [start, end] 内的交易日。"""
        if end < start:
            return ()
        return self.dates[bisect_left(self.dates, start):bisect_right(self.dates, end)]

    def count(self, start: date, end: date) -> int:
        """半开区间 (start, end] 内的交易日数。"""
        if end <= start:
            return 0
        return bisect_right(self.dates, end) - bisect_right(self.dates, start)

    def is_trading_day(self, day: date) -> bool:
        index = bisect_left(self.dates, day)
        return index < len(self.dates) and self.dates[index] == day

    def previous(self, day: date, *, inclusive: bool = False) -> date | None:
        """不晚于 day 的最近交易日（inclusive=True 时允许返回 day 本身）。"""
        index = bisect_right(self.dates, day) if inclusive else bisect_left(self.dates, day)
        return self.dates[index - 1] if index > 0 else None

    def next(self, day: date, *, inclusive: bool = False) -> date | None:
        """不早于 day 的最近交易日（inclusive=True 时允许返回 day 本身）。"""
        index = bisect_left(self.dates, day) if inclusive else bisect_right(self.dates, day)
        return self.dates[index] if index < len(self.dates) else None


def _read_session_ledger(root: Path) -> tuple[tuple[date, ...], tuple[date, ...]]:
    """读取台账的 ``(session_dates, closed_dates)``。

    台账是日期级例外的唯一裁定（DG-1）。缺失或为空时直接报错，**不回落**成
    「只读 000001.SH」：那会让 1991 深市周六 session 与 1992 上游漏输出日
    静默消失，正是 2026-11 阶段一缺陷的形态（DG-2）。
    """
    path = root / SESSION_LEDGER_REL
    if not path.is_file():
        raise RuntimeError(f'交易日台账缺失或为空: {path}')
    try:
        frame = pl.read_parquet(path, columns=['date', 'status'])
    except (OSError, ValueError, TypeError, PolarsError) as exc:
        raise RuntimeError(f'交易日台账不可读: {path}: {exc}') from exc
    if frame.is_empty():
        raise RuntimeError(f'交易日台账缺失或为空: {path}')

    def _pick(status: str) -> tuple[date, ...]:
        picked = {_as_date(v) for v, s in
                  zip(frame['date'].to_list(), frame['status'].to_list(), strict=False)
                  if s == status}
        return tuple(sorted(d for d in picked if d is not None))

    return _pick('session'), _pick('closed')


def _build(root: Path, as_of: date,
           holidays: frozenset[date]) -> TradingCalendar:
    horizon = as_of + timedelta(days=FUTURE_HORIZON_DAYS)
    members: list[str] = []
    union: set[date] = set()
    for code in BENCHMARK_CODES:
        dates = _read_index_dates(root, code)
        if dates:
            members.append(code)
            union.update(dates)

    if not union:
        logger.warning(
            '[calendar] 本地基准指数日历不可用，退化为「工作日 − 配置节假日」近似；'
            '节假日漏配会直接导致新鲜度/缺口统计偏差'
        )
        return TradingCalendar(
            dates=_weekday_dates(FALLBACK_START, horizon, holidays),
            source='weekday_fallback',
            authoritative_end=None,
            approx_from=FALLBACK_START,
            holidays=holidays,
        )

    sessions, closed = _read_session_ledger(root)
    # 台账 closed 优先级最高：即便指数当日有 bar 也剔除；session 补齐并集缺口。
    merged = sorted((union | set(sessions)) - set(closed))
    if not merged:
        raise RuntimeError('交易日台账排除后日历为空，检查 status=closed 是否误标')

    authoritative_end = merged[-1]
    # 未来段只认官方未来交易日历；官方未覆盖的日期不再按工作日静默近似。
    official = tuple(d for d in _read_official_future(root)
                     if d > authoritative_end)
    official_end = official[-1] if official else None
    # provisional 只补在官方覆盖终点之后；官方一旦覆盖到同一日期，临时段自动让位。
    prov_dates, prov_uncertain, prov_source = _read_provisional_future(root)
    prov_boundary = official_end or authoritative_end
    prov_dates = tuple(d for d in prov_dates if d > prov_boundary)
    prov_uncertain = frozenset(d for d in prov_uncertain if d > prov_boundary)
    provisional = bool(prov_dates)

    if provisional:
        coverage_end = max(prov_boundary, prov_dates[-1])
        logger.warning(
            f'[calendar] 正在使用 provisional 临时日历（来源 {prov_source}），'
            f'交易覆盖延至 {coverage_end.isoformat()}；官方覆盖止于 '
            f'{official_end.isoformat() if official_end else "无"}，'
            '交易所公告/接口更新后由 official_future 替换')
    elif official_end is not None:
        coverage_end = official_end
        logger.info(
            f'[calendar] 权威日历止于 {authoritative_end.isoformat()}，'
            f'官方未来日历补齐至 {coverage_end.isoformat()}（{len(official)} 天）')
    else:
        coverage_end = authoritative_end
        logger.warning(
            f'[calendar] 官方未来交易日历缺失、过期或不覆盖 {authoritative_end.isoformat()} '
            '之后日期：该段判为「未覆盖」，两档编排走保守维护档；'
            '请运行 tools/build_trading_calendar.py --apply 更新官方日历')

    approx_from = (official[0] if official
                   else (prov_dates[0] if prov_dates else None))
    return TradingCalendar(
        dates=tuple(merged) + official + prov_dates,
        source=(f'local_index:union({len(members)})+ledger'
                f'{len(sessions) + len(closed)}'
                + (f'+official_future{len(official)}' if official else '')
                + (f'+provisional{len(prov_dates)}' if provisional else '')),
        authoritative_end=authoritative_end,
        approx_from=approx_from,
        holidays=holidays,
        coverage_end=coverage_end,
        official_coverage_end=official_end,
        provisional=provisional,
        provisional_source=prov_source if provisional else None,
        uncertain_dates=prov_uncertain,
    )


def _cache_key(root_path: Path, as_of: date,
               hs: frozenset[date] | None = None) -> tuple[str, tuple[int, ...], int, str]:
    """日历缓存 key：root + 全部来源文件 mtime + 观察日 + 节假日集合。"""
    hs = configured_holidays() if hs is None else hs
    stamps: list[int] = []
    for code in BENCHMARK_CODES:
        stamps.extend(path.stat().st_mtime_ns if path.is_file() else -1
                      for path in _index_paths(root_path, code))
    ledger = root_path / SESSION_LEDGER_REL
    # 台账必须进 key：它与指数同目录、常常更晚写入，只取 max(stamps) 会漏失效。
    stamps.append(ledger.stat().st_mtime_ns if ledger.is_file() else -1)
    official = root_path / OFFICIAL_FUTURE_REL
    # 官方未来日历同样必须进 key：它是未来段唯一来源，更新后旧日历不得命中。
    stamps.append(official.stat().st_mtime_ns if official.is_file() else -1)
    provisional = root_path / PROVISIONAL_FUTURE_REL
    # provisional 可能先于官方更新，也必须进 key。
    stamps.append(provisional.stat().st_mtime_ns if provisional.is_file() else -1)
    return (str(root_path), tuple(stamps), as_of.toordinal(),
            ','.join(sorted(d.isoformat() for d in hs)))


def get_calendar(root: Path | str | None = None, *, as_of: date | None = None,
                 holidays: Iterable[date] | None = None,
                 refresh: bool = False) -> TradingCalendar:
    """取得交易日历（进程内按文件 mtime / 观察日 / 节假日缓存）。"""
    root_path = Path(root) if root is not None else default_store_root()
    today = as_of or date.today()
    hs = (frozenset(holidays) if holidays is not None
          else configured_holidays())
    key = _cache_key(root_path, today, hs)
    if not refresh and key in _CACHE:
        return _CACHE[key]
    calendar = _build(root_path, today, hs)
    _CACHE[key] = calendar
    return calendar


def reset_calendar_cache() -> None:
    """清空缓存（测试或基准文件被替换后调用）。"""
    _CACHE.clear()
    _FILTER_CACHE.clear()


def coverage_status(root: Path | str | None = None, *,
                    as_of: date | None = None) -> dict[str, Any]:
    """官方未来交易日历的剩余覆盖诊断（只读，供日更告警与一致性巡检消费）。

    日历超出 ``coverage_end`` 后 ``trading_status`` 判「未覆盖」、两档编排静默
    落到保守维护档；本函数把剩余窗口显式量化，供日更在到期前告警。

    返回 ``authoritative_end`` / ``coverage_end`` / ``official_coverage_end`` /
    ``provisional`` / ``provisional_source`` / ``provisional_days`` /
    ``provisional_range`` / ``provisional_notice`` / ``authoritative_stale_days`` /
    ``notice_level`` / ``remaining_natural_days`` / ``remaining_trading_days`` /
    ``covered`` / ``warning`` / ``detail``。

    ``authoritative_end``（权威段末日，交易所确证）与 ``coverage_end``（含推算段
    的覆盖末日）分开给出，避免「覆盖到 2027-12-31」被误读成官方已确证；
    provisional 段存在时 ``provisional_notice`` 给出明确提示（不升级为 error），
    ``authoritative_end`` 停滞超过 ``AUTHORITATIVE_STALE_WARN_DAYS`` 天时
    ``notice_level`` 升为 ``warning`` 且 ``warning`` 置真。
    ``coverage_end`` 为 ``None`` 表示全退化近似、不设覆盖上限，此时
    ``warning`` 恒为 ``False``。
    """
    today = as_of or date.today()
    calendar = get_calendar(root, as_of=today)
    end = calendar.coverage_end
    official_end = calendar.official_coverage_end
    auth_end = calendar.authoritative_end
    auth_stale_days = (today - auth_end).days if auth_end else None
    payload: dict[str, Any] = {
        'as_of': today.isoformat(),
        'source': calendar.source,
        'authoritative_end': auth_end.isoformat() if auth_end else None,
        'coverage_end': None,
        'official_coverage_end': None,
        'remaining_natural_days': None,
        'remaining_trading_days': None,
        'official_remaining_natural_days': None,
        'official_remaining_trading_days': None,
        'covered': True,
        'provisional': calendar.provisional,
        'provisional_source': calendar.provisional_source,
        'provisional_days': 0,
        'provisional_range': None,
        'provisional_notice': None,
        'authoritative_stale_days': auth_stale_days,
        'notice_level': None,
        'uncertain_dates': sorted(d.isoformat() for d in calendar.uncertain_dates),
        'warning': False,
    }
    if end is None:
        payload['detail'] = '交易日历为全退化近似，无覆盖终点可判'
        return payload
    natural = (end - today).days
    trading = calendar.count(today, end)
    covered = calendar.covers(today)
    # 官方覆盖终点的到期检测继续生效；provisional 在用期间另加一条告警。
    official_natural = ((official_end - today).days
                        if official_end else natural)
    official_trading = (calendar.count(today, official_end)
                        if official_end else trading)
    stale = (auth_stale_days is not None
             and auth_stale_days > AUTHORITATIVE_STALE_WARN_DAYS)
    payload.update({
        'coverage_end': end.isoformat(),
        'official_coverage_end': (
            official_end.isoformat() if official_end else None),
        'remaining_natural_days': natural,
        'remaining_trading_days': trading,
        'official_remaining_natural_days': official_natural,
        'official_remaining_trading_days': official_trading,
        'covered': covered,
        'warning': (min(official_natural, official_trading) < COVERAGE_WARN_DAYS
                    or calendar.provisional
                    or stale),
    })
    if calendar.provisional:
        boundary = official_end or auth_end
        prov = tuple(d for d in calendar.dates
                     if boundary is None or d > boundary)
        if prov:
            payload['provisional_days'] = len(prov)
            payload['provisional_range'] = {
                'start': prov[0].isoformat(), 'end': prov[-1].isoformat()}
            payload['provisional_notice'] = (
                f'provisional 临时段 {prov[0].isoformat()}～{prov[-1].isoformat()} '
                f'共 {len(prov)} 个交易日，来源 {calendar.provisional_source}'
                '（按国务院节假日通知推算，非交易所确证）；'
                f'权威段止于 {auth_end.isoformat() if auth_end else "无"}；'
                '待交易所年度休市公告发布后由 official_future 替换，'
                '该段按临时口径使用，不升级为 error')
        payload['notice_level'] = 'warning' if stale else 'info'
    elif stale:
        payload['notice_level'] = 'warning'
    where = ('已超出覆盖终点（判未覆盖，两档走维护档）'
             if not covered else '覆盖内')
    if calendar.provisional:
        payload['detail'] = (
            f'正在使用 provisional 临时日历（来源 {calendar.provisional_source}），'
            f'权威段止于 {auth_end.isoformat() if auth_end else "无"}，'
            f'交易覆盖延至 {end.isoformat()}（{where}）；官方覆盖止于 '
            f'{official_end.isoformat() if official_end else "无"}，'
            f'官方剩余 {official_trading} 个交易日 / {official_natural} 个自然日；'
            '交易所休市公告/接口更新后运行 tools/build_trading_calendar.py --apply '
            '替换为官方日历')
    else:
        payload['detail'] = (
            f'官方未来交易日历覆盖至 {end.isoformat()}，截至 {today.isoformat()} '
            f'剩余 {trading} 个交易日 / {natural} 个自然日（{where}；'
            f'阈值 {COVERAGE_WARN_DAYS} 天，到期前运行 '
            'tools/build_trading_calendar.py --apply 更新）')
    return payload


#: G-112 行级裁定表（``keep`` = 真实成交、``drop`` = 剔除；日历含该日 ≠ 该 bar 有效）。
NONTRADING_VERDICT_REL = (
    Path('docs') / 'evidence' / 'g112_nontrading_bars' / 'nontrading_bars_verdict.csv')
_VERDICT_LOADED = False
_VERDICT_KEEP: frozenset[tuple[str, date]] | None = None


def nontrading_bar_keep() -> frozenset[tuple[str, date]] | None:
    """读 G-112 裁定表的 ``keep`` 集合；表不可读时返回 ``None``（调用方跳过过滤）。"""
    global _VERDICT_LOADED, _VERDICT_KEEP
    if _VERDICT_LOADED:
        return _VERDICT_KEEP
    path = Path(__file__).resolve().parents[2] / NONTRADING_VERDICT_REL
    _VERDICT_LOADED = True
    try:
        frame = pl.read_csv(path, try_parse_dates=True)
        keep = frame.filter(pl.col('verdict') == 'keep')
        pairs = {(str(c), _as_date(d)) for c, d in
                 zip(keep['ts_code'].to_list(), keep['date'].to_list(), strict=False)}
        _VERDICT_KEEP = frozenset((c, d) for c, d in pairs if d is not None)
    except (OSError, ValueError, TypeError, PolarsError) as exc:
        logger.warning(f'[calendar] 行级裁定表不可读，派生层不做行级过滤: {path}: {exc}')
        _VERDICT_KEEP = None
    return _VERDICT_KEEP


#: 台账缺失时派生层过滤的兜底指数：单条指数日线即给出全市场交易日。
FALLBACK_INDEX_CODE = '000001.SH'
#: 派生层过滤日历缓存（root + 基准文件 mtime + 观察日）。
_FILTER_CACHE: dict[tuple[str, tuple[int, ...], int, str], _FilterCalendar | None] = {}
_EPOCH_ORDINAL = date(1970, 1, 1).toordinal()


@dataclass(frozen=True)
class _FilterCalendar:
    """派生层过滤用日历：交易日序数数组（自 1970-01-01 起的天数，升序）。

    ``bounded`` 为真表示这是「单指数兜底」日历：它只覆盖该指数日线首末日之间
    的区间，区间之外没有证据，过滤时一律保留，避免把真实成交误删。
    """

    source: str
    days: tuple[date, ...]
    ordinals: np.ndarray
    bounded: bool = False


def _ordinals(days: Iterable[date]) -> np.ndarray:
    return np.array([d.toordinal() - _EPOCH_ORDINAL for d in days], dtype=np.int64)


def _single_index_dates(root: Path) -> tuple[str, tuple[date, ...]] | None:
    """只读一条基准指数（优先 000001.SH）的日线日期，供台账缺失时兜底。"""
    order = (FALLBACK_INDEX_CODE,) + tuple(
        code for code in BENCHMARK_CODES if code != FALLBACK_INDEX_CODE)
    for code in order:
        dates = _read_index_dates(root, code)
        if dates:
            return code, dates
    return None


def _filter_calendar(root: Path, as_of: date) -> _FilterCalendar | None:
    """派生层过滤日历（进程内按 root + 基准文件 mtime 缓存，全程只读一次）。

    台账缺失时 ``get_calendar`` 按 DG-2 直接报错，逐 code 调用会每次都重读全部
    基准指数文件。派生层过滤不需要权威例外，改由单条指数序列推日历并缓存；
    ``get_calendar`` 的权威口径（台账缺失即报错）不受影响。
    """
    key = _cache_key(root, as_of)
    if key in _FILTER_CACHE:
        return _FILTER_CACHE[key]
    calendar: _FilterCalendar | None = None
    try:
        cal = get_calendar(root, as_of=as_of)
    except RuntimeError as exc:
        picked = _single_index_dates(root)
        if picked is None:
            logger.warning(f'[calendar] 台账缺失且基准指数不可用，跳过派生层过滤: {exc}')
        else:
            code, dates = picked
            calendar = _FilterCalendar(
                f'local_index_single({code})', dates, _ordinals(dates), bounded=True)
            logger.warning(
                f'[calendar] 交易日台账缺失（{exc}），派生层过滤改用单指数日历兜底：'
                f'{code} 共 {len(dates)} 个交易日；台账恢复后自动回到权威口径')
    else:
        calendar = _FilterCalendar(cal.source, cal.dates, _ordinals(cal.dates))
    _FILTER_CACHE[key] = calendar
    return calendar


def _keep_mask(dates: pl.Series, table: _FilterCalendar) -> np.ndarray | None:
    """``date 落在日历内`` 的布尔掩码；日期列不可直接转物理值时返回 ``None``。"""
    if dates.dtype not in (pl.Date, pl.Datetime):
        return None
    physical = dates.cast(pl.Date).to_physical()
    if physical.null_count():
        return None
    values = physical.to_numpy().astype(np.int64, copy=False)
    if not table.ordinals.size:
        return np.ones(values.shape, dtype=bool)
    index = np.searchsorted(table.ordinals, values)
    np.clip(index, 0, table.ordinals.size - 1, out=index)
    inside = table.ordinals[index] == values
    if table.bounded:
        return inside | (values < table.ordinals[0]) | (values > table.ordinals[-1])
    return inside


def filter_nontrading_bars(frame: pl.DataFrame, root: Path | str | None = None, *,
                           code_col: str = 'ts_code',
                           date_col: str = 'trade_date') -> pl.DataFrame:
    """派生层落盘前按日历剔除非交易日 bar（G-112：原始层不动，派生层清洗）。

    保留「``date`` 在日历内」或「``(code, date)`` 在裁定表 ``keep`` 集合内」的行；
    日历或裁定表不可用时原样返回（fail-open，不误删真实成交）。日历按 root 缓存，
    逐 code 调用只做一次向量化比对，不再重复读基准指数/台账。
    """
    if frame.is_empty() or date_col not in frame.columns:
        return frame
    keep = nontrading_bar_keep()
    if keep is None:
        return frame
    root_path = Path(root) if root is not None else default_store_root()
    table = _filter_calendar(root_path, date.today())
    if table is None:
        return frame
    marked = frame.with_row_index('__cal_row')
    mask = _keep_mask(marked[date_col], table)
    if mask is None:
        inside = marked.filter(pl.col(date_col).is_in(list(table.days)))
        outside = marked.filter(~pl.col(date_col).is_in(list(table.days)))
    else:
        flags = pl.Series('__cal_keep', mask)
        inside = marked.filter(flags)
        outside = marked.filter(~flags)
    if outside.is_empty() or code_col not in frame.columns:
        return frame
    keep_df = pl.DataFrame({code_col: [c for c, _ in keep],
                            date_col: [d for _, d in keep]})
    kept = outside.join(keep_df, on=[code_col, date_col], how='semi')
    dropped = outside.height - kept.height
    if dropped:
        logger.info(f'[calendar] 派生层剔除日历外 bar {dropped} 行（原始层不动）')
    return pl.concat([inside, kept]).sort('__cal_row').drop('__cal_row')


def count_trading_days(start: date, end: date,
                       root: Path | str | None = None, **kwargs: Any) -> int:
    """``(start, end]`` 的交易日数。"""
    return get_calendar(root, **kwargs).count(start, end)


def trading_dates(start: date, end: date,
                  root: Path | str | None = None, **kwargs: Any) -> tuple[date, ...]:
    """``[start, end]`` 的交易日序列。"""
    return get_calendar(root, **kwargs).between(start, end)


def is_trading_day(day: date, root: Path | str | None = None,
                   **kwargs: Any) -> bool:
    return get_calendar(root, **kwargs).is_trading_day(day)


def trading_status(day: date, root: Path | str | None = None, *,
                   holidays: Iterable[date] | None = None) -> tuple[bool, str]:
    """**唯一交易日判定入口**：返回 ``(是否交易日, 依据说明)``。

    判定顺序固定为「周末 → 法定节假日 → 交易日历」，因此：

    - 周六、周日一律休市；
    - 法定节假日即使落在工作日也按休市（不依赖指数当日是否漏出 bar）；
    - 其余日期以交易日历为准（本地基准指数实际交易日 ∪ 台账例外）。

    日历不可用（台账缺失等）时退回「工作日 − 配置节假日」近似并在依据里标明，
    避免运维链因日历文件问题整体失效。
    """
    hs = frozenset(holidays) if holidays is not None else configured_holidays()
    if day.weekday() >= 5:
        return False, '周末休市'
    if day in hs:
        return False, '法定节假日休市'
    try:
        calendar = get_calendar(root, holidays=hs)
    except (RuntimeError, OSError, ValueError, TypeError, PolarsError) as exc:
        logger.warning(f'[calendar] 交易日历不可用，按工作日回退: {exc}')
        return True, f'交易日历不可用（{type(exc).__name__}），按工作日回退'
    if calendar.is_trading_day(day):
        return True, f'交易日历命中（{calendar.source}）'
    if not calendar.covers(day):
        coverage_end = calendar.coverage_end
        end_text = coverage_end.isoformat() if coverage_end is not None else '未知'
        logger.warning(
            f'[calendar] {day.isoformat()} 超出交易日历覆盖范围'
            f'（截至 {end_text}），判为未覆盖；'
            '两档编排按保守维护档处理，请更新官方未来交易日历')
        return False, (
            f'超出交易日历覆盖范围（截至 {end_text}），'
            '按未覆盖判休市')
    if day in calendar.uncertain_dates:
        return False, f'临时日历未确定休市（{calendar.source}）'
    return False, f'交易日历未收录（{calendar.source}）'


def previous_trading_day(day: date, root: Path | str | None = None, *,
                         inclusive: bool = False, **kwargs: Any) -> date | None:
    return get_calendar(root, **kwargs).previous(day, inclusive=inclusive)


def next_trading_day(day: date, root: Path | str | None = None, *,
                     inclusive: bool = False, **kwargs: Any) -> date | None:
    return get_calendar(root, **kwargs).next(day, inclusive=inclusive)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='统一交易日历只读查询')
    parser.add_argument('--root', default=None, help='列存根目录（缺省用配置默认值）')
    parser.add_argument('--start', default='', help='起始日期 YYYY-MM-DD')
    parser.add_argument('--end', default='', help='结束日期 YYYY-MM-DD')
    parser.add_argument('--json', action='store_true', help='以 JSON 输出')
    args = parser.parse_args(argv)

    cal = get_calendar(args.root)
    start = _as_date(args.start) or cal.dates[0]
    end = _as_date(args.end) or date.today()
    window = cal.between(start, end)
    boundary = cal.official_coverage_end or cal.authoritative_end
    prov = (tuple(d for d in cal.dates if boundary is None or d > boundary)
            if cal.provisional else ())
    payload = {
        'source': cal.source,
        'authoritative_end': (cal.authoritative_end.isoformat()
                              if cal.authoritative_end else None),
        'approx_from': cal.approx_from.isoformat() if cal.approx_from else None,
        'coverage_end': (cal.coverage_end.isoformat()
                         if cal.coverage_end else None),
        'provisional': cal.provisional,
        'provisional_days': len(prov),
        'provisional_range': ({'start': prov[0].isoformat(),
                               'end': prov[-1].isoformat()} if prov else None),
        'dates_total': len(cal.dates),
        'window_start': start.isoformat(),
        'window_end': end.isoformat(),
        'window_trading_days': len(window),
        'first': window[0].isoformat() if window else None,
        'last': window[-1].isoformat() if window else None,
    }
    if args.json:
        sys.stdout.write(json.dumps(payload, ensure_ascii=False, indent=2) + '\n')
    else:
        for key, value in payload.items():
            logger.info(f'[calendar] {key}: {value}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
