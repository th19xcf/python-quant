#!/usr/bin/env python3
r"""当日行情探针（静默漏跑检测）。

要解决的问题：``tools/maintenance_entry.py`` 按交易日历分流——判为非交易日就只跑
维护档、拒绝全量日更，行情步根本不执行；若日历落后（实际开市却判休市），当日行情
缺口不会报错，要等到事后 L0 体检 A2/A12 才暴露（那时需要 bar 已入库）。现有
``tools/exchange_holiday_probe.py`` 只判「下一年度休市安排是否已发布」，覆盖不到
「今天到底开不开市」。

做法：从已在用的指数源（腾讯日线，与 ``src/data/tencent/daily_fill.py`` 同源）拉
上证指数最近 1 根日 bar（单连接、串行、上限 ``PROBE_TIMEOUT_SECONDS``），读出该 bar
的日期，与交易日历交叉判定三种结论：

1. 日历判开市 + 源端已有当日 bar → 正常（静默）；
2. 日历判休市 + 源端已有当日 bar → **告警**：疑似交易日历落后，需人工确认并校正；
3. 日历判开市 + 已过收盘判定时刻（15:00 收盘 + 5 分钟宽限）仍无当日 bar → **告警**：
   源端滞后（与行情步 ``source_lag`` 同源，此处只报一次，不重复告警）。

硬约束：只读，不写任何数据文件、不改 ``trading_calendar``、不改任何历史口径；探针
自身异常（网络 / 解析 / 超时）一律按「探针不可用」记一条 info，退出码仍为 0，不改变
日更退出码（日更侧 ``market_probe`` 步非致命，见 ``WARNING_STEP_KEYS``）。

时区固定东八区（``Asia/Shanghai``，UTC+8 定长偏移，中国 1991 年后无夏令时），
不读本机时区，避免本机时区设置把收盘判定窗口算错。

用法::

    python tools/market_session_probe.py --run --json
    python tools/market_session_probe.py --run --timeout 10
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, timedelta, timezone
from datetime import time as dtime
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

#: 探针标的：上证指数，与交易日历 / 体检 / 腾讯日线填充同一标的。
PROBE_INDEX_CODE = '000001.SH'
#: 单次抓取超时上限（秒）：只拉 1 根日 bar，单连接串行，30s 足够且不拖慢日更。
PROBE_TIMEOUT_SECONDS = 30.0
#: A 股收盘时刻（Asia/Shanghai）。
MARKET_CLOSE = dtime(15, 0)
#: 收盘后宽限：刚过 15:00 源端当日 bar 可能尚未落定，5 分钟内不下「缺当日 bar」结论。
CLOSE_GRACE = timedelta(minutes=5)
#: 固定东八区（不依赖 tzdata / 本机时区）。
CN_TZ = timezone(timedelta(hours=8), 'Asia/Shanghai')

VERDICT_OK = 'ok'
VERDICT_OK_CLOSED = 'ok_closed'
VERDICT_PENDING_CLOSE = 'pending_close'
VERDICT_STALE_CALENDAR = 'stale_calendar'
VERDICT_MISSING_BAR = 'missing_bar'
VERDICT_UNAVAILABLE = 'unavailable'
#: 需要人工查看的判定（其余一律静默）。
WARNING_VERDICTS = frozenset({VERDICT_STALE_CALENDAR, VERDICT_MISSING_BAR})


def market_now() -> datetime:
    """当前东八区时刻（不读本机时区）。"""
    return datetime.now(CN_TZ)


def _close_deadline(now: datetime) -> datetime:
    """当日收盘判定时刻（15:00 + 宽限），与 ``now`` 同时区。"""
    moment = datetime.combine(now.date(), MARKET_CLOSE, tzinfo=now.tzinfo)
    return moment + CLOSE_GRACE


def _calendar_view(day: date) -> tuple[bool, str]:
    """交易日历判定；日历不可用按「探针不可用」向上抛，不做工作日回退猜测。"""
    from src.data.trading_calendar import trading_status  # noqa: PLC0415

    return trading_status(day)


def _tencent_bar_date(index_code: str, timeout: float) -> date | None:
    """拉最近 1 根指数日 bar，返回其日期；空表返回 ``None``。"""
    from src.data.tencent.client import TencentClient  # noqa: PLC0415

    client = TencentClient(timeout=timeout)
    frame = client.fetch_daily(index_code, count=1)
    if frame.is_empty():
        return None
    return frame['date'][-1]


def classify(*, calendar_open: bool, calendar_reason: str,
             bar_date: date | None, now: datetime) -> tuple[str, str]:
    """交叉判定：返回 ``(verdict, detail)``；不联网、不改任何状态。"""
    today = now.date()
    after_close = now >= _close_deadline(now)
    last = bar_date.isoformat() if bar_date else '无'
    if bar_date == today:
        if calendar_open:
            return VERDICT_OK, (f'日历开市且源端已有当日 bar（{PROBE_INDEX_CODE} '
                                f'{today}）')
        return VERDICT_STALE_CALENDAR, (
            f'日历判休市（{calendar_reason}），但源端已有当日 bar（{PROBE_INDEX_CODE} '
            f'{today}）→ 疑似日历落后，需人工确认并校正交易日历')
    if not calendar_open:
        return VERDICT_OK_CLOSED, (f'日历判休市（{calendar_reason}），源端亦无当日 bar'
                                   f'（末日 {last}）')
    if after_close:
        return VERDICT_MISSING_BAR, (
            f'日历判开市、已过收盘判定时刻 {_close_deadline(now).strftime("%H:%M")}，'
            f'源端仍无当日 bar（末日 {last}）→ 源端当日数据滞后；与行情步 source_lag '
            '同源，本探针只报这一次，不重复告警')
    return VERDICT_PENDING_CLOSE, (
        f'日历开市，未到收盘判定时刻 {_close_deadline(now).strftime("%H:%M")}，'
        f'当日 bar 尚未定版（最近 {last}）')


def probe_once(*, now: datetime | None = None,
               fetch_bar_date: Callable[[], date | None] | None = None,
               calendar_status: Callable[[date], tuple[bool, str]] | None = None,
               index_code: str = PROBE_INDEX_CODE,
               timeout: float = PROBE_TIMEOUT_SECONDS) -> dict[str, Any]:
    """执行一次探针，返回结构化结果；任何自身异常都收敛为「探针不可用」。

    ``fetch_bar_date`` / ``calendar_status`` / ``now`` 供测试注入固定响应。
    """
    moment = now or market_now()
    payload: dict[str, Any] = {
        'index_code': index_code,
        'today': moment.date().isoformat(),
        'now': moment.isoformat(timespec='seconds'),
        'timeout_seconds': timeout,
        'calendar_open': None,
        'calendar_reason': None,
        'bar_date': None,
    }
    fetch = fetch_bar_date or (lambda: _tencent_bar_date(index_code, timeout))
    status_of = calendar_status or _calendar_view
    try:
        calendar_open, calendar_reason = status_of(moment.date())
        payload['calendar_open'] = bool(calendar_open)
        payload['calendar_reason'] = str(calendar_reason)
    except Exception as exc:  # noqa: BLE001 - 日历不可用等同探针不可用
        verdict, detail = VERDICT_UNAVAILABLE, (
            f'[info] 探针不可用（交易日历）：{type(exc).__name__}: {exc}')
        payload.update(verdict=verdict, warning=False, detail=detail)
        return payload

    try:
        bar_date = fetch()
    except Exception as exc:  # noqa: BLE001 - 网络 / 解析 / 超时一律按不可用
        verdict, detail = VERDICT_UNAVAILABLE, (
            f'[info] 探针不可用（源端）：{type(exc).__name__}: {exc}')
        payload.update(verdict=verdict, warning=False, detail=detail)
        return payload

    payload['bar_date'] = bar_date.isoformat() if bar_date else None
    if bar_date is None:
        verdict, detail = VERDICT_UNAVAILABLE, (
            f'[info] 探针不可用（源端返回空表：{index_code}），本次不判定')
        payload.update(verdict=verdict, warning=False, detail=detail)
        return payload

    verdict, detail = classify(calendar_open=bool(calendar_open),
                               calendar_reason=str(calendar_reason),
                               bar_date=bar_date, now=moment)
    payload.update(verdict=verdict, detail=detail,
                   warning=verdict in WARNING_VERDICTS)
    return payload


def _exit_code(payload: dict[str, Any]) -> int:
    """0 = 正常 / 不可用（info）；1 = 需人工查看的告警。不参与日更退出码。"""
    return 1 if payload.get('warning') else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description='当日行情探针：日历 vs 源端当日 bar 交叉判定，只读只告警。')
    parser.add_argument('--run', action='store_true', help='执行一次探针（默认动作）')
    parser.add_argument('--json', action='store_true', help='stdout 输出 JSON')
    parser.add_argument('--index-code', default=PROBE_INDEX_CODE,
                        help=f'探针标的（默认 {PROBE_INDEX_CODE} 上证指数）')
    parser.add_argument('--timeout', type=float, default=PROBE_TIMEOUT_SECONDS,
                        help=f'单次抓取超时秒数（默认 {PROBE_TIMEOUT_SECONDS:g}）')
    args = parser.parse_args(argv)

    payload = probe_once(index_code=args.index_code, timeout=args.timeout)
    if args.json:
        sys.stdout.write(json.dumps(payload, ensure_ascii=False) + '\n')
    else:
        sys.stdout.write(str(payload.get('detail')) + '\n')
    return _exit_code(payload)


if __name__ == '__main__':
    raise SystemExit(main())
