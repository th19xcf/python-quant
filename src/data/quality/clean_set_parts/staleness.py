#!/usr/bin/env python3

"""源端陈旧度判定（纯函数层）：滞后交易日数与停摆判据。

从 ``src.data.quality.clean_set``（门面）拆出；输入全部由调用方传入，
不读日历、不读行情、不碰缓存。
"""

from __future__ import annotations

from datetime import date
from typing import Any, Iterable

#: 数据源陈旧度容忍上限（交易日）。判定时点 ``as_of`` 改为由数据决定后，仍要
#: 能识别真实停摆：数据最新日落后于日历最新交易日不超过该值，属正常取数窗口
#: （当日行情尚未落盘），超过才判 ``stopped``。
MAX_SOURCE_LAG_TRADING_DAYS = 1


def _source_lag_trading_days(
    data_last: date | None,
    calendar_latest: date | None,
    trading_days: Iterable[date],
) -> int:
    """数据最新日到日历最新交易日之间的交易日数（半开区间 ``(data_last, latest]``）。"""
    if data_last is None or calendar_latest is None or calendar_latest <= data_last:
        return 0
    return sum(1 for d in trading_days if data_last < d <= calendar_latest)


def source_staleness(
    data_last: date | None,
    calendar_latest: date | None,
    trading_days: Iterable[date],
) -> dict[str, Any]:
    """独立陈旧度检查：滞后超过容忍上限才判数据源停摆。

    与 ``temporal_source_stopped``（逐标的、按评估日是否越过该标的最后一根
    bar）相互独立：这里回答的是「全市场最新行情是否已经落后日历」。
    """
    lag = _source_lag_trading_days(data_last, calendar_latest, trading_days)
    return {
        'data_last': str(data_last) if data_last else None,
        'calendar_latest': str(calendar_latest) if calendar_latest else None,
        'lag_trading_days': lag,
        'source_stopped': lag > MAX_SOURCE_LAG_TRADING_DAYS,
    }
