"""ST 三态与区间解析协作对象（拆分自 execution_core，行为逐位不变）。"""

from __future__ import annotations

import bisect
from datetime import date
from typing import TYPE_CHECKING, Any, Dict, List, Tuple

from loguru import logger

from src.backtest.engine.execution_dates import to_trade_date
from src.core.market_rules import ST_UNKNOWN_POLICY_DROP, ST_UNKNOWN_POLICY_KEEP
from src.risk.execution_rules import ExecutionRules

if TYPE_CHECKING:
    from src.backtest.engine.execution_types import StStatus, StStatusEntry


class StStatusResolver:
    """ST 三态与区间表的解析职责（纯函数，不读写订单与账本）。

    三态为 True=ST、False=明确非 ST、None=未知；区间列表按日期查询。
    未知不代表 ST：涨跌停按板块规则判定，只以 st_unknown / fill_confidence
    标记数据质量；场内基金没有 ST 概念，一律显式记为「非 ST」。
    """

    @staticmethod
    def resolve_status(
        codes: List[str], st_status: StStatus | None,
    ) -> tuple[StStatus, bool]:
        """解析 ST 映射，返回 (st_status, st_unknown)。

        未知不代表 ST：涨跌停按板块规则（与 False 相同）判定，只以
        st_unknown=True / fill_confidence=low 标记数据质量。
        """
        st_status = dict(st_status or {})
        unknown_st_codes = []
        for code in codes:
            if ExecutionRules.is_fund(code):
                st_status[code] = False
                continue
            value = st_status.get(code)
            if value is None or (isinstance(value, list) and not value):
                unknown_st_codes.append(code)

        st_unknown = bool(unknown_st_codes)
        if st_unknown:
            logger.warning(
                "ST 状态未知的标的 {} 只（如 {}），回测按 st_unknown_policy=%s "
                "（板块默认幅度判定）继续撮合，结果标记 st_unknown=True、"
                "fill_confidence=low；选股/推荐路径默认 %s（fail-closed 剔除），"
                "两者口径不同源，引用结论时须区分。接入 ST 时间维表后传入"
                "区间列表即可缩小未知范围。",
                len(unknown_st_codes), unknown_st_codes[:5],
                ST_UNKNOWN_POLICY_KEEP, ST_UNKNOWN_POLICY_DROP,
            )
        return st_status, st_unknown

    @staticmethod
    def resolve_for_date(value: StStatusEntry, trade_date: Any) -> bool | None:
        """按 trade_date 解析单个标的的 ST 状态。

        - bool/None：静态三态，直接返回；
        - 区间列表：命中区间返回对应 is_st，区间外返回 None（未知）。
        """
        if value is None or isinstance(value, bool):
            return value

        day = to_trade_date(trade_date)
        if day is None:
            return None

        for interval in value:
            start = to_trade_date(interval.get('start_date'))
            if start is None or day < start:
                continue
            end = to_trade_date(interval.get('end_date'))
            if end is not None and day > end:
                continue
            return bool(interval.get('is_st', True))
        return None

    @staticmethod
    def prepare_intervals(
        st_status: StStatus,
    ) -> tuple[Dict[str, List[Tuple[date, date | None, bool]]], Dict[str, List[date]]]:
        """A11：把 ST 区间表一次性解析为按 start 升序的 (start, end, is_st)。

        旧实现每根 bar 对每个标的都要重复 ``to_trade_date`` 解析 trade_day 与
        每条区间的起止日（cProfile 中 5,000 次调用 / 5×1000 组合回测）。
        预处理后主循环每天只解析一次日期，区间查询走二分。

        区间重叠时保持旧的「按输入顺序返回第一个命中」语义：该标的不进入
        prepared 字典，主循环回退到 ``resolve_for_date`` 线性扫描。
        """
        prepared: Dict[str, List[Tuple[date, date | None, bool]]] = {}
        starts_map: Dict[str, List[date]] = {}
        for code, value in st_status.items():
            if not isinstance(value, list) or not value:
                continue
            items: List[Tuple[date, date | None, bool]] = []
            for interval in value:
                start = to_trade_date(interval.get('start_date'))
                if start is None:
                    continue
                items.append((start, to_trade_date(interval.get('end_date')),
                              bool(interval.get('is_st', True))))
            if not items:
                continue
            items.sort(key=lambda item: item[0])
            overlap = any(
                items[i][0] <= (items[i - 1][1] or date.max)
                for i in range(1, len(items))
            )
            if overlap:
                continue
            prepared[code] = items
            starts_map[code] = [item[0] for item in items]
        return prepared, starts_map

    @staticmethod
    def resolve_intervals(starts: List[date],
                          intervals: List[Tuple[date, date | None, bool]],
                          day: date | None) -> bool | None:
        """在已排序、互不重叠的 ST 区间里二分定位 day 所属区间。"""
        if day is None:
            return None
        index = bisect.bisect_right(starts, day) - 1
        while index >= 0:
            _start, end, is_st = intervals[index]
            if end is None or day <= end:
                return is_st
            index -= 1
        return None
