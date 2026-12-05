"""回测日期工具：日期归一与按日期对齐的平行数组索引。"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Dict, List


def to_trade_date(value: Any) -> date | None:
    """把回测主循环里的 date（date / datetime / 'YYYY-MM-DD' 字符串）归一为 date。

    无法解析时返回 None，调用侧据此退回到无日期的板块默认幅度，保持旧行为。
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value[:10])
        except ValueError:
            return None
    # polars / pandas 时间戳类对象
    if hasattr(value, 'date') and callable(value.date):
        try:
            return value.date()
        except (TypeError, ValueError):
            return None
    return None


def build_date_index(
    column_data: Dict[str, Dict[str, list]],
    date_column: str,
) -> tuple[List[List[str]], List[List[int]], List[Any]]:
    """按日期建立对齐的 (活跃标的, 行号) 平行数组。

    数组化后主循环直接按下标迭代，不再逐 bar 做 ``date_positions[code][trade_day]``
    的双层字典查找；同时对每个标的只构建一次 date→行号映射。

    A4：同一标的的 date 列若存在重复日期，原实现用 dict(zip) 后者覆盖前者，
    该 bar 及其信号被静默吞掉；现在直接抛 ValueError，避免回测结果无声失真。
    """
    codes_by_date: Dict[Any, List[str]] = {}
    positions_by_date: Dict[Any, List[int]] = {}
    for code, cols in column_data.items():
        dates = cols[date_column]
        positions: Dict[Any, int] = {}
        for index, day in enumerate(dates):
            if day in positions:
                raise ValueError(
                    f"{code} 的 date 列存在重复日期 {day}（行 {positions[day]} 与 "
                    f"行 {index}），会造成该 bar 及其信号被静默合并"
                )
            positions[day] = index
        for day, pos in positions.items():
            codes_by_date.setdefault(day, []).append(code)
            positions_by_date.setdefault(day, []).append(pos)

    sorted_dates = sorted(codes_by_date.keys())
    day_codes = [codes_by_date[d] for d in sorted_dates]
    day_positions = [positions_by_date[d] for d in sorted_dates]
    return day_codes, day_positions, sorted_dates
