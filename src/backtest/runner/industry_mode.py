"""行业映射模式：显式区分「固定起始日快照」与「逐日 PIT」。

背景（R-03 / G-091）：``meta/industry_pit`` 全历史覆盖约 16.8%，回测主链路
一直用 ``period.start`` 当日的行业快照跑完整段区间。这在本机是可执行口径，
但快照日期与覆盖率没有写进结果，容易被误读成逐日 PIT。这里把口径升级为
显式枚举，并让逐日模式在缺口处直接返回 ``requires_data``，不静默回退。
"""
from __future__ import annotations

from enum import StrEnum
from typing import Any


class IndustryMappingMode(StrEnum):
    """行业映射取值模式。"""

    FIXED_AT_START = 'fixed_at_start'
    DAILY_POINT_IN_TIME = 'daily_point_in_time'


class IndustryCoverageError(RuntimeError):
    """逐日 PIT 模式缺覆盖：不得回退到起始日快照，由入口返回 requires_data。"""

    def __init__(self, *, missing_days: int, first_missing_day: str,
                 missing_code_days: int, sample: list[dict[str, Any]] | None = None):
        self.missing_days = int(missing_days)
        self.first_missing_day = first_missing_day
        self.missing_code_days = int(missing_code_days)
        self.sample = list(sample or [])
        super().__init__(
            f'行业映射 mode=daily_point_in_time 缺覆盖：{self.missing_days} 个交易日'
            f'（首个 {self.first_missing_day}，缺标签 {self.missing_code_days} 个'
            f'「标的×日」）；不回退到起始日快照，请先补齐 PIT 区间表')

    def as_payload(self) -> dict[str, Any]:
        return {
            'status': 'requires_data',
            'industry_mapping_mode': IndustryMappingMode.DAILY_POINT_IN_TIME.value,
            'missing_days': self.missing_days,
            'first_missing_day': self.first_missing_day,
            'missing_code_days': self.missing_code_days,
            'sample': self.sample,
        }
