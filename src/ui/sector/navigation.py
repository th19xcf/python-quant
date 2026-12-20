"""技术分析页「上一只 / 下一只」的板块导航上下文（纯 Python，无 Qt 依赖）。

从成分股弹窗跳进技术分析页时，把该板块当前有效成分的**有序** ``(ts_code, 名称)``
与当前下标一起交给主窗口；之后「上一只 / 下一只」只在这份名单内前后移动：

- 顺序与弹窗表格完全一致，不回到技术分析默认的选股列表；
- 首只时上一只不可用、末只时下一只不可用，**不循环**；
- 用户从技术分析自己的选股器或其它入口载入股票时由调用方清除上下文，
  仅切页签再回来不影响（上下文是窗口状态，不随页签切换失效）。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Sequence

_EMPTY_TEXT = '—'


def _bare(code: str) -> str:
    """去掉交易所后缀，便于 ``600000`` 与 ``600000.SH`` 互相匹配。"""
    return str(code).split('.')[0].strip()


@dataclass(frozen=True)
class SectorNavContext:
    """板块成分导航上下文：成员顺序即弹窗表格顺序。"""

    #: 有序 ``(ts_code, 名称)``
    members: tuple[tuple[str, str], ...]
    #: 当前下标（-1 表示当前代码不在名单内）
    index: int = -1

    @classmethod
    def from_members(cls, members: Iterable[Sequence[str]],
                     current_code: str = '') -> SectorNavContext:
        ordered: list[tuple[str, str]] = []
        seen: set[str] = set()
        for item in members:
            code = str(item[0]).strip() if len(item) > 0 else ''
            key = _bare(code)
            if not code or code == _EMPTY_TEXT or key in seen:
                continue
            name = str(item[1]).strip() if len(item) > 1 else ''
            ordered.append((code, name or code))
            seen.add(key)
        context = cls(tuple(ordered))
        return context.with_current(current_code)

    @property
    def codes(self) -> tuple[str, ...]:
        return tuple(code for code, _ in self.members)

    def name_of(self, code: str) -> str:
        for member_code, name in self.members:
            if member_code == code or _bare(member_code) == _bare(code):
                return name
        return code

    def contains(self, code: str) -> bool:
        return self.locate(code) >= 0

    def locate(self, code: str) -> int:
        """当前代码在名单内的下标，不在名单内返回 -1。"""
        target = _bare(code)
        for position, (member_code, _) in enumerate(self.members):
            if member_code == code:
                return position
        for position, (member_code, _) in enumerate(self.members):
            if _bare(member_code) == target:
                return position
        return -1

    def with_current(self, code: str) -> SectorNavContext:
        return SectorNavContext(self.members, self.locate(code))

    def can_move(self, direction: str) -> bool:
        """``direction`` 取 ``prev`` / ``next``；边界不可用，不循环。"""
        return self.target(direction) is not None

    def target(self, direction: str) -> tuple[str, str] | None:
        """相邻成员 ``(ts_code, 名称)``；越界返回 ``None``。"""
        if not self.members or self.index < 0:
            return None
        step = -1 if direction == 'prev' else 1
        position = self.index + step
        if not 0 <= position < len(self.members):
            return None
        return self.members[position]
