"""语义契约的纯计算层：年份分段与空值上限取值。

语义规则本体（``SEMANTIC_RULES`` / ``_semantic_rules`` / ``_round4_rules``）仍留在
``src.data.dataset_contracts``；本模块只承接无 IO、无缓存、无全局状态的取值函数。
"""

from __future__ import annotations

from src.data.contracts.model import SemanticRule

__all__ = ["null_ratio_limit", "year_segment"]

def year_segment(year: int) -> str:
    if year <= 2017:
        return '<=2017'
    if year <= 2025:
        return '2018-2025'
    return '>=2026'


def null_ratio_limit(rule: SemanticRule, column: str, year: int) -> float | None:
    """取某列在某年份的空值上限：分段优先，否则用统一上限。"""
    segments = (rule.null_ratio_segments or {}).get(column)
    if segments:
        return segments.get(year_segment(year))
    return rule.max_null_ratio.get(column)
