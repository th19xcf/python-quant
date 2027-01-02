"""日更计划模型与续跑键（M4 搬迁）。

M4 纯搬迁自 ``tools/daily_update.py``（2027-01-02）：``_resume_step_keys`` 与
``_Plan`` 两个符号逐字搬来——续跑截断口径、字段顺序与默认值、注释一字未改；
``STEP_PLAN`` 仍由 :mod:`tools.daily.stepspec` 单点持有，``_build_plan`` 与
``runners`` 派发表仍留在主文件。

边界：本模块只放「计划是什么」与「按计划切续跑键」两件纯计算，不持有任何跨步
状态，也不读写文件；执行体（``_run_apply``）与 CLI 仍由主文件按名调用。
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING, Any

from tools.daily.stepspec import STEP_PLAN

if TYPE_CHECKING:  # pragma: no cover - 只供类型标注（避免运行时多一层导入）
    from src.data.local_store import LocalFactorStore, LocalQuoteStore


def _resume_step_keys(resume_from: str, only: Sequence[str] = ()) -> tuple[str, ...]:
    """``--resume-from`` 的步骤集合：从该步起至 ``STEP_PLAN`` 末尾的顺序尾段。

    只按顺序截断、不做依赖裁剪：失败前已成功的上游步骤（排在目标步之前）全部
    跳过；排在目标步之后的步骤一律重跑——包括与目标步无数据依赖的分支，宁可
    多跑也不漏跑。``--only`` 同时给出时取交集。未知键由 ``main`` 先行拦截。
    """
    keys = [spec[0] for spec in STEP_PLAN]
    return tuple(key for key in keys[keys.index(resume_from):]
                 if not only or key in only)


@dataclass(frozen=True)
class _Plan:
    root: Path
    config: Any
    store: LocalQuoteStore
    factor_store: LocalFactorStore
    data_types: list[str]
    codes: set[str] | None
    latest: date
    coverage: dict[tuple[str, str], dict[str, Any]]
    gaps: list[dict[str, Any]]
    skipped: list[dict[str, Any]]
    inputs: dict[str, Any]
    expected: set[str]
    plan_quote: set[str]
    range_label: str
    marker_ts: float
    #: 期望写入集合里「该有却没有」的登记件（由周期步登记时记入，manifest 步判失败）。
    missing_expected: list[str] = field(default_factory=list)
