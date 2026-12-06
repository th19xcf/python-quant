#!/usr/bin/env python3
"""L3 单信号检验 P0–P7 编排与「命中即停」。

口径来源：docs/回测验收阶梯_L3_单信号检验标准.md §0.2（判据顺序）与
docs/L3_单信号检验_执行流程.md（P0–P7）。本模块只负责阶段顺序、命中即停、
退出码与影子/正式模式校验，不实现各阶段计算；各阶段由 S2–S7 提供，
调用方按 ``STAGE_ORDER`` 注册处理函数。

用法：
    python tools/l3_orchestrator.py --dry-run          # 打印阶段序列
    python tools/l3_orchestrator.py --dry-run --mode formal
"""
from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass

STAGES = (
    ("P0_preregister", "预注册校验：14 键与子字段，缺项即 RETURNED"),
    ("P1_data_freeze", "取数与样本冻结：data_end、复权、逐标的 sha256"),
    ("P2_windows", "窗口与观测构造：不重叠窗口、三段归段、恒等式"),
    ("P3_statistics", "统计引擎：DSR(V1)、两阶段经验 p、V3 bootstrap"),
    ("P4_diagnostics", "诊断与硬否决：十项诊断、方向/分段反向"),
    ("P5_correlation", "相关性对照：已接受清单逐条比对"),
    ("P6_state", "判决状态迁移：九状态与 judge_seq/rerun_index"),
    ("P7_ledger", "族表与产物记账：verdict.md、evidence、族表事件"),
)
STAGE_ORDER = tuple(name for name, _ in STAGES)
STAGE_DESC = dict(STAGES)

#: 标准 §0.2 的判据优先级：数据不足 > 硬否决 > 判类诊断 > 显著性。
PRECEDENCE = ("data_insufficient", "hard_veto", "diag_missing", "significance")

CONTINUE = "continue"
#: 退回预注册 / 数据不足：不产生判决、不写族表，退出码 2。
STOP_NO_LEDGER = "stop_no_ledger"
#: 硬否决或判类诊断缺项：跳过剩余统计阶段，直接进 P6/P7 落淘汰判决。
SETTLE = "settle"

MODES = ("shadow", "formal")


@dataclass(frozen=True)
class StageResult:
    """单个阶段的返回：默认继续；停止类必须给出原因码。"""

    decision: str = CONTINUE
    code: str = ""

    def __post_init__(self):
        if self.decision not in (CONTINUE, STOP_NO_LEDGER, SETTLE):
            raise ValueError(f"未知阶段决定: {self.decision}")
        if self.decision != CONTINUE and not self.code:
            raise ValueError("停止类决定必须给出原因码")


def ok(code: str = "") -> StageResult:
    return StageResult(CONTINUE, code)


def stop_no_ledger(code: str) -> StageResult:
    return StageResult(STOP_NO_LEDGER, code)


def settle(code: str) -> StageResult:
    return StageResult(SETTLE, code)


def primary_stop(reasons) -> str | None:
    """按 §0.2 固定优先级返回首个命中项；无命中返回 None。"""
    hit = set(reasons)
    for reason in PRECEDENCE:
        if reason in hit:
            return reason
    return None


def run_pipeline(handlers, mode: str = "shadow", start: str = "P0_preregister"):
    """按固定顺序执行阶段，命中即停。

    ``handlers``：``{stage_name: callable() -> StageResult}``，必须覆盖实际
    会执行到的阶段。返回字典含 ``ran`` / ``skipped`` / ``stopped_at`` /
    ``verdict_written`` / ``exit_code``。
    """
    if mode not in MODES:
        raise ValueError(f"模式必须是 {MODES} 之一: {mode}")
    if start not in STAGE_ORDER:
        raise ValueError(f"未知起始阶段: {start}")
    order = list(STAGE_ORDER)
    settle_at = order.index("P6_state")
    i = order.index(start)
    ran: list[dict[str, str]] = []
    skipped: list[str] = []
    stopped_at = None
    while i < len(order):
        stage = order[i]
        handler = handlers.get(stage)
        if handler is None:
            raise KeyError(f"缺少阶段处理函数: {stage}")
        result = handler()
        if not isinstance(result, StageResult):
            raise TypeError(f"{stage} 必须返回 StageResult")
        ran.append({"stage": stage, "decision": result.decision,
                    "code": result.code})
        if result.decision == STOP_NO_LEDGER:
            skipped.extend(order[i + 1:])
            return {"mode": mode, "ran": ran, "skipped": skipped,
                    "stopped_at": stage, "verdict_written": False,
                    "exit_code": 2}
        if result.decision == SETTLE and i < settle_at:
            stopped_at = stage
            skipped.extend(order[i + 1:settle_at])
            i = settle_at
            continue
        i += 1
    return {"mode": mode, "ran": ran, "skipped": skipped,
            "stopped_at": stopped_at, "verdict_written": True,
            "exit_code": 0}


def dry_run(mode: str = "shadow") -> list[dict[str, str]]:
    if mode not in MODES:
        raise ValueError(f"模式必须是 {MODES} 之一: {mode}")
    return [{"stage": name, "mode": mode, "description": desc}
            for name, desc in STAGES]


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="L3 P0–P7 编排与命中即停")
    parser.add_argument("--dry-run", action="store_true",
                        help="只打印阶段序列，不执行")
    parser.add_argument("--mode", choices=MODES, default="shadow")
    args = parser.parse_args(argv)
    if not args.dry_run:
        parser.error("当前只提供 --dry-run；真实执行需由 S8 注入各阶段处理函数")
    for row in dry_run(args.mode):
        print(f"{row['stage']}\t{row['description']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
