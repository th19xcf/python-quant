"""日更报告与状态卡输出（M3 搬迁）。

M3 纯搬迁自 ``tools/daily_update.py``（2027-01-02）：``_slowest_steps`` /
``_print_run_summary`` / ``_step_entry`` / ``_write_step_card`` / ``_write_step_history``
五个函数逐字搬来——控制台文案、状态卡字段、分步 JSONL 字段与退出码判定一字未改；
``STEP_PLAN`` 顺序、``runners`` 派发表与 CLI 未动。

边界：判据仍留在 ``tools/daily_update.py``，本模块按名转发、不复制第二份——
``WORK_LOG_DIR`` / ``_run_id`` / ``_daily_index_facts`` / ``_step_history_path`` /
``_trim_traceback`` / ``_summary_line`` / ``_slow_line`` / ``_due_not_automated`` /
``_entrypoint_issues`` / ``_log_event`` 都是主文件的单点定义（测试替身经 ``du.``
替换即生效），本模块只在调用时取值；``_StepOutcome`` / ``_detail_line`` 与
``DEPENDENCY_MISSING_CATEGORY`` / ``SOURCE_LAG_RETRY_HINT`` 来自
:mod:`tools.daily.runtime`。本模块不持有跨步状态，``state`` 由调用方传入。
"""

from __future__ import annotations

import json
import os
import sys
from datetime import date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Sequence

from loguru import logger

from src.data.atomic_write import write_text_atomic
from tools.daily.runtime import (
    DEPENDENCY_MISSING_CATEGORY,
    _detail_line,
    _StepOutcome,
)

if TYPE_CHECKING:  # pragma: no cover - 只供类型标注（避免与主文件循环导入）
    from tools.daily_update import _Plan


def _main_module() -> Any:
    """主文件模块（按调用时取）：日志落点与判据仍是它的单点定义。"""
    import tools.daily_update as main  # noqa: PLC0415 - 反向引用，避免循环导入

    return main


class _WorkLogDirRef:
    """``work/logs`` 的延迟引用：函数体保留 ``WORK_LOG_DIR / ...`` 写法，取值时才解析。

    直接搬一份路径常量会让测试替身 ``du.WORK_LOG_DIR`` 失效（状态卡会写进正式目录），
    故按名转发；``/`` 运算与 :class:`pathlib.Path` 同语义。
    """

    def __truediv__(self, name: str) -> Path:
        return _main_module().WORK_LOG_DIR / name


#: 日更结构化产物落点：主文件单点定义（``tools.daily_update.WORK_LOG_DIR``）的延迟引用。
WORK_LOG_DIR = _WorkLogDirRef()


def _log_event(payload: dict[str, Any]) -> None:
    """事件写进主文件统一 JSONL（``DAILY_LOG`` 单点定义；测试替身经 ``du.`` 生效）。"""
    _main_module()._log_event(payload)


def _run_id() -> str:
    """本轮 run_id：取自主文件调度令牌（口径留主文件）。"""
    return _main_module()._run_id()


def _daily_index_facts(root: Path | None) -> dict[str, Any]:
    """``meta/daily_index.parquet`` 的末日与行数（判据留主文件）。"""
    return _main_module()._daily_index_facts(root)


def _step_history_path(day: date | None = None) -> Path:
    """分步历史文件路径（命名与落点留主文件）。"""
    return _main_module()._step_history_path(day)


def _trim_traceback(text: str) -> str:
    """traceback 截断口径留主文件（``TRACEBACK_MAX_*`` 同源）。"""
    return _main_module()._trim_traceback(text)


def _summary_line(plan: _Plan, outcomes: Sequence[_StepOutcome],
                  state: dict[str, Any], seconds: float) -> str:
    """一行收尾摘要（文案与判据留主文件）。"""
    return _main_module()._summary_line(plan, outcomes, state, seconds)


def _slow_line(item: dict[str, Any]) -> str:
    """Top N 慢步一行（文案留主文件）。"""
    return _main_module()._slow_line(item)


def _due_not_automated(plan: _Plan) -> list[str]:
    """到期但未自动化提示（周期判据留主文件）。"""
    return _main_module()._due_not_automated(plan)


def _entrypoint_issues() -> list[str]:
    """正式入口不可执行清单（探测逻辑留主文件）。"""
    return _main_module()._entrypoint_issues()



def _slowest_steps(outcomes: Sequence[_StepOutcome], seconds: float,
                   limit: int = 5) -> list[dict[str, Any]]:
    """按耗时降序取前 ``limit`` 步（步骤名 / 秒数 / 占整链百分比）。

    百分比基数为整链实际耗时 ``seconds``；总耗时为 0（测试或异常）时记 0.0。
    结果同时供收尾打印与 ``run_end`` 结构化字段使用，保证统计脚本可读。
    """
    ranked = sorted(outcomes, key=lambda item: item.seconds, reverse=True)[:limit]
    total = seconds if seconds > 0 else 0.0
    return [{
        'step': item.key,
        'name': item.name,
        'seconds': round(item.seconds, 2),
        'pct': round(100.0 * item.seconds / total, 1) if total else 0.0,
        # 子进程次数/耗时：把「本地算得久」与「卡在外部请求」分开，归因不必再翻日志。
        'calls': item.calls,
        'call_seconds': round(item.call_seconds, 2),
        'rc': item.rc,
    } for item in ranked]


def _print_run_summary(plan: _Plan, outcomes: Sequence[_StepOutcome],
                       state: dict[str, Any], seconds: float,
                       slowest: Sequence[dict[str, Any]] | None = None) -> int:
    print(_summary_line(plan, outcomes, state, seconds))
    top = _slowest_steps(outcomes, seconds) if slowest is None else list(slowest)
    if top:
        print('[日更] 耗时 Top 5 | ' + ' | '.join(_slow_line(item) for item in top))
    for item in outcomes:
        if item.category == 'source_lag' and item.status != 'failed':
            print(f'[告警] {item.name}（源端当日数据滞后，本次基于 T-1 行情计算）| {item.detail}')
        elif item.category == 'source_lag' and item.status == 'failed':
            # critical 步源端滞后按真故障处理：打印致命失败并反映到退出码。
            print(f'[失败] {item.name}（致命，源端当日数据滞后）| {item.detail}')
        elif item.status == 'warning':
            print(f'[告警] {item.name}（非致命）| {item.detail}')
        elif item.status == 'failed':
            mark = '致命' if item.critical else '只记录'
            print(f'[失败] {item.name}（{mark}）| {item.detail}')
        elif item.status == 'skipped':
            why = f'，原因 {item.category}' if item.category else ''
            print(f'[跳过] {item.name}（本轮未执行{why}，不计成功）| {item.detail}')
    missing_deps = [item for item in outcomes
                    if item.category == DEPENDENCY_MISSING_CATEGORY]
    if missing_deps:
        # 依赖缺失单独成行：与「跳过」区分，避免被看成「本轮按计划没排上」。
        print(f'[日更] 依赖缺失·该步未执行 {len(missing_deps)} 步 | ' + ' | '.join(
            f'{item.name}：{item.detail}' for item in missing_deps))
    gate = state.get('quality_gate')
    if gate:
        print(f"[日更] 质量闸门 | 违规 {gate.get('violations', 0)} 条"
              f"（critical {gate.get('critical_violations', 0)} / warning 级 "
              f"{gate.get('warning_violations', 0)}"
              f"；行情规则 {gate.get('rule_violations', 0)}"
              f" / L0 体检 {gate.get('l0_violations', 0)}）"
              f" | 清单 {gate.get('report') or '—'}")
        released = gate.get('released') or {}
        if released:
            print(f"[日更] 质量闸门放行 | critical 违规 {released.get('violations', 0)} 条"
                  '已放行（--allow-quality-gate-violations：'
                  + '、'.join(f'{rule_id}={count}'
                             for rule_id, count in (released.get('rules') or {}).items())
                  + f"）| 清单 {released.get('report') or gate.get('report') or '—'}")
    l8 = state.get('live_reconcile')
    if l8:
        print(f"[日更] L8 对账 | 状态 {l8.get('state') or 'unknown'}"
              f" | exit={l8.get('exit_code')}")
    for line in _due_not_automated(plan):
        print(line)
    for line in _entrypoint_issues():
        print(f'[入口不可执行] {line}')
    # 退出码只按真故障（failed）决定：critical 步的 source_lag 已记为 failed（非 0），
    # 非 critical 的 source_lag 与既有告警步仍是 warning，不改变 rc。
    return 1 if any(item.critical and item.status == 'failed' for item in outcomes) else 0


def _step_entry(item: _StepOutcome, *, verbose: bool = False) -> dict[str, Any]:
    """状态卡里单步的一条记录：状态口径与 :class:`_StepOutcome` 完全同源。

    ``detail`` 默认只留首行（≤300 字）；``verbose`` 且该步由异常终结时，在首行后追加
    截断后的 traceback，排障不必重跑。字段本身不新增，仍写 ``detail``。
    """
    detail = (item.detail or '').strip().splitlines()
    text = detail[0][:300] if detail else ''
    if verbose and item.traceback:
        text = f'{text}\n{_trim_traceback(item.traceback)}'
    return {
        'step': item.key,
        'name': item.name,
        'status': item.status,
        'ok': item.ok,
        'skipped': item.skipped,
        'critical': item.critical,
        'category': item.category or None,
        'seconds': round(item.seconds, 2),
        'detail': text,
    }


def _write_step_card(plan: _Plan, outcomes: Sequence[_StepOutcome],
                     state: dict[str, Any], seconds: float,
                     slowest: Sequence[dict[str, Any]], code: int,
                     not_run: Sequence[str] = (), *,
                     verbose: bool = False) -> Path | None:
    """落一份「日更状态卡」：排查日更先读它，不必再翻 1MB+ console 日志。

    每步只留 ``name`` / ``seconds`` / ``ok`` 与 detail 首行，另给 Top5 慢步、总计、
    失败与告警清单、``daily_index`` 末日与行数、``run_id``；状态字段直接取
    :attr:`_StepOutcome.status`（ok / skipped / warning / failed），不新造口径，
    另单列 ``skipped``（本轮未执行）与 ``not_run``（本轮没排上的步骤）。
    按**运行日**命名（不是目标交易日）：同一天多轮时顶层是最后一轮，前几轮压进
    ``previous_runs``（最多 5 条）。落盘失败只告警，不影响退出码。
    """
    now = datetime.now()
    path = WORK_LOG_DIR / f'daily_step_card_{now:%Y%m%d}.json'
    failed = [item for item in outcomes if item.status == 'failed']
    warnings = [item for item in outcomes if item.status == 'warning']
    skipped = [item for item in outcomes if item.status == 'skipped']
    report = state.get('report') or {}
    # 测试里的 plan 是 duck-typed 替身，可能没有 root / range_label：取不到就留空，
    # 诊断件不参与判定，不能反过来把收尾打断。
    root = getattr(plan, 'root', None)
    latest = getattr(plan, 'latest', None)
    history: list[dict[str, Any]] = []
    if path.is_file():
        try:
            previous = json.loads(path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            previous = {}
        if isinstance(previous, dict):
            history = [item for item in (previous.get('previous_runs') or [])
                       if isinstance(item, dict)]
            if previous.get('run_id'):
                history.append({key: previous.get(key) for key in (
                    'run_id', 'generated_at', 'target_date', 'range', 'exit',
                    'seconds', 'counts')})
    counts = {
        'steps': len(outcomes),
        'ok': sum(1 for item in outcomes if item.status == 'ok'),
        'skipped': len(skipped),
        'warning': len(warnings),
        'failed': len(failed),
        'failed_critical': sum(1 for item in failed if item.critical),
        'dependency_missing': sum(1 for item in outcomes
                                  if item.category == DEPENDENCY_MISSING_CATEGORY),
        'not_run': len(not_run),
    }
    card = {
        'schema': 1,
        'run_id': _run_id(),
        'generated_at': now.isoformat(timespec='seconds'),
        'date': now.date().isoformat(),
        'target_date': latest.isoformat() if latest is not None else None,
        'range': getattr(plan, 'range_label', ''),
        'argv': sys.argv[1:],
        'exit': code,
        'seconds': round(seconds, 2),
        'counts': counts,
        'steps': [_step_entry(item, verbose=verbose) for item in outcomes],
        'slowest': [dict(item) for item in slowest],
        'failed': [_step_entry(item, verbose=verbose) for item in failed],
        'warnings': [_step_entry(item, verbose=verbose) for item in warnings],
        'skipped': [_step_entry(item, verbose=verbose) for item in skipped],
        'dependency_missing': [
            _step_entry(item, verbose=verbose) for item in outcomes
            if item.category == DEPENDENCY_MISSING_CATEGORY],
        'not_run': list(not_run),
        'changed_files': len(state.get('changed') or ()),
        'rows': {'added': report.get('added', 0), 'deleted': report.get('deleted', 0)},
        # 质量闸门与 L8 对账的关键数字显式入卡（缺省写 null，不参与判定）。
        'quality_gate': state.get('quality_gate'),
        'live_reconcile': state.get('live_reconcile'),
        'daily_index': _daily_index_facts(root),
        'previous_runs': history[-5:],
    }
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        # 同目录临时文件 + os.replace 原子落盘：并发/中断不会留下半截状态卡，
        # 读改写流程与字段语义不变（写入模块见 src.data.atomic_write）。
        write_text_atomic(
            json.dumps(card, ensure_ascii=False, indent=2), path, encoding='utf-8')
    except OSError as exc:
        logger.warning('[daily] 状态卡落盘失败（不影响判定）：{}', exc)
        return None
    _log_event({'event': 'step_card', 'pid': os.getpid(), 'path': str(path),
                'run_id': card['run_id'], 'exit': code,
                'seconds': card['seconds'], 'target': card['target_date'],
                'failed': counts['failed'], 'warning': counts['warning']})
    print(f'[日更] 状态卡 {path.as_posix()}（{counts["steps"]} 步 / '
          f'失败 {counts["failed"]} / 告警 {counts["warning"]} / '
          f'跳过 {counts["skipped"]} / 未运行 {counts["not_run"]}）')
    return path


def _write_step_history(plan: _Plan, outcomes: Sequence[_StepOutcome],
                        seconds: float, code: int) -> Path | None:
    """本轮分步历史：一步一行 JSONL，逐轮追加（不覆盖），供耗时长尾分析。

    每行字段：``run_id`` / ``target_date`` / ``step`` / ``name`` / ``status`` /
    ``skipped`` / ``critical`` / ``category`` / ``rc`` / ``started_at`` / ``ended_at`` /
    ``seconds`` / ``calls`` / ``call_seconds`` / ``counts`` / ``detail``。
    ``calls`` 与 ``call_seconds`` 是本步派生子进程的次数与耗时（外部请求与重任务
    的代理指标），``counts`` 是从明细抽出的量化产出（件数 / 行数 / 覆盖数），
    两者合起来即可判「慢是因为数据多」还是「卡在外部请求」。
    与状态卡互不替代：状态卡是「一天一份、可读摘要」，本文件是「一轮一段、
    逐轮追加的时间序列」。落盘失败只告警，不影响退出码。
    """
    now = datetime.now()
    path = _step_history_path(now.date())
    target = getattr(plan, 'latest', None)
    run_id = _run_id()
    common = {'schema': 1, 'run_id': run_id, 'pid': os.getpid(),
              'date': now.date().isoformat(),
              'target_date': target.isoformat() if target is not None else None,
              'range': getattr(plan, 'range_label', ''),
              'run_seconds': round(seconds, 2), 'run_exit': code}
    lines = []
    for item in outcomes:
        record = dict(common)
        record.update({
            'step': item.key, 'name': item.name, 'critical': item.critical,
            'status': item.status, 'category': item.category or None,
            'skipped': item.status == 'skipped', 'rc': item.rc,
            'started_at': item.started_at, 'ended_at': item.ended_at,
            'seconds': round(item.seconds, 2),
            'calls': item.calls, 'call_seconds': round(item.call_seconds, 2),
            'counts': item.counts or None, 'detail': _detail_line(item.detail),
        })
        lines.append(json.dumps(record, ensure_ascii=False))
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('a', encoding='utf-8') as handle:
            handle.write('\n'.join(lines) + '\n')
    except OSError as exc:
        logger.warning('[daily] 分步历史落盘失败（不影响判定）：{}', exc)
        return None
    _log_event({'event': 'step_history', 'pid': os.getpid(), 'path': str(path),
                'run_id': run_id, 'steps': len(lines),
                'seconds': round(seconds, 2)})
    return path
