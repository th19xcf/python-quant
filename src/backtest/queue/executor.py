"""按顺序执行回测队列：并发上限、失败隔离、断点续跑与 dry-run。

执行语义
--------
- 队列内按文件顺序提交任务；``concurrency=1`` 时严格串行，>1 时用线程池
  并发，单任务异常只影响自己（失败隔离），不中断整批。
- 每个任务执行前后各写一次 ``state.json``：先 ``running``（带 pid / 次数），
  结束后写 ``succeeded`` / ``failed`` 与退出码；日志由 runner 追加到
  ``task.log``。
- ``--resume``：跳过 ``succeeded`` 与 ``cancelled``，只重跑 ``failed`` /
  ``pending`` 以及上次中断被改判的 ``failed``。
- 不带 ``--resume``：对 ``succeeded`` / ``failed`` 重置为 ``pending`` 重跑；
  ``cancelled`` 属于人工决定，任何模式都不执行。
- ``dry_run``：只读判定，不取锁、不写状态、不调用 runner，输出计划。

退出码：全部成功 0，出现失败 1，配置 / 锁冲突 2（由 CLI 统一映射）。
"""

from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Sequence

from src.backtest.queue.models import (
    TERMINAL_STATUSES,
    QueueError,
    TaskSpec,
    TaskStatus,
    now_iso,
)
from src.backtest.queue.store import QueueStore

#: 单个任务的执行器签名：任务 + 日志路径 → 退出码（0 为成功）。
Runner = Callable[[TaskSpec, Path], int]

MAX_CONCURRENCY = 4


@dataclass
class QueueResult:
    """一次队列执行的汇总（只放名字，明细在各自 state.json）。"""

    planned: list[str] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)
    interrupted: list[str] = field(default_factory=list)
    succeeded: list[str] = field(default_factory=list)
    failed: list[str] = field(default_factory=list)
    dry_run: bool = False

    @property
    def exit_code(self) -> int:
        """全部成功 0；有失败 1。"""
        return 1 if self.failed else 0

    def to_payload(self) -> dict[str, Any]:
        return {
            'mode': 'dry-run' if self.dry_run else 'apply',
            'exit_code': self.exit_code,
            'planned': list(self.planned),
            'skipped': list(self.skipped),
            'interrupted': list(self.interrupted),
            'succeeded': list(self.succeeded),
            'failed': list(self.failed),
        }


def select_tasks(tasks: list[TaskSpec],
                 only: Sequence[str] | None = None) -> list[TaskSpec]:
    """按 ``--only`` 选任务；名字不存在即配置错误。"""
    if not only:
        return list(tasks)
    wanted = [name.strip() for chunk in only for name in chunk.split(',')
              if name.strip()]
    known = {task.name for task in tasks}
    unknown = [name for name in wanted if name not in known]
    if unknown:
        raise QueueError(f'--only 指定了队列里不存在的任务：{unknown}')
    wanted_set = set(wanted)
    return [task for task in tasks if task.name in wanted_set]


def _run_one(task: TaskSpec, store: QueueStore, runner: Runner) -> int:
    """执行单个任务并落状态；异常一律转成失败，不向上抛。"""
    state = store.read_state(task.name) or store.new_state(task)
    state.status = TaskStatus.RUNNING
    state.attempts += 1
    state.pid = os.getpid()
    state.started_at = now_iso()
    state.finished_at = None
    state.exit_code = None
    state.message = ''
    state.log = store.rel_log(task.name)
    store.write_state(state)
    code = 1
    try:
        code = int(runner(task, store.log_path(task.name)))
    except Exception as exc:  # noqa: BLE001 - 单任务异常必须隔离成 failed
        code = 1
        state.message = f'{type(exc).__name__}: {exc}'
    else:
        if code != 0:
            state.message = f'runner 退出码 {code}'
    finally:
        state.status = TaskStatus.SUCCEEDED if code == 0 else TaskStatus.FAILED
        state.exit_code = code
        state.finished_at = now_iso()
        store.write_state(state)
    return code


def execute_queue(tasks: list[TaskSpec], *, store: QueueStore, runner: Runner,
                  concurrency: int = 1, resume: bool = False,
                  only: Sequence[str] | None = None,
                  dry_run: bool = False) -> QueueResult:
    """执行队列并返回汇总；调用方负责持锁（``dry_run`` 除外）。"""
    if not 1 <= concurrency <= MAX_CONCURRENCY:
        raise QueueError(
            f'并发上限必须在 1..{MAX_CONCURRENCY} 之间，收到 {concurrency}')
    selected = select_tasks(tasks, only)
    result = QueueResult(dry_run=dry_run)
    result.interrupted = store.reconcile(tasks, dry_run=dry_run)

    runnable: list[TaskSpec] = []
    for task in selected:
        state = store.read_state(task.name) or store.new_state(task)
        if state.status is TaskStatus.CANCELLED:
            result.skipped.append(task.name)
            continue
        if resume and state.status in TERMINAL_STATUSES:
            result.skipped.append(task.name)
            continue
        if dry_run:
            result.planned.append(task.name)
            continue
        if state.status in TERMINAL_STATUSES:
            state.status = TaskStatus.PENDING
            state.message = ''
            store.write_state(state)
        runnable.append(task)

    if dry_run or not runnable:
        return result

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = {pool.submit(_run_one, task, store, runner): task
                   for task in runnable}
        for future in as_completed(futures):
            task = futures[future]
            code = future.result()
            if code == 0:
                result.succeeded.append(task.name)
            else:
                result.failed.append(task.name)
    return result


__all__ = [
    'MAX_CONCURRENCY',
    'QueueResult',
    'Runner',
    'execute_queue',
    'select_tasks',
]
