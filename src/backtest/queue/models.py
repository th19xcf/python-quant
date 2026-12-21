"""回测任务队列的模型、状态机与异常定义。

状态机（单向，只有 ``pending`` 可在重跑时回到自身）::

    pending -> running -> succeeded
                       -> failed
    pending -> cancelled（人工取消，任何模式都不执行）

``running`` 是易失状态：进程异常退出后下一次启动由
:meth:`src.backtest.queue.store.QueueStore.reconcile` 统一改判为 ``failed``，
只有拿到队列锁的进程才会做这个改判。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any, Mapping


class QueueError(Exception):
    """队列文件或命令行配置错误（CLI 退出码 2）。"""


class LockHeldError(QueueError):
    """同一队列目录已被其它进程持有（CLI 退出码 2）。"""


class TaskStatus(StrEnum):
    """任务状态枚举（落盘值即状态机节点名）。"""

    PENDING = 'pending'
    RUNNING = 'running'
    SUCCEEDED = 'succeeded'
    FAILED = 'failed'
    CANCELLED = 'cancelled'


#: 终态：``--resume`` 不再执行（cancelled 是人工决定，任何模式都不执行）。
TERMINAL_STATUSES = frozenset({TaskStatus.SUCCEEDED, TaskStatus.CANCELLED})


def now_iso() -> str:
    """本地时间 ISO 字符串（秒级，便于人读与排序）。"""
    return datetime.now().isoformat(timespec='seconds')


@dataclass(frozen=True)
class TaskSpec:
    """队列文件里的一个任务：名字 + spec 路径 + 覆盖参数。"""

    name: str
    spec: str
    overrides: Mapping[str, Any] = field(default_factory=dict)


def _opt_int(payload: Mapping[str, Any], key: str) -> int | None:
    value = payload.get(key)
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise QueueError(f'状态字段 {key!r} 不是整数：{value!r}') from exc


def _opt_str(payload: Mapping[str, Any], key: str) -> str | None:
    value = payload.get(key)
    return None if value is None else str(value)


@dataclass
class TaskState:
    """单个任务的状态（每个任务一个 state.json，互不覆盖）。"""

    name: str
    spec: str
    status: TaskStatus = TaskStatus.PENDING
    attempts: int = 0
    pid: int | None = None
    started_at: str | None = None
    finished_at: str | None = None
    exit_code: int | None = None
    message: str = ''
    log: str = ''

    def to_payload(self) -> dict[str, Any]:
        """转成可 JSON 序列化的 dict（字段即落盘 schema）。"""
        return {
            'name': self.name,
            'spec': self.spec,
            'status': self.status.value,
            'attempts': self.attempts,
            'pid': self.pid,
            'started_at': self.started_at,
            'finished_at': self.finished_at,
            'exit_code': self.exit_code,
            'message': self.message,
            'log': self.log,
        }

    @classmethod
    def from_payload(cls, payload: Mapping[str, Any]) -> TaskState:
        """从 state.json 还原；字段非法时抛 :class:`QueueError`。"""
        raw_status = str(payload.get('status') or TaskStatus.PENDING.value)
        try:
            status = TaskStatus(raw_status)
        except ValueError as exc:
            raise QueueError(f'未知任务状态：{raw_status!r}') from exc
        return cls(
            name=str(payload.get('name') or ''),
            spec=str(payload.get('spec') or ''),
            status=status,
            attempts=_opt_int(payload, 'attempts') or 0,
            pid=_opt_int(payload, 'pid'),
            started_at=_opt_str(payload, 'started_at'),
            finished_at=_opt_str(payload, 'finished_at'),
            exit_code=_opt_int(payload, 'exit_code'),
            message=str(payload.get('message') or ''),
            log=str(payload.get('log') or ''),
        )


__all__ = [
    'LockHeldError',
    'QueueError',
    'TERMINAL_STATUSES',
    'TaskSpec',
    'TaskState',
    'TaskStatus',
    'now_iso',
]
