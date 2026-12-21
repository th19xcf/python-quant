"""回测任务队列：按序执行 spec、并发上限、失败隔离与断点续跑。

入口：``tools/backtest_queue.py``（正式入口，见
``docs/tools正式入口与legacy清单_2026-12-05.md``）。纯逻辑放本包，命令行
输出与退出码映射只在 tools 侧实现。
"""

from __future__ import annotations

from src.backtest.queue.executor import (
    MAX_CONCURRENCY,
    QueueResult,
    Runner,
    execute_queue,
    select_tasks,
)
from src.backtest.queue.lock import QueueLock
from src.backtest.queue.models import (
    TERMINAL_STATUSES,
    LockHeldError,
    QueueError,
    TaskSpec,
    TaskState,
    TaskStatus,
)
from src.backtest.queue.runners import (
    deep_merge,
    materialize_spec,
    subprocess_runner,
)
from src.backtest.queue.store import QueueStore, load_queue_file, slugify

__all__ = [
    'MAX_CONCURRENCY',
    'LockHeldError',
    'QueueError',
    'QueueLock',
    'QueueResult',
    'QueueStore',
    'Runner',
    'TERMINAL_STATUSES',
    'TaskSpec',
    'TaskState',
    'TaskStatus',
    'deep_merge',
    'execute_queue',
    'load_queue_file',
    'materialize_spec',
    'select_tasks',
    'slugify',
    'subprocess_runner',
]
