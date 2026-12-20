"""队列级进程锁：同一队列状态目录同时只允许一个进程执行。

锁文件 ``<state_dir>/queue.lock`` 用 ``O_CREAT | O_EXCL`` 原子创建；写入
``pid`` / ``run_id`` / ``started_at``。判定复用
:func:`src.utils.entry_lock.assess_lock` 的唯一口径：

- 持锁进程存活 → 拒绝，抛 :class:`LockHeldError`（CLI 退出码 2）；
- 进程已不存在 → 视为陈旧锁，归档为 ``queue.lock.stale.<时间戳>`` 后接管；
- 释放前用 :func:`src.utils.entry_lock.holder_mismatch` 校验 pid + run_id，
  避免把接管者的锁删掉。
"""

from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path
from types import TracebackType
from typing import Any

from src.backtest.queue.models import LockHeldError, now_iso
from src.utils.entry_lock import assess_lock, holder_mismatch, read_lock_payload


class QueueLock:
    """可重入一次都不行的互斥锁；用 ``with`` 保证异常路径也释放。"""

    def __init__(self, path: str | Path, *, max_age_hours: float = 24.0) -> None:
        self.path = Path(path)
        self.max_age_hours = max_age_hours
        self.run_id = os.urandom(8).hex()
        self._held = False

    def _payload(self) -> dict[str, Any]:
        return {
            'pid': os.getpid(),
            'run_id': self.run_id,
            'started_at': now_iso(),
            'queue_lock': True,
        }

    def _archive_stale(self) -> None:
        stamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        os.replace(self.path, self.path.with_name(
            f'{self.path.name}.stale.{stamp}'))

    def acquire(self) -> None:
        """取锁；被活跃进程占用抛 :class:`LockHeldError`。"""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        for _ in range(2):
            try:
                fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
            except FileExistsError:
                state = assess_lock(self.path, self.max_age_hours)
                if state.stale:
                    self._archive_stale()
                    continue
                raise LockHeldError(
                    '队列已被另一进程占用：'
                    f'pid={state.pid} started_at={state.started_at} '
                    f'锁文件={self.path}') from None
            else:
                with os.fdopen(fd, 'w', encoding='utf-8') as handle:
                    json.dump(self._payload(), handle, ensure_ascii=False)
                self._held = True
                return
        raise LockHeldError(f'队列锁竞争失败（多次重试仍未取得）：{self.path}')

    def release(self) -> None:
        """释放自己持有的锁；已被他人接管则跳过。"""
        if not self._held:
            return
        self._held = False
        payload = read_lock_payload(self.path)
        if holder_mismatch(payload, token={'run_id': self.run_id}):
            return
        self.path.unlink(missing_ok=True)

    def __enter__(self) -> QueueLock:
        self.acquire()
        return self

    def __exit__(self, exc_type: type[BaseException] | None,
                 exc: BaseException | None,
                 tb: TracebackType | None) -> None:
        self.release()


__all__ = ['QueueLock']
