"""入口锁判定（唯一口径）：进程存活即活跃，超龄只作告警。

背景（2026-12-18 复审）
-----------------------
``tools/daily_update.py`` 与 ``tools/maintenance_entry.py`` 原先对「持锁进程仍
存活、但持锁时长已超过 ``max_age_hours``」给出相反结论：日更拒绝接管（须显式
``--force-takeover``），维护入口却按陈旧锁归档后接管。口径分叉会让维护档与
日更并发写本地存储根目录（由 :func:`src.data.paths.store_root` 解析）。本模块
把判定收敛到 :func:`assess_lock`，两个入口只消费结论、不再各自实现。

判定规则（改这里，两处同时生效）
--------------------------------
- 锁内 ``pid`` 对应进程存活 → **活跃**：``active`` 为真，无论持锁多久；
  ``over_age`` 只是告警信号，不改变判定；强夺必须由调用方显式传
  ``--force-takeover``。
- 进程已不存在（或锁内取不到可用 ``pid``）→ **陈旧**：``stale`` 为真，
  归档为 ``*.stale.<时间戳>`` 后接管。
- ``pid`` 等于当前进程 → ``owned`` 为真（自己持有，不视为被挡）。
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Mapping

#: 进程存活判定签名；两个入口把自己的实现（或测试替身）传进来。
PidAlive = Callable[[int], bool]


def _windows_kernel32() -> Any:
    """取 Windows ``kernel32``；导入/取属性失败返回 ``None``（按存活处理）。"""
    try:
        import ctypes  # noqa: PLC0415 - 仅 Windows

        return ctypes.windll.kernel32  # type: ignore[attr-defined]  # 仅 Windows 有该属性
    except (ImportError, AttributeError, OSError):
        # 取不到 kernel32 时按存活处理，宁可拒绝也不覆盖
        return None


def pid_alive(pid: int) -> bool:
    """进程存活判定（不发信号，避免误杀）；判定失败按存活处理。"""
    if pid <= 0:
        return False
    if os.name == 'nt':
        kernel32 = _windows_kernel32()
        if kernel32 is None:
            return True
        handle = kernel32.OpenProcess(0x00100000, False, pid)
        if not handle:
            return False
        kernel32.CloseHandle(handle)
        return True
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def read_lock_payload(path: str | Path) -> dict[str, Any]:
    """读锁文件内容；缺失、非法 JSON 或顶层不是对象时返回空字典。"""
    try:
        payload = json.loads(Path(path).read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {}
    return payload if isinstance(payload, dict) else {}


@dataclass(frozen=True)
class LockState:
    """一次锁判定的结论（构造后不改，调用方只读）。

    ``age_hours`` 为 ``None`` 表示锁内 ``started_at`` 缺失或不可解析——此时
    ``over_age`` 按真处理（无法判定持锁时长，按超龄告警），但**不影响**
    ``active`` / ``stale``：判定只看进程存活。
    """

    path: Path
    exists: bool
    pid: int = 0
    started_at: str | None = None
    age_hours: float | None = None
    alive: bool = False
    over_age: bool = False
    info: Mapping[str, Any] = field(default_factory=dict)

    @property
    def owned(self) -> bool:
        """锁由当前进程持有。"""
        return self.exists and self.pid == os.getpid()

    @property
    def active(self) -> bool:
        """活跃锁：进程存活且不是自己——后到的一方不得接管，超龄亦然。"""
        return self.exists and self.alive and self.pid != os.getpid()

    @property
    def stale(self) -> bool:
        """陈旧锁：文件在、进程已不存在——可归档后接管。"""
        return self.exists and not self.alive


def assess_lock(path: str | Path, max_age_hours: float, *,
                alive_check: PidAlive | None = None,
                now: datetime | None = None) -> LockState:
    """按唯一口径判定锁状态（见模块 docstring 的三条规则）。"""
    lock_path = Path(path)
    if not lock_path.is_file():
        return LockState(path=lock_path, exists=False)
    info = read_lock_payload(lock_path)
    pid = int(info.get('pid') or 0)
    started_at = info.get('started_at')
    age_hours: float | None
    try:
        age_hours = ((now or datetime.now())
                     - datetime.fromisoformat(str(started_at))).total_seconds() / 3600
    except (TypeError, ValueError):
        age_hours = None
    alive = bool((alive_check or pid_alive)(pid))
    return LockState(
        path=lock_path,
        exists=True,
        pid=pid,
        started_at=None if started_at is None else str(started_at),
        age_hours=age_hours,
        alive=alive,
        over_age=age_hours is None or age_hours > max_age_hours,
        info=info,
    )


def holder_mismatch(payload: Mapping[str, Any] | None, *,
                    token: Mapping[str, Any] | None = None) -> str:
    """判断锁是否由「本进程 + 本次令牌」持有；返回不符原因（空串表示自己持有）。

    释放锁之前必须过这一关：``--force-takeover`` 之后原持有者仍会在 ``finally``
    里释放锁，若不校验就会把新持锁者的锁删掉。校验项：

    - ``pid`` 必须等于当前进程（核心：接管者与被接管者必然是不同进程）；
    - 传入 ``token`` 时，锁内 ``run_id`` / ``started_at`` 必须与令牌一致
      （防 pid 复用：同一 pid 的另一次运行不能删本次运行的锁）。
    """
    if not payload:
        return '锁内容不可解析，无法确认持有者'
    own_pid = os.getpid()
    holder_pid = int(payload.get('pid') or 0)
    if holder_pid != own_pid:
        return f'锁内 pid {holder_pid} 不是本进程 {own_pid}'
    if token:
        for key in ('run_id', 'started_at'):
            expected = token.get(key)
            if expected and payload.get(key) != expected:
                return (f'{key} 不一致（锁内 {payload.get(key)!r}，'
                        f'本次 {expected!r}）')
    return ''


__all__ = [
    'LockState',
    'PidAlive',
    'assess_lock',
    'holder_mismatch',
    'pid_alive',
    'read_lock_payload',
]
