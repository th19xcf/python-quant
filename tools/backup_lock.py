#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/maintenance_entry.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""备份同步互斥锁：同一时刻只允许一个进程写同一个备份仓。

与 ``tools/maintenance_entry.py`` 的入口锁同口径：``_locks/backup.lock`` 用
``O_CREAT|O_EXCL`` 独占创建，内容含 pid / started_at / owner；后到的一方**不等待、
不重试**，由调用方提示「已有备份在进行」并退出（退出码 3）。持锁进程已死或持锁
超过 :data:`LOCK_MAX_AGE_HOURS` 判陈旧，归档为 ``*.stale.<时间戳>`` 后接管。

锁路径可用环境变量 ``QUANT_BACKUP_LOCK_PATH`` 覆盖，仅用于测试与隔离运行；生产
环境走默认的 ``<仓库根>/_locks/backup.lock``。
"""

from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_LOCK_PATH = ROOT / '_locks' / 'backup.lock'

#: 超过该时长仍被持有即判陈旧（备份同步正常在数分钟内结束）。
LOCK_MAX_AGE_HOURS = 6.0
#: 撞到活跃锁时调用方的退出码，与维护入口保持一致。
EXIT_LOCK_BUSY = 3


class BackupBusy(RuntimeError):
    """已有活跃的备份同步进程持锁。"""


def lock_path() -> Path:
    """返回当前生效的锁文件路径（环境变量覆盖优先）。"""
    override = os.environ.get('QUANT_BACKUP_LOCK_PATH')
    return Path(override) if override else DEFAULT_LOCK_PATH


def _now() -> datetime:
    return datetime.now()


def _pid_alive(pid: int) -> bool:
    """进程存活判定（不发信号，避免误杀）；判定失败按存活处理，宁可拒绝也不覆盖。"""
    if pid <= 0:
        return False
    if os.name == 'nt':
        try:
            import ctypes  # noqa: PLC0415 - 仅 Windows

            handle = ctypes.windll.kernel32.OpenProcess(0x00100000, False, pid)
        except Exception:  # noqa: BLE001 - 判定失败按存活处理
            return True
        if not handle:
            return False
        ctypes.windll.kernel32.CloseHandle(handle)
        return True
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def _read(path: Path) -> dict:
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {}


def _age_hours(info: dict) -> float:
    try:
        return (_now() - datetime.fromisoformat(str(info.get('started_at')))).total_seconds() / 3600
    except (TypeError, ValueError):
        return LOCK_MAX_AGE_HOURS + 1.0


def holder(path: Path | None = None) -> dict | None:
    """返回活跃持锁者信息；无锁、陈旧锁（进程已死或超龄）返回 ``None``。"""
    target = path or lock_path()
    if not target.is_file():
        return None
    info = _read(target)
    pid = int(info.get('pid') or 0)
    if _pid_alive(pid) and _age_hours(info) <= LOCK_MAX_AGE_HOURS:
        return {
            'pid': pid,
            'started_at': info.get('started_at', '?'),
            'owner': info.get('owner', '?'),
            'lock': str(target),
        }
    return None


def acquire(owner: str, path: Path | None = None) -> Path | None:
    """取备份锁；撞到活跃锁返回 ``None``，陈旧锁归档后接管。"""
    target = path or lock_path()
    target.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        'pid': os.getpid(),
        'started_at': _now().isoformat(timespec='seconds'),
        'owner': owner,
    }
    for _ in range(2):
        try:
            fd = os.open(str(target), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            if holder(target):
                return None
            archived = target.with_name(f'{target.name}.stale.{_now():%Y%m%d%H%M%S}')
            try:
                os.replace(target, archived)
            except OSError:
                continue
            continue
        with os.fdopen(fd, 'w', encoding='utf-8') as handle:
            json.dump(payload, handle, ensure_ascii=False)
        return target
    raise BackupBusy(f'两次尝试仍未取得备份锁：{target}')


def release(path: Path) -> None:
    """释放备份锁；文件已被清理时静默返回。"""
    try:
        path.unlink()
    except FileNotFoundError:
        return
    except OSError as exc:  # noqa: BLE001 - 释放失败不阻断，留待人工清理
        raise BackupBusy(f'备份锁释放失败（需人工清理 {path}）：{exc}') from exc
