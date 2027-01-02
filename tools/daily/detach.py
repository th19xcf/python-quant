"""日更进程脱离与控制台落盘（M12 搬迁）。

M12 纯搬迁自 ``tools/daily_update.py``（2027-01-02）：``_ConsoleTee`` /
``_install_console_tee`` / ``_child_env`` / ``_popen_detached`` / ``_relay`` /
``_spawn_detached`` / ``_detach_started`` / ``_verify_detach`` 逐字搬来——拉起参数、
两跳中继、自检窗口、文案与退出码一字未改。

边界（按 ``work/records/结构债拆分设计_2027-01-02.md`` §七「保留符号的转发契约」）：
``_console_log_path`` / ``_CONSOLE_HANDLES`` / ``_pid_alive`` / ``DETACH_ENV`` /
``DETACH_RELAY_FLAG`` / ``DETACH_START_CHECK_SECONDS`` / ``_SELF`` / ``_DETACHED_PROCESS``
等仍是主文件单点定义，本模块按调用时 ``_main_module()`` 取值，不复制第二份——测试的
``monkeypatch.setattr(du, ...)``（``_detach_stub`` 改 ``_console_log_path``、
``test_detach_start_check_waits_ten_seconds_and_fails`` 改
``DETACH_START_CHECK_SECONDS``、5 处 ``_pid_alive``）因此照旧命中。控制台句柄列表
（模块级可变）留主文件，本模块只 ``append``，不新增模块级状态。
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from tools.daily.common import _read_log_tail


def _main_module() -> Any:
    """主文件模块（按调用时取）：路径常量、脱离参数与打桩目标仍是它的单点定义。"""
    import tools.daily_update as main  # noqa: PLC0415 - 反向引用，避免循环导入

    return main


class _ConsoleTee:
    """stdout/stderr 双写：原样转发终端，同时追加到控制台日志。"""

    def __init__(self, stream: Any, handle: Any) -> None:
        self._stream = stream
        self._handle = handle

    def write(self, text: str) -> int:
        try:
            self._handle.write(text)
            self._handle.flush()
        except (OSError, ValueError):
            pass
        return self._stream.write(text)

    def flush(self) -> None:
        try:
            self._handle.flush()
        except (OSError, ValueError):
            pass
        self._stream.flush()

    def isatty(self) -> bool:
        return False

    def fileno(self) -> int:
        return self._stream.fileno()


def _install_console_tee() -> None:
    """启动时把本进程 stdout/stderr 落盘到 logs/daily_YYYYMMDD_console.log。"""
    main = _main_module()
    try:
        path = main._console_log_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        handle = path.open('a', encoding='utf-8', errors='replace')
    except OSError as exc:
        main.logger.warning('[daily] 无法打开控制台日志（{}），仅保留终端输出', exc)
        return
    main._CONSOLE_HANDLES.append(handle)
    sys.stdout = _ConsoleTee(sys.stdout, handle)  # type: ignore[assignment]
    sys.stderr = _ConsoleTee(sys.stderr, handle)  # type: ignore[assignment]


def _child_env() -> dict[str, str]:
    """子进程环境：注入仓库根、标记脱离模式、关掉 Python 输出缓冲。"""
    main = _main_module()
    env = dict(os.environ)
    existing = env.get('PYTHONPATH')
    env['PYTHONPATH'] = (str(main.ROOT) if not existing
                         else str(main.ROOT) + os.pathsep + existing)
    env[main.DETACH_ENV] = '1'
    env['PYTHONUNBUFFERED'] = '1'
    return env


def _popen_detached(cmd: list[str], *, stdout: Any,
                    env: dict[str, str]) -> subprocess.Popen[Any]:
    """起一个不共享父控制台的进程（Windows 用 DETACHED_PROCESS + 新进程组）。

    ``CREATE_BREAKAWAY_FROM_JOB`` 在禁止 breakaway 的作业对象里会被拒（Access
    denied），此时退回不带 breakaway 的拉起；这两条都不需要管理员权限。
    """
    main = _main_module()
    kwargs: dict[str, Any] = {'stdin': subprocess.DEVNULL, 'stdout': stdout,
                              'stderr': subprocess.STDOUT, 'cwd': str(main.ROOT),
                              'env': env, 'close_fds': True}
    if os.name == 'nt':
        flags = main._DETACHED_PROCESS | main._CREATE_NEW_PROCESS_GROUP
        try:
            return subprocess.Popen(cmd, creationflags=flags | main._CREATE_BREAKAWAY_FROM_JOB,
                                    **kwargs)
        except OSError:
            return subprocess.Popen(cmd, creationflags=flags, **kwargs)
    return subprocess.Popen(cmd, start_new_session=True, **kwargs)


def _relay(argv: list[str]) -> int:
    """中继：拉起真正的日更进程后立刻退出，让目标进程成为孤儿。

    目标进程的父进程（本中继）消失后，父终端按进程树硬杀时枚举不到它；
    本中继自己只打印一行 ``pid=<n>`` 到拉起方的管道，不等待目标进程。
    """
    payload = json.loads(argv[argv.index(_main_module().DETACH_RELAY_FLAG) + 1])
    log_path = Path(payload['log'])
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open('a', encoding='utf-8', errors='replace') as handle:
        proc = _popen_detached(list(payload['cmd']), stdout=handle, env=_child_env())
    print(f'pid={proc.pid}', flush=True)
    return 0


def _spawn_detached(cmd: list[str], log_path: Path) -> int:
    """把 ``cmd`` 以脱离当前终端的方式拉起，返回最终进程 pid（0=没取到）。

    Windows 走两跳：本进程 → 中继（拉起目标后立即退出）→ 目标。非 Windows 直接
    用 ``start_new_session``。``cmd`` 的 stdout/stderr 在 OS 层追加到 ``log_path``。
    2026-11-25 16:11 那轮日更就是被拉起它的终端连带硬杀（pid 31604 无 run_end）。
    """
    main = _main_module()
    log_path.parent.mkdir(parents=True, exist_ok=True)
    env = _child_env()
    if os.name != 'nt':
        with log_path.open('a', encoding='utf-8', errors='replace') as handle:
            return _popen_detached(cmd, stdout=handle, env=env).pid
    payload = json.dumps({'cmd': cmd, 'log': str(log_path)}, ensure_ascii=False)
    relay = [sys.executable, str(main._SELF), main.DETACH_RELAY_FLAG, payload]
    proc = _popen_detached(relay, stdout=subprocess.PIPE, env=env)
    try:
        out, _ = proc.communicate(timeout=20)
    except subprocess.TimeoutExpired:
        proc.kill()
        return 0
    if isinstance(out, bytes):
        out = out.decode('utf-8', 'replace')
    match = re.search(r'pid=(\d+)', out or '')
    return int(match.group(1)) if match else 0


def _detach_started(pid: int) -> bool:
    """统一日志里是否已有该 pid 的 run_start（子进程已进入主流程）。"""
    return any(item.get('event') == 'run_start' and item.get('pid') == pid
               for item in _read_log_tail())


def _verify_detach(pid: int, wait: float | None = None) -> str | None:
    """脱离启动自检：``wait`` 秒内须「子进程存活 + 日志已出现 run_start」。

    通过返回 None，否则返回失败原因。子进程若在这段窗口内正常跑完（``--only``
    单步等小任务），run_start 已经出现，按成功处理，不误判为启动失败。
    """
    main = _main_module()
    limit = main.DETACH_START_CHECK_SECONDS if wait is None else wait
    deadline = time.monotonic() + limit
    while True:
        if _detach_started(pid):
            return None
        if not main._pid_alive(pid):
            return '子进程已退出且日志无 run_start'
        if time.monotonic() >= deadline:
            return f'{limit:.0f}s 内日志未出现 run_start'
        time.sleep(0.5)
