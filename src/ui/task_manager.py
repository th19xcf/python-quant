#!/usr/bin/env python3

"""
任务管理器模块，负责管理后台线程任务，提供任务状态跟踪和取消功能
"""

import concurrent.futures
import inspect
import threading
import uuid
from collections.abc import Callable
from typing import Any, Dict

from loguru import logger
from PySide6.QtCore import QObject, QRunnable, QThreadPool, Signal

# 全局共享的工作线程池：原先每个任务都新建 ThreadPoolExecutor(max_workers=1)，
# 任务频繁创建/销毁线程的开销与线程数不受控。这里复用同一个池并限制并发上限。
_EXECUTOR: concurrent.futures.ThreadPoolExecutor | None = None
_EXECUTOR_LOCK = threading.Lock()
_EXECUTOR_MAX_WORKERS = 8


def _get_executor() -> concurrent.futures.ThreadPoolExecutor:
    """获取（惰性创建）全局任务工作线程池"""
    global _EXECUTOR
    with _EXECUTOR_LOCK:
        if _EXECUTOR is None:
            _EXECUTOR = concurrent.futures.ThreadPoolExecutor(
                max_workers=_EXECUTOR_MAX_WORKERS, thread_name_prefix='task-exec'
            )
        return _EXECUTOR


def shutdown_executor(wait: bool = False) -> None:
    """关闭全局任务工作线程池（应用退出时调用）"""
    global _EXECUTOR
    with _EXECUTOR_LOCK:
        if _EXECUTOR is not None:
            _EXECUTOR.shutdown(wait=wait, cancel_futures=True)
            _EXECUTOR = None


class TaskSignals(QObject):
    """
    任务信号类，定义任务相关的信号
    """
    started = Signal(str, str)  # 任务开始信号 (task_id, task_name)
    progress = Signal(str, int, int)  # 任务进度信号 (task_id, current, total)
    completed = Signal(str, Any)  # 任务完成信号 (task_id, result)
    error = Signal(str, str)  # 任务错误信号 (task_id, error_message)
    finished = Signal(str)  # 任务结束信号 (task_id)


class TaskRunner(QRunnable):
    """
    任务运行器，用于在后台线程中执行任务
    """

    def __init__(self, task_id: str, task_name: str, func: Callable, args: tuple = (),
                 kwargs: dict | None = None, timeout_seconds: float | None = 60):
        """
        初始化任务运行器

        Args:
            task_id: 任务ID
            task_name: 任务名称
            func: 要执行的函数
            args: 函数参数
            kwargs: 函数关键字参数
            timeout_seconds: 任务超时（秒）；None 表示不限时（长区间回测用）
        """
        if kwargs is None:
            kwargs = {}
        super().__init__()
        self.task_id = task_id
        self.task_name = task_name
        self.func = func
        self.args = args
        self.kwargs = kwargs
        self.timeout_seconds = timeout_seconds
        self.signals = TaskSignals()
        self.is_cancelled = False
        # 协作式取消信号：任务函数若声明 cancel_event 参数，可轮询它提前退出
        self.cancel_event = threading.Event()
        self._future: Any = None

    def run(self) -> None:
        """
        运行任务
        """
        import time
        start_time = time.time()

        try:
            # 发送任务开始信号
            self.signals.started.emit(self.task_id, self.task_name)

            # 执行任务，添加超时检查
            result = self._run_with_timeout()

            # 发送任务完成信号
            self.signals.completed.emit(self.task_id, result)

        except Exception as e:  # noqa: BLE001
            error_msg = f"任务执行失败: {str(e)}"
            logger.exception(error_msg)
            self.signals.error.emit(self.task_id, error_msg)
        finally:
            # 发送任务结束信号
            elapsed_time = time.time() - start_time
            logger.info(f"任务完成: {self.task_name} (ID: {self.task_id})，耗时: {elapsed_time:.2f}秒")
            self.signals.finished.emit(self.task_id)

    def _run_with_timeout(self):
        """
        带超时的任务执行（超时时间取自 timeout_seconds，None 表示不限时）

        Returns:
            任务执行结果

        Raises:
            TimeoutError: 任务执行超时
        """
        timeout_seconds = self.timeout_seconds

        # 提交到全局共享线程池；不能用 `with`（退出时 shutdown(wait=True) 会把
        # 已超时的等待重新阻塞回去，超时形同虚设）
        kwargs = dict(self.kwargs)
        if self._accepts_cancel_event():
            kwargs['cancel_event'] = self.cancel_event
        self._future = _get_executor().submit(
            self.func, *self.args, **kwargs, task_id=self.task_id, signals=self.signals
        )
        try:
            # 等待任务完成，超时后抛出异常
            return self._future.result(timeout=timeout_seconds)
        except concurrent.futures.TimeoutError:
            # 任务超时：置取消标志供任务函数协作退出，并立即返回，不占用等待线程
            self.is_cancelled = True
            self.cancel_event.set()
            self._future.cancel()
            raise TimeoutError(f"任务执行超时: {self.task_name} (ID: {self.task_id})，超过 {timeout_seconds} 秒") from None

    def _accepts_cancel_event(self) -> bool:
        """
        判断任务函数是否声明了 cancel_event 参数（用于协作式取消）。

        Returns:
            bool: 函数签名包含 cancel_event 时为 True
        """
        try:
            params = inspect.signature(self.func).parameters
        except (TypeError, ValueError):
            return False
        return 'cancel_event' in params

    def cancel(self) -> None:
        """
        取消任务：置取消标志并通知任务函数协作退出，同时取消尚未开始执行的 future
        """
        self.is_cancelled = True
        self.cancel_event.set()
        if self._future is not None:
            self._future.cancel()


class TaskManager(QObject):
    """
    任务管理器，负责管理后台任务
    """

    task_started = Signal(str, str)  # 任务开始信号 (task_id, task_name)
    task_progress = Signal(str, int, int)  # 任务进度信号 (task_id, current, total)
    task_completed = Signal(str, Any)  # 任务完成信号 (task_id, result)
    task_error = Signal(str, str)  # 任务错误信号 (task_id, error_message)
    task_finished = Signal(str)  # 任务结束信号 (task_id)

    def __init__(self) -> None:
        """
        初始化任务管理器
        """
        super().__init__()
        self.thread_pool = QThreadPool()
        self.thread_pool.setMaxThreadCount(8)  # 设置最大线程数
        self.tasks: Dict[str, TaskRunner] = {}
        # 任务统计信息
        self.task_stats = {
            'total': 0,
            'completed': 0,
            'failed': 0,
            'cancelled': 0,
            'running': 0
        }
        logger.info(f"任务管理器初始化完成，最大线程数: {self.thread_pool.maxThreadCount()}")

    def create_task(self, task_name: str, func: Callable, args: tuple = (),
                    kwargs: dict | None = None, timeout_seconds: float | None = 60) -> str:
        """
        创建并启动一个后台任务

        Args:
            task_name: 任务名称
            func: 要执行的函数
            args: 函数参数
            kwargs: 函数关键字参数
            timeout_seconds: 任务超时（秒）；None 表示不限时（长区间回测用）

        Returns:
            str: 任务ID
        """
        if kwargs is None:
            kwargs = {}
        task_id = str(uuid.uuid4())
        runner = TaskRunner(task_id, task_name, func, args, kwargs, timeout_seconds)

        # 连接信号
        runner.signals.started.connect(self._on_task_started)
        runner.signals.progress.connect(self._on_task_progress)
        runner.signals.completed.connect(self._on_task_completed)
        runner.signals.error.connect(self._on_task_error)
        runner.signals.finished.connect(self._on_task_finished)

        # 添加到任务列表
        self.tasks[task_id] = runner

        # 更新任务统计
        self.task_stats['total'] += 1
        self.task_stats['running'] += 1

        # 启动任务
        self.thread_pool.start(runner)
        logger.info(f"任务已启动: {task_name} (ID: {task_id})")

        return task_id

    def cancel_task(self, task_id: str):
        """
        取消任务

        Args:
            task_id: 任务ID
        """
        if task_id in self.tasks:
            runner = self.tasks[task_id]
            runner.cancel()
            logger.info(f"任务已取消: {runner.task_name} (ID: {task_id})")

    def get_task_status(self, task_id: str) -> Dict[str, Any] | None:
        """
        获取任务状态

        Args:
            task_id: 任务ID

        Returns:
            dict: 任务状态信息
        """
        if task_id in self.tasks:
            runner = self.tasks[task_id]
            return {
                'task_id': task_id,
                'task_name': runner.task_name,
                'is_running': True
            }
        return None

    def get_all_tasks(self) -> Dict[str, Dict[str, Any]]:
        """
        获取所有任务

        Returns:
            dict: 所有任务信息
        """
        return {
            task_id: {
                'task_name': runner.task_name,
                'is_running': True
            }
            for task_id, runner in self.tasks.items()
        }

    def clear_completed_tasks(self) -> None:
        """
        清理已完成的任务
        """
        # 正常结束的任务在 _on_task_finished 中已移除，这里只兜底清理已取消的残留项
        stale_tasks = [task_id for task_id, runner in self.tasks.items() if runner.is_cancelled]
        for task_id in stale_tasks:
            del self.tasks[task_id]

    def shutdown(self, wait_ms: int = 2000):
        """
        关闭任务管理器

        Args:
            wait_ms: 等待运行中任务收敛的最大毫秒数，0 表示不等待。
                     必须有界：取数/回测任务卡在网络请求时，无超时的 waitForDone()
                     会让关闭窗口一直挂住，用户表现为"程序退不掉"。
        """
        # 先置协作式取消标志，让声明了 cancel_event 的任务尽快退出
        for task in list(self.tasks.values()):
            task.cancel()
        self.thread_pool.clear()
        self.thread_pool.waitForDone(wait_ms)
        # 共享池不再等待：残留的 daemon 化不了的工作线程由 main.py 退出阶段强制收敛
        shutdown_executor(wait=False)
        logger.info(f"任务管理器已关闭（等待上限 {wait_ms} ms）")

    def _on_task_started(self, task_id: str, task_name: str):
        """
        任务开始回调
        """
        self.task_started.emit(task_id, task_name)

    def _on_task_progress(self, task_id: str, current: int, total: int):
        """
        任务进度回调
        """
        self.task_progress.emit(task_id, current, total)

    def _on_task_completed(self, task_id: str, result: Any):
        """
        任务完成回调
        """
        self.task_stats['completed'] += 1
        self.task_completed.emit(task_id, result)

    def _on_task_error(self, task_id: str, error_message: str):
        """
        任务错误回调
        """
        self.task_stats['failed'] += 1
        self.task_error.emit(task_id, error_message)

    def _on_task_finished(self, task_id: str):
        """
        任务结束回调
        """
        if task_id in self.tasks:
            runner = self.tasks[task_id]
            if runner.is_cancelled:
                self.task_stats['cancelled'] += 1
            del self.tasks[task_id]

        # 确保running计数不为负数
        if self.task_stats['running'] > 0:
            self.task_stats['running'] -= 1

        self.task_finished.emit(task_id)

    def get_task_stats(self) -> Dict[str, int]:
        """
        获取任务统计信息

        Returns:
            dict: 任务统计信息
        """
        return self.task_stats

    def reset_task_stats(self) -> None:
        """
        重置任务统计信息
        """
        self.task_stats = {
            'total': 0,
            'completed': 0,
            'failed': 0,
            'cancelled': 0,
            'running': 0
        }
        logger.info("任务统计信息已重置")


# 创建全局任务管理器实例
global_task_manager = TaskManager()
