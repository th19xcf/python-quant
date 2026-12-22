"""带重试与优雅降级的本地 parquet 读取工具。

背景：``data/local_store`` 下行情等数据按股票/分区切成大量小文件（如
``quotes/stock/**/*.parquet``）。当读取调用与每日数据更新任务并发运行时，
可能会撞上写入过程中的竞态，触发瞬时的 parquet 读取异常（并非真正的文件
损坏）。这类错误通常在等待写入完成、短暂重试后即可恢复。

本模块提供统一的重试+降级封装，避免每个调用点各自手写一份不一致的
try/except。参考 ``src/data/local_store/build.py::_load_snapshot_columns``
捕获的异常类型：``(OSError, ValueError, PolarsError)``。
"""
from __future__ import annotations

import time
from typing import Callable, TypeVar

from loguru import logger
from polars.exceptions import PolarsError

#: 与 build.py::_load_snapshot_columns 对齐的可重试异常类型：
#: 覆盖文件系统错误（OSError）、polars 内容/格式校验错误（ValueError）
#: 以及 polars 自身的计算/IO 异常（PolarsError，含 ComputeError 等子类）。
RETRYABLE_PARQUET_ERRORS: tuple[type[BaseException], ...] = (
    OSError, ValueError, PolarsError)

R = TypeVar('R')


def read_parquet_with_retry(
    loader: Callable[[], R],
    *,
    fallback: R,
    description: str = 'parquet',
    max_retries: int = 3,
    retry_delay: float = 1.0,
) -> R:
    """执行 ``loader``，遇到瞬时 parquet 读取异常时重试，重试耗尽后降级。

    Args:
        loader: 无参可调用对象，内部执行实际的 ``pl.read_parquet`` /
            ``pl.scan_parquet(...).collect()`` 等读取逻辑。
        fallback: 全部重试仍失败后返回的降级值（如 ``None``、空
            ``DataFrame``、空 ``dict``），由调用方按自身语义决定。
        description: 用于日志中标识这是哪一类读取，便于排查。
        max_retries: 最大尝试次数（含首次），默认 3。
        retry_delay: 每次重试前的等待秒数（固定间隔，不做指数退避），默认 1.0。

    Returns:
        ``loader()`` 的正常返回值；若重试耗尽则返回 ``fallback``。
    """
    attempt = 0
    while True:
        attempt += 1
        try:
            return loader()
        except RETRYABLE_PARQUET_ERRORS as exc:
            if attempt >= max_retries:
                logger.warning(
                    f'读取{description}失败，已重试 {attempt} 次仍未恢复，'
                    f'按降级值处理：{exc}')
                return fallback
            logger.warning(
                f'读取{description}失败（第 {attempt}/{max_retries} 次），'
                f'{retry_delay:.1f} 秒后重试：{exc}')
            time.sleep(retry_delay)
