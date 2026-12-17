"""excepthook 日志回归：异常文本里的 ``{}`` 不得把异常处理器自身打崩。"""

import io
import sys

import pytest
from loguru import logger

from src.utils.exception_handler import GlobalExceptionHandler, escape_loguru_braces


@pytest.fixture
def restore_excepthook():
    original = sys.excepthook
    yield
    sys.excepthook = original


def test_escape_loguru_braces():
    assert escape_loguru_braces("bad {} placeholder") == "bad {{}} placeholder"


def test_handle_exception_with_braces_does_not_raise(restore_excepthook):
    """loguru 带 extra= 时会再 format 一次；未转义的 ``{}`` 会抛 IndexError。"""
    sink = io.StringIO()
    handler_id = logger.add(sink, format="{message}")
    try:
        handler = GlobalExceptionHandler()
        # 同进程可能已有 QApplication（UI 套件），模态弹窗会阻塞测试；本用例只测日志
        handler._show_error_dialog = lambda details: None
        try:
            raise ValueError("dict key {} missing")
        except ValueError:
            handler.handle_exception(*sys.exc_info())
    finally:
        logger.remove(handler_id)

    assert handler.get_error_stats()["total_errors"] == 1
    output = sink.getvalue()
    assert "未捕获的异常: ValueError: dict key {} missing" in output


def test_handle_exception_extra_fields_are_flat(restore_excepthook):
    """结构化字段必须落在 record["extra"] 顶层，不能嵌套成 extra["extra"]。"""
    recorded: list[dict] = []
    handler_id = logger.add(lambda message: recorded.append(dict(message.record["extra"])),
                            format="{message}")
    try:
        handler = GlobalExceptionHandler()
        handler._show_error_dialog = lambda details: None
        try:
            raise RuntimeError("boom {x}")
        except RuntimeError:
            handler.handle_exception(*sys.exc_info())
    finally:
        logger.remove(handler_id)

    extra = recorded[-1]
    assert {"error_code", "error_severity", "retryable", "error_details"} <= set(extra)
    assert "extra" not in extra
