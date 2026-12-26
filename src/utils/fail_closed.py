"""统一 fail-closed 闸：失败、异常、判定未知一律停下，不得跳过继续（TODO-0082）。

来由
----
外部审查（2026-12-26）附录 D-4：实盘护栏只覆盖启动阶段，数据校验 / 对账 /
门禁三类入口缺少统一「失败即停」判据。本模块只提供闸门原语，不改任何阈值与
已定版口径。

判定口径
--------
1. 显式失败（返回 ``False`` 或阻塞项非空）→ 停下，抛 :class:`FailClosedError`。
2. 抛异常（含读不到文件、解析失败）→ 停下；不得被捕获后退化成「跳过继续」。
3. 判定值不在白名单（未知状态）→ 同样停下，未知不等于通过。
4. 每次拦截写一行 ``logs/fail_closed.jsonl`` 留痕（阶段、原因、时间）。

禁止项：不提供任何环境变量 / 命令行开关一键放宽；也没有「忽略失败」参数，
要恢复只能修好失败原因后重跑。
"""

from __future__ import annotations

import json
import os
import sys
import traceback
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Callable, Iterable

_REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_AUDIT_PATH = _REPO_ROOT / 'logs' / 'fail_closed.jsonl'
PASS_VALUES = frozenset({'ok', 'pass', 'match', 'true', '1', 'yes'})


class FailClosedError(RuntimeError):
    """判定失败或状态未知；调用方必须按失败处理（非 0 退出 / 停止推进）。"""


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec='seconds')


def audit(stage: str, reason: str, *, detail: Any = None,
          audit_path: str | Path | None = None) -> Path:
    """写一条拦截留痕；留痕失败不得掩盖原始失败。"""
    path = Path(audit_path) if audit_path else DEFAULT_AUDIT_PATH
    record = {'at': _now(), 'stage': stage, 'reason': str(reason),
              'detail': detail}
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('a', encoding='utf-8', newline='\n') as handle:
            handle.write(json.dumps(record, ensure_ascii=False, default=str) + '\n')
            handle.flush()
            os.fsync(handle.fileno())
    except OSError:
        pass
    return path


def assert_pass(problems: Iterable[Any], *, stage: str,
                audit_path: str | Path | None = None) -> None:
    """阻塞项非空即抛；空列表才放行。"""
    items = [str(item) for item in problems if str(item).strip()]
    if items:
        audit(stage, '；'.join(items), audit_path=audit_path)
        raise FailClosedError(f'{stage} 未通过：' + '；'.join(items))


def guard(stage: str, fn: Callable[..., Any], *args: Any,
          audit_path: str | Path | None = None, **kwargs: Any) -> Any:
    """执行校验函数：异常或显式 ``False`` 一律判失败并留痕。"""
    try:
        result = fn(*args, **kwargs)
    except FailClosedError:
        raise
    except Exception as exc:  # noqa: BLE001 - 任何异常都必须判停，不能降级为跳过
        audit(stage, f'{type(exc).__name__}: {exc}',
              detail=traceback.format_exc(limit=3), audit_path=audit_path)
        raise FailClosedError(f'{stage} 执行异常：{type(exc).__name__}: {exc}') from exc
    if result is False:
        audit(stage, '返回 False', audit_path=audit_path)
        raise FailClosedError(f'{stage} 返回 False')
    return result


def require_pass(verdict: str, *, stage: str,
                 pass_values: Iterable[str] = PASS_VALUES,
                 audit_path: str | Path | None = None) -> str:
    """判定值必须落在白名单；未知值判停（未知不等于通过）。"""
    value = str(verdict).strip().lower()
    allowed = {str(item).strip().lower() for item in pass_values}
    if value not in allowed:
        audit(stage, f'判定未知：{verdict!r}', audit_path=audit_path)
        raise FailClosedError(f'{stage} 判定未知：{verdict!r}（允许值 {sorted(allowed)}）')
    return value


def fail_closed_main(fn: Callable[..., int | bool | None], *args: Any,
                     audit_path: str | Path | None = None, **kwargs: Any) -> int:
    """CLI 入口包装：异常与非 0 一律转成非 0 退出码并留痕。"""
    try:
        code = fn(*args, **kwargs)
    except SystemExit:
        raise
    except FailClosedError as exc:
        sys.stderr.write(f'[fail-closed] {exc}\n')
        return 1
    except Exception as exc:  # noqa: BLE001 - 未预期异常同样判停
        audit('cli', f'{type(exc).__name__}: {exc}',
              detail=traceback.format_exc(limit=5), audit_path=audit_path)
        traceback.print_exc()
        return 1
    if code is None:
        return 0
    if isinstance(code, bool):
        return 0 if code else 1
    return int(code)


__all__ = [
    'DEFAULT_AUDIT_PATH',
    'PASS_VALUES',
    'FailClosedError',
    'assert_pass',
    'audit',
    'fail_closed_main',
    'guard',
    'require_pass',
]
