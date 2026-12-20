"""默认任务执行器：把单个 spec 交给唯一正式回测入口 ``tools/run_backtest_spec.py``。

覆盖参数（``overrides``）只在 spec 为 JSON 时可用：深合并后把合并结果写到
任务目录 ``spec.merged.json`` 再交给 runner，不改原始 spec 文件。配方
（``.recipe.txt``）不做覆盖，需覆盖请先导出 spec.json。

子进程 stdout/stderr 全部追加进任务日志 ``task.log``，退出码原样返回。
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any, Mapping

from src.backtest.queue.models import QueueError, TaskSpec, now_iso

ROOT = Path(__file__).resolve().parents[3]
RUNNER_TOOL = ROOT / 'tools' / 'run_backtest_spec.py'


def deep_merge(base: Mapping[str, Any],
               overrides: Mapping[str, Any]) -> dict[str, Any]:
    """递归合并覆盖参数；值为对象时逐键合并，其它类型整体替换。"""
    merged: dict[str, Any] = dict(base)
    for key, value in overrides.items():
        current = merged.get(key)
        if isinstance(current, Mapping) and isinstance(value, Mapping):
            merged[key] = deep_merge(current, value)
        else:
            merged[key] = value
    return merged


def materialize_spec(task: TaskSpec, target: Path) -> Path:
    """把 spec + overrides 合并成新文件并返回路径（target 由调用方给定）。"""
    source = Path(task.spec)
    try:
        base = json.loads(source.read_text(encoding='utf-8'))
    except OSError as exc:
        raise QueueError(f'spec 不可读（{source}）：{exc}') from exc
    except ValueError as exc:
        raise QueueError(f'spec 不是合法 JSON（{source}）：{exc}') from exc
    if not isinstance(base, Mapping):
        raise QueueError(f'spec 顶层必须是对象：{source}')
    merged = deep_merge(base, task.overrides)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(merged, ensure_ascii=False, indent=2) + '\n',
                      encoding='utf-8')
    return target


def subprocess_runner(task: TaskSpec, log_path: Path) -> int:
    """默认 runner：``tools/run_backtest_spec.py --apply``，输出落 task.log。"""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    spec_path = Path(task.spec)
    if not spec_path.is_file():
        raise QueueError(f'spec 文件不存在：{spec_path}')
    args = [sys.executable, str(RUNNER_TOOL)]
    if task.overrides:
        if spec_path.suffix.lower() != '.json':
            raise QueueError(
                f'只有 JSON spec 支持 overrides（{task.name} → {spec_path}）')
        args += ['--spec', str(materialize_spec(
            task, log_path.parent / 'spec.merged.json'))]
    elif spec_path.suffix.lower() == '.json':
        args += ['--spec', str(spec_path)]
    else:
        args += ['--recipe', str(spec_path)]
    args.append('--apply')
    with log_path.open('a', encoding='utf-8') as handle:
        handle.write(f'\n=== {now_iso()} 开始 {task.name} ===\n')
        handle.write(f'$ {" ".join(args)}\n')
        handle.flush()
        proc = subprocess.run(args, cwd=str(ROOT), stdout=handle,
                              stderr=subprocess.STDOUT, check=False)
        handle.write(f'=== {now_iso()} 结束，退出码 {proc.returncode} ===\n')
    return int(proc.returncode)


__all__ = ['deep_merge', 'materialize_spec', 'subprocess_runner']
