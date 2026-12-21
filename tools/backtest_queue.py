#!/usr/bin/env python3
"""回测任务队列与失败重跑：按序执行 spec、并发上限、断点续跑、失败隔离。

队列文件（JSON / YAML）示例::

    {"tasks": [
      {"name": "v3_monthly", "spec": "examples/specs/v3.json",
       "overrides": {"rebalance": "monthly"}},
      {"name": "v3_quarterly", "spec": "examples/specs/v3.json",
       "overrides": {"rebalance": "quarterly"}}
    ]}

每个任务落独立状态与日志：``<state_dir>/tasks/<slug>/state.json`` +
``task.log``；状态机 ``pending/running/succeeded/failed/cancelled``。
``state_dir`` 缺省为 ``<队列文件名>.state``，队列锁为
``<state_dir>/queue.lock``，同一队列目录同时只允许一个进程执行。

用法::

    python tools/backtest_queue.py --queue work/queue.json --dry-run
    python tools/backtest_queue.py --queue work/queue.json
    python tools/backtest_queue.py --queue work/queue.json --resume
    python tools/backtest_queue.py --queue work/queue.json --only a,b --concurrency 2

退出码：0 全部成功 / 1 部分失败 / 2 配置错误或队列被占用 / 130 人工中断。
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.backtest.queue.executor import (  # noqa: E402
    MAX_CONCURRENCY,
    QueueResult,
    Runner,
    execute_queue,
)
from src.backtest.queue.lock import QueueLock  # noqa: E402
from src.backtest.queue.models import (  # noqa: E402
    LockHeldError,
    QueueError,
    TaskSpec,
)
from src.backtest.queue.runners import subprocess_runner  # noqa: E402
from src.backtest.queue.store import QueueStore, load_queue_file  # noqa: E402

EXIT_OK = 0
EXIT_PARTIAL = 1
EXIT_CONFIG = 2
EXIT_INTERRUPTED = 130


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='回测任务队列：按序执行 spec，支持并发上限、断点续跑与失败隔离')
    parser.add_argument('--queue', type=Path, required=True,
                        help='队列文件（.json/.yaml/.yml）')
    parser.add_argument('--state-dir', type=Path, default=None,
                        help='状态目录（缺省 <队列文件名>.state）')
    parser.add_argument('--concurrency', type=int, default=1,
                        help=f'并发上限（默认 1，最大 {MAX_CONCURRENCY}）')
    parser.add_argument('--resume', action='store_true',
                        help='跳过 succeeded/cancelled，只重试 failed/pending')
    parser.add_argument('--only', action='append', default=None, metavar='NAME',
                        help='只跑指定任务（可重复或用逗号分隔）')
    parser.add_argument('--dry-run', action='store_true',
                        help='只打印执行计划：不取锁、不写状态、不调用 runner')
    parser.add_argument('--json', action='store_true', help='机读输出')
    return parser


def _status_snapshot(store: QueueStore,
                     tasks: list[TaskSpec]) -> dict[str, str]:
    snapshot: dict[str, str] = {}
    for task in tasks:
        state = store.read_state(task.name)
        snapshot[task.name] = 'pending' if state is None else state.status.value
    return snapshot


def _render(queue_path: Path, args: argparse.Namespace,
            result: QueueResult, store: QueueStore,
            tasks: list[TaskSpec]) -> None:
    payload = result.to_payload()
    payload['queue'] = str(queue_path)
    payload['state_dir'] = str(store.state_dir)
    payload['concurrency'] = args.concurrency
    payload['status'] = _status_snapshot(store, tasks)
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return
    mode = 'dry-run（未执行、未写状态）' if result.dry_run else '执行'
    print(f'队列：{queue_path}（{mode}，并发上限 {args.concurrency}）')
    print(f'状态目录：{store.state_dir}')
    if result.interrupted:
        print(f'上次中断改判失败：{", ".join(result.interrupted)}')
    print(f'计划执行：{len(result.planned)}'
          + (f'（{", ".join(result.planned)}）' if result.planned else ''))
    if result.skipped:
        print(f'跳过（已成功/已取消）：{", ".join(result.skipped)}')
    if not result.dry_run:
        print(f'成功：{len(result.succeeded)}'
              + (f'（{", ".join(result.succeeded)}）' if result.succeeded else ''))
        print(f'失败：{len(result.failed)}'
              + (f'（{", ".join(result.failed)}）' if result.failed else ''))


def main(argv: Sequence[str] | None = None,
         runner: Runner | None = None) -> int:
    args = build_parser().parse_args(argv)
    queue_path = args.queue if args.queue.is_absolute() else Path.cwd() / args.queue
    queue_path = queue_path.resolve()
    run_task = runner or subprocess_runner
    try:
        tasks = load_queue_file(queue_path)
        store = QueueStore(queue_path, args.state_dir)
        if args.dry_run:
            result = execute_queue(
                tasks, store=store, runner=run_task,
                concurrency=args.concurrency, resume=args.resume,
                only=args.only, dry_run=True)
            _render(queue_path, args, result, store, tasks)
            return EXIT_OK
        with QueueLock(store.lock_path):
            result = execute_queue(
                tasks, store=store, runner=run_task,
                concurrency=args.concurrency, resume=args.resume,
                only=args.only, dry_run=False)
    except LockHeldError as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return EXIT_CONFIG
    except QueueError as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return EXIT_CONFIG
    except KeyboardInterrupt:
        print('已中断：运行中的任务保持 running，下次启动会改判为 failed；'
              '可用 --resume 只重试失败项', file=sys.stderr)
        return EXIT_INTERRUPTED
    _render(queue_path, args, result, store, tasks)
    return EXIT_OK if result.exit_code == 0 else EXIT_PARTIAL


if __name__ == '__main__':
    sys.exit(main())
