"""队列文件读取与每个任务的状态 / 日志落盘（原子替换，互不覆盖）。

队列文件（JSON 或 YAML）两种写法都接受::

    {"tasks": [{"name": "v3_monthly", "spec": "specs/v3.json",
                "overrides": {"rebalance": "monthly"}}]}

    - name: v3_monthly
      spec: specs/v3.json
      overrides:
        rebalance: monthly

顶层也允许直接是列表；元素允许只写 spec 路径字符串（名字取文件名 stem，
重名时自动加 ``_2`` / ``_3``）。``spec`` 相对路径一律按队列文件所在目录解析。

每个任务在 ``<state_dir>/tasks/<slug>/`` 下落 ``state.json`` 与 ``task.log``，
``state_dir`` 缺省为 ``<队列文件名>.state``（例如 ``work/q.json.state``），
队列锁为 ``<state_dir>/queue.lock``。
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from pathlib import Path
from typing import Any, Mapping

from src.backtest.queue.models import (
    QueueError,
    TaskSpec,
    TaskState,
    TaskStatus,
    now_iso,
)

QUEUE_SUFFIXES = frozenset({'.json', '.yaml', '.yml'})
_ITEM_KEYS = frozenset({'name', 'spec', 'overrides'})


def slugify(name: str) -> str:
    """把任务名转成安全的目录名（保留可读前缀 + 名字哈希保证唯一）。"""
    cleaned = re.sub(r'[^0-9A-Za-z._-]+', '_', name).strip('._-') or 'task'
    digest = hashlib.sha256(name.encode('utf-8')).hexdigest()[:8]
    return f'{cleaned[:40]}_{digest}'


def _load_yaml(text: str, path: Path) -> Any:
    try:
        import yaml  # type: ignore[import-untyped]
    except ImportError as exc:
        raise QueueError(
            f'读取 YAML 队列需要 PyYAML（{path}）；请改用 JSON 队列或安装 pyyaml') from exc
    try:
        return yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise QueueError(f'YAML 解析失败（{path}）：{exc}') from exc


def _read_raw(path: Path) -> Any:
    if path.suffix.lower() not in QUEUE_SUFFIXES:
        raise QueueError(f'队列文件后缀必须是 .json/.yaml/.yml：{path}')
    try:
        text = path.read_text(encoding='utf-8')
    except OSError as exc:
        raise QueueError(f'队列文件不可读（{path}）：{exc}') from exc
    if path.suffix.lower() == '.json':
        try:
            return json.loads(text)
        except ValueError as exc:
            raise QueueError(f'JSON 解析失败（{path}）：{exc}') from exc
    return _load_yaml(text, path)


def _unique_name(raw: str, used: set[str]) -> str:
    name = raw.strip()
    if not name:
        raise QueueError('任务 name 不得为空')
    if name not in used:
        used.add(name)
        return name
    suffix = 2
    while f'{name}_{suffix}' in used:
        suffix += 1
    unique = f'{name}_{suffix}'
    used.add(unique)
    return unique


def _parse_item(item: Any, index: int, base_dir: Path, used: set[str]) -> TaskSpec:
    overrides: Mapping[str, Any] = {}
    if isinstance(item, str):
        raw_spec = item
        raw_name = Path(item).stem or f'task_{index + 1}'
    elif isinstance(item, Mapping):
        unknown = sorted(set(item) - _ITEM_KEYS)
        if unknown:
            raise QueueError(f'第 {index + 1} 个任务含未知字段：{unknown}')
        value = item.get('spec')
        if not isinstance(value, str) or not value.strip():
            raise QueueError(f'第 {index + 1} 个任务缺少 spec 路径')
        raw_spec = value
        raw_name = str(item.get('name') or Path(value).stem or f'task_{index + 1}')
        raw_overrides = item.get('overrides')
        if raw_overrides is not None:
            if not isinstance(raw_overrides, Mapping):
                raise QueueError(f'第 {index + 1} 个任务的 overrides 必须是对象')
            overrides = dict(raw_overrides)
    else:
        raise QueueError(f'第 {index + 1} 个任务必须是字符串或对象')
    spec_path = Path(raw_spec)
    if not spec_path.is_absolute():
        spec_path = (base_dir / spec_path).resolve()
    return TaskSpec(name=_unique_name(raw_name, used),
                    spec=str(spec_path), overrides=overrides)


def load_queue_file(path: str | Path) -> list[TaskSpec]:
    """读取队列文件并返回任务列表（按文件顺序）。"""
    queue_path = Path(path).resolve()
    data = _read_raw(queue_path)
    if isinstance(data, Mapping):
        if set(data) - {'tasks'}:
            raise QueueError(f'队列文件顶层只允许 {"tasks"} 键：{sorted(data)}')
        items = data.get('tasks')
    else:
        items = data
    if not isinstance(items, list) or not items:
        raise QueueError(f'队列文件必须是非空任务列表：{queue_path}')
    used: set[str] = set()
    return [_parse_item(item, i, queue_path.parent, used)
            for i, item in enumerate(items)]


class QueueStore:
    """队列状态目录：每个任务独立 state.json / task.log，写入走原子替换。"""

    def __init__(self, queue_file: str | Path,
                 state_dir: str | Path | None = None) -> None:
        self.queue_file = Path(queue_file).resolve()
        if state_dir is None:
            self.state_dir = self.queue_file.with_name(
                f'{self.queue_file.name}.state')
        else:
            self.state_dir = Path(state_dir).resolve()
        self.tasks_dir = self.state_dir / 'tasks'
        self.lock_path = self.state_dir / 'queue.lock'

    def task_dir(self, name: str) -> Path:
        return self.tasks_dir / slugify(name)

    def state_path(self, name: str) -> Path:
        return self.task_dir(name) / 'state.json'

    def log_path(self, name: str) -> Path:
        return self.task_dir(name) / 'task.log'

    def read_state(self, name: str) -> TaskState | None:
        """读任务状态；文件不存在返回 ``None``，内容非法抛 :class:`QueueError`。"""
        path = self.state_path(name)
        if not path.is_file():
            return None
        try:
            payload = json.loads(path.read_text(encoding='utf-8'))
        except (OSError, ValueError) as exc:
            raise QueueError(f'状态文件不可读（{path}）：{exc}') from exc
        if not isinstance(payload, Mapping):
            raise QueueError(f'状态文件顶层必须是对象：{path}')
        state = TaskState.from_payload(payload)
        if not state.name:
            state.name = name
        return state

    def write_state(self, state: TaskState) -> None:
        """原子写 state.json（同目录临时文件 + ``os.replace``）。"""
        path = self.state_path(state.name)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f'{path.name}.{os.getpid()}.tmp')
        tmp.write_text(
            json.dumps(state.to_payload(), ensure_ascii=False, indent=2) + '\n',
            encoding='utf-8')
        os.replace(tmp, path)

    def new_state(self, task: TaskSpec) -> TaskState:
        """新建 pending 状态并绑定日志相对路径。"""
        return TaskState(name=task.name, spec=task.spec,
                         log=self.rel_log(task.name))

    def rel_log(self, name: str) -> str:
        """日志相对 ``state_dir`` 的路径（便于状态文件自描述）。"""
        return self.log_path(name).relative_to(self.state_dir).as_posix()

    def reconcile(self, tasks: list[TaskSpec], *,
                  dry_run: bool = False) -> list[str]:
        """把上次进程留下的 ``running`` 状态改判为 ``failed``（返回被改判的名字）。

        ``dry_run`` 只报告不落盘。只有持有队列锁的调用方才应传 ``dry_run=False``。
        """
        interrupted: list[str] = []
        for task in tasks:
            state = self.read_state(task.name)
            if state is None or state.status is not TaskStatus.RUNNING:
                continue
            interrupted.append(task.name)
            if dry_run:
                continue
            state.status = TaskStatus.FAILED
            state.exit_code = None
            state.finished_at = now_iso()
            state.message = (f'上次运行中断（pid={state.pid}），'
                             '已按失败处理，可用 --resume 重试')
            self.write_state(state)
        return interrupted


__all__ = ['QueueStore', 'load_queue_file', 'slugify']
