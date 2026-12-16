#!/usr/bin/env python3
"""最小任务账本：给「长任务必审」留可核查的派单与收口记录。

账本落在 ``logs/task_ledger.csv``（``logs/*`` 已被 .gitignore 忽略，不入库），
append-only——只追加，不重写、不删除历史行。列固定为::

    dispatched_at, session_id, title, phase, turns, rounds, tool_calls, duration_min, note

``rounds`` 是同一任务（``session_id + title``）按会话累积的派发 / 回报轮数：
``add`` 显式给 ``--rounds`` 时照写，否则取该任务既有行数 + 1；收口自动记账
找不到同标识的派单行时写 ``unknown`` 并在 stderr 告警，不阻断收口。旧账本
（没有 ``rounds`` 列）可直接读取，首次追加时把表头就地升级为新 9 列、旧行
该列留空，历史行内容不改。

``phase=dispatch`` 派单时记一行；``phase=done`` 收口时按 ``session_id + title``
追加完成行，同一任务在 :func:`cmd_top` 里折叠成一条：优先取最新的 done 行，
缺的数值回退到 dispatch 行。done 行未显式给 ``--dispatched-at`` 时沿用该任务
的派单时间，完成时刻可写进 ``--note``；已有 done 行时仍追加新行，历史不覆盖。

默认 dry-run：``add`` 只打印将要追加的 CSV 行，``--apply`` 才落盘；``top``
与 ``status`` 是只读，不需要 ``--apply``。``status`` 输出每个任务最近一行的
任务标识 / 最近轮次 / 累计调用数 / 耗时 / 提交短哈希，按最近时间倒序，供派单前
判定是否换会话（轮次 ≥15 换会话，见 :data:`TURN_SWITCH_ROUNDS`）。用法::

    python tools/task_ledger.py add --session-id 6ae82 --title "数据版本标记" \\
        --phase dispatch
    python tools/task_ledger.py add --session-id 6ae82 --title "数据版本标记" \\
        --phase dispatch --rounds 3 --apply
    python tools/task_ledger.py add --session-id 6ae82 --title "数据版本标记" \\
        --phase done --turns 18 --rounds 18 --tool-calls 63 --duration-min 24.5 --apply
    python tools/task_ledger.py top --days 7 --by calls --limit 10
    python tools/task_ledger.py status
    python tools/task_ledger.py --ledger logs/task_ledger.csv hook --repo .

``hook`` 子命令供 ``.git/hooks/post-commit`` 调用：每次提交后按 HEAD 追加一行
done（短哈希 / 时间 / 提交标题 / module），预算与调用数取不到写 ``unknown`` +
``budget=unmeasured``；同一短哈希已记过则跳过；任何异常只写
``logs/git_hook_ledger.log`` 并返回 0，不阻断、不回滚提交。安装见
``tools/install_git_hooks.py``。所有写入都在 ``<账本>.lock`` 独占锁内走真追加
（``open('a')`` + fsync），写完按 CSV 记录数核对增量，不符即抛错写入日志
——并发提交丢行必须告警，不得静默通过。
"""

from __future__ import annotations

import argparse
import contextlib
import csv
import os
import re
import subprocess
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Iterator

# 用 sys.platform 而非 os.name：mypy 能按平台剪掉不可达分支，避免在
# Windows 上误判 POSIX 的 fcntl 属性缺失；运行时两者等价。
if sys.platform == 'win32':  # pragma: no cover - 平台二选一，另一侧在 CI 覆盖
    import msvcrt
else:  # pragma: no cover
    import fcntl

ROOT = Path(__file__).resolve().parents[1]
try:  # 模块导入（tests）与脚本直跑（python tools/task_ledger.py）两种入口同源
    from tools import token_budget
except ImportError:  # pragma: no cover - 脚本直跑时 sys.path[0] 是 tools/
    import token_budget  # type: ignore[no-redef]
DEFAULT_LEDGER = ROOT / 'logs' / 'task_ledger.csv'
FIELDS = [
    'dispatched_at', 'session_id', 'title', 'phase',
    'turns', 'rounds', 'tool_calls', 'duration_min', 'note', 'budget_calls',
]
#: 读取时仍接受的旧表头：9 列（无 budget_calls）与 8 列（再缺 rounds）。
LEGACY_FIELDS = [field for field in FIELDS if field != 'budget_calls']
HEADER_VARIANTS = (
    FIELDS,
    LEGACY_FIELDS,
    [field for field in LEGACY_FIELDS if field != 'rounds'],
)
#: 迁移说明（2026-11-22）：``budget_calls`` 为本版新增列。历史 8 列 / 9 列账本仍可读，
#: 旧行该列留空、不追改、不补估值；派单（``phase=dispatch``）必须带正整数预算，
#: 收口（``phase=done``）取不到预算时写 ``unknown``（未计量）并在 note 标
#: ``budget=unmeasured``，不因缺预算丢掉完成记录；``title`` 疑似 commit 哈希一律拒绝写入。
PHASES = ('dispatch', 'done')
#: 轮次闸门：同一任务累计达到 15 轮即换会话（与 60 次硬停分工不同）。
TURN_SWITCH_ROUNDS = 15
#: 单会话闸门阈值：达到 60 次写交接停手，100 次为绝对上限（阈值改动须同轮改单测）。
HARD_STOP_TOOL_CALLS = 60
ABSOLUTE_MAX_TOOL_CALLS = 100
GATE_CONTINUE = 'continue'
GATE_HANDOFF = 'handoff'
GATE_STOP = 'stop'
UNKNOWN = 'unknown'
#: 取不到实测值时统一写法：与 token 流水同口径，禁止留空或估算成 0。
UNMEASURED = 'unmeasured'
_COMMIT_RE = re.compile(r'commit\s+([0-9a-fA-F]{7,40})')
#: 误把 commit 哈希当 title 的判据（大小写十六进制都算哈希）。
_COMMIT_TITLE_RE = re.compile(r'^[0-9a-f]{7,40}$', re.IGNORECASE)
#: 会话环境变量：与 ``finalize_commit.SESSION_ENV`` 同口径，供钩子继承派单行。
SESSION_ENV = ('TRAE_CHAT_SESSION_ID', 'ICUBE_CODEMAIN_SESSION')
#: 约定式提交的 scope（``type(scope): 描述``），用作钩子行里的 module。
_SCOPE_RE = re.compile(r'^[A-Za-z]+\(([^)]+)\)!?:')


def _validate_write(title: Any, budget_calls: Any,
                    *, allow_unmeasured: bool = False) -> str:
    """写入前硬校验，返回规范化的预算文本；不合格抛 ``ValueError``。

    三条判据：``title`` 不得是 commit 哈希（须逐字等于 ``work/<任务名>_<日期>``
    的任务名）；``budget_calls`` 必须为正整数；``allow_unmeasured`` 仅给 done 行，
    预算取不到时返回 ``unknown``（未计量）而不是拒绝，dispatch 仍不得省略预算。
    历史行不经过本函数，不追改。
    """
    text = str(title or '').strip()
    if _COMMIT_TITLE_RE.match(text):
        raise ValueError(
            f'title 疑似 commit 哈希（{text}）：title 必须逐字等于 work/<任务名>_<日期> '
            '中的任务名，不得传提交哈希，请改用任务名重试')
    budget = str('' if budget_calls is None else budget_calls).strip()
    if budget.lower() == UNKNOWN:
        budget = ''
    if not budget:
        if allow_unmeasured:
            return UNKNOWN
        raise ValueError(
            'budget_calls 为空：派单必须写预算调用数（--budget-calls N）；'
            '收口缺预算会标 unknown（未计量），派单不允许省略预算')
    try:
        value = int(budget)
    except ValueError:
        raise ValueError(f'budget_calls 不是整数（{budget!r}），本次拒绝写入') from None
    if value <= 0:
        raise ValueError(f'budget_calls 必须为正整数（{value}），本次拒绝写入')
    return str(value)


def _prior_budget(rows: list[dict[str, Any]], session_id: str, title: str) -> str | None:
    """取该任务最近一条非空预算：先认同任务（session_id + title），再按 title 回退。

    finalize 收口的 ``session_id`` 缺省与 ``title`` 相同，派单行却常写真实会话 id，
    只认同任务会漏掉已有预算；按 title 回退让「有派单行但 id 不同」也能沿用预算。
    """
    fallback: str | None = None
    for row in reversed(rows):
        value = str(row.get('budget_calls') or '').strip()
        if not value or value.lower() == UNKNOWN:
            continue
        if row.get('session_id') == session_id and row.get('title') == title:
            return value
        if row.get('title') == title and fallback is None:
            fallback = value
    return fallback


def session_gate(tool_calls: int) -> str:
    """单会话闸门：``<60`` 继续、``60~99`` 停手写交接、``>=100`` 绝对停止。"""
    if tool_calls >= ABSOLUTE_MAX_TOOL_CALLS:
        return GATE_STOP
    if tool_calls >= HARD_STOP_TOOL_CALLS:
        return GATE_HANDOFF
    return GATE_CONTINUE


def _now() -> str:
    return datetime.now().isoformat(timespec='seconds')


def _read_header(path: Path) -> list[str]:
    """只读表头；文件不存在或为空返回空表。"""
    if not path.is_file():
        return []
    with path.open('r', encoding='utf-8-sig', newline='') as handle:
        return next(csv.reader(handle), [])


def _read_rows(path: Path) -> list[dict[str, Any]]:
    """读账本；文件不存在返回空表，表头不认识时直接报错。

    新旧表头都接受：旧账本没有 ``rounds`` 列，读回时补空串，调用方无需分支。
    """
    if not path.is_file():
        return []
    with path.open('r', encoding='utf-8-sig', newline='') as handle:
        reader = csv.DictReader(handle)
        fieldnames = reader.fieldnames or []
        if fieldnames not in HEADER_VARIANTS:
            raise SystemExit(
                f'账本表头不符：{path}\n'
                f'期望 {" 或 ".join(",".join(v) for v in HEADER_VARIANTS)}\n'
                f'实际 {",".join(fieldnames)}')
        rows: list[dict[str, Any]] = []
        for raw in reader:
            raw.pop(None, None)
            rows.append({field: str(raw.get(field) or '') for field in FIELDS})
        return rows


def _write_all(path: Path, rows: list[dict[str, Any]]) -> None:
    """整表写回（仅用于新文件与旧表头升级；行内容原样保留）。

    先写同目录临时文件再 ``os.replace``，避免写一半崩溃把历史行截断。
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f'{path.name}.tmp')
    with tmp.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field, '') for field in FIELDS})
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


def _lock_path(path: Path) -> Path:
    """账本锁文件：与账本同目录、同前缀，不碰账本本身。"""
    return path.with_name(f'{path.name}.lock')


@contextlib.contextmanager
def _file_lock(path: Path, timeout: float = 10.0) -> Iterator[None]:
    """独占文件锁（POSIX ``flock`` / Windows ``msvcrt.locking``）。

    锁随进程退出自动释放，进程被杀不会留死锁；等锁超过 ``timeout`` 抛
    ``TimeoutError``，由调用方（钩子）写日志告警而不是静默跳过。
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    # 两点并发纪律：
    # 1. 加锁前不改写锁文件：Windows 字节锁拒绝其它句柄写入被锁字节，"预置 1
    #    字节"的 flush 会抛 PermissionError 丢行；LockFile 允许锁超出文件末尾，
    #    空文件直接锁第 0 字节即可。
    # 2. 打开锁文件本身也必须在重试循环内：Windows 下并发 open 同一 .lock 会抛
    #    瞬时 PermissionError（与字节锁冲突无关，是 open 动作本身），051ae24
    #    只做了第 1 点却把 open 留在循环外，异常直接冒出仍会丢行。
    deadline = time.monotonic() + timeout
    while True:
        try:
            handle = path.open('a+b')
            break
        except PermissionError:
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f'账本锁文件打开超时（{timeout:.0f}s）：{path}') from None
            time.sleep(0.05)
    try:
        while True:
            try:
                handle.seek(0)
                if sys.platform == 'win32':
                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f'账本锁等待超时（{timeout:.0f}s）：{path}') from None
                time.sleep(0.05)
        yield
    finally:
        try:
            handle.seek(0)
            if sys.platform == 'win32':
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        handle.close()


def _count_records(path: Path) -> int:
    """按 CSV 记录数计行（不含表头）；quoted 字段里的换行不会多算。"""
    with path.open('r', encoding='utf-8-sig', newline='') as handle:
        reader = csv.reader(handle)
        next(reader, None)
        return sum(1 for _ in reader)


def _append_rows(path: Path, new_rows: list[dict[str, Any]],
                 *, dedupe_marker: str | None = None) -> str:
    """在独占锁内追加行并校验增量；返回 ``written`` / ``duplicate``。

    现代表头走真追加（``open('a')`` + fsync），写完对比 CSV 记录数增量，
    与期望不符抛 ``RuntimeError``（并发丢行必须告警，不得静默通过）；
    旧表头升级才整表重写，先校验重写后总行数，再按增量（总行数 - 升级前行数）
    与真追加统一比较。``dedupe_marker`` 非空时在锁内
    复查 ``note`` 是否已含该标记，避免同一提交在并发钩子里写两行。
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with _file_lock(_lock_path(path)):
        try:
            rows = _read_rows(path)
        except SystemExit as exc:
            raise RuntimeError(str(exc)) from None
        if dedupe_marker is not None and any(
                dedupe_marker in str(row.get('note') or '') for row in rows):
            return 'duplicate'
        if path.is_file() and _read_header(path) == FIELDS:
            with path.open('a', encoding='utf-8', newline='') as handle:
                writer = csv.DictWriter(handle, fieldnames=FIELDS)
                for row in new_rows:
                    writer.writerow({field: row.get(field, '') for field in FIELDS})
                handle.flush()
                os.fsync(handle.fileno())
            after = _count_records(path)
            actual = after - len(rows)
        else:
            merged = rows + new_rows
            _write_all(path, merged)
            after = _count_records(path)
            if after != len(merged):
                raise RuntimeError(
                    f'账本重写行数不符：期望 {len(merged)} 行，实际 {after} 行（{path}）')
            # 重写分支与真追加同口径：校验的是本次新增量，不是重写后的总行数。
            actual = after - len(rows)
        if actual != len(new_rows):
            raise RuntimeError(
                f'账本追加行数不符：期望 +{len(new_rows)} 行，实际 +{actual} 行'
                f'（当前共 {after} 行，{path}）；可能有并发写入丢行，请检查账本与 '
                'logs/git_hook_ledger.log')
        return 'written'



def _same_task(row: dict[str, Any], session_id: str, title: str) -> bool:
    return row.get('session_id') == session_id and row.get('title') == title


def _latest(rows: list[dict[str, Any]], phase: str) -> dict[str, Any] | None:
    """按文件顺序取最后一条指定 phase 的行（append-only，最后即最新）。"""
    for row in reversed(rows):
        if row.get('phase') == phase:
            return row
    return None


def _inherit_dispatch_time(rows: list[dict[str, Any]], session_id: str,
                           title: str) -> str | None:
    dispatch = _latest([r for r in rows if _same_task(r, session_id, title)], 'dispatch')
    return dispatch.get('dispatched_at') if dispatch else None


def _num(value: Any) -> float:
    try:
        return float(str(value).strip()) if str(value).strip() else 0.0
    except ValueError:
        return 0.0


def _parse_day(value: Any) -> date | None:
    text = str(value or '').strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def resolve_session_id(raw: str | None) -> str:
    """解析会话 id：显式参数 > ``TRAE_CHAT_SESSION_ID`` > ``ICUBE_CODEMAIN_SESSION``。

    三者都没有时直接报错并给出可照抄的命令，不静默编造默认值（避免跨会话串账）。
    """
    text = str(raw or '').strip()
    if text:
        return text
    for name in ('TRAE_CHAT_SESSION_ID', 'ICUBE_CODEMAIN_SESSION'):
        value = os.environ.get(name, '').strip()
        if value:
            return value
    raise SystemExit(
        '缺少 session-id：未传 --session-id，且环境变量 TRAE_CHAT_SESSION_ID、'
        'ICUBE_CODEMAIN_SESSION 均为空。\n'
        '请改用：python tools/task_ledger.py add --session-id $env:TRAE_CHAT_SESSION_ID ...\n'
        '或先设环境变量：$env:TRAE_CHAT_SESSION_ID = "<会话id>"')


def _budget_reason(args: argparse.Namespace, note: str) -> str:
    """按单覆盖预算低于类基线时把理由记进 note；未写理由记 missing 并告警。"""
    reason = str(getattr(args, 'budget_reason', '') or '').strip()
    if args.budget_calls is not None and args.task_class:
        baseline = token_budget.class_baseline(args.task_class, Path(args.budget_config))
        if baseline is not None and args.budget_calls < baseline and not reason:
            reason = 'missing'
            print(f'警告：{args.task_class} 覆盖预算 {args.budget_calls} 低于类基线 '
                  f'{baseline}，须用 --budget-reason 写明理由；本行记 '
                  'budget_reason:missing，超支只判 structural', file=sys.stderr)
    if not reason:
        return note
    return f'{note}; budget_reason:{reason}' if note else f'budget_reason:{reason}'


def cmd_add(args: argparse.Namespace) -> int:
    """追加一行 dispatch / done；默认只打印，``--apply`` 才写。"""
    args.session_id = resolve_session_id(args.session_id)
    ledger = Path(args.ledger)
    rows = _read_rows(ledger)
    same = [r for r in rows if _same_task(r, args.session_id, args.title)]

    budget_arg = args.budget_calls
    if budget_arg is None and args.phase == 'done':
        budget_arg = _prior_budget(rows, args.session_id, args.title)
    if budget_arg is None and args.phase == 'dispatch' and args.task_class:
        # 唯一消费路径：复核下调后的类默认预算由这里写进台账 budget_calls。
        default = token_budget.class_budget(args.task_class,
                                            Path(args.budget_config))
        if default is not None:
            budget_arg = default
            print(f'预算取 {args.task_class} 类默认 {default}'
                  f'（{args.budget_config}）；已按下调后的类预算派单',
                  file=sys.stderr)
    try:
        budget_text = _validate_write(
            args.title, budget_arg, allow_unmeasured=args.phase == 'done')
    except ValueError as exc:
        print(f'拒绝写入：{exc}', file=sys.stderr)
        return 2

    dispatched_at = args.dispatched_at
    if not dispatched_at:
        inherited = _inherit_dispatch_time(rows, args.session_id, args.title)
        dispatched_at = inherited or _now()

    note = args.note or ''
    if args.phase == 'done':
        if not same:
            print(f'提示：未找到 session_id={args.session_id} title={args.title} 的 dispatch 行，'
                  '仍按收口追加；建议先补派单行。', file=sys.stderr)
        elif _latest(same, 'done') is not None:
            print('提示：同一任务已有 done 行，本次追加新行，历史保留。', file=sys.stderr)
        if not args.note:
            note = f'完成于 {_now()}'
        if budget_text == UNKNOWN:
            note = f'{note}; budget=unmeasured' if note else 'budget=unmeasured'
            print('提示：预算取不到，budget_calls 记 unknown（未计量），本次仍写 done 行。',
                  file=sys.stderr)

    note = _budget_reason(args, note)

    if args.rounds is None:
        rounds = str(len(same) + 1)
    else:
        rounds = str(args.rounds)

    row = {
        'dispatched_at': dispatched_at,
        'session_id': args.session_id,
        'title': args.title,
        'phase': args.phase,
        'turns': '' if args.turns is None else str(args.turns),
        'rounds': rounds,
        'tool_calls': '' if args.tool_calls is None else str(args.tool_calls),
        'duration_min': '' if args.duration_min is None else str(args.duration_min),
        'note': note,
        'budget_calls': budget_text,
    }
    body = ','.join(row[field] for field in FIELDS)

    if not args.apply:
        new_file = not ledger.is_file()
        print(f'账本：{ledger}')
        if new_file:
            print(f'表头：{",".join(FIELDS)}')
            print(f'待写：{body}')
        else:
            print(f'追加：{body}')
        print('[dry-run] 未写入；加 --apply 落盘')
        return 0

    _append_rows(ledger, [row])
    print(f'已追加 {args.phase}：{args.title}（{args.session_id}）')
    return 0


def _git_out(repo: Path, args: list[str]) -> str:
    """在 ``repo`` 执行只读 git 命令并返回去掉首尾空白的 stdout；失败抛 ``RuntimeError``。"""
    proc = subprocess.run(
        ['git', '-C', str(repo), *args],
        capture_output=True,
        text=True,
        encoding='utf-8',
        errors='replace',
        check=False,
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        raise RuntimeError(f'git {" ".join(args)} 失败：{detail}')
    return proc.stdout.strip()


def _module_from_subject(subject: str) -> str:
    """从约定式提交标题取 scope；没有 scope 返回空串。"""
    match = _SCOPE_RE.match(subject or '')
    return match.group(1).strip() if match else ''


def _module_from_paths(paths: list[str]) -> str:
    """按改动文件的首层目录归并 module，最多列前三个。"""
    tops: list[str] = []
    for raw in paths:
        path = raw.strip()
        if not path:
            continue
        top = path.split('/', 1)[0] if '/' in path else '(root)'
        if top not in tops:
            tops.append(top)
    return '/'.join(tops[:3])


def commit_module(repo: Path, commit: str, subject: str) -> str:
    """提交所属 module：优先取标题里的 scope，否则取改动文件首层目录，取不到用 ``-``。"""
    scope = _module_from_subject(subject)
    if scope:
        return scope
    out = _git_out(repo, ['show', '--pretty=format:', '--name-only', commit])
    return _module_from_paths(out.splitlines()) or '-'


def resolve_commit_task_id(rows: list[dict[str, Any]], commit: str) -> str:
    """钩子的任务标识回落：``QUANT_TASK_ID`` → 当前会话派单行 → ``commit_<短哈希>``。

    与 ``finalize_commit.resolve_ledger_title`` 同口径，只少了显式 ``--title``
    （钩子没有人工参数）。派单行按会话环境变量匹配，取该会话最近一条 dispatch
    行的任务名，从而沿用它的预算。
    """
    task = os.environ.get('QUANT_TASK_ID', '').strip()
    if task:
        return task
    session = ''
    for name in SESSION_ENV:
        value = os.environ.get(name, '').strip()
        if value:
            session = value
            break
    if session:
        for row in reversed(rows):
            if str(row.get('phase') or '').strip() != 'dispatch':
                continue
            if str(row.get('session_id') or '').strip() != session:
                continue
            title = str(row.get('title') or '').strip()
            if title:
                return title
    return f'commit_{commit[:7]}'


def append_commit_row(
    ledger: Path,
    *,
    commit: str,
    subject: str,
    module: str = '',
    task_id: str | None = None,
    when: str | None = None,
) -> str:
    """post-commit 记账：追加一行 done；同一短哈希已记过则返回 ``duplicate``。

    行内容：``dispatched_at`` 记时间、``session_id`` 记任务标识（回落见
    :func:`resolve_commit_task_id`）、``title`` 记提交标题、``note`` 记
    ``commit <短哈希>; module=<module>``（去重依据）。预算沿用同标识派单行，
    取不到写 ``unknown`` 并在 note 标 ``budget=unmeasured``；调用数固定
    ``unknown``（钩子拿不到会话调用数）。所有异常交给调用方快速失败处理。
    """
    short = commit[:7]
    marker = f'commit {short}'
    try:
        rows = _read_rows(ledger)
    except SystemExit as exc:
        raise RuntimeError(str(exc)) from None
    if any(marker in str(row.get('note') or '') for row in rows):
        return 'duplicate'
    ident = (task_id or '').strip() or f'commit_{short}'
    title = (subject or '').strip() or ident
    if _COMMIT_TITLE_RE.match(title):
        title = ident
    budget = _prior_budget(rows, ident, ident)
    try:
        budget_text = _validate_write(title, budget, allow_unmeasured=True)
    except ValueError as exc:
        raise RuntimeError(f'拒绝写入：{exc}') from None
    note = marker if not module else f'{marker}; module={module}'
    if budget_text == UNKNOWN:
        note = f'{note}; budget=unmeasured'
    matched = [row for row in rows if _same_task(row, ident, ident)]
    row = {
        'dispatched_at': when or _now(),
        'session_id': ident,
        'title': title,
        'phase': 'done',
        'turns': '',
        'rounds': str(len(matched) + 1) if matched else UNKNOWN,
        'tool_calls': UNKNOWN,
        'duration_min': '',
        'note': note,
        'budget_calls': budget_text,
    }
    return _append_rows(ledger, [row], dedupe_marker=marker)


def run_commit_hook(repo: Path, ledger: Path) -> str:
    """读取 HEAD 元数据并记账；返回 ``written`` / ``duplicate``，异常向外抛。

    标题取提交信息首行而不是 ``%s``：本仓库约定标题与正文之间不留空行，``%s``
    会把整段正文当成 subject，落进账本标题会变成一大串。
    """
    repo = Path(repo).resolve()
    commit = _git_out(repo, ['rev-parse', 'HEAD'])[:7]
    raw = _git_out(repo, ['log', '-1', '--pretty=%B', 'HEAD'])
    subject = raw.splitlines()[0].strip() if raw else ''
    module = commit_module(repo, commit, subject)
    rows = _read_rows(Path(ledger))
    ident = resolve_commit_task_id(rows, commit)
    return append_commit_row(
        Path(ledger), commit=commit, subject=subject, module=module, task_id=ident)


def _append_hook_log(log_path: Path, message: str) -> None:
    """追加一行钩子错误日志；写日志失败也只吞掉，绝不向外抛。"""
    try:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with log_path.open('a', encoding='utf-8') as handle:
            handle.write(f'{_now()} hook_error {message}\n')
    except OSError:
        pass


def cmd_hook(args: argparse.Namespace) -> int:
    """post-commit 入口：记账异常只写日志，永远返回 0，不阻断、不回滚提交。"""
    repo = Path(args.repo).resolve()
    ledger = Path(args.ledger)
    try:
        run_commit_hook(repo, ledger)
    except BaseException as exc:  # noqa: BLE001 - 钩子必须快速失败，吞掉一切异常
        _append_hook_log(repo / 'logs' / 'git_hook_ledger.log',
                         f'{type(exc).__name__}: {exc}')
    return 0


def _verdict_gate_note(verdict: Path | str | None) -> str:
    """校验收口涉及的 verdict.md，返回记账 note 片段；不通过抛 RuntimeError。

    独立成函数以控制 ``append_finalize_row`` 的圈复杂度；门禁逻辑本身只读，
    不计算 DSR（RD-5），缺 ``excess_dsr`` 一律拒绝入账（实施计划 P1 / RD-1）。
    """
    if verdict is None:
        return ''
    from tools.verdict_gate import check_verdict

    vp = Path(verdict)
    try:
        text = vp.read_text(encoding='utf-8-sig')
    except OSError as exc:
        raise RuntimeError(f'verdict 门禁无法读取 {vp}：{exc}') from None
    result = check_verdict(text)
    if not result['all_pass']:
        failed = [c['case'] for c in result['checks'] if not c['pass']]
        raise RuntimeError(
            f'verdict 门禁拒绝写入账本：{vp} 未通过（{"; ".join(failed)}）；'
            '缺 excess_dsr 的 verdict 不得入账（实施计划 P1 / RD-1）'
        )
    return f'; verdict_gate=pass(excess_dsr={result["excess_dsr"]})'


def append_finalize_row(
    ledger: Path,
    *,
    commit: str,
    task_id: str | None = None,
    tool_calls: int | None = None,
    duration_min: float | None = None,
    calls_reason: str = '',
    duration_reason: str = '',
    rounds: int | str | None = None,
    budget_calls: int | str | None = None,
    anomaly: str = '',
    when: str | None = None,
    verdict: Path | str | None = None,
) -> str:
    """收口自动记账：追加一行 done；同一提交已记过则返回 ``duplicate`` 不重复写。

    映射到当前列：``dispatched_at`` 记时间、``session_id`` / ``title`` 记任务标识
    （缺省用可追溯标识 ``commit_<短哈希>``，不再回落到裸哈希或提交标题）、
    ``rounds`` 记轮次（显式入参优先，可传 ``unknown``；否则取同标识既有行数 +1，
    找不到派单行写 ``unknown`` 并在 stderr 告警、不阻断）、``tool_calls`` 记调用数
    （取不到写 ``unmeasured`` 并在 note 记 ``calls_reason``）、``duration_min`` 记
    耗时（取不到写 ``unmeasured`` 并在 note 记 ``duration_reason``）、``note`` 记
    ``commit <短哈希>`` 供去重、``budget_calls`` 沿用同标识派单行的预算。

    ``title`` 重复 ``session_id``（缺省为 ``commit_<短哈希>``）。``budget_calls``
    显式入参优先，否则沿用同标识（同 session_id + title，再按 title 回退）派单行；
    都取不到时写 ``unknown``（未计量）并在 note 标 ``budget=unmeasured``，仍写
    done 行、不阻断收口。    ``title`` 若仍是裸 commit 哈希则拒绝写入，抛
    ``RuntimeError``（收口侧按「账本异常不阻断提交」处理）。

    ``verdict``：本次收口涉及的 verdict.md 路径；提供时由
    ``tools/verdict_gate.py::check_verdict`` 校验六项必填与 RD-1 主判据
    ``excess_dsr``（有限值）。不通过则拒绝写入账本（实施计划 P1 验收）；
    通过时在 note 留 ``verdict_gate=pass`` 便于复核。未提供则不校验，
    保持既有收口流程不变。
    """
    short = commit[:7]
    marker = f'commit {short}'
    try:
        rows = _read_rows(ledger)
    except SystemExit as exc:
        raise RuntimeError(str(exc)) from None
    if any(marker in str(row.get('note') or '') for row in rows):
        return 'duplicate'
    verdict_note = _verdict_gate_note(verdict)
    ident = (task_id or '').strip()
    if not ident:
        ident = f'commit_{short}'
        print(f'提示：未提供任务标识，账本回落到可追溯标识 {ident}', file=sys.stderr)
    if rounds is not None:
        rounds_text = str(rounds)
    else:
        matched = [row for row in rows if _same_task(row, ident, ident)]
        if matched:
            rounds_text = str(len(matched) + 1)
        else:
            rounds_text = UNKNOWN
            print(f'警告：账本里没有任务标识 {ident} 的派单行，轮次写 {UNKNOWN}', file=sys.stderr)
    if budget_calls is None:
        budget_calls = _prior_budget(rows, ident, ident)
    try:
        budget_text = _validate_write(ident, budget_calls, allow_unmeasured=True)
    except ValueError as exc:
        raise RuntimeError(f'拒绝写入：{exc}') from None
    note = marker if not anomaly else f'{marker}; anomaly={anomaly}'
    if tool_calls is None:
        note += f'; calls={UNMEASURED}'
        if calls_reason:
            note += f'({calls_reason})'
    if duration_min is None:
        note += f'; duration={UNMEASURED}'
        if duration_reason:
            note += f'({duration_reason})'
    if budget_text == UNKNOWN:
        note = f'{note}; budget=unmeasured'
        print(f'警告：预算取不到，账本 {ident} 的 budget_calls 记 {UNKNOWN}（未计量）',
              file=sys.stderr)
    note += verdict_note
    row = {
        'dispatched_at': when or _now(),
        'session_id': ident,
        'title': ident,
        'phase': 'done',
        'turns': '',
        'rounds': rounds_text,
        'tool_calls': UNMEASURED if tool_calls is None else str(tool_calls),
        'duration_min': UNMEASURED if duration_min is None else str(duration_min),
        'note': note,
        'budget_calls': budget_text,
    }
    return _append_rows(ledger, [row], dedupe_marker=marker)


def _fold(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """把同一 ``session_id + title`` 的 dispatch / done 行折叠成一条任务。

    done 行优先（取最近一条有数值的 done），dispatch 行只作缺省回退；
    append-only 保留全部历史，但排名视图里同一任务只出现一次。
    """
    dispatch: dict[tuple[str, str], list[dict[str, Any]]] = {}
    done: dict[tuple[str, str], list[dict[str, Any]]] = {}
    order: list[tuple[str, str]] = []
    for row in rows:
        key = (str(row.get('session_id') or ''), str(row.get('title') or ''))
        if key not in order:
            order.append(key)
        bucket = done if row.get('phase') == 'done' else dispatch
        bucket.setdefault(key, []).append(row)

    tasks: list[dict[str, Any]] = []
    for key in order:
        dispatches = dispatch.get(key, [])
        dones = done.get(key, [])
        task: dict[str, Any] = {
            'session_id': key[0],
            'title': key[1],
            'phase': 'done' if dones else 'dispatch',
            'dispatched_at': (dispatches[0] if dispatches else dones[-1]).get('dispatched_at'),
        }
        for field in ('turns', 'tool_calls', 'duration_min'):
            value = 0.0
            for row in reversed(dones):
                value = _num(row.get(field))
                if value:
                    break
            if not value:
                for row in reversed(dispatches):
                    value = _num(row.get(field))
                    if value:
                        break
            task[field] = value
        tasks.append(task)
    return tasks


def cmd_top(args: argparse.Namespace) -> int:
    """按调用数或耗时排近 N 天前几名；只读，输出 ≤limit 行。"""
    rows = _read_rows(Path(args.ledger))
    cutoff = date.today() - timedelta(days=args.days)
    recent = []
    for row in rows:
        day = _parse_day(row.get('dispatched_at'))
        if day is None or day >= cutoff:
            recent.append(row)
    tasks = _fold(recent)
    key = 'tool_calls' if args.by == 'calls' else 'duration_min'
    tasks.sort(key=lambda task: task[key], reverse=True)
    for rank, task in enumerate(tasks[:args.limit], start=1):
        print(f'{rank}. {task["title"]} | {task["session_id"]} | '
              f'phase={task["phase"]} calls={task["tool_calls"]:.0f} '
              f'turns={task["turns"]:.0f} min={task["duration_min"]:.1f}')
    return 0


def _parse_dt(value: Any) -> datetime | None:
    text = str(value or '').strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None


def _latest_text(rows: list[dict[str, Any]], field: str) -> str:
    """取最近一条非空值（append-only，文件靠后即更新）。"""
    for row in reversed(rows):
        value = str(row.get(field) or '').strip()
        if value:
            return value
    return ''


def _last_commit(rows: list[dict[str, Any]]) -> str:
    for row in reversed(rows):
        match = _COMMIT_RE.search(str(row.get('note') or ''))
        if match:
            return match.group(1)[:7]
    return '-'


def cmd_status(args: argparse.Namespace) -> int:
    """每任务一行：任务标识 / 最近轮次 / 累计调用数 / 耗时 / 提交短哈希；只读。

    按最近时间倒序，供派单前判定；轮次为数值且 ≥ :data:`TURN_SWITCH_ROUNDS`
    时行尾标 ``switch=yes``。缺值分别显示 ``unknown`` / ``-``，不报错。
    """
    rows = _read_rows(Path(args.ledger))
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
    order: list[tuple[str, str]] = []
    for row in rows:
        key = (str(row.get('session_id') or ''), str(row.get('title') or ''))
        if key not in grouped:
            grouped[key] = []
            order.append(key)
        grouped[key].append(row)

    tasks: list[dict[str, str]] = []
    for key in order:
        task_rows = grouped[key]
        rounds = _latest_text(task_rows, 'rounds') or UNKNOWN
        tasks.append({
            'session_id': key[0],
            'title': key[1],
            'when': _latest_text(task_rows, 'dispatched_at'),
            'rounds': rounds,
            'tool_calls': _latest_text(task_rows, 'tool_calls') or UNKNOWN,
            'duration_min': _latest_text(task_rows, 'duration_min') or '-',
            'commit': _last_commit(task_rows),
        })

    def sort_key(task: dict[str, str]) -> tuple[int, float]:
        stamp = _parse_dt(task['when'])
        return (0, -stamp.timestamp()) if stamp else (1, 0.0)

    tasks.sort(key=sort_key)
    for task in tasks:
        line = (f'{task["title"]} | {task["session_id"]} | '
                f'rounds={task["rounds"]} | calls={task["tool_calls"]} | '
                f'min={task["duration_min"]} | commit={task["commit"]}')
        if task['rounds'].isdigit() and int(task['rounds']) >= TURN_SWITCH_ROUNDS:
            line += ' | switch=yes'
        print(line)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='最小任务账本（默认 dry-run）')
    parser.add_argument('--ledger', default=str(DEFAULT_LEDGER),
                        help=f'账本路径，缺省 {DEFAULT_LEDGER}')
    sub = parser.add_subparsers(dest='cmd', required=True)

    add = sub.add_parser('add', help='追加 dispatch / done 一行')
    add.add_argument('--session-id', default=None,
                     help='会话 id；缺省依次取环境变量 TRAE_CHAT_SESSION_ID、ICUBE_CODEMAIN_SESSION')
    add.add_argument('--title', required=True)
    add.add_argument('--phase', choices=PHASES, default='dispatch')
    add.add_argument('--turns', type=int)
    add.add_argument('--rounds', type=int,
                     help='同一任务累计轮次；缺省取该任务既有行数 +1')
    add.add_argument('--tool-calls', type=int)
    add.add_argument('--budget-calls', type=int, help='派单预算调用数，用于超支率统计')
    add.add_argument('--budget-reason', default='',
                     help='按单覆盖预算的理由；低于类基线时必须写，记入 note 的 '
                          'budget_reason:<理由>')
    add.add_argument('--task-class', default='',
                     help='8 类任务类名；未给 --budget-calls 时取该类默认预算')
    add.add_argument('--budget-config', default=str(token_budget.DEFAULT_CONFIG),
                     help='各类默认预算配置（复核下调后写回同一文件）')
    add.add_argument('--duration-min', type=float)
    add.add_argument('--note', default='')
    add.add_argument('--dispatched-at', default='',
                     help='缺省：done 沿用该任务 dispatch 时间，无 dispatch 时取当前时间')
    add.add_argument('--apply', action='store_true', help='真正落盘；缺省只打印')

    top = sub.add_parser('top', help='按调用数/耗时排名（只读）')
    top.add_argument('--days', type=int, default=7)
    top.add_argument('--by', choices=('calls', 'duration'), default='calls')
    top.add_argument('--limit', type=int, default=10)

    sub.add_parser('status', help='每任务一行：轮次/调用/耗时/短哈希（只读）')

    hook = sub.add_parser('hook', help='post-commit 钩子：按 HEAD 追加 done 一行')
    hook.add_argument('--repo', default=str(ROOT), help='仓库根（缺省当前仓库）')

    args = parser.parse_args(argv)
    if args.cmd == 'add':
        return cmd_add(args)
    if args.cmd == 'status':
        return cmd_status(args)
    if args.cmd == 'hook':
        return cmd_hook(args)
    return cmd_top(args)


if __name__ == '__main__':
    sys.exit(main())
