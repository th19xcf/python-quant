#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 正式入口：tools/maintenance_entry.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""提交收尾一条命令：取清单 → 显式路径隔离索引提交 → 备份同步 → 自证。

原先收尾要反复读 ``git status``、判断文件归属、挑路径、隔离索引提交、备份同步、
提交后自证，每轮都在对话里重做一遍，上下文与 token 成本递增。本脚本把这条链固定成
一条命令，默认 dry-run（只打印计划），``--apply`` 才真正写入。

行为要点::

1. 取清单：``git status --porcelain -z --no-renames`` 取已跟踪改动，
   ``git ls-files --others --exclude-standard -z`` 取未跟踪文件，按文件族
   （``.trae/rules`` / ``docs`` / ``tools`` ...）分组展示；
2. 显式提交：只提交 ``--paths`` 命中的路径，未命中的只列出、绝不自动带上；
   且**只提交共享暂存区里已 ``git add`` 的内容**，不再自动整文件 ``update-index`` 暂存，
   多会话并行编辑同一文件时，别单在途 hunk 不会因整文件 add 被一起带走；
3. 暂存护栏：声明路径必须全部已暂存（缺一即中止）；暂存区出现声明清单外的
   已暂存文件即中止；声明路径在暂存后又被改动则默认中止（``--allow-unstaged``
   放行后只提交已暂存部分）。隔离索引：复制共享索引到 ``GIT_INDEX_FILE`` 临时
   索引 → ``git diff --cached`` 与声明清单逐条比对 → 提交前复核 HEAD 未变 →
   提交后**另起进程**（不带 ``GIT_INDEX_FILE``）执行 ``git read-tree HEAD`` 回填共享索引；
4. 备份同步：经 :func:`tools.backup_root.resolve_backup_root` 解析备份仓并持有
   ``_locks/backup.lock``（撞锁退出码 3），逐文件判定后再写（见
   :func:`decide_sync`）：目标缺失 → 拷贝；两侧一致 → 跳过；源较新 → 拷贝；
   目标较新或双方都变了 → 跳过并告警、输出清单交人工/后续对账。禁止整目录覆盖，
   绝不删除目标侧独有文件；源端已删文件对位删除前先确认目标侧无未提交修改。
   入库范围 = 本次提交清单 ∪ 备份仓自身 ``git status`` 里且在源仓存在的文件
   （``git status`` 报出的脏项一律纳入，不再按内容一致跳过：并发备份流程可能已按
   ``mtime+size`` 把内容写进备份工作区而未提交，2026-12-29 三文件漏带即此）；
5. 自证：``git diff-tree --no-commit-id --name-status -r HEAD`` 与预期清单逐条比对，
   多出或少掉即非零退出；
6. 对账：同步结束后在**同一把收尾锁内**跑一次「镜像补齐 + 逐文件对账」
   （``backup_consistency_check.collect_scope`` / ``collect_mirror_scope`` +
   ``verify(write=True)``，与 ``--sync`` 同一代码路径，不再取第二把 backup.lock）：
   ``data/local_store`` / ``reports`` / ``_backup/snapshots`` 落后当场 ``copy2`` 补齐，
   git 跟踪文件差异与补后仍不一致才告警。另加判 git 层三项（工作区无「已提交未入库」
   漏项、本次提交路径已在备份仓 HEAD、HEAD 与上游一致），任一项不过即收尾失败
   （退出码 4），不再只给内容级三数；主仓同样未提交的在途脏项只告警。结果与同步决策
   一起写入 ``work/logs/backup_sync_<时间戳>.json``（同一份日志）；
7. 记账：向 ``logs/task_ledger.csv`` 追加一行 done（时间 / 任务标识 / 调用数 /
   耗时 / 提交短哈希），同一提交重复收口不重复写；任务标识统一 ``commit_<短哈希>``。
   调用数与耗时先取 ``--tool-calls`` / ``--duration-min`` / ``QUANT_TOOL_CALLS``，
   取不到再由脚本自测：耗时取 ``logs/task_ledger.csv`` 里本会话（或本次派单标题）
   最早一行的时间戳到当前时刻，调用数取会话事件缓存里的 tool_call 事件条数；
   token 先取 ``--input-tokens`` / ``--output-tokens`` / ``--total-tokens``，取不到
   再解析会话事件缓存里模型响应的 ``usage`` 字段（input/output/total 逐条累加）；
   三段都取不到写 ``unmeasured`` 并写明原因，不估算、不阻断收口。
8. 输出：正常十行以内；``--oneline`` 只在成功后打印一行摘要（提交号 / 备份提交号 /
   对账结果），``--no-push`` 跳过备份仓推送（推送被拦截时留痕用）。
9. token 记账门禁（提交前，默认开启）：本次会话主题在当日 token 流水里必须有行；
   ``--calls`` / ``--token-row`` 的调用数与流水行相差 >20% 即拒提交；调用数 >40
   时 ``work/progress.md`` 必须含该主题。逃生口 ``--skip-token-gate`` + 理由
   （或 ``QUANT_SKIP_TOKEN_GATE=<理由>``）且必须带责任人 ``--token-gate-owner``
   （或 ``QUANT_TOKEN_GATE_OWNER``），责任人缺失即拒提交；跳过时写
   ``work/logs/token_gate_skip.log``（第 4 列为责任人，``unassigned`` 即未签收，
   次日复核自动升级待派）。
10. work 顶层落位提示（提交前，默认开启，**只提示不阻断**）：本次提交清单里 ``work/``
   顶层出现白名单外的条目（``*handoff*.md`` / ``*预注册*.md`` / ``README.md`` /
   ``oos_forward/`` / ``records/``）时，向 stderr 打印归位提示（按 ``work/README.md``
   迁 ``records/`` 或 ``_scratch/``）。历史件保持原位，故不阻断；开关
   ``QUANT_SKIP_WORK_LAYOUT_GATE`` 非空即关闭。

幂等：重复执行同一条命令时，若 ``--paths`` 已无改动且 HEAD 的提交信息与
``--message`` 一致，直接打印「无改动」并返回 0，不产生空提交、不重复推送。

安全边界：不改任何业务逻辑与数据。提交内容取自共享暂存区，须先 ``git add``；
同一文件有他单在途改动时用 ``git add -p`` 只暂存本单 hunk。共享暂存区若已有
本次范围外的已暂存条目、或声明路径仍有未暂存改动，``--apply`` 直接停止。

用法::

    git add -p tools/finalize_commit.py                       # 先只暂存本单 hunk
    python tools/finalize_commit.py --paths tools/finalize_commit.py \
        --message "chore(tools): 收尾脚本"                    # dry-run
    python tools/finalize_commit.py --paths tools/finalize_commit.py \
        --message "chore(tools): 收尾脚本" --apply --oneline   # 成功只打一行摘要
    python tools/finalize_commit.py --paths tools/finalize_commit.py \
        --message "chore(tools): 收尾脚本" --apply --no-push   # 只提交与同步，不推送
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from datetime import date, datetime
from fnmatch import fnmatch
from pathlib import Path, PurePosixPath
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.utils.env_settings import tool_calls_override  # noqa: E402
from tools import token_log_append as token_log  # noqa: E402
from tools.backup_lock import (  # noqa: E402
    EXIT_LOCK_BUSY,
    BackupBusy,
    acquire,
    release,
)
from tools.backup_root import BackupRootError, resolve_backup_root  # noqa: E402
from tools.task_ledger import (  # noqa: E402
    DEFAULT_LEDGER,
    _prior_budget,
    _read_rows,
    append_finalize_row,
)
from tools.task_timing_record import (  # noqa: E402
    DEFAULT_FILE as TIMING_FILE,
)
from tools.task_timing_record import (  # noqa: E402
    current_model,
    extract_model_name,
    record_model,
    resolve_cache_roots,
)

FAMILY_ORDER = (
    '.trae/rules',
    '.trae/skills',
    'docs',
    'tools',
    'tests',
    'src',
    'scripts',
    'config',
    'configs',
    'data',
    'reports',
    'logs',
    '.github',
)
PROXY_HOST = '127.0.0.1'
PROXY_PORT = 10808
BOM = b'\xef\xbb\xbf'
SYNC_LOG_DIR = ROOT / 'work' / 'logs'
#: token 流水唯一账本（dispatch-template §A⑫/§A⑲）：门禁读取与收尾写入同一路径，
#: 落点固定为仓库内 ``logs/token_log.csv``（沙箱可写），由 token_log_append 统一定义。
TOKEN_LOG = token_log.LEDGER_PATH
#: token 门禁的只读账本：与 TOKEN_LOG 同一账本；账本不可读即 fail-closed 拒绝提交。
TOKEN_GATE_LOG = TOKEN_LOG
#: 账本不可写时的受管排队文件；单列常量便于测试注入临时路径，避免污染真实队列。
TOKEN_PENDING = token_log.PENDING_QUEUE
#: token 记账门禁：传入调用数 > 该值时必须先有 ``work/progress.md`` 且含本主题记录。
TOKEN_GATE_PROGRESS_CALLS = 40
#: token 记账门禁：声明调用数与流水行允许的最大相对偏差，超过即拒提交。
TOKEN_GATE_TOLERANCE = 0.20
#: token 记账门禁逃生口环境变量；值即留痕理由，未设置 = 校验开启（默认）。
TOKEN_GATE_SKIP_ENV = 'QUANT_SKIP_TOKEN_GATE'  # noqa: S105 - 环境变量名，非密钥
#: 逃生口责任人环境变量；``--token-gate-owner`` 缺省时取它，两者都空即拒提交。
TOKEN_GATE_OWNER_ENV = 'QUANT_TOKEN_GATE_OWNER'  # noqa: S105 - 环境变量名，非密钥
#: 视同「未填责任人」的占位值：显式写成这些一律拒提交。
TOKEN_GATE_OWNER_PLACEHOLDERS = frozenset({'unassigned', 'unknown', 'none', '-'})
#: 当日同主题流水行必须给出实测值的字段（字段名 → 中文标签）：缺任一项即硬阻断。
TOKEN_GATE_REQUIRED_FIELDS = (
    (token_log.COLUMNS['calls'], '工具调用数'),
    (token_log.COLUMNS['duration'], '耗时'),
)
#: 会话模型名环境变量；``--model`` 缺省时取它，避免「无会话模型缓存」缺失项。
MODEL_ENV = 'QUANT_SESSION_MODEL'
#: 调用数 >40 时必须先存在的进度记录文件。
PROGRESS_FILE = ROOT / 'work' / 'progress.md'
#: work/ 顶层落位门禁（只提示不阻断）：本次提交清单里 work/ 顶层的条目须落在白名单内，
#: 白名单与 ``work/README.md`` + ``.gitignore`` 的放行范围一致，改规则时两处同改。
WORK_TOPLEVEL_GLOBS = ('*handoff*.md', '*预注册*.md')
WORK_TOPLEVEL_NAMES = frozenset({'README.md', 'oos_forward', 'records'})
#: 关掉落位提示的开关（环境变量非空即关闭；只提示不阻断，故不要求理由与责任人）。
WORK_LAYOUT_GATE_ENV = 'QUANT_SKIP_WORK_LAYOUT_GATE'
#: 逃生口留痕日志（跳过门禁时必须写一行）。
TOKEN_GATE_SKIP_LOG = ROOT / 'work' / 'logs' / 'token_gate_skip.log'
#: 会话事件缓存根的显式覆盖（测试与 ``--session-usage-root`` 用）；``None`` 时按
#: :func:`tools.task_timing_record.resolve_cache_roots` 的顺序探测：原位置 hub 缓存
#: → 稳定目录 ``work/cache/session_usage``。不再把临时目录写死在代码里。
SESSION_CACHE_ROOT: Path | None = None
#: 计入「工具调用」的事件类型，按优先级取第一个有命中的类型（避免 call/result 双计）。
TOOL_EVENT_TYPES = ('tool_call', 'tool_use', 'tool_result')
#: 事件缓存单文件扫描上限；超过即放弃扫描并写未取到，不读入大文件。
SESSION_CACHE_LIMIT_BYTES = 50 * 1024 * 1024
#: 事件缓存里可能承载 token 用量的容器键（不同端版本命名不一，按顺序取第一个命中）。
USAGE_CONTAINERS = ('usage', 'token_usage', 'tokens', 'usage_metadata', 'usageMetadata')
USAGE_INPUT_KEYS = ('input_tokens', 'prompt_tokens', 'input_token_count',
                    'prompt_token_count', 'promptTokenCount')
USAGE_OUTPUT_KEYS = ('output_tokens', 'completion_tokens', 'output_token_count',
                     'completion_token_count', 'candidatesTokenCount')
USAGE_TOTAL_KEYS = ('total_tokens', 'total_token_count', 'totalTokenCount')


class FinalizeError(RuntimeError):
    """收尾流程中的可预期失败（用法、校验、自证、备份），main 捕获后非零退出。"""


@dataclass(frozen=True)
class Change:
    """一条工作区改动：``status`` 取 A/M/D/?，``path`` 为相对仓库根的 posix 路径。"""

    status: str
    path: str


def _git(
    args: list[str],
    *,
    cwd: Path = ROOT,
    env: dict[str, str] | None = None,
    check: bool = True,
    stdin_text: str | None = None,
) -> subprocess.CompletedProcess[str]:
    """执行 git（关闭路径转义），``check`` 为真时非零退出即抛 FinalizeError。"""
    command = ['git', '-c', 'core.quotepath=false', '-C', str(cwd), *args]
    proc = subprocess.run(
        command,
        input=stdin_text,
        capture_output=True,
        text=True,
        encoding='utf-8',
        errors='surrogateescape',
        env=env,
        check=False,
    )
    if check and proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        raise FinalizeError(f'git {" ".join(args)} 失败：{detail}')
    return proc


def head_message() -> str:
    """当前 HEAD 的提交信息（去首尾空白），用于重复执行的幂等判定。"""
    return _git(['log', '-1', '--format=%B']).stdout.strip()


def _nul_items(text: str) -> list[str]:
    """按 NUL 切分 git ``-z`` 输出，丢掉空串。"""
    return [item for item in text.split('\0') if item]


def rename_counterparts(root: Path = ROOT) -> dict[str, set[str]]:
    """暂存区改名/复制对的无向映射 ``{路径: {对端路径}}``。

    用 ``-M -C`` 显式打开检测（命令行优先于 ``diff.renames`` 配置），
    供声明路径补全：改名不能只提交一端，否则留下悬空删除或新增。
    """
    items = _nul_items(
        _git(['diff', '--cached', '--name-status', '-z', '-M', '-C'], cwd=root).stdout
    )
    pairs: dict[str, set[str]] = {}
    index = 0
    while index < len(items):
        status = items[index]
        index += 1
        if status[:1] in ('R', 'C') and index + 1 < len(items):
            old, new = items[index], items[index + 1]
            index += 2
            pairs.setdefault(old, set()).add(new)
            pairs.setdefault(new, set()).add(old)
        else:
            index += 1
    return pairs


def expand_rename_paths(paths: list[str] | set[str], root: Path = ROOT) -> list[str]:
    """声明路径命中改名/复制任一端时，把另一端一并纳入（结果排序去重）。"""
    pairs = rename_counterparts(root)
    expanded = set(paths)
    for path in list(expanded):
        expanded |= pairs.get(path, set())
    return sorted(expanded)


def _status_letter(code: str) -> str:
    """把 porcelain 的两位状态码归一成 A/M/D/?（? 表示未跟踪，与已 add 的 A 区分）。"""
    if code == '??':
        return '?'
    if 'D' in code:
        return 'D'
    if 'A' in code:
        return 'A'
    return 'M'


def list_changes() -> list[Change]:
    """返回工作区全部改动（已跟踪 + 未跟踪），路径不做八进制转义。"""
    tracked = _git(
        ['status', '--porcelain=v1', '-z', '--no-renames', '--untracked-files=no']
    ).stdout
    changes = [Change(_status_letter(item[:2]), item[3:]) for item in _nul_items(tracked)]
    untracked = _git(['ls-files', '--others', '--exclude-standard', '-z']).stdout
    changes.extend(Change('?', path) for path in _nul_items(untracked))
    return changes


def normalize_selectors(raw_paths: list[str]) -> list[str]:
    """把 ``--paths`` 规范化成相对仓库根的 posix 路径；拒绝仓库外与整仓提交。"""
    selectors: list[str] = []
    for raw in raw_paths:
        text = raw.strip()
        if not text:
            raise FinalizeError('--paths 不能为空')
        candidate = Path(text)
        if candidate.is_absolute():
            try:
                relative = candidate.resolve().relative_to(ROOT)
            except ValueError as exc:
                raise FinalizeError(f'--paths 必须位于仓库根 {ROOT} 内：{raw}') from exc
            text = relative.as_posix()
        else:
            text = os.path.normpath(text).replace('\\', '/')
        while text.startswith('./'):
            text = text[2:]
        text = text.rstrip('/')
        if not text or text == '.':
            raise FinalizeError('不允许提交整个仓库，请给出具体文件或子目录')
        if text.startswith('../'):
            raise FinalizeError(f'--paths 不得跳出仓库根：{raw}')
        if text not in selectors:
            selectors.append(text)
    return selectors


def select_changes(
    changes: list[Change], selectors: list[str], root: Path = ROOT
) -> list[Change]:
    """按前缀选中改动：路径相等，或位于给出的目录之下。

    命中暂存区改名/复制的一端时把另一端一并选中（与 :func:`commit_paths` 同口径）。
    """
    wanted = {
        change.path
        for change in changes
        if any(
            change.path == selector or change.path.startswith(selector + '/')
            for selector in selectors
        )
    }
    counterparts = rename_counterparts(root)
    for path in list(wanted):
        wanted |= counterparts.get(path, set())
    return [change for change in changes if change.path in wanted]


def check_selected_verdicts(chosen: list[Change]) -> None:
    """提交前校验本次选中的 ``verdict.md``：统一 schema + RD-11 判据。

    只读、不改文件；不通过即抛 ``FinalizeError``，阻止把无效 verdict 入库。
    """
    from tools import verdict_gate

    failures: list[str] = []
    for change in chosen:
        if Path(change.path).name != 'verdict.md' or change.status == 'D':
            continue
        path = ROOT / change.path
        if not path.is_file():
            continue
        report = verdict_gate.check_file(path)
        if not report['all_pass']:
            detail = '；'.join(item['case'] for item in report['checks']
                               if not item['pass'])
            failures.append(f'{change.path}：{detail}')
    if failures:
        raise FinalizeError('verdict 门禁不通过：' + '｜'.join(failures))


def work_toplevel_allowed(name: str) -> bool:
    """``work/`` 顶层条目是否落在白名单（与 ``work/README.md`` + ``.gitignore`` 放行范围一致）。"""
    if name in WORK_TOPLEVEL_NAMES:
        return True
    return any(fnmatch(name, pattern) for pattern in WORK_TOPLEVEL_GLOBS)


def work_layout_offenders(changes: list[Change]) -> list[str]:
    """本次改动里落在 ``work/`` 顶层、且不在白名单的路径（删除项不算）。"""
    offenders: set[str] = set()
    for change in changes:
        if change.status == 'D':
            continue
        parts = PurePosixPath(change.path).parts
        if len(parts) < 2 or parts[0] != 'work':
            continue
        if work_toplevel_allowed(parts[1]):
            continue
        offenders.add(change.path)
    return sorted(offenders)


def warn_work_layout(changes: list[Change]) -> list[str]:
    """``work/`` 顶层落位提示：只打印、不阻断提交（历史件原地不动，避免误伤）。

    返回命中的路径供测试断言；``QUANT_SKIP_WORK_LAYOUT_GATE`` 非空时直接跳过。
    """
    if os.environ.get(WORK_LAYOUT_GATE_ENV):
        return []
    offenders = work_layout_offenders(changes)
    if not offenders:
        return []
    tops = sorted({PurePosixPath(path).parts[1] for path in offenders})
    allowed = '、'.join([*sorted(WORK_TOPLEVEL_NAMES), *WORK_TOPLEVEL_GLOBS])
    print(f'work/ 顶层落位提示：{len(offenders)} 项不在白名单（{allowed}），'
          '请按 work/README.md 归位到 records/ 或 _scratch/（只提示，不阻断本次提交）：',
          file=sys.stderr)
    for name in tops[:10]:
        print(f'  work/{name}', file=sys.stderr)
    if len(tops) > 10:
        print(f'  …另 {len(tops) - 10} 项', file=sys.stderr)
    return offenders


def _family(path: str) -> str:
    """文件所属族：命中 FAMILY_ORDER 的取该名，否则取首层目录，根目录文件单列。"""
    for family in FAMILY_ORDER:
        if path == family or path.startswith(family + '/'):
            return family
    return path.split('/', 1)[0] if '/' in path else '(仓库根)'


def _family_key(family: str) -> tuple[int, str]:
    if family in FAMILY_ORDER:
        return FAMILY_ORDER.index(family), family
    return len(FAMILY_ORDER), family


def print_plan(changes: list[Change], chosen: set[str]) -> None:
    """按文件族分组打印清单，标出哪些纳入本次提交。"""
    groups: dict[str, list[Change]] = {}
    for change in changes:
        groups.setdefault(_family(change.path), []).append(change)
    print(f'清单：共 {len(changes)} 项，纳入 {len(chosen)} 项')
    for family in sorted(groups, key=_family_key):
        items = sorted(groups[family], key=lambda change: change.path)
        rendered = [
            f'{change.status} {change.path} [{"提交" if change.path in chosen else "不动"}]'
            for change in items
        ]
        head = '; '.join(rendered[:6])
        more = f'; …另 {len(rendered) - 6} 项' if len(rendered) > 6 else ''
        print(f'  {family}: {head}{more}')


_PATH_PREFIXES = ('./', '../', '.\\', '..\\', 'work/', 'work\\', 'docs/', 'docs\\')
_PATH_SUFFIXES = ('.txt', '.md', '.json', '.csv')


def _path_like_reason(value: str) -> str:
    """判定「文本参数被误传成文件路径」，命中返回依据，否则返回空串。

    只对单行、无空白的取值判定（含空格或换行的正文是合法内联文本，不误伤）：
      1. 以 ``./`` ``../`` ``work/`` ``work\\`` ``docs/`` ``docs\\`` 开头；
      2. 以 ``C:`` 形式盘符开头；
      3. 以 ``.txt`` ``.md`` ``.json`` ``.csv`` 结尾（同名文件常见于临时文件）；
      4. 该取值在磁盘上确实存在（决定性证据）。
    """
    text = value.strip()
    if not text or any(ch.isspace() for ch in text):
        return ''
    if text[1:3] in (':/', ':\\') and text[0].isalpha():
        return '盘符绝对路径'
    if text.startswith(_PATH_PREFIXES):
        return '以 ./ ../ 或 work/ docs/ 等目录开头'
    if text.lower().endswith(_PATH_SUFFIXES):
        return '以 .txt/.md/.json/.csv 等文件后缀结尾'
    if os.path.exists(text):
        return '同名文件/目录在磁盘上确实存在'
    return ''


def reject_path_like(value: str, flag: str, hint: str) -> None:
    """文本型参数收到路径形态取值时直接报错，避免把路径字符串当成文本落库。"""
    reason = _path_like_reason(value)
    if reason:
        raise FinalizeError(
            f'{flag} 收到的是文件路径 `{value.strip()}`（{reason}），该参数只接受内联文本；{hint}'
        )


def validate_message(message: str) -> str:
    """校验提交信息：非空、无空行、无 BOM、非路径；返回去掉首尾换行的正文。"""
    reject_path_like(
        message, '--message',
        '请把提交信息直接写在 --message 的引号里（例如 --message "chore(tools): 收尾脚本"）；'
        '本工具不支持从文件读取提交信息。',
    )
    if message.startswith('\ufeff') or message.encode('utf-8').startswith(BOM):
        raise FinalizeError('提交信息不得带 BOM')
    text = message.replace('\r\n', '\n').replace('\r', '\n').strip('\n')
    if not text.strip():
        raise FinalizeError('提交信息不能为空')
    if any(not line.strip() for line in text.split('\n')):
        raise FinalizeError('提交信息不得有空行（标题与正文、正文各条之间必须连续）')
    return text


def _write_message(path: Path, text: str) -> None:
    """写提交信息文件：UTF-8 无 BOM，LF 换行；写完自检首 3 字节。"""
    with path.open('w', encoding='utf-8', newline='\n') as handle:
        handle.write(text + '\n')
    if path.read_bytes()[:3] == BOM:
        raise FinalizeError(f'提交信息文件带 BOM：{path}')


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b''):
            digest.update(chunk)
    return digest.hexdigest()


def _format_paths(paths: list[str]) -> str:
    """把路径清单排成一行，便于直接在报错里逐条核对。"""
    return '、'.join(paths) if paths else '无'


def foreign_staged(expected: set[str]) -> list[str]:
    """返回共享暂存区里本次范围外的已暂存路径；回填 read-tree HEAD 会清掉它们的暂存。"""
    staged = set(_nul_items(
        _git(['diff', '--cached', '--name-only', '-z', '--no-renames']).stdout
    ))
    return sorted(staged - expected)


def _ensure_no_foreign_staged(expected: set[str]) -> None:
    """共享暂存区存在本次范围外的条目时停止，并列出具体路径与可执行提示。"""
    foreign = foreign_staged(expected)
    if foreign:
        raise FinalizeError(
            f'共享暂存区有 {len(foreign)} 项本次范围外的已暂存条目，未提交：'
            f'{_format_paths(foreign)}。'
            '提示：先逐条 git reset -- <path> 取消暂存（不动工作区），'
            '或把这些路径一并写进 --paths，再重跑。'
        )


def _index_path(root: Path = ROOT) -> Path:
    """共享暂存区索引文件的绝对路径（``git rev-parse --git-path index``）。"""
    raw = _git(['rev-parse', '--git-path', 'index'], cwd=root).stdout.strip()
    path = Path(raw)
    return path if path.is_absolute() else (root / path)


def _staged_paths(root: Path = ROOT) -> list[str]:
    """共享暂存区相对 HEAD 的已暂存路径（排序，路径级不折叠改名）。"""
    return sorted(
        _nul_items(
            _git(['diff', '--cached', '--name-only', '-z', '--no-renames'], cwd=root).stdout
        )
    )


def _unstaged_paths(paths: list[str], root: Path = ROOT) -> list[str]:
    """这些路径在暂存之后又被工作区改动的清单（索引 vs 工作区）。"""
    if not paths:
        return []
    return sorted(
        _nul_items(
            _git(['diff', '--name-only', '-z', '--', *paths], cwd=root).stdout
        )
    )


def commit_paths(
    expected: list[str],
    message: str,
    *,
    root: Path = ROOT,
    allow_unstaged: bool = False,
) -> str:
    """只提交共享暂存区中属于 ``expected`` 的已暂存 hunk，返回新提交哈希。

    整文件 ``update-index --add`` 在多会话并行编辑同一文件时会把别单在途 hunk
    一起带走（2026-12-07 ``37a07bc`` 事故）。改为以共享暂存区副本作临时索引：
    声明路径须全部已暂存、暂存区不得有声明外的文件、声明路径如有暂存后再改动
    默认中止（``allow_unstaged`` 放行后只提交已暂存部分）。声明路径命中暂存区
    改名/复制的一端时，另一端自动补进 ``expected``：按原路径或新路径匹配都算已暂存。
    """
    before = _git(['rev-parse', 'HEAD'], cwd=root).stdout.strip()
    expected = expand_rename_paths(expected, root)
    staged = _staged_paths(root)
    extra = sorted(set(staged) - set(expected))
    if extra:
        raise FinalizeError(
            f'暂存区有 {len(extra)} 项声明清单外的已暂存文件，未提交：'
            f'{_format_paths(extra)}。'
            '提示：先 git reset -- <path> 取消暂存，或把它们写进 --paths 后重跑。'
        )
    missing = sorted(set(expected) - set(staged))
    if missing:
        raise FinalizeError(
            f'声明清单有 {len(missing)} 项尚未暂存，未提交：{_format_paths(missing)}。'
            '提示：先 git add（多会话同文件时用 git add -p）暂存本单 hunk 再重跑；'
            '本工具不再自动整文件暂存。'
        )
    if not allow_unstaged:
        dirty = _unstaged_paths(expected, root)
        if dirty:
            raise FinalizeError(
                f'声明清单有 {len(dirty)} 项在暂存之后又被改动，未提交：'
                f'{_format_paths(dirty)}。'
                '提示：同文件可能带了他单在途 hunk；确认只提交本单 hunk 后加 '
                '--allow-unstaged，或先与对方协调 / stash 后再收尾。'
            )
    index = _index_path(root)
    if not index.is_file():
        raise FinalizeError(f'共享暂存区索引不存在，无法取已暂存内容：{index}')
    with tempfile.TemporaryDirectory(prefix='finalize-index-') as tmp:
        env = dict(os.environ)
        temp_index = Path(tmp) / 'index'
        shutil.copy2(index, temp_index)
        env['GIT_INDEX_FILE'] = str(temp_index)
        # 显式标记本次提交由 finalize_commit 发起：pre-commit 收尾守卫据此放行，
        # post-commit 据此跳过 token 兜底（本进程稍后会落实测行）。
        env['QUANT_FINALIZE_COMMIT'] = '1'
        staged_in_tmp = sorted(_nul_items(
            _git(['diff', '--cached', '--name-only', '-z', '--no-renames', before],
                 cwd=root, env=env).stdout
        ))
        if staged_in_tmp != sorted(expected):
            extra = sorted(set(staged_in_tmp) - set(expected))
            missing = sorted(set(expected) - set(staged_in_tmp))
            raise FinalizeError(
                '隔离索引与声明清单不符，未提交：'
                f'多出 {len(extra)} 项（{_format_paths(extra)}）；'
                f'少掉 {len(missing)} 项（{_format_paths(missing)}）。'
                '提示：暂存可能被并发进程改动，重跑本命令并复核 git status 后再试。'
            )
        if _git(['rev-parse', 'HEAD'], cwd=root).stdout.strip() != before:
            raise FinalizeError(
                'HEAD 在提交前发生变动（可能有并发提交），本次未提交。'
                '提示：重跑本命令即可（脚本每次都重新取 HEAD）；'
                '若确有并发收尾，先确认对方已收口再动。'
            )
        message_path = Path(tmp) / 'COMMIT_MSG'
        _write_message(message_path, message)
        _git(['commit', '-F', str(message_path), '--cleanup=verbatim'], cwd=root, env=env)
    new_head = _git(['rev-parse', 'HEAD'], cwd=root).stdout.strip()
    if new_head == before:
        raise FinalizeError(
            'git commit 未产生新提交（HEAD 未变化）。'
            '提示：检查 pre-commit hook 是否拦截、暂存区是否为空；'
            'git status --short 复核后重跑。'
        )
    # 新进程、不带 GIT_INDEX_FILE：回填共享索引到新 HEAD
    _git(['read-tree', 'HEAD'], cwd=root)
    return new_head


def verify_commit(head: str, expected: list[str]) -> list[Change]:
    """用 diff-tree 复核 HEAD 清单，与预期逐条比对；不一致即抛错。"""
    items = _nul_items(
        _git(
            ['diff-tree', '--no-commit-id', '--no-renames', '-r', '-z', '--name-status', head]
        ).stdout
    )
    changes = [
        Change(_status_letter(status), path)
        for status, path in zip(items[0::2], items[1::2], strict=True)
    ]
    actual = sorted(change.path for change in changes)
    if actual != expected:
        extra = sorted(set(actual) - set(expected))
        missing = sorted(set(expected) - set(actual))
        raise FinalizeError(
            '提交后自证不符：HEAD 实际清单与预期不一致：'
            f'多出 {len(extra)} 项（{_format_paths(extra)}）；'
            f'少掉 {len(missing)} 项（{_format_paths(missing)}）。'
            '提示：先 git diff-tree --no-commit-id --name-status -r HEAD 人工核对；'
            '按前向修复处理，不要 amend 或 reset。'
        )
    return changes


def _git_stdout(args: list[str], *, cwd: Path = ROOT) -> str | None:
    """跑一条只读 git 查询，成功返回 strip 后 stdout，失败返回 ``None``（不抛错）。"""
    proc = _git(args, cwd=cwd, check=False)
    return proc.stdout.strip() if proc.returncode == 0 else None


def _blob_id(root: Path, rel: str) -> str | None:
    """工作区文件内容的 git blob 哈希；文件不存在或未跟踪时返回 ``None``。"""
    return _git_stdout(['hash-object', '--', rel], cwd=root)


def _head_blob(root: Path, rel: str) -> str | None:
    """``HEAD:<rel>`` 的 blob 哈希；该路径不在 HEAD 中时返回 ``None``。"""
    return _git_stdout(['rev-parse', '--verify', f'HEAD:{rel}'], cwd=root)


def _last_change_ts(root: Path, rel: str) -> int | None:
    """该路径在本仓最后一次提交的提交时间（Unix 秒）；无记录返回 ``None``。"""
    raw = _git_stdout(['log', '-1', '--format=%ct', '--', rel], cwd=root)
    return int(raw) if raw and raw.isdigit() else None


@dataclass(frozen=True)
class SyncDecision:
    """单个备份同步文件的写入判定，供打印、告警与同一份日志落盘。"""

    path: str
    action: str
    reason: str
    src_sha256: str | None = None
    dst_sha256: str | None = None

    def as_dict(self) -> dict:
        return {
            'path': self.path,
            'action': self.action,
            'reason': self.reason,
            'src_sha256': self.src_sha256,
            'dst_sha256': self.dst_sha256,
        }


def _object_in_repo(root: Path, sha: str | None) -> bool:
    """该 blob 是否存在于指定仓的对象库里（用于判「备份盘内容是否来自主仓」）。"""
    if not sha:
        return False
    return _git(['cat-file', '-e', sha], cwd=root, check=False).returncode == 0


def decide_sync(
    source: Path,
    target: Path,
    *,
    backup_root: Path,
    source_root: Path = ROOT,
) -> SyncDecision:
    """写入前逐文件判定，堵住「旧覆盖新」：只有能证明源较新才允许 ``copy``。

    判定顺序与标准（``action`` 取值）：

    1. 内容 SHA256 相同 → ``same``（跳过）；
    2. 源文件在源仓已跟踪但工作区 ≠ ``HEAD:<path>`` → ``conflict``
       （在途修改不得外溢到备份仓）；
    3. 目标文件在备份仓已跟踪但工作区 ≠ ``HEAD:<path>`` → 通常是 ``conflict``
       （保护目标侧未提交的新内容）；唯一例外：该工作区 blob 存在于主仓对象库，
       说明它是并发流程图懒复制的主仓历史版本，不是备份仓本地撰写的在途内容
       （2026-12-29 实测：并发镜像先写入旧版，收尾判定与写盘之间又被改写，
       不认这个例外就会永久留脏、每次收尾都红）；此时继续按第 4 / 5 条定序；
    4. 两侧都在各仓 HEAD 内且工作区干净 → 用「该路径在各仓最后一次提交时间」
       作版本序：源更晚 → ``copy``；目标更晚 → ``conflict``（目标较新）；
       时间相同 → ``conflict``（双方都变了，无法定序）；
    5. 任一侧无提交记录（未跟踪/只在磁盘）→ 回退到文件 mtime：源更晚 → ``copy``，
       否则 ``conflict``。
    """
    rel = source.relative_to(source_root).as_posix()
    src_sha = _sha256(source)
    dst_sha = _sha256(target)
    if src_sha == dst_sha:
        return SyncDecision(rel, 'same', '内容一致', src_sha, dst_sha)

    src_head = _head_blob(source_root, rel)
    if src_head is not None:
        if _blob_id(source_root, rel) != src_head:
            return SyncDecision(
                rel, 'conflict', '源仓工作区与 HEAD 不一致（在途修改），不覆盖目标',
                src_sha, dst_sha,
            )
        dst_head = _head_blob(backup_root, rel)
        if dst_head is not None:
            dst_disk = _blob_id(backup_root, rel)
            if dst_disk != dst_head and not _object_in_repo(source_root, dst_disk):
                return SyncDecision(
                    rel, 'conflict', '目标侧有未提交修改，保留目标内容',
                    src_sha, dst_sha,
                )
            src_ts = _last_change_ts(source_root, rel)
            dst_ts = _last_change_ts(backup_root, rel)
            if src_ts is not None and dst_ts is not None:
                if src_ts > dst_ts:
                    return SyncDecision(
                        rel, 'copy', f'源提交较新（{src_ts} > {dst_ts}）', src_sha, dst_sha,
                    )
                if src_ts < dst_ts:
                    return SyncDecision(
                        rel, 'conflict',
                        f'目标侧较新（{dst_ts} > {src_ts}），跳过交人工对账',
                        src_sha, dst_sha,
                    )
                return SyncDecision(
                    rel, 'conflict', '两侧最新提交时间相同但内容不同，无法定序',
                    src_sha, dst_sha,
                )

    if source.stat().st_mtime > target.stat().st_mtime:
        return SyncDecision(
            rel, 'copy', '源文件 mtime 较新（任一侧无提交记录，按 mtime 判定）',
            src_sha, dst_sha,
        )
    return SyncDecision(
        rel, 'conflict', '按 mtime 无法判定源较新，跳过交人工对账', src_sha, dst_sha,
    )


def sync_backup(
    backup_root: Path,
    changes: list[Change],
    *,
    source_root: Path = ROOT,
) -> list[SyncDecision]:
    """同步本次提交文件到备份仓：逐文件判定后复制/跳过，源端已删才对位删除。

    返回每个路径的判定清单（``copy`` / ``same`` / ``conflict`` / ``delete`` /
    ``absent``）；``conflict`` 不写盘、不报错，由调用方告警并落同一份日志。
    目标侧独有文件不在 ``changes`` 内，本函数不会删除它们。
    """
    decisions: list[SyncDecision] = []
    for change in changes:
        source = source_root / change.path
        target = backup_root / change.path
        if change.status == 'D':
            if not target.is_file():
                decisions.append(SyncDecision(change.path, 'absent', '目标已不存在'))
                continue
            dst_head = _head_blob(backup_root, change.path)
            if dst_head is not None and _blob_id(backup_root, change.path) != dst_head:
                decisions.append(SyncDecision(
                    change.path, 'conflict', '目标侧有未提交修改，保留不删',
                    None, _sha256(target),
                ))
                continue
            target.unlink()
            decisions.append(SyncDecision(change.path, 'delete', '源端已删，对位删除'))
            continue

        if not source.is_file():
            raise FinalizeError(f'备份同步失败：源文件不存在 {change.path}')
        if not target.is_file():
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, target)
            if _sha256(source) != _sha256(target):
                raise FinalizeError(f'备份同步失败：SHA256 不一致 {change.path}')
            decisions.append(SyncDecision(
                change.path, 'copy', '目标缺失，补齐', _sha256(source), None,
            ))
            continue

        decision = decide_sync(
            source, target, backup_root=backup_root, source_root=source_root,
        )
        if decision.action == 'copy':
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, target)
            if _sha256(source) != _sha256(target):
                raise FinalizeError(f'备份同步失败：SHA256 不一致 {change.path}')
        decisions.append(decision)

    if len(decisions) != len(changes):
        raise FinalizeError(
            f'备份条数核对不等：清单 {len(changes)} 条，已判定 {len(decisions)} 条，'
            f'差 {len(changes) - len(decisions)} 条未同步。'
            '提示：检查备份仓同名路径是否存在且可写，修正后重跑本命令。'
        )
    return decisions


def run_consistency_check(backup_root: Path, src_root: Path = ROOT,
                          *, full: bool = False,
                          require_clean_git: bool = True,
                          source_paths: list[str] | None = None) -> dict | str:
    """镜像补齐 + 两仓一致性对账，结果整理成字典；失败返回说明字符串（不阻断收口）。

    2026-12-20：原来只做只读对账，``data/local_store`` / ``reports`` /
    ``_backup/snapshots`` 这类 ``.gitignore`` 磁盘镜像只靠人工 ``--sync`` 维持，
    只提交不跑日更的窗口期就会整批漏同步（备份侧落后几十个文件却只报一句）。
    现改为 ``write=True`` 的单次遍历：镜像范围缺失/落后当场 ``copy2`` 并复算，
    git 跟踪范围仍只读比对。锁由调用方（``main`` 持 ``finalize_commit``）持有，
    这里不再取第二把 ``backup.lock``，也不会重复跑一遍全量哈希。

    2026-12-22：默认走增量（``work/cache/.backup_verify_manifest.json`` 基线，
    size+mtime 未变即复用），单次收口由 267s 降到秒级；``full=True``（CLI ``--full``）
    强制全量哈希复核。

    2026-12-26：``require_clean_git``（缺省开）在逐文件比对之外加判 git 侧两项——
    备份仓工作区无未提交文件、``HEAD`` 与上游一致。只比内容时，「镜像跑完但没走收尾」
    留下的 ``M`` 完全静默（内容已一致、提交与远端版本却没落），这是本轮修复的漏洞；
    收尾自己就是提交方，所以在这里开、日更只读两步不开。

    2026-12-29：``source_paths`` 给出本次提交路径时再加判「主仓已提交、备份仓 HEAD
    未镜像」（``head_gap``）。内容三数可以全绿而提交没落——并发备份流程会先把字节按
    ``mtime+size`` 写进备份工作区，逐文件哈希看不出差异；这一类必须由 git 层证伪。
    主仓同样未提交的在途脏项单列 ``inflight``，只告警不拦（属别的会话在途成果）。

    2026-12-29（D 方案）：逐文件断言按 tier 分档，**不取消**——git 跟踪范围与原始件
    （不可再生）仍要求当日一致；可重建派生物只在压实日（水位戳到期 / 本周最后交易日 /
    ``--force-compaction``）要求一致，非压实日记 ``deferred`` 并跳过。收尾不推进水位戳，
    压实结账仍由日更 ``mirror_sync`` 步完成。
    """
    from tools import backup_consistency_check as bcc  # noqa: PLC0415 - 按需导入，避免循环

    try:
        git_rels = set(bcc.collect_scope(src_root, backup_root))
        stat_cache: dict = {}
        rels = sorted(git_rels | set(bcc.collect_mirror_scope(
            src_root, backup_root, bcc.SYNC_SUBDIRS, stat_cache)))
        due, reason = bcc.compaction_due(bcc.load_watermark(bcc.DEFAULT_WATERMARK))
        report = bcc.verify(src_root, backup_root, rels, write=True,
                            manifest=bcc.VerifyManifest(bcc.DEFAULT_MANIFEST),
                            full=full, git_scope=git_rels, stat_cache=stat_cache,
                            defer_derived=not due)
        report.compaction_due = due
        report.compaction_reason = reason
    except Exception as exc:  # noqa: BLE001 - 对账失败不影响已完成同步
        return f'运行失败：{exc}'
    if require_clean_git:
        report.git_strict = True
        report.git = bcc.git_state(backup_root, source_root=src_root, paths=source_paths)
    payload = report.as_dict()
    payload['exit_code'] = 1 if report.blocking else 0
    return payload


def write_sync_log(
    head: str, decisions: list[SyncDecision], consistency: dict | str,
) -> Path:
    """把同步决策与对账结果写进同一份日志 ``work/logs/backup_sync_<时间戳>.json``。"""
    SYNC_LOG_DIR.mkdir(parents=True, exist_ok=True)
    path = SYNC_LOG_DIR / f'backup_sync_{datetime.now():%Y%m%d_%H%M%S}.json'
    payload = {
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'source_head': head,
        'same_count': sum(1 for item in decisions if item.action == 'same'),
        'decisions': [
            item.as_dict() for item in decisions if item.action != 'same'
        ],
        'consistency': consistency,
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding='utf-8')
    return path


def describe_decisions(decisions: list[SyncDecision]) -> tuple[str, list[SyncDecision]]:
    """汇总判定结果：返回 (同步计数行, 冲突清单) 供打印与告警。"""
    copied = sum(1 for item in decisions if item.action == 'copy')
    same = sum(1 for item in decisions if item.action == 'same')
    deleted = sum(1 for item in decisions if item.action == 'delete')
    conflicts = [item for item in decisions if item.action == 'conflict']
    line = (
        f'备份同步：{len(decisions)} 项（复制 {copied}，一致跳过 {same}，'
        f'冲突跳过 {len(conflicts)}，对位删除 {deleted}）'
    )
    return line, conflicts


def backup_dirty_changes(backup_root: Path, *, source_root: Path = ROOT) -> list[Change]:
    """备份仓自身工作区里、且在源仓有同名文件的路径，用于追平「只复制未入库」的漏带。

    判定只认「源仓存在同名文件」且「备份侧缺失 / 内容与源不同 / 备份仓尚未跟踪」。
    ``git status`` 报出来的脏项一律纳入，**不再按内容一致跳过**：并发备份流程可能已按
    ``mtime+size`` 把源仓新内容写进备份工作区而未提交，这时内容比对看不出差异，
    跳过就等于让文件落在盘上却没进任何备份提交（2026-12-29 事故：主仓 ``2ddd6c4c``
    三文件落盘未入库，后补 ``ef388947``）。内容一致但备份仓没入过索引的路径也要报出来
    （否则永远只躺在磁盘上）；备份仓独有的历史文件、源仓已删文件一律不纳入，删除仍
    只由本次提交清单里的 ``D`` 驱动。

    ``git status`` 默认不报被 .gitignore 命中的未跟踪文件，因此额外并入源仓
    「已跟踪且被忽略」的路径（源仓靠 ``git add -f`` 入库的那批），否则它们被复制
    过去后永远不进备份仓历史（2026-12-19 漏带事故）；这一批内容已一致且备份仓已
    跟踪时无需重复提交，仍按内容跳过。
    """
    items = _nul_items(
        _git(['status', '--porcelain=v1', '-z', '--no-renames'], cwd=backup_root).stdout
    )
    status_paths = [item[3:] for item in items]
    tracked_ignored = _nul_items(
        _git(['ls-files', '-ci', '--exclude-standard', '-z'], cwd=source_root).stdout
    )
    tracked_in_backup = _tracked_paths(
        backup_root, sorted(set(status_paths) | set(tracked_ignored))
    )
    changes: list[Change] = []
    for path in status_paths:
        if not (source_root / path).is_file():
            continue
        changes.append(Change('M', path))
    seen = set(status_paths)
    for path in tracked_ignored:
        if path in seen:
            continue
        source = source_root / path
        target = backup_root / path
        if not source.is_file():
            continue
        if (
            path in tracked_in_backup
            and target.is_file()
            and _sha256(source) == _sha256(target)
        ):
            continue
        changes.append(Change('M', path))
    return sorted(changes, key=lambda change: change.path)


def mirrored_pending_paths(backup_root: Path, paths: list[str], *,
                           source_root: Path = ROOT) -> list[str]:
    """盘上内容已等于主仓 ``HEAD``、但备份仓 ``HEAD`` 仍是旧版的路径（写盘未入库）。

    这是「并发同步抢跑」的判定：只有主仓该路径已提交且工作区干净、备份盘上 blob 与
    主仓 ``HEAD`` 完全一致、备份仓 ``HEAD`` 又不一致时才算。主仓在途（工作区 ≠ HEAD）
    的路径一律不算，避免替别的会话提交未完成内容。
    """
    out: list[str] = []
    for rel in paths:
        target = backup_root / rel
        if not target.is_file():
            continue
        src_head = _head_blob(source_root, rel)
        if src_head is None or _blob_id(source_root, rel) != src_head:
            continue
        if _blob_id(backup_root, rel) != src_head:
            continue
        if _head_blob(backup_root, rel) == src_head:
            continue
        out.append(rel)
    return sorted(out)


def backup_written_paths(backup_root: Path, decisions: list[SyncDecision],
                         sweep: list[Change], *,
                         source_root: Path = ROOT) -> list[str]:
    """本次备份仓应提交的路径集合：实际写入/删除 ∪ 并发同步已写盘未入库 ∪ 索引缺口。"""
    written = {
        item.path for item in decisions if item.action in {'copy', 'delete'}
    }
    sweep_paths = [change.path for change in sweep]
    # 判定与写盘之间可能有并发流程插进来：``sweep`` 取的是更早一刻的脏项，冲突跳过
    # 的路径本身也要再判一次「盘上内容已等于主仓 HEAD 但备份仓 HEAD 未入库」。
    candidates = sorted({item.path for item in decisions} | set(sweep_paths))
    written |= set(mirrored_pending_paths(backup_root, candidates, source_root=source_root))
    written |= _index_gap_paths(backup_root, sweep_paths)
    return sorted(written)


def _port_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1.0):
            return True
    except OSError:
        return False


def _push_backup(backup_root: Path) -> str:
    """推送备份仓；失败时按规则先探本地代理端口，未监听才清代理直连重试一次。"""
    branch = _git(['rev-parse', '--abbrev-ref', 'HEAD'], cwd=backup_root).stdout.strip()
    proc = _git(['push', 'origin', branch], cwd=backup_root, check=False)
    if proc.returncode == 0:
        return f'已推送 origin/{branch}'
    if not _port_open(PROXY_HOST, PROXY_PORT):
        retry = _git(
            ['-c', 'http.proxy=', '-c', 'https.proxy=', 'push', 'origin', branch],
            cwd=backup_root,
            check=False,
        )
        if retry.returncode == 0:
            return f'已推送 origin/{branch}（直连重试）'
        raise FinalizeError(
            f'备份仓推送失败（直连重试仍失败）：{(retry.stderr or retry.stdout).strip()}'
        )
    raise FinalizeError(
        f'备份仓推送失败（{PROXY_HOST}:{PROXY_PORT} 在监听，未清代理）：'
        f'{(proc.stderr or proc.stdout).strip()}'
    )


def _tracked_paths(root: Path, paths: list[str]) -> set[str]:
    """这些路径中已被该仓索引跟踪的部分（已跟踪文件不受 .gitignore 约束）。"""
    if not paths:
        return set()
    return set(_nul_items(_git(['ls-files', '-z', '--', *paths], cwd=root).stdout))


def _ignored_paths(root: Path, paths: list[str]) -> set[str]:
    """这些路径中会命中该仓 .gitignore 规则的部分（不论是否已跟踪）。"""
    if not paths:
        return set()
    proc = _git(
        ['check-ignore', '--no-index', '-z', '--stdin'],
        cwd=root,
        check=False,
        stdin_text='\0'.join(paths) + '\0',
    )
    return set(_nul_items(proc.stdout))


def _index_gap_paths(backup_root: Path, paths: list[str]) -> set[str]:
    """备份仓磁盘上有、索引里没有的路径（内容可能一致，仍需补进备份仓索引）。"""
    tracked = _tracked_paths(backup_root, paths)
    return {
        rel for rel in paths
        if rel not in tracked and (backup_root / rel).is_file()
    }


def classify_backup_paths(
    backup_root: Path, paths: list[str], *, source_root: Path = ROOT,
) -> tuple[list[str], list[str], list[str], list[str]]:
    """把待提交路径分成四组，杜绝被 .gitignore 静默拦掉或整批中断。

    两仓 .gitignore 一致，但源仓存在 ``git add -f`` 才入库的路径（如 ``work/`` 下的
    前向记录、外置公告 PDF）：备份仓里它们可能仍是未跟踪状态，``git add -A -- <path>``
    会整条失败（``The following paths are ignored``），导致本次应同步的文件全部漏带；
    对「已跟踪但被忽略」的路径，``git add -A`` 同样报该错。判定顺序：

    1. 未被忽略 → 正常 ``git add -A``（普通新增 / 修改 / 删除都走这组）；
    2. 被忽略且源仓已跟踪 → ``git add -f`` 强制入仓（备份仓镜像源仓跟踪集）；
    3. 被忽略、源仓已取消跟踪、备份仓仍跟踪 → 源仓已明确不再入库，跳过并告警，
       不再对备份仓执行 add（文件是否已删除由调用方决定 ``git rm --cached``）；
    4. 被忽略、两仓都未跟踪 → 跳过并告警，不静默丢文件。
    """
    tracked = _tracked_paths(backup_root, paths)
    ignored = _ignored_paths(backup_root, paths)
    src_tracked = _tracked_paths(source_root, sorted(ignored))
    normal = [rel for rel in paths if rel not in ignored]
    forced = [rel for rel in paths if rel in ignored and rel in src_tracked]
    untracked = [
        rel for rel in paths
        if rel in ignored and rel not in src_tracked and rel in tracked
    ]
    skipped = [
        rel for rel in paths
        if rel in ignored and rel not in src_tracked and rel not in tracked
    ]
    return (
        sorted(normal),
        sorted(forced),
        sorted(untracked),
        sorted(skipped),
    )


def _empty_paths_state(backup_root: Path, *, source_root: Path = ROOT) -> str:
    """待提交路径为空时的结论：真无变更 / 并发同步已写盘未入库 / 主仓在途。

    静默返回旧 HEAD 正是 2026-12-29 漏带的直接原因（备份盘有内容、备份仓无提交），
    所以这里必须逐类点名：``dirty``（主仓已提交、备份仓未入库）算漏项、状态写「未收口」；
    主仓同样未提交的在途项只告警，不替别的会话收口。
    """
    from tools import backup_consistency_check as bcc  # noqa: PLC0415 - 延迟导入避免循环

    state = bcc.git_state(backup_root, source_root=source_root)
    if not state.dirty and not state.inflight:
        return '备份仓无实际写入，未提交'
    if state.dirty:
        sample = '、'.join(item[3:] for item in state.dirty[:5])
        more = f' 等 {len(state.dirty)} 项' if len(state.dirty) > 5 else ''
        print(f'备份仓有 {len(state.dirty)} 项未提交改动（并发同步已写盘、内容与主仓 HEAD '
              f'一致但未入库）：{sample}{more}；本次未给路径，未提交', file=sys.stderr)
    if state.inflight:
        sample = '、'.join(item[3:] for item in state.inflight[:5])
        more = f' 等 {len(state.inflight)} 项' if len(state.inflight) > 5 else ''
        print(f'备份仓有 {len(state.inflight)} 项未提交改动（主仓同样未提交，属在途，'
              f'不替其收口）：{sample}{more}；本次未给路径，未提交', file=sys.stderr)
    total = len(state.dirty) + len(state.inflight)
    kind = '并发同步未入库' if state.dirty else '主仓在途未提交'
    return f'备份仓 {total} 项未提交（{kind}），未收口'


def commit_backup(
    backup_root: Path,
    paths: list[str],
    source_head: str,
    *,
    push: bool = True,
    source_root: Path = ROOT,
) -> tuple[str, str]:
    """备份仓按路径限定提交并（可选）推送；只提交本次实际写入/删除的路径。

    逐文件显式 ``git add``（不做整批 ``add -A``），被备份仓 .gitignore 命中的路径
    按 :func:`classify_backup_paths` 分四组处理：强制入仓、源仓已取消跟踪、两仓
    均未跟踪都写 stderr 清单；源仓已取消跟踪的路径若盘上文件已删，改用
    ``git rm --cached`` 只退索引（``git add`` 对该路径会报 ignored 并中断整批）。
    ``push=False`` 时只提交不推送，用于推送被拦截时留痕，绝不 force push。
    """
    paths = sorted(set(paths))
    short = _git(['rev-parse', '--short', 'HEAD'], cwd=backup_root).stdout.strip()
    if not paths:
        return short, _empty_paths_state(backup_root, source_root=source_root)
    normal, forced, untracked, skipped = classify_backup_paths(
        backup_root, paths, source_root=source_root,
    )
    for rel in forced:
        print(f'  备份强制入仓（源仓已跟踪，覆盖备份仓 .gitignore）：{rel}', file=sys.stderr)
    for rel in skipped:
        print(f'  备份跳过（备份仓 .gitignore 命中且源仓未跟踪）：{rel}', file=sys.stderr)
    retained = [rel for rel in untracked if (backup_root / rel).is_file()]
    removed = [rel for rel in untracked if not (backup_root / rel).is_file()]
    for rel in retained:
        print(
            f'  备份跳过（源仓已取消跟踪，备份仓保留盘上文件、不入库）：{rel}',
            file=sys.stderr,
        )
    for rel in removed:
        print(
            f'  备份退索引（源仓已取消跟踪且文件已删）：{rel}', file=sys.stderr,
        )
    staged = [*normal, *forced, *removed]
    for rel in normal:
        _git(['add', '-A', '--', rel], cwd=backup_root)
    for rel in forced:
        _git(['add', '-f', '--', rel], cwd=backup_root)
    for rel in removed:
        _git(['rm', '--cached', '--ignore-unmatch', '--', rel], cwd=backup_root)
    if not staged:
        return short, '备份仓无新增变更，未推送'
    pending = _nul_items(
        _git(['status', '--porcelain', '-z', '--', *staged], cwd=backup_root).stdout
    )
    if not pending:
        return short, '备份仓无新增变更，未推送'
    today = date.today()
    message = (
        f'chore(backup): {today.year}-{today.month}-{today.day}，'
        f'同步 {len(pending)} 个文件（{source_head[:7]}）'
    )
    with tempfile.TemporaryDirectory(prefix='finalize-backup-msg-') as tmp:
        message_path = Path(tmp) / 'COMMIT_MSG'
        _write_message(message_path, message)
        env = dict(os.environ)
        env['QUANT_FINALIZE_COMMIT'] = '1'
        _git(
            ['commit', '-F', str(message_path), '--cleanup=verbatim', '--', *staged],
            cwd=backup_root,
            env=env,
        )
    short = _git(['rev-parse', '--short', 'HEAD'], cwd=backup_root).stdout.strip()
    if not push:
        return short, '已提交未推送（--no-push）'
    return short, _push_backup(backup_root)


SESSION_ENV = ('TRAE_CHAT_SESSION_ID', 'ICUBE_CODEMAIN_SESSION')


def _current_session_id() -> str:
    """当前会话 id：优先 ``TRAE_CHAT_SESSION_ID``，其次 ``ICUBE_CODEMAIN_SESSION``。"""
    for name in SESSION_ENV:
        value = os.environ.get(name, '').strip()
        if value:
            return value
    return ''


def _parse_stamp(value: object) -> datetime | None:
    """把账本里的 ISO 时间戳（``YYYY-MM-DDTHH:MM:SS``）解析成 ``datetime``。"""
    text = str(value or '').strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None


def _ledger_rows_safe() -> list[dict]:
    """读任务账本；文件缺失、表头不认识等一律按空表处理，绝不抛出。"""
    try:
        return _read_rows(DEFAULT_LEDGER)
    except (OSError, SystemExit):
        return []


def _session_start(
    rows: list[dict], session_id: str, title: str,
) -> tuple[datetime | None, str]:
    """会话起始时间：先按会话 id 匹配，再按派单标题匹配，取各自最早的一行时间。"""
    for field, value, label in (
        ('session_id', session_id, '会话'),
        ('title', title, '任务'),
    ):
        if not value:
            continue
        stamps = [
            stamp
            for row in rows
            if str(row.get(field) or '').strip() == value
            for stamp in [_parse_stamp(row.get('dispatched_at'))]
            if stamp is not None
        ]
        if stamps:
            return min(stamps), f'账本{label} {value} 首行时间 {min(stamps).isoformat()}'
    keys = '、'.join(item for item in (session_id, title) if item) or '会话与任务均无标识'
    return None, f'账本无本会话/本任务的时间戳（{keys}）'


def _session_event_file(
    start: datetime | None,
    cache_root: str | Path | None = None,
) -> tuple[Path | None, str]:
    """定位会话事件缓存 jsonl：多根依次尝试，取最新一个且不得早于会话起始时间。

    根目录顺序见 :func:`tools.task_timing_record.resolve_cache_roots`：显式参数 /
    ``QUANT_SESSION_USAGE_ROOT`` / 原位置 hub 缓存 / 稳定目录
    ``work/cache/session_usage``。全部没有 jsonl 时返回已试路径清单，便于缺因自证。
    """
    explicit = cache_root if cache_root is not None else SESSION_CACHE_ROOT
    roots = resolve_cache_roots(explicit)
    candidates: list[Path] = []
    for root in roots:
        if not root.is_dir():
            continue
        files = [path for path in root.rglob('*.jsonl') if path.is_file()]
        if files:
            candidates.append(max(files, key=lambda path: path.stat().st_mtime))
    if not candidates:
        tried = '、'.join(str(root) for root in roots)
        return None, f'会话事件缓存无 jsonl（已试：{tried}）'
    newest = max(candidates, key=lambda path: path.stat().st_mtime)
    if start is not None and datetime.fromtimestamp(newest.stat().st_mtime) < start:
        return None, f'事件缓存 {newest.name} 早于会话起始，未计入'
    return newest, ''


def _cache_created_at(path: Path) -> datetime | None:
    """缓存文件创建时间：Windows 用 ``st_ctime``（真实创建），其余平台退回同一字段。"""
    try:
        stamp = path.stat().st_ctime
    except OSError:
        return None
    return datetime.fromtimestamp(stamp)


def count_session_tool_events(
    start: datetime | None,
    cache_root: str | Path | None = None,
    *,
    path: Path | None = None,
    reason: str = '',
) -> tuple[int | None, str]:
    """从会话事件缓存数工具调用；数不到返回 ``(None, 原因)``，从不抛错。

    只统计 ``type`` 属于 :data:`TOOL_EVENT_TYPES` 的事件，并按优先级取第一个有命中的
    类型（避免同一调用既有 call 又有 result 时重复计数）。文件缺失、超过 50MB 或格式
    无法识别（有文件但 0 条命中）一律视为未取到，不写 0、不估算。
    """
    if path is None:
        path, reason = _session_event_file(start, cache_root)
    if path is None:
        return None, reason
    try:
        if path.stat().st_size > SESSION_CACHE_LIMIT_BYTES:
            return None, f'事件缓存 {path.name} 超过 50MB，未扫描'
        counts: dict[str, int] = {}
        with path.open(encoding='utf-8', errors='replace') as handle:
            for line in handle:
                text = line.strip()
                if not text:
                    continue
                try:
                    event = json.loads(text)
                except json.JSONDecodeError:
                    continue
                if not isinstance(event, dict):
                    continue
                kind = str(event.get('type') or '').strip()
                if kind in TOOL_EVENT_TYPES:
                    counts[kind] = counts.get(kind, 0) + 1
    except OSError as exc:
        return None, f'事件缓存读取失败：{exc}'
    for kind in TOOL_EVENT_TYPES:
        if counts.get(kind):
            return counts[kind], f'事件缓存 {path.name} 的 {kind} 事件'
    return None, f'事件缓存 {path.name} 无 tool_call/tool_use 事件（格式未识别）'


def _usage_dict(value: object) -> dict:
    """``usage`` 可能是 dict 或 JSON 字符串；解析失败按空字典处理。"""
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value.strip().startswith('{'):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _pick_count(payload: dict, keys: tuple[str, ...]) -> int | None:
    """按候选键取第一个非负整数；字符串数字也接受，其它一律视为缺省。"""
    for key in keys:
        value = payload.get(key)
        if isinstance(value, bool):
            continue
        if isinstance(value, (int, float)) and value >= 0:
            return int(value)
        if isinstance(value, str) and value.strip().isdigit():
            return int(value.strip())
    return None


def _event_usage(event: dict) -> dict[str, int | None]:
    """从单条事件取一段 usage；只回填真实存在的字段，缺失保持 ``None``。

    兼容常见结构：``usage`` / ``token_usage`` / ``tokens`` / ``usageMetadata``
    容器、``data`` 为 dict 或 JSON 字符串、以及事件或 data 顶层直接平铺
    ``input_tokens`` / ``prompt_tokens`` 等键。同一事件只取第一个命中的容器，
    避免容器与平铺键重复计数。
    """
    candidates: list[dict] = []
    for container in USAGE_CONTAINERS:
        candidates.append(_usage_dict(event.get(container)))
    data = _usage_dict(event.get('data'))
    for container in USAGE_CONTAINERS:
        candidates.append(_usage_dict(data.get(container)))
    candidates.extend((event, data))
    for payload in candidates:
        if not payload:
            continue
        usage = {
            'input': _pick_count(payload, USAGE_INPUT_KEYS),
            'output': _pick_count(payload, USAGE_OUTPUT_KEYS),
            'total': _pick_count(payload, USAGE_TOTAL_KEYS),
        }
        if any(value is not None for value in usage.values()):
            return usage
    return {}


def _usage_summary(totals: dict[str, int], seen: dict[str, int],
                   events: int) -> tuple[dict[str, int], list[str]]:
    """按「全部事件都带该字段」给出合计；缺字段记入 partial，不低估。"""
    result: dict[str, int] = {}
    partial: list[str] = []
    for field in ('input', 'output', 'total'):
        if seen[field] == events:
            result[field] = totals[field]
        elif seen[field]:
            partial.append(field)
    if 'total' not in result and 'input' in result and 'output' in result:
        result['total'] = result['input'] + result['output']
    return result, partial


def scan_token_usage(path: Path) -> tuple[dict[str, int] | None, str]:
    """扫描事件缓存 jsonl，逐条累加真实 usage；拿不到返回 ``(None, 缺因)``。

    同一字段要求在全部带 usage 的事件里都出现才给合计值，任一条缺该字段就判该
    字段未取到（宁缺不低估）；``total`` 缺失但 input/output 齐全时由二者相加。
    文件缺失 / 超 50MB / 无 usage 字段一律不写 0，返回缺因。
    """
    try:
        if path.stat().st_size > SESSION_CACHE_LIMIT_BYTES:
            return None, f'tokens:事件缓存 {path.name} 超过 50MB，未扫描'
    except OSError as exc:
        return None, f'tokens:事件缓存读取失败：{exc}'
    totals = {'input': 0, 'output': 0, 'total': 0}
    seen = {'input': 0, 'output': 0, 'total': 0}
    events = 0
    try:
        with path.open(encoding='utf-8', errors='replace') as handle:
            for line in handle:
                text = line.strip()
                if not text:
                    continue
                try:
                    event = json.loads(text)
                except json.JSONDecodeError:
                    continue
                if not isinstance(event, dict):
                    continue
                usage = _event_usage(event)
                if not usage:
                    continue
                events += 1
                for field, value in usage.items():
                    if value is not None:
                        totals[field] += value
                        seen[field] += 1
    except OSError as exc:
        return None, f'tokens:事件缓存读取失败：{exc}'
    if events == 0:
        return None, f'tokens:事件缓存 {path.name} 无 usage 字段（模型响应未落用量）'
    result, partial = _usage_summary(totals, seen, events)
    if not result:
        return None, (f'tokens:事件缓存 {path.name} 的 usage 字段不完整'
                      f'（部分事件缺 {"、".join(partial) or "全部字段"}）')
    note = f'事件缓存 {path.name} 的 usage（{events} 条）'
    if partial:
        note += f'；部分事件缺 {"、".join(partial)}'
    return result, note


def measure_token_usage(
    start: datetime | None,
    cache_root: str | Path | None = None,
    *,
    path: Path | None = None,
    reason: str = '',
) -> tuple[dict[str, int], str]:
    """定位会话事件缓存并取 token 用量；取不到返回 ``({}, 缺因)``，从不抛错。"""
    if path is None:
        path, reason = _session_event_file(start, cache_root)
    if path is None:
        return {}, f'tokens:未取到（{reason}）'
    usage, label = scan_token_usage(path)
    if usage is None:
        return {}, label
    return usage, label


def measure_metrics(
    args: argparse.Namespace,
    *,
    rows: list[dict] | None = None,
    now: datetime | None = None,
    cache_root: str | Path | None = None,
) -> dict:
    """尽量由脚本自测 calls、耗时与 token；取不到返回 ``None`` + 缺因，绝不抛错。

    顺序：显式参数 → 环境变量（仅 calls）→ 账本会话/任务时间戳（耗时）→
    会话事件缓存（calls / usage，耗时在账本无时间戳时退回缓存文件创建时间）。
    返回值键：``calls`` / ``calls_source`` / ``calls_reason`` / ``duration`` /
    ``duration_source`` / ``duration_reason`` / ``input_tokens`` / ``output_tokens`` /
    ``total_tokens`` / ``tokens_source`` / ``tokens_reason`` / ``cache_file``。
    """
    result: dict[str, Any] = {
        'calls': None, 'calls_source': '', 'calls_reason': 'tool_calls:未取到',
        'duration': None, 'duration_source': '',
        'duration_reason': 'duration_min:未取到',
        'input_tokens': None, 'output_tokens': None, 'total_tokens': None,
        'tokens_source': '', 'tokens_reason': '', 'cache_file': '',
    }
    ledger = rows if rows is not None else _ledger_rows_safe()
    dispatch_title = resolve_ledger_title(args, commit='', rows=ledger)
    start, start_label = _session_start(ledger, _current_session_id(), dispatch_title)
    event_path, event_reason = _session_event_file(start, cache_root)
    if event_path is not None:
        result['cache_file'] = str(event_path)

    reference = now or datetime.now()
    duration = getattr(args, 'duration_min', None)
    if duration is not None:
        result.update(duration=float(duration), duration_source='参数 --duration-min')
    elif start is not None:
        minutes = (reference - start).total_seconds() / 60.0
        if minutes < 0:
            result['duration_reason'] = (
                f'duration_min:未取到（{start_label} 晚于当前时间 {reference.isoformat()}）')
        else:
            result.update(duration=round(minutes, 1), duration_source=start_label)
    else:
        created = _cache_created_at(event_path) if event_path is not None else None
        minutes = ((reference - created).total_seconds() / 60.0
                   if created is not None else -1.0)
        if created is not None and event_path is not None and minutes >= 0:
            source = (f'会话事件缓存文件创建时间 {created.isoformat()}'
                      f'（{event_path.name}）')
            result.update(duration=round(minutes, 1), duration_source=source)
        else:
            result['duration_reason'] = (
                f'duration_min:未取到（无 --duration-min；{start_label}；{event_reason}）')

    calls = getattr(args, 'tool_calls', None)
    if calls is not None:
        result.update(calls=int(calls), calls_source='参数 --tool-calls')
    else:
        env_calls = tool_calls_override()
        if env_calls is not None:
            result.update(calls=env_calls, calls_source='环境变量 QUANT_TOOL_CALLS')
        else:
            counted, label = count_session_tool_events(
                start, path=event_path, reason=event_reason)
            if counted is None:
                result['calls_reason'] = (
                    'tool_calls:未取到（无 --tool-calls/QUANT_TOOL_CALLS；'
                    f'{label}）')
            else:
                result.update(calls=counted, calls_source=label)

    explicit_tokens = {
        'input_tokens': getattr(args, 'input_tokens', None),
        'output_tokens': getattr(args, 'output_tokens', None),
        'total_tokens': getattr(args, 'total_tokens', None),
    }
    if any(value is not None for value in explicit_tokens.values()):
        result.update(explicit_tokens)
        result['tokens_source'] = '参数 --input-tokens/--output-tokens/--total-tokens'
    else:
        usage, label = measure_token_usage(
            start, path=event_path, reason=event_reason)
        if usage:
            result.update(input_tokens=usage.get('input'),
                          output_tokens=usage.get('output'),
                          total_tokens=usage.get('total'))
            result['tokens_source'] = label
        else:
            result['tokens_reason'] = label
    if (result['total_tokens'] is None and result['input_tokens'] is not None
            and result['output_tokens'] is not None):
        result['total_tokens'] = result['input_tokens'] + result['output_tokens']
    missing_tokens = [label for label, key in (
        ('input', 'input_tokens'), ('output', 'output_tokens'),
        ('total', 'total_tokens')) if result[key] is None]
    if missing_tokens:
        base = result['tokens_reason'] or 'tokens:未取到'
        result['tokens_reason'] = (
            f'{base}；缺 {"、".join(missing_tokens)}' if result['tokens_source'] else base)
    return result



def _dispatch_title(rows: list[dict], session_id: str) -> str:
    """按会话 id 找最近一条派单行，返回其任务标识；找不到返回空串。"""
    if not session_id:
        return ''
    for row in reversed(rows):
        if str(row.get('phase') or '').strip() != 'dispatch':
            continue
        if str(row.get('session_id') or '').strip() != session_id:
            continue
        title = str(row.get('title') or '').strip()
        if title:
            return title
    return ''


def resolve_ledger_title(
    args: argparse.Namespace,
    *,
    commit: str = '',
    rows: list[dict] | None = None,
) -> str:
    """账本任务标识：``--title`` > ``--task-id``/``QUANT_TASK_ID`` > 派单行继承。

    派单行按当前会话 id 匹配，同一批次多个子提交因此共用一个 task_id，并沿用
    该派单行的预算。都取不到时：收口阶段（给了 ``commit``）回落到可追溯标识
    ``commit_<短哈希>``；提交前解析（无 ``commit``）返回空串，交给调用方跳过，
    不再把提交标题当任务标识。
    """
    explicit = (getattr(args, 'title', '') or '').strip()
    if explicit:
        return explicit
    task_id = (args.task_id or os.environ.get('QUANT_TASK_ID', '')).strip()
    if task_id:
        return task_id
    inherited = _dispatch_title(rows or [], _current_session_id())
    if inherited:
        return inherited
    if not commit:
        return ''
    short = commit[:7]
    print(
        f'warning：未取到任务标识（--task-id / QUANT_TASK_ID / 派单行），'
        f'账本回落到可追溯标识 commit_{short}；建议下次显式指定 --task-id',
        file=sys.stderr,
    )
    return f'commit_{short}'


def record_task_model(title: str, selectors: list[str]) -> None:
    """收口前把当前模型写回任务台账；仅当本次提交包含该台账时执行，失败只告警。

    缓存按任务覆盖、不可回溯，所以必须在收口当下读取。取不到写 ``unknown``，
    任何异常都不影响提交。
    """
    timing = TIMING_FILE.relative_to(ROOT).as_posix()
    if not any(timing == sel or timing.startswith(sel + '/') for sel in selectors):
        return
    try:
        result = record_model(title, file=TIMING_FILE)
    except Exception as exc:  # noqa: BLE001 —— 模型记录永不阻断收口
        print(f'warning：模型记录失败（不影响提交）：{exc}', file=sys.stderr)
        return
    if result['status'] == 'updated':
        print(f'模型：{result["model"]}｜台账 {title} 第 {result["row"]} 行')
    else:
        print(f'模型：{result["model"]}｜台账未找到 {title}，未写（不阻断）')


def record_ledger(
    head: str, args: argparse.Namespace, message: str, *, quiet: bool = False
) -> bool:
    """收口自动记账：向任务账本追加一行；失败不回滚提交，但返回 ``False`` 让调用方报非零。

    任务标识统一为 ``commit_<短哈希>``；派单标题只用于预算继承，不再当作账本标识。
    调用数与耗时先取显式参数，取不到由 :func:`measure_metrics` 自测，仍取不到写
    ``unknown`` / 留空并告警，不阻断。
    """
    try:
        rows = _read_rows(DEFAULT_LEDGER)
    except (OSError, SystemExit):
        rows = []
    ident = f'commit_{head[:7]}'
    dispatch_title = resolve_ledger_title(args, commit='', rows=rows)
    cache_root = getattr(args, 'session_usage_root', None)
    metrics = measure_metrics(args, rows=rows, cache_root=cache_root)
    calls = metrics['calls']
    if calls is None:
        print(f'warning：调用数取不到，账本写 unmeasured（{metrics["calls_reason"]}）',
              file=sys.stderr)
    if metrics['duration'] is None:
        print(f'warning：耗时取不到，账本写 unmeasured（{metrics["duration_reason"]}）',
              file=sys.stderr)
    budget = getattr(args, 'budget_calls', None)
    if budget is None:
        prior = _prior_budget(rows, ident, dispatch_title)
        budget = int(prior) if prior else None
    if budget is None:
        print('warning：预算取不到，账本 budget_calls 记 unknown（未计量）',
              file=sys.stderr)
    anomaly = ''
    if calls is not None and budget and calls > budget * 1.2:
        anomaly = f'overspend(calls={calls},budget={budget})'
        print(f'warning：调用数 {calls} 超预算 {budget} 的 120%，账本记 overspend',
              file=sys.stderr)
    # P1 验收：本次提交若含 verdict.md，记账时经 verdict_gate 校验必填项与
    # RD-1 主判据 excess_dsr，未通过则拒绝写入账本（不回滚已完成的提交）。
    verdict_arg = None
    changed = _git_stdout(['show', '--pretty=format:', '--name-only', head]) or ''
    for rel in changed.splitlines():
        rel = rel.strip()
        if rel and Path(rel).name == 'verdict.md':
            verdict_arg = ROOT / rel
            break
    try:
        state = append_finalize_row(
            DEFAULT_LEDGER,
            commit=head,
            task_id=ident,
            tool_calls=calls,
            duration_min=metrics['duration'],
            calls_reason=metrics['calls_reason'],
            duration_reason=metrics['duration_reason'],
            budget_calls=budget,
            anomaly=anomaly,
            verdict=verdict_arg,
        )
    except (OSError, RuntimeError, csv.Error) as exc:  # 账本异常不回滚已完成的提交与备份
        print(f'记账失败：{exc}', file=sys.stderr)
        print(f'记账失败总结：提交 {head[:7]} 已入库但未记账，请用 '
              f'tools/task_ledger.py add --title "{ident}" --phase done --apply 补登',
              file=sys.stderr)
        return False
    if state == 'duplicate':
        if not quiet:
            print(f'账本：{head[:7]} 已有收口行，未重复写')
    elif not quiet:
        print(f'账本：已追加 {head[:7]}（title={ident}，calls={"unknown" if calls is None else calls}）')
    return True


def _token_missing_reason(calls: int | None, duration: float | None,
                          model: str, *, calls_reason: str = '',
                          duration_reason: str = '', tokens_reason: str = '',
                          input_tokens: int | None = None,
                          output_tokens: int | None = None) -> str:
    """收尾落流水时的缺因清单：取不到就标 unmeasured 并写明，不估算成 0。"""
    reasons: list[str] = []
    if calls is None:
        reasons.append(calls_reason or 'tool_calls:未取到（无 --tool-calls / QUANT_TOOL_CALLS）')
    if duration is None:
        reasons.append(duration_reason or 'duration_min:未取到（无 --duration-min）')
    if not model or model == 'unknown':
        reasons.append('model:无会话模型缓存')
    if input_tokens is None or output_tokens is None:
        reasons.append(tokens_reason or 'tokens:未取到（无 --input-tokens/--output-tokens，'
                                        '且会话事件缓存无 usage 字段）')
    return ';'.join(reasons)


def record_token_log(
    head: str, args: argparse.Namespace, message: str, *, quiet: bool = False
) -> dict | None:
    """收尾强制落 token 流水；失败只告警并返回 ``None``（提交已完成，不回滚）。

    ``task_id`` 统一为 ``commit_<短哈希>``（派单标题只进 topic）；calls / 耗时 / token
    先取参数，仍没有就由 :func:`measure_metrics` 从账本与会话事件缓存自测（token 解
    析模型响应 ``usage`` 字段逐条累加），取不到写 ``unmeasured`` 并在
    ``missing_reason`` 标注原因，不留空、不估算。``overrun`` 先写「否」，由
    ``token_cost_report.py --writeback`` 按 ``task_class × model`` 基线回写。
    """
    title = f'commit_{head[:7]}'
    cache_root = getattr(args, 'session_usage_root', None)
    metrics = measure_metrics(args, cache_root=cache_root)
    calls = metrics['calls']
    duration = metrics['duration']
    input_tokens = metrics['input_tokens']
    output_tokens = metrics['output_tokens']
    total_tokens = metrics['total_tokens']
    model = _declared_model(args)
    if not model:
        cache_file = metrics.get('cache_file') or ''
        if cache_file:
            model = extract_model_name(Path(cache_file))
        if not model or model == 'unknown':
            try:
                model = current_model()[0]
            except (OSError, ValueError, KeyError, IndexError, TypeError):  # 模型读取永不阻断收口
                model = 'unknown'
    unmeasured = token_log.UNMEASURED

    def _tokens(value: object) -> str:
        return unmeasured if value is None else str(value)

    row = {
        token_log.COLUMNS['date']: date.today().isoformat(),
        token_log.COLUMNS['task_id']: title,
        token_log.COLUMNS['topic']: _gate_topic(args, message) or title,
        token_log.COLUMNS['task_class']: (
            getattr(args, 'task_class', '') or token_log.infer_task_class(message)),
        token_log.COLUMNS['source']: 'finalize',
        token_log.COLUMNS['model']: unmeasured if (not model or model == 'unknown') else model,
        token_log.COLUMNS['calls']: unmeasured if calls is None else str(calls),
        token_log.COLUMNS['duration']: unmeasured if duration is None else str(duration),
        token_log.COLUMNS['input_tokens']: _tokens(input_tokens),
        token_log.COLUMNS['output_tokens']: _tokens(output_tokens),
        token_log.COLUMNS['total_tokens']: _tokens(total_tokens),
        token_log.COLUMNS['overrun']: '否',
        token_log.COLUMNS['attribution']: '-',
        token_log.COLUMNS['missing_reason']: '',
        token_log.COLUMNS['project']: '量化',
        token_log.COLUMNS['legacy_kind']: '',
    }
    row[token_log.COLUMNS['missing_reason']] = _token_missing_reason(
        calls, duration, model,
        calls_reason=metrics['calls_reason'],
        duration_reason=metrics['duration_reason'],
        tokens_reason=metrics.get('tokens_reason', ''),
        input_tokens=input_tokens,
        output_tokens=output_tokens,
    )
    try:
        token_log.verify_header(TOKEN_LOG)
    except ValueError as exc:  # 表头不一致 = 账本结构被改，fail-closed 报错并指到路径
        raise FinalizeError(f'token 账本表头校验失败：{exc}') from exc
    try:
        result = token_log.append_or_queue(TOKEN_LOG, row, pending=TOKEN_PENDING,
                                           apply=True)
    except (ValueError, OSError) as exc:  # 流水写失败不回滚已完成的提交
        print(f'token 流水写入失败（提交与备份已完成）：{exc}', file=sys.stderr)
        return None
    if result['state'] == 'queued':
        print(f'token 账本不可写（{TOKEN_LOG}），已排队 {result["pending"]} 行、不丢行；'
              '账本可写时自动补写，或脱离沙箱执行 '
              'python tools/token_log_append.py --flush-pending --apply',
              file=sys.stderr)
    missing = []
    if calls is None:
        missing.append('calls')
    if duration is None:
        missing.append('duration')
    if not model or model == 'unknown':
        missing.append('model')
    if input_tokens is None or output_tokens is None:
        missing.append('tokens')
    if not quiet:
        print(f'流水：{result["state"]}（{title}，缺失 {len(missing)} 项已标 unmeasured）')
    elif missing:
        print(f'token 流水：已落行，缺失 {len(missing)} 项标 unmeasured（{title}）',
              file=sys.stderr)
    return {'state': result['state'], 'missing': missing}


@dataclass(frozen=True)
class TokenGate:
    """token 记账门禁结果；``skipped`` 为真时 ``note`` 是逃生口留痕理由。"""

    skipped: bool
    note: str = ''


def _gate_topic(args: argparse.Namespace, message: str) -> str:
    """会话主题：优先 ``--topic``，缺省取提交信息首行（与 token 流水写入口径一致）。"""
    topic = (getattr(args, 'topic', '') or '').strip()
    if topic:
        return topic
    return (message.strip().splitlines() or [''])[0].strip()


def _gate_number(value: object) -> float | None:
    """把流水里的 calls / duration 转成数字；unmeasured / unknown / 空值一律返 None。"""
    text = str(value if value is not None else '').strip()
    if not text or text.lower() in {'unmeasured', 'unknown', 'none', 'null', '-'}:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _gate_read_rows(path: Path) -> list[dict[str, str]]:
    """读 token 流水账本；账本不可读直接拒绝（fail-closed），报错带路径。"""
    if not path.is_file():
        raise FinalizeError(f'token 流水账本不存在（{path}）：门禁 fail-closed，拒绝提交。')
    try:
        return token_log._read_existing(path)
    except (ValueError, OSError) as exc:
        raise FinalizeError(f'token 流水无法读取（{path}）：{exc}') from exc


def _gate_token_row(path_text: str) -> dict[str, str]:
    """读 ``--token-row`` 的 JSON 行（对象或单元素数组），键别名与写入口一致。"""
    path = Path(path_text)
    try:
        data = json.loads(path.read_text(encoding='utf-8-sig'))
    except (OSError, ValueError) as exc:
        raise FinalizeError(f'--token-row 无法读取（{path}）：{exc}') from exc
    if isinstance(data, list):
        data = data[0] if data else {}
    if not isinstance(data, dict):
        raise FinalizeError(f'--token-row 必须是 JSON 对象（{path}）')
    row: dict[str, str] = {}
    for key, value in data.items():
        field = token_log.KEY_ALIASES.get(str(key), str(key))
        if field in token_log.FIELDS:
            row[field] = '' if value is None else str(value).strip()
    return row


def _gate_template_row(topic: str, day: str, calls: float | None,
                       minutes: float | None, message: str) -> tuple[str, str]:
    """生成「应追加的 CSV 行」：表头 + 一行占位模板，缺值标 unmeasured/占位符。"""
    values = dict.fromkeys(token_log.FIELDS, token_log.UNMEASURED)
    values[token_log.COLUMNS['date']] = day
    values[token_log.COLUMNS['task_id']] = 'commit_<短哈希>'
    values[token_log.COLUMNS['topic']] = topic
    values[token_log.COLUMNS['task_class']] = token_log.infer_task_class(message)
    values[token_log.COLUMNS['source']] = 'manual'
    values[token_log.COLUMNS['calls']] = 'N' if calls is None else str(int(calls))
    values[token_log.COLUMNS['duration']] = (
        'M' if minutes is None else str(minutes))
    values[token_log.COLUMNS['overrun']] = '否'
    values[token_log.COLUMNS['attribution']] = '-'
    values[token_log.COLUMNS['project']] = '量化'
    values[token_log.COLUMNS['legacy_kind']] = ''
    values[token_log.COLUMNS['missing_reason']] = ''
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=token_log.FIELDS, lineterminator='\n')
    writer.writerow({field: values[field] for field in token_log.FIELDS})
    return ','.join(token_log.FIELDS), buffer.getvalue().strip()


def _gate_declared(args: argparse.Namespace, message: str,
                   ) -> tuple[str, str, float | None, float | None]:
    """解析本次声明的 (日期, 主题, 调用数, 耗时)：``--token-row`` 优先，其次命令行。"""
    day = date.today().isoformat()
    topic = _gate_topic(args, message)
    if not topic:
        raise FinalizeError('token 门禁：提交信息缺少可用作会话主题的标题行。')
    declared: dict[str, str] = {}
    token_row = (getattr(args, 'token_row', '') or '').strip()
    if token_row:
        declared = _gate_token_row(token_row)
        day = declared.get(token_log.COLUMNS['date'], '').strip() or day
        topic = declared.get(token_log.COLUMNS['topic'], '').strip() or topic
    calls: float | None = None
    if getattr(args, 'calls', None) is not None:
        calls = float(args.calls)
    elif declared:
        calls = _gate_number(declared.get(token_log.COLUMNS['calls']))
    minutes: float | None = None
    if getattr(args, 'minutes', None) is not None:
        minutes = float(args.minutes)
    elif declared:
        minutes = _gate_number(declared.get(token_log.COLUMNS['duration']))
    return day, topic, calls, minutes


def _gate_matching_rows(rows: list[dict[str, str]], day: str,
                        topic: str) -> list[dict[str, str]]:
    """当日且同会话主题的流水行。"""
    return [
        row for row in rows
        if row.get(token_log.COLUMNS['date'], '').strip() == day
        and row.get(token_log.COLUMNS['topic'], '').strip() == topic
    ]


def _gate_require_row(log_path: Path, day: str, topic: str, calls: float | None,
                      minutes: float | None, message: str) -> None:
    """校验一：当日必须有该会话主题的流水行，缺失即拒提交并给补录命令与行模板。"""
    if _gate_matching_rows(_gate_read_rows(log_path), day, topic):
        return
    header, sample = _gate_template_row(topic, day, calls, minutes, message)
    task_class = token_log.infer_task_class(message)
    duration = 'unmeasured' if minutes is None else str(minutes)
    calls_text = 'N' if calls is None else str(int(calls))
    raise FinalizeError(
        f'token 门禁：{log_path} 里没有 {day} 的会话主题「{topic}」流水行，已拒绝提交。'
        f'\n先补录：python tools/token_log_append.py --date {day} --topic "{topic}" '
        f'--task-class {task_class} --calls {calls_text} '
        f'--duration {duration} --apply'
        f'\n应追加的 CSV 行：\n{header}\n{sample}')


def _gate_check_calls(matches: list[dict[str, str]], day: str, topic: str,
                      calls: float | None) -> None:
    """校验二：声明调用数与流水行相对偏差 >20% 即拒提交并显示两个数字。"""
    if calls is None:
        return
    logged: float | None = None
    for row in reversed(matches):
        logged = _gate_number(row.get(token_log.COLUMNS['calls']))
        if logged is not None:
            break
    if logged is None:
        raise FinalizeError(
            f'token 门禁：{day}「{topic}」的流水行调用数为 unmeasured，'
            f'无法与声明的 {int(calls)} 核对；请先补实测值再提交。')
    baseline = max(abs(calls), 1.0)
    gap = abs(logged - calls) / baseline
    if gap > TOKEN_GATE_TOLERANCE:
        raise FinalizeError(
            f'token 门禁：流水调用数 {int(logged)} 与声明 {int(calls)} 相差 '
            f'{gap:.0%}，超过 {TOKEN_GATE_TOLERANCE:.0%}，已拒绝提交。')


def _gate_numbered_rows(rows: list[dict[str, str]], day: str,
                        topic: str) -> list[tuple[int, dict[str, str]]]:
    """当日且同会话主题的流水行，附带 CSV 行号（表头占第 1 行）。"""
    return [
        (index + 2, row) for index, row in enumerate(rows)
        if row.get(token_log.COLUMNS['date'], '').strip() == day
        and row.get(token_log.COLUMNS['topic'], '').strip() == topic
    ]


def _gate_check_required_fields(rows: list[dict[str, str]], day: str, topic: str,
                               log_path: Path) -> None:
    """校验四：当日同主题流水行的调用数与耗时必须有实测值，缺任一项即拒提交。

    多行时按既有聚合口径判定（自后向前取最近一个可解析数字）；某字段在所有行都是
    空 / ``unmeasured`` / ``unknown`` / 无法解析时报出字段名与待补行号。
    """
    numbered = _gate_numbered_rows(rows, day, topic)
    missing: list[str] = []
    for field, label in TOKEN_GATE_REQUIRED_FIELDS:
        if any(_gate_number(row.get(field)) is not None for _, row in numbered):
            continue
        missing.append(f'「{label}」({field})')
    if not missing:
        return
    lines = '、'.join(str(number) for number, _ in numbered)
    raise FinalizeError(
        f'token 门禁：{log_path} 里 {day} 的会话主题「{topic}」缺必需实测字段，'
        f'已拒绝提交。'
        f'\n缺：{"、".join(missing)}'
        f'\n待补行：第 {lines} 行（须填实测数字，不得留空 / unmeasured / unknown）'
        f'\n补录参考：python tools/token_log_append.py --date {day} --topic "{topic}" '
        '--calls <实测调用数> --duration <实测耗时> --apply'
        '（或直接改写上述行的对应列；逃生口仍是 --skip-token-gate + 理由 + 责任人）')


def _gate_check_progress(progress: Path, topic: str, calls: float | None) -> None:
    """校验三：声明调用数 >40 时，进度文件必须存在且含该会话主题。"""
    if calls is None or calls <= TOKEN_GATE_PROGRESS_CALLS:
        return
    if not progress.is_file():
        raise FinalizeError(
            f'token 门禁：声明调用数 {int(calls)} > {TOKEN_GATE_PROGRESS_CALLS}，'
            f'但进度文件 {progress} 不存在；请先在进度文件追加本会话主题「{topic}」'
            '的记录再提交。')
    text = progress.read_text(encoding='utf-8-sig', errors='ignore')
    if topic not in text:
        raise FinalizeError(
            f'token 门禁：声明调用数 {int(calls)} > {TOKEN_GATE_PROGRESS_CALLS}，'
            f'但 {progress} 未记录会话主题「{topic}」；请先追加一条进度行再提交。')


def check_token_gate(args: argparse.Namespace, message: str, *,
                     token_log_path: Path | None = None,
                     progress_path: Path | None = None) -> TokenGate:
    """提交前置 token 记账门禁；任一不过抛 :class:`FinalizeError` 并给出可操作提示。

    四项校验（默认全开）：

    1. 本次声明的会话主题在当日 token 流水里必须有一行，缺失即拒提交并打印
       应追加的 CSV 行模板与 ``tools/token_log_append.py`` 补录命令；
    2. 当日该主题流水行的「工具调用数」与「耗时」必须是实测数字（空 /
       ``unmeasured`` / ``unknown`` / 无法解析一律拒提交，报出缺项与待补行号）；
    3. 传了 ``--calls`` / ``--token-row`` 的调用数时，与流水行相差 >20% 拒提交并
       显示两个数字；
    4. 传了 >40 的调用数时，``work/progress.md`` 必须存在且含该会话主题。

    逃生口只认 ``--skip-token-gate`` + 理由（或环境变量 ``QUANT_SKIP_TOKEN_GATE``
    的值为理由），默认关闭；跳过时由调用方写留痕日志。
    """
    env_reason = (os.environ.get(TOKEN_GATE_SKIP_ENV) or '').strip()
    if getattr(args, 'skip_token_gate', False) or env_reason:
        note = ((getattr(args, 'skip_token_gate_reason', '') or '').strip()
                or env_reason)
        if not note:
            raise FinalizeError(
                '--skip-token-gate 必须同时给出 --skip-token-gate-reason'
                f'（或设置 {TOKEN_GATE_SKIP_ENV}=<理由>）：逃生口必须留痕。')
        return TokenGate(skipped=True, note=note)

    day, topic, calls, minutes = _gate_declared(args, message)
    log_path = token_log_path or TOKEN_GATE_LOG
    _gate_require_row(log_path, day, topic, calls, minutes, message)
    rows = _gate_read_rows(log_path)
    _gate_check_required_fields(rows, day, topic, log_path)
    matches = _gate_matching_rows(rows, day, topic)
    _gate_check_calls(matches, day, topic, calls)
    _gate_check_progress(progress_path or PROGRESS_FILE, topic, calls)
    return TokenGate(skipped=False, note='')


def _gate_owner(args: argparse.Namespace) -> str:
    """逃生口责任人：``--token-gate-owner`` 优先，其次 ``QUANT_TOKEN_GATE_OWNER``。

    占位值（``unassigned`` / ``unknown`` / ``none`` / ``-``）视为未填；空串即
    「没有责任人」，由调用方拒提交。
    """
    owner = ((getattr(args, 'token_gate_owner', '') or '').strip()
             or (os.environ.get(TOKEN_GATE_OWNER_ENV) or '').strip())
    return '' if owner.lower() in TOKEN_GATE_OWNER_PLACEHOLDERS else owner


def _require_gate_owner(args: argparse.Namespace) -> str:
    """逃生口责任人必填：缺失或占位值即拒提交（第 4 列为空的留痕无法销账）。"""
    owner = _gate_owner(args)
    if not owner:
        raise FinalizeError(
            '--skip-token-gate 必须同时给出责任人：加 --token-gate-owner '
            f'<责任人/会话号>（或设置 {TOKEN_GATE_OWNER_ENV}=<责任人>）。'
            '无责任人的留痕无法销账、次日只会升级成待派单，因此拒绝写入。')
    return owner


def _declared_model(args: argparse.Namespace) -> str:
    """模型名：``--model`` 优先，其次环境变量 ``QUANT_SESSION_MODEL``；空串即未声明。"""
    return ((getattr(args, 'model', '') or '').strip()
            or (os.environ.get(MODEL_ENV) or '').strip())


def _log_token_gate_skip(gate: TokenGate, topic: str, owner: str = '') -> None:
    """逃生口留痕：写一行到 ``work/logs/token_gate_skip.log``，写失败不阻断。

    第 4 列为责任人，CLI 入口已强校验为必填（见 :func:`_gate_owner`）；
    ``unassigned`` 兜底只留给直接调用本函数的历史/测试路径。写成 ``unassigned``
    或历史缺列的行由 ``token_cost_report.py --reminder`` 判为未销账，
    次日自动升级为待派单条目。
    """
    try:
        TOKEN_GATE_SKIP_LOG.parent.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now().isoformat(timespec='seconds')
        with TOKEN_GATE_SKIP_LOG.open('a', encoding='utf-8') as handle:
            handle.write(f'{stamp}\t{topic}\t{gate.note}\t'
                         f'{owner.strip() or "unassigned"}\n')
    except OSError as exc:
        print(f'token 门禁逃生口留痕写入失败：{exc}', file=sys.stderr)


def finalize_apply(
    args: argparse.Namespace,
    backup_root: Path,
    expected: list[str],
    message: str,
    changes: list[Change],
    chosen: list[Change],
) -> int:
    """``--apply`` 主链：提交 → 自证 → 备份逐文件同步 → 推送 → 对账 → 记账。

    ``--oneline`` 时只保留最后一行摘要（错误与冲突告警仍走 stderr）；
    ``--no-push`` 时备份仓只提交不推送。
    """
    quiet = bool(getattr(args, 'oneline', False))
    push = not bool(getattr(args, 'no_push', False))
    emit = (lambda *a, **k: None) if quiet else print
    check_selected_verdicts(chosen)
    warn_work_layout(chosen)
    head = commit_paths(
        expected, message, allow_unstaged=bool(getattr(args, 'allow_unstaged', False))
    )
    actual = verify_commit(head, expected)
    short = _git(['rev-parse', '--short', 'HEAD']).stdout.strip()
    emit(f'提交 {short}｜{len(actual)} 个文件')
    emit(f'自证：diff-tree {len(actual)} 项 == 预期 {len(expected)} 项（一致）')
    committed = {change.path for change in actual}
    sweep = [
        change
        for change in backup_dirty_changes(backup_root)
        if change.path not in committed
    ]
    merged = sorted([*actual, *sweep], key=lambda change: change.path)
    decisions = sync_backup(backup_root, merged)
    line, conflicts = describe_decisions(decisions)
    emit(line)
    for item in conflicts[:10]:
        print(f'  跳过 {item.path}：{item.reason}', file=sys.stderr)
    if len(conflicts) > 10:
        print(f'  另 {len(conflicts) - 10} 项冲突跳过，详见同步日志', file=sys.stderr)
    if sweep:
        paths = _format_paths([change.path for change in sweep])
        emit(f'备份仓追平历史漏带 {len(sweep)} 项：{paths}')
    written = backup_written_paths(backup_root, decisions, sweep)
    backup_short, push_state = commit_backup(backup_root, written, head, push=push)
    emit(f'备份仓 {backup_short}｜{push_state}')
    consistency = run_consistency_check(backup_root, full=getattr(args, 'full', False),
                                       require_clean_git=True,
                                       source_paths=[change.path for change in actual])
    log_path = write_sync_log(head, decisions, consistency)
    log_rel = log_path.relative_to(ROOT).as_posix()
    if isinstance(consistency, dict):
        emit(f'两仓对账：检查 {consistency.get("checked")} 个文件，'
             f'缺失 {consistency.get("missing_count")} / '
             f'落后 {consistency.get("behind_count")} / '
             f'只在备份侧 {consistency.get("extra_count")}；'
             f'镜像补齐 {consistency.get("copied")} / '
             f'补后仍不一致 {consistency.get("mirror_residual_count")}｜日志 {log_rel}')
        emit(f'对账增量：复用 {consistency.get("reused")} / 重算 {consistency.get("recomputed")}'
             f'（{consistency.get("cache_state")}）｜耗时 {consistency.get("elapsed_sec")}s')
        if consistency.get('blocking'):
            print('两仓对账不一致（镜像已尽力补齐，仍有 git 范围差异或补后不一致），'
                  f'详见 {log_rel}', file=sys.stderr)
        if consistency.get('git_clean') is False:
            # 「文件到位、提交没落」：内容比对看不出来，只在 git 侧可见，必须点名。
            print(f'备份仓 git 未收口：{consistency.get("git_summary")}｜详见 {log_rel}',
                  file=sys.stderr)
    else:
        print(f'两仓对账：{consistency}｜日志 {log_rel}', file=sys.stderr)
    emit(f'工作区未纳入：{len(changes) - len(chosen)} 项（保持原样）')
    ledger_ok = record_ledger(head, args, message, quiet=quiet)
    token_result = record_token_log(head, args, message, quiet=quiet)
    if not ledger_ok or token_result is None:
        if not ledger_ok:
            print('收口未完整：提交与备份已完成，但记账失败（见上）', file=sys.stderr)
        if token_result is None:
            print('收口未完整：提交与备份已完成，但 token 流水未落行（见上）',
                  file=sys.stderr)
        return 3
    if quiet:
        if isinstance(consistency, dict):
            check = (f'缺失{consistency.get("missing_count")}/'
                     f'落后{consistency.get("behind_count")}/'
                     f'多余{consistency.get("extra_count")}')
        else:
            check = '异常'
        suffix = f'｜冲突跳过{len(conflicts)}' if conflicts else ''
        if isinstance(consistency, dict) and consistency.get('git_clean') is False:
            suffix += (f'｜备份仓git脏{consistency.get("git_dirty_count")}'
                       f'/未推送{consistency.get("git_ahead")}')
            if consistency.get('git_head_gap_count'):
                suffix += f'/缺镜像{consistency.get("git_head_gap_count")}'
        print(f'收口 {short}｜备份 {backup_short}（{push_state}）｜对账 {check}'
              f'{suffix}｜流水 {token_result["state"]}')
    unclosed = isinstance(consistency, dict) and (
        consistency.get('blocking') or consistency.get('git_clean') is False
    )
    if unclosed:
        # 内容级三数全绿也可能「提交没落」：git 层未收口必须让收尾失败，不能只告警。
        print('收尾未完成：备份仓 git 层未收口（缺镜像 / 未推送 / 已提交未入库），'
              f'详见 {log_rel}', file=sys.stderr)
        return 4
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='提交收尾一条命令（默认 dry-run）')
    parser.add_argument(
        '--paths', action='append', required=True, help='显式提交路径，可重复；目录按前缀展开'
    )
    parser.add_argument('--message', required=True, help='中文提交信息（不得有空行/BOM）')
    parser.add_argument('--apply', action='store_true', help='真正提交并同步备份（缺省只打印计划）')
    parser.add_argument('--oneline', action='store_true',
                        help='成功后只打印一行摘要（提交号 / 备份提交号 / 对账结果）')
    parser.add_argument('--no-push', action='store_true',
                        help='只提交并同步备份仓，不推送（推送被拦截时留痕用，绝不 force push）')
    parser.add_argument('--allow-unstaged', action='store_true',
                        help='声明路径暂存后仍有改动时放行，只提交已暂存 hunk')
    parser.add_argument('--full', action='store_true',
                        help='收尾对账强制全量哈希（不读增量基线；换机或恢复备份仓后复核用）')

    parser.add_argument('--task-id', default='',
                        help='任务标识（会话 id / 任务名）；缺省取 QUANT_TASK_ID，再按当前会话继承派单行')
    parser.add_argument('--title', default='',
                        help='任务账本标题；缺省取 --task-id / QUANT_TASK_ID / 派单行，最后回落 commit_<短哈希>')
    parser.add_argument('--tool-calls', type=int,
                        help='本任务工具调用数；缺省取 QUANT_TOOL_CALLS，再取会话事件缓存，'
                             '都取不到写 unknown')
    parser.add_argument('--budget-calls', type=int,
                        help='本任务派单预算调用数；缺省取同标识派单行，取不到时账本标 unknown（未计量）')
    parser.add_argument('--duration-min', type=float,
                        help='本任务耗时（分钟）；缺省按账本里本会话/本任务最早时间戳自测，'
                             '取不到标 unmeasured')
    parser.add_argument('--task-class', default='',
                        help='token 流水 task_class（research/data/engineering/verification/'
                             'rules/docs/ops/query）；缺省按提交标题推断')
    parser.add_argument('--model', default='',
                        help='token 流水 model；缺省读会话缓存，取不到标 unmeasured')
    parser.add_argument('--session-usage-root', default='',
                        help='会话用量事件缓存根；缺省按 QUANT_SESSION_USAGE_ROOT、'
                             '原位置 hub 缓存、work/cache/session_usage 顺序探测')
    parser.add_argument('--input-tokens', type=int, help='输入 token 实测值；缺省标 unmeasured')
    parser.add_argument('--output-tokens', type=int, help='输出 token 实测值；缺省标 unmeasured')
    parser.add_argument('--total-tokens', type=int, help='总 token 实测值；缺省标 unmeasured')
    parser.add_argument('--topic', default='',
                        help='token 流水会话主题；缺省取提交信息首行')
    parser.add_argument('--calls', type=int,
                        help='本次声明的工具调用数；与当日流水行相差 >20%% 即拒提交')
    parser.add_argument('--minutes', type=float,
                        help='本次声明的耗时（分钟）；用于生成补录流水行模板')
    parser.add_argument('--token-row', default='',
                        help='token 流水行 JSON（含 date/topic/calls/duration）；给出时优先取其值')
    parser.add_argument('--skip-token-gate', action='store_true',
                        help='跳过 token 记账门禁（须同时给理由，留痕到 work/logs/token_gate_skip.log）')
    parser.add_argument('--skip-token-gate-reason', default='',
                        help='跳过 token 记账门禁的理由（逃生口留痕用）')
    parser.add_argument('--token-gate-owner', default='',
                        help='逃生口责任人（必填；缺省取 QUANT_TOKEN_GATE_OWNER，'
                             '两者都空即拒提交；写入留痕第 4 列）')
    args = parser.parse_args(argv)

    lock = None
    try:
        for flag, value in (
            ('--title', args.title),
            ('--topic', args.topic),
            ('--skip-token-gate-reason', args.skip_token_gate_reason),
        ):
            reject_path_like(value, flag, '请把该文本直接写进命令（若需长文本，先自行读文件再内联传入）。')
        selectors = normalize_selectors(args.paths)
        message = validate_message(args.message)
        changes = list_changes()
        chosen = select_changes(changes, selectors)
        chosen_paths = {change.path for change in chosen}
        expected = sorted(chosen_paths)
        if not expected:
            if head_message() == message:
                print(f'无改动：已在 HEAD（{message.splitlines()[0]}），跳过同步与推送（幂等）')
                return 0
            raise FinalizeError(
                '--paths 没有命中任何改动，未提交。'
                '提示：先跑 git status --short 核对路径拼写；被 .gitignore 忽略的文件不会进入清单，'
                '确认确实要提交时先 git add -f <path> 或调整忽略规则。'
            )
        if args.apply:
            model_title = resolve_ledger_title(args)
            if model_title:
                record_task_model(model_title, selectors)
        backup_root = resolve_backup_root()
        if not args.apply:
            print_plan(changes, chosen_paths)
            print(f'提交信息：通过校验（{len(message.split(chr(10)))} 行，无空行，无 BOM）')
            print(f'备份仓：{backup_root}')
        _ensure_no_foreign_staged(set(expected))
        if not args.apply:
            print('[dry-run] 未写入任何内容；确认无误后加 --apply 执行')
            return 0
        gate = check_token_gate(args, message)
        if gate.skipped:
            owner = _require_gate_owner(args)
            _log_token_gate_skip(gate, _gate_topic(args, message), owner)
            print(f'token 门禁：已跳过（{gate.note}）｜责任人 {owner}｜'
                  f'留痕 {TOKEN_GATE_SKIP_LOG}', file=sys.stderr)
        try:
            lock = acquire('finalize_commit')
        except BackupBusy as exc:
            raise FinalizeError(f'备份锁不可用：{exc}') from exc
        if lock is None:
            print('已有备份在进行（backup.lock），本次退出，避免并发写同一备份仓',
                  file=sys.stderr)
            return EXIT_LOCK_BUSY
        return finalize_apply(args, backup_root, expected, message, changes, chosen)
    except BackupRootError as exc:
        print(f'备份仓解析失败：{exc}', file=sys.stderr)
        return 2
    except FinalizeError as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return 1
    finally:
        if lock is not None:
            release(lock)


if __name__ == '__main__':
    sys.exit(main())
