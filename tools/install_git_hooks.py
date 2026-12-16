#!/usr/bin/env python3
"""安装 / 幂等更新仓库的 pre-commit 收尾守卫与 post-commit 记账钩子。

钩子文件存在于 ``git rev-parse --git-path hooks`` 指向的目录（默认 ``.git/hooks``，
尊重 ``core.hooksPath``），内容由本脚本生成，**不入库**：

- ``pre-commit``：转发到入库的 ``scripts/git-hooks/finalize_guard.sh``。
  未走 ``tools/finalize_commit.py`` 的提交默认阻断并给出可操作提示；
  ``finalize_commit`` 用 ``QUANT_FINALIZE_COMMIT=1`` 放行，人工确需直接提交用
  ``QUANT_ALLOW_DIRECT_COMMIT=1``（会写 ``logs/git_hook_ledger.log`` 留痕）。
- ``post-commit``：非 finalize 提交调用 ``tools/task_ledger.py hook`` 追加任务账本
  done 行，再调用 ``tools/token_log_append.py --from-commit`` 补一行 token 流水
  （calls/耗时/tokens 标 unmeasured），保证 ``--no-verify`` 直接提交也不会漏行。
  ``QUANT_FINALIZE_COMMIT=1`` 时两项都跳过：finalize 进程会在提交后立即用实测值
  写账本与流水，避免钩子先写一行 ``unknown`` 导致去重后实测值进不来。
  任何异常只写 ``logs/git_hook_ledger.log``，不阻断、不回滚提交。

幂等：重复执行只在解释器或脚本路径变化时重写；遇到非本工具安装的同名钩子
默认拒绝覆盖，加 ``--force`` 会先备份为 ``<hook>.bak.<时间戳>``。

**不随 clone 生效**：钩子体在 ``.git/hooks`` 或本机 ``core.hooksPath`` 配置里，
换机器 / 新 clone 后需执行一次 ``python tools/install_git_hooks.py``。

用法::

    python tools/install_git_hooks.py                 # 安装 / 更新两个钩子
    python tools/install_git_hooks.py --dry-run       # 只看将写入的内容
    python tools/install_git_hooks.py --force         # 覆盖他方钩子（先备份）
    python tools/install_git_hooks.py --repo <仓库根>
"""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LEDGER_SCRIPT = Path(__file__).resolve().with_name('task_ledger.py')
TOKEN_SCRIPT = Path(__file__).resolve().with_name('token_log_append.py')
#: token 流水唯一账本（与 finalize_commit / token_cost_report 同源）：钩子兜底写账本，
#: 本仓 logs/token_log.csv 只保留为历史草稿，不再被任何生产路径写入。
TOKEN_LEDGER = Path('g:/data/资产中心/work/token_log.csv')
MARKER = '# QUANT_TASK_LEDGER_HOOK'
HOOK_NAME = 'post-commit'
PRE_COMMIT_MARKER = '# QUANT_FINALIZE_GUARD_HOOK'
PRE_COMMIT_NAME = 'pre-commit'
GUARD_REL = 'scripts/git-hooks/finalize_guard.sh'


class HookInstallError(RuntimeError):
    """钩子安装的可预期失败（非 git 仓库、他方钩子未加 --force 等）。"""


def render_hook(
    python_exe: str | Path | None = None,
    ledger_script: str | Path | None = None,
    token_script: str | Path | None = None,
    token_ledger: str | Path | None = None,
) -> str:
    """生成 post-commit 钩子正文（LF 换行，末尾 ``exit 0`` 保证不阻断提交）。

    任务账本每次提交都写；token 流水只在非 finalize 提交时兜底写一行
    ``unmeasured``，防止 ``--no-verify`` 等直接提交在流水里留下空洞。
    ``QUANT_FINALIZE_COMMIT=1`` 时账本与流水都跳过，交给 finalize 进程用实测值
    写第一行（钩子先写会让 finalize 的去重逻辑失效）。
    """
    python = Path(python_exe or sys.executable).as_posix()
    ledger = Path(ledger_script or LEDGER_SCRIPT).as_posix()
    token = Path(token_script or TOKEN_SCRIPT).as_posix()
    token_log = Path(token_ledger or TOKEN_LEDGER).as_posix()
    return (
        '#!/bin/sh\n'
        f'{MARKER} v1 —— 由 tools/install_git_hooks.py 生成，请勿手改\n'
        'root=$(git rev-parse --show-toplevel 2>/dev/null) || exit 0\n'
        'mkdir -p "$root/logs" 2>/dev/null\n'
        'if [ "${QUANT_FINALIZE_COMMIT:-0}" != "1" ]; then\n'
        f'    "{python}" "{ledger}" --ledger "$root/logs/task_ledger.csv" '
        'hook --repo "$root" >>"$root/logs/git_hook_ledger.log" 2>&1\n'
        f'    "{python}" "{token}" --file "{token_log}" '
        '--from-commit HEAD --repo "$root" --apply '
        '>>"$root/logs/git_hook_ledger.log" 2>&1\n'
        'fi\n'
        'exit 0\n'
    )


def render_pre_commit_hook() -> str:
    """生成 pre-commit 守卫正文：转发到入库的 ``scripts/git-hooks/finalize_guard.sh``。

    守卫逻辑只放在入库脚本里，避免生成文件与入库文件两套口径；生成体只做定位与
    fail-closed（入库守卫缺失即阻断），不启动 Python。
    """
    return (
        '#!/bin/sh\n'
        f'{PRE_COMMIT_MARKER} v1 —— 由 tools/install_git_hooks.py 生成，请勿手改\n'
        'root=$(git rev-parse --show-toplevel 2>/dev/null) || exit 0\n'
        f'guard="$root/{GUARD_REL}"\n'
        'if [ ! -f "$guard" ]; then\n'
        '    echo "[finalize-guard] 找不到入库守卫 $guard，已阻断提交。" >&2\n'
        '    exit 1\n'
        'fi\n'
        'exec sh "$guard"\n'
    )


def hooks_dir(repo: Path) -> Path:
    """返回仓库的实际 hooks 目录（尊重 ``core.hooksPath``）。"""
    proc = subprocess.run(
        ['git', '-C', str(repo), 'rev-parse', '--git-path', 'hooks'],
        capture_output=True,
        text=True,
        encoding='utf-8',
        errors='replace',
        check=False,
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        raise HookInstallError(f'不是 git 仓库或 git 不可用：{repo}（{detail}）')
    raw = proc.stdout.strip()
    path = Path(raw)
    return path if path.is_absolute() else repo / path


def _install_one(
    repo_path: Path,
    name: str,
    content: str,
    marker: str,
    *,
    dry_run: bool,
    force: bool,
    in_tree: Path | None = None,
) -> tuple[str, Path]:
    """安装单个钩子；返回 (状态, 钩子路径)。

    状态：``dry-run`` / ``installed`` / ``updated`` / ``unchanged`` / ``in-tree``。
    ``in_tree`` 非空且目标恰为该入库文件时，认为已由仓库自身管理，不覆盖。
    """
    target = hooks_dir(repo_path) / name
    if dry_run:
        return 'dry-run', target
    if in_tree is not None and target.resolve() == in_tree.resolve():
        if not in_tree.is_file():
            raise HookInstallError(f'core.hooksPath 指向入库钩子，但文件不存在：{in_tree}')
        return 'in-tree', target
    target.parent.mkdir(parents=True, exist_ok=True)
    existed = target.is_file()
    if existed:
        existing = target.read_text(encoding='utf-8', errors='ignore')
        if existing == content:
            _chmod(target)
            return 'unchanged', target
        if marker not in existing and not force:
            raise HookInstallError(
                f'已存在非本工具安装的 {target}；确认覆盖请加 --force（会先备份 .bak）')
        if marker not in existing:
            backup = target.with_name(
                f'{name}.bak.{datetime.now():%Y%m%d%H%M%S}')
            shutil.copy2(target, backup)
    with target.open('w', encoding='utf-8', newline='\n') as handle:
        handle.write(content)
    _chmod(target)
    return ('updated' if existed else 'installed'), target


def install(
    repo: str | Path = ROOT,
    *,
    dry_run: bool = False,
    force: bool = False,
    token_ledger: str | Path | None = None,
) -> tuple[str, Path]:
    """安装或幂等更新 post-commit 记账钩子；返回 (状态, 钩子路径)。"""
    repo_path = Path(repo).resolve()
    return _install_one(
        repo_path, HOOK_NAME, render_hook(token_ledger=token_ledger), MARKER,
        dry_run=dry_run, force=force,
    )


def install_pre_commit(
    repo: str | Path = ROOT,
    *,
    dry_run: bool = False,
    force: bool = False,
) -> tuple[str, Path]:
    """安装或幂等更新 pre-commit 收尾守卫；返回 (状态, 钩子路径)。"""
    repo_path = Path(repo).resolve()
    return _install_one(
        repo_path, PRE_COMMIT_NAME, render_pre_commit_hook(), PRE_COMMIT_MARKER,
        dry_run=dry_run, force=force,
        in_tree=repo_path / 'scripts' / 'git-hooks' / PRE_COMMIT_NAME,
    )


def install_all(
    repo: str | Path = ROOT,
    *,
    dry_run: bool = False,
    force: bool = False,
) -> list[tuple[str, str, Path]]:
    """安装两个钩子；返回 [(钩子名, 状态, 路径)]。"""
    results: list[tuple[str, str, Path]] = []
    for name, func in ((PRE_COMMIT_NAME, install_pre_commit), (HOOK_NAME, install)):
        state, target = func(repo, dry_run=dry_run, force=force)
        results.append((name, state, target))
    return results


def _chmod(target: Path) -> None:
    """POSIX 下补可执行位；Windows 无此概念，失败不阻断。"""
    try:
        target.chmod(0o755)
    except OSError:
        pass


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description='安装 / 幂等更新 pre-commit 收尾守卫与 post-commit 记账钩子'
                    '（钩子文件不入库，换 clone 需重跑一次）')
    parser.add_argument('--repo', default=str(ROOT), help=f'仓库根，缺省 {ROOT}')
    parser.add_argument('--dry-run', action='store_true', help='只打印将写入的钩子内容')
    parser.add_argument('--force', action='store_true',
                        help='覆盖非本工具安装的同名钩子（先备份 .bak）')
    args = parser.parse_args(argv)

    try:
        results = install_all(args.repo, dry_run=args.dry_run, force=args.force)
    except HookInstallError as exc:
        print(f'安装失败：{exc}', file=sys.stderr)
        return 2
    if args.dry_run:
        for name, _, target in results:
            print(f'钩子路径：{target}')
            print(render_pre_commit_hook() if name == PRE_COMMIT_NAME else render_hook())
        print('[dry-run] 未写入；去掉 --dry-run 安装')
        return 0
    for name, state, target in results:
        print(f'{name} {state}：{target}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
