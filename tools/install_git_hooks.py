#!/usr/bin/env python3
"""安装 / 幂等更新仓库的 post-commit 记账钩子。

钩子文件只存在于 ``.git/hooks/post-commit``（不入库），内容由本脚本生成：
每次提交后调用 ``tools/task_ledger.py hook`` 向 ``logs/task_ledger.csv`` 追加一行
done。记账异常由钩子自身吞掉并写 ``logs/git_hook_ledger.log``，不阻断、不回滚提交。

幂等：重复执行只在本机解释器或脚本路径变化时重写；遇到非本工具安装的同名钩子
默认拒绝覆盖，加 ``--force`` 会先备份为 ``post-commit.bak.<时间戳>``。

用法::

    python tools/install_git_hooks.py                 # 安装 / 更新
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
MARKER = '# QUANT_TASK_LEDGER_HOOK'
HOOK_NAME = 'post-commit'


class HookInstallError(RuntimeError):
    """钩子安装的可预期失败（非 git 仓库、他方钩子未加 --force 等）。"""


def render_hook(
    python_exe: str | Path | None = None,
    ledger_script: str | Path | None = None,
) -> str:
    """生成 post-commit 钩子正文（LF 换行，末尾 ``exit 0`` 保证不阻断提交）。"""
    python = Path(python_exe or sys.executable).as_posix()
    ledger = Path(ledger_script or LEDGER_SCRIPT).as_posix()
    return (
        '#!/bin/sh\n'
        f'{MARKER} v1 —— 由 tools/install_git_hooks.py 生成，请勿手改\n'
        'root=$(git rev-parse --show-toplevel 2>/dev/null) || exit 0\n'
        'mkdir -p "$root/logs" 2>/dev/null\n'
        f'"{python}" "{ledger}" --ledger "$root/logs/task_ledger.csv" '
        'hook --repo "$root" >>"$root/logs/git_hook_ledger.log" 2>&1\n'
        'exit 0\n'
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


def install(
    repo: str | Path = ROOT,
    *,
    dry_run: bool = False,
    force: bool = False,
) -> tuple[str, Path]:
    """安装或幂等更新钩子；返回 (状态, 钩子路径)。

    状态：``dry-run`` / ``installed`` / ``updated`` / ``unchanged``。
    """
    repo_path = Path(repo).resolve()
    target = hooks_dir(repo_path) / HOOK_NAME
    content = render_hook()
    if dry_run:
        return 'dry-run', target
    target.parent.mkdir(parents=True, exist_ok=True)
    existed = target.is_file()
    if existed:
        existing = target.read_text(encoding='utf-8', errors='ignore')
        if existing == content:
            _chmod(target)
            return 'unchanged', target
        if MARKER not in existing and not force:
            raise HookInstallError(
                f'已存在非本工具安装的 {target}；确认覆盖请加 --force（会先备份 .bak）')
        if MARKER not in existing:
            backup = target.with_name(
                f'{HOOK_NAME}.bak.{datetime.now():%Y%m%d%H%M%S}')
            shutil.copy2(target, backup)
    with target.open('w', encoding='utf-8', newline='\n') as handle:
        handle.write(content)
    _chmod(target)
    return ('updated' if existed else 'installed'), target


def _chmod(target: Path) -> None:
    """POSIX 下补可执行位；Windows 无此概念，失败不阻断。"""
    try:
        target.chmod(0o755)
    except OSError:
        pass


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description='安装 / 幂等更新 post-commit 记账钩子（钩子文件不入库）')
    parser.add_argument('--repo', default=str(ROOT), help=f'仓库根，缺省 {ROOT}')
    parser.add_argument('--dry-run', action='store_true', help='只打印将写入的钩子内容')
    parser.add_argument('--force', action='store_true',
                        help='覆盖非本工具安装的 post-commit（先备份 .bak）')
    args = parser.parse_args(argv)

    try:
        state, target = install(args.repo, dry_run=args.dry_run, force=args.force)
    except HookInstallError as exc:
        print(f'安装失败：{exc}', file=sys.stderr)
        return 2
    if args.dry_run:
        print(f'钩子路径：{target}')
        print(render_hook())
        print('[dry-run] 未写入；去掉 --dry-run 安装')
        return 0
    print(f'{state}：{target}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
