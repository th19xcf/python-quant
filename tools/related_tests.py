#!/usr/bin/env python3
"""按改动文件挑选相关测试并执行，缩短日常迭代等待。

日常迭代用本工具跑「本次改动直接相关」的测试；提交前仍须跑全量
（或 CI 定向套件），本工具不替代提交前把关。

映射规则（按优先级，命中即停）：
1. ``tests/`` 下改动：测试文件本身；``conftest.py`` / fixtures 视为全量；
2. ``src/<pkg>/<mod>.py``：测试里 ``from/import src.<pkg>.<mod>`` 的精确命中；
3. 上溯父包：``from/import src.<pkg>[.<sub>]`` 前缀命中；
4. 文件名兜底：``test_<mod>.py`` / ``test_<mod>_*.py`` / ``test_*_<mod>.py``；
5. ``tools/<name>.py``：测试正文提到 ``tools/<name>.py`` 或 ``tools.<name>``；
6. 代码类改动一个测试都映射不到 → 保守兜底跑整个 ``tests/`` 并打印原因；
7. 根配置（``pyproject.toml`` / ``conftest.py`` / ``config/**`` / ``.github/**``）
   触发全量；纯文档、数据、报告等非代码路径不触发测试。

默认从 ``git diff <base>``（含暂存/未暂存）与 ``git ls-files --others``
（未跟踪）取改动；也可直接传文件列表，便于收尾脚本调用。

用法::

    python tools/related_tests.py                      # 自动取 git 改动的相关测试
    python tools/related_tests.py --dry-run            # 只打印映射与命令
    python tools/related_tests.py --base HEAD~1        # 指定对比基线
    python tools/related_tests.py src/advice/factor_panel.py
    python tools/related_tests.py -- -m slow           # ``--`` 之后原样传给 pytest
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
import time
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[1]
TESTS_DIR = 'tests'

#: 非代码路径前缀：改这些不触发测试（docs 内容、数据、报告、运行产物、规则）。
NON_CODE_PREFIXES = (
    'docs/', 'data/', 'reports/', 'logs/', 'work/', 'artifacts/', 'backups/',
    'research/', '.trae/', '.git/',
)
#: 根配置类路径前缀：改这些触发全量测试。
CONFIG_PREFIXES = ('config/', '.github/', 'scripts/')
CONFIG_FILES = {
    'pyproject.toml', 'pytest.ini', 'setup.cfg', 'tox.ini', 'conftest.py',
    'poetry.lock', 'requirements.txt',
}
#: 参与测试映射的代码目录（根下前缀）。
CODE_PREFIXES = ('src/', 'tools/', TESTS_DIR + '/')

_IMPORT_RE = re.compile(r'^\s*(?:from|import)\s+([A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*)', re.M)


def _git(root: Path, *args: str) -> str:
    result = subprocess.run(
        ['git', '-C', str(root), *args],
        capture_output=True, text=True, encoding='utf-8', errors='replace',
    )
    if result.returncode != 0:
        raise RuntimeError(f'git {" ".join(args)} 失败：{result.stderr.strip()[-500:]}')
    return result.stdout


def changed_files(root: Path, base: str = 'HEAD') -> list[str]:
    """返回相对仓库根的改动文件（tracked diff + 未跟踪），去重排序。"""
    tracked = [p for p in _git(root, 'diff', '--name-only', '-z', base).split('\0') if p]
    untracked = [p for p in _git(root, 'ls-files', '--others', '--exclude-standard', '-z').split('\0') if p]
    return sorted(set(tracked) | set(untracked))


def _module_names(rel: str) -> list[str]:
    """``src/a/b.py`` → ``['src.a.b', 'src.a']``；``tools/x.py`` → ``['tools.x']``。"""
    parts = list(PurePosixPath(rel).with_suffix('').parts)
    if parts and parts[-1] == '__init__':
        parts = parts[:-1]
    if not parts:
        return []
    names: list[str] = []
    current = parts[:]
    while current:
        names.append('.'.join(current))
        if len(current) <= 2:
            break
        current = current[:-1]
    return names


def _test_imports(tests_root: Path) -> dict[Path, set[str]]:
    """读取 tests/ 下全部 ``test_*.py``，抽取其 import 的顶层模块名集合。"""
    index: dict[Path, set[str]] = {}
    for path in sorted(tests_root.glob('test_*.py')):
        try:
            text = path.read_text(encoding='utf-8', errors='ignore')
        except OSError:
            continue
        index[path] = set(_IMPORT_RE.findall(text))
    return index


def _name_match(path: Path, stem: str) -> bool:
    name = path.name
    return name in (f'test_{stem}.py',) or name.startswith(f'test_{stem}_') \
        or name.endswith(f'_{stem}.py')


def _match_module(
    rel: str,
    imports: dict[Path, set[str]],
    texts: dict[Path, str],
) -> list[Path]:
    """把一个代码文件映射到测试文件；返回空列表表示需要保守兜底。"""
    names = _module_names(rel)
    if not names:
        return []
    # 2. 精确 import 命中（含测试直接 import 该模块）。
    exact = {p for p, imps in imports.items() if names[0] in imps}
    if exact:
        return sorted(exact)
    # 3. 父包前缀命中（from src.<pkg> import ... / import src.<pkg>）。
    for name in names[1:]:
        prefix = {p for p, imps in imports.items()
                  if any(imp == name or imp.startswith(name + '.') for imp in imps)}
        if prefix:
            return sorted(prefix)
    # 5. tools 脚本：测试正文按路径或模块名提到它。
    stem = PurePosixPath(rel).stem
    mentioned = {p for p, text in texts.items()
                 if rel in text or f'tools.{stem}' in text}
    if mentioned:
        return sorted(mentioned)
    # 4. 文件名兜底。
    by_name = [p for p in imports if _name_match(p, stem)]
    return sorted(by_name)


def select_tests(root: Path, changed: list[str]) -> tuple[list[str], list[str]]:
    """返回 ``(pytest 目标列表, 说明行)``；目标为相对仓库根路径或 ``tests``。"""
    tests_root = root / TESTS_DIR
    imports = _test_imports(tests_root)
    texts = {p: p.read_text(encoding='utf-8', errors='ignore')
             for p in imports}
    selected: set[str] = set()
    notes: list[str] = []
    fallback: list[str] = []

    for rel in changed:
        if rel in CONFIG_FILES or rel.startswith(CONFIG_PREFIXES):
            fallback.append(rel)
            continue
        if rel.startswith(NON_CODE_PREFIXES):
            continue
        if not rel.startswith(CODE_PREFIXES):
            # 未识别的根文件（如 .md / .csv）按非代码处理，不触发测试。
            if PurePosixPath(rel).suffix in {'.py', '.toml', '.ini', '.cfg', '.yml', '.yaml'}:
                fallback.append(rel)
            continue
        if rel.startswith(TESTS_DIR + '/'):
            path = root / rel
            if path.is_file() and path.name.startswith('test_') and path.suffix == '.py':
                selected.add(PurePosixPath(rel).as_posix())
            else:
                # conftest / fixtures / 测试辅助代码：影响面不清，跑全量。
                fallback.append(rel)
            continue
        matched = _match_module(rel, imports, texts)
        if matched:
            selected.update(p.relative_to(root).as_posix() for p in matched)
        else:
            fallback.append(rel)

    if fallback:
        notes.append(
            '以下改动无法安全收窄，保守兜底跑整个 tests/：' + '、'.join(sorted(set(fallback)))
        )
        return [TESTS_DIR], notes
    if not selected:
        return [], notes
    return sorted(selected), notes


def build_command(targets: list[str], extra: list[str]) -> list[str]:
    return [sys.executable, '-m', 'pytest', *targets, *extra]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description='按 git 改动（含未跟踪）挑选相关测试并执行；提交前仍跑全量或 CI 定向套件。')
    parser.add_argument('files', nargs='*', help='显式指定改动文件（缺省从 git diff + 未跟踪取）')
    parser.add_argument('--base', default='HEAD', help='git diff 对比基线，缺省 HEAD')
    parser.add_argument('--root', default=str(ROOT), help=f'仓库根，缺省 {ROOT}')
    parser.add_argument('--dry-run', action='store_true', help='只打印映射与命令，不执行 pytest')
    raw = list(sys.argv[1:] if argv is None else argv)
    if '--' in raw:
        split = raw.index('--')
        raw, extra = raw[:split], raw[split + 1:]
    else:
        extra = []
    args = parser.parse_args(raw)
    root = Path(args.root).resolve()
    started = time.perf_counter()
    try:
        changed = list(args.files) if args.files else changed_files(root, args.base)
    except (RuntimeError, OSError) as exc:
        print(f'[related_tests] {exc}', file=sys.stderr)
        return 2

    targets, notes = select_tests(root, changed)
    print(f'[related_tests] 改动文件 {len(changed)} 个')
    for note in notes:
        print(f'[related_tests] {note}')
    if not targets:
        print('[related_tests] 无代码类改动，跳过测试')
        return 0
    command = build_command(targets, extra)
    print(f'[related_tests] 目标 {len(targets)} 个：' + ' '.join(targets))
    print('[related_tests] 命令：' + ' '.join(command))
    if args.dry_run:
        return 0
    code = subprocess.run(command, cwd=str(root), check=False).returncode
    print(f'[related_tests] 用时 {time.perf_counter() - started:.1f}s，退出码 {code}')
    return code


if __name__ == '__main__':
    sys.exit(main())
