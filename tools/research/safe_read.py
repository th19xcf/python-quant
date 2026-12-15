#!/usr/bin/env python3
"""研究入口取数守卫：FORBIDDEN 清单、safe_read() 与静态扫描。

- ``FORBIDDEN.txt``：一行一个禁止路径片段（大小写不敏感、子串匹配）；
- ``safe_read()``：研究入口读 parquet 的唯一入口，命中清单直接抛
  ``ForbiddenReadError``；确需读取标签/中间产物时用 ``allow=`` 显式声明；
- ``scan_source()`` / ``scan_repository()``：静态扫描 ``read_parquet`` /
  ``ParquetFile`` 调用参数中的路径字面量（含 f-string 字面量片段与模块级常量），
  命中即返回 ``(文件, 行号, 命中片段)``。

命令行（命中退出码 1）::

    python tools/research/safe_read.py --scan           # 全仓扫 + 冻结白名单只减不增
    python tools/research/safe_read.py --entrypoints    # 只扫回测入口（P1 验收机检）

口径说明：评估文档 §二「阶段 0 工程基线」已否决「全仓禁直接 read_parquet」
（实测直读 701 处 / 206 文件，改造成本不抵收益），替代方案为静态 lint +
白名单只减不增 + 研究入口 ``safe_read()`` 封装。因此实施计划 P1「回测入口
改为经 safe_read() 取数」按已定版口径验收为「回测入口直接读禁读路径 = 0」，
由 ``--entrypoints`` 机检，不改动数据层统一入口 ``read_parquet_frame``。
"""
from __future__ import annotations

import argparse
import ast
from pathlib import Path

import polars as pl

RESEARCH_ROOT = Path(__file__).resolve().parent
REPO_ROOT = RESEARCH_ROOT.parents[1]
FORBIDDEN_FILE = RESEARCH_ROOT / 'FORBIDDEN.txt'
SCAN_ROOTS = ('src', 'tools', 'scripts')
READ_FUNCS = frozenset({'read_parquet', 'read_ipc', 'read_feather', 'ParquetFile'})
SKIP_PARTS = frozenset({'__pycache__'})

#: 回测入口集合：实施计划 P1 验收「回测入口直接读黑名单路径的调用 = 0」的扫描范围。
#: 只列真正驱动回测/取数的入口，不含历史研究脚本（那些由 --scan 的冻结白名单管）。
BACKTEST_ENTRYPOINTS = (
    'tools/run_backtest_spec.py',
    'tools/execution_ladder.py',
    'tools/l6_robustness.py',
    'src/backtest/runner/compute.py',
    'src/backtest/runner/pipeline.py',
    'src/quant/strategy_lab/backtest.py',
)


class ForbiddenReadError(RuntimeError):
    """读取路径命中 FORBIDDEN 清单。"""


def load_forbidden(path: Path = FORBIDDEN_FILE) -> tuple[str, ...]:
    """读取禁读清单：跳过空行与 ``#`` 注释，返回小写片段。"""
    patterns = [
        text.lower()
        for text in (line.strip() for line in path.read_text(encoding='utf-8').splitlines())
        if text and not text.startswith('#')
    ]
    if not patterns:
        raise RuntimeError(f'FORBIDDEN 清单为空：{path}')
    return tuple(patterns)


FORBIDDEN_PATTERNS = load_forbidden()


def forbidden_hits(path, *, allow=(), patterns=None) -> list[str]:
    """返回路径中命中的禁读片段；``allow`` 中的片段视为显式放行。"""
    text = str(path).replace('\\', '/').lower()
    allowed = {item.lower() for item in allow}
    pool = FORBIDDEN_PATTERNS if patterns is None else tuple(patterns)
    return [pattern for pattern in pool if pattern not in allowed and pattern in text]


def safe_read(path, *, allow=(), columns=None, **kwargs) -> pl.DataFrame:
    """研究入口读 parquet：命中禁读清单直接抛异常，不做 warning 降级。"""
    hits = forbidden_hits(path, allow=allow)
    if hits:
        raise ForbiddenReadError(
            f'禁止读取 {path}：命中 FORBIDDEN {hits}。'
            '确需读取标签或中间产物时，改用 safe_read(..., allow=("label",)) 显式声明。'
        )
    return pl.read_parquet(path, columns=columns, **kwargs)


def _literal_text(node, resolve) -> str:
    """抽取表达式里的路径字面量；变量经 ``resolve`` 回溯模块级赋值。"""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return ''.join(_literal_text(value, resolve) for value in node.values)
    if isinstance(node, ast.FormattedValue):
        return _literal_text(node.value, resolve)
    if isinstance(node, ast.Name):
        return resolve(node.id)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
        return _literal_text(node.left, resolve) + '/' + _literal_text(node.right, resolve)
    if isinstance(node, ast.Call):
        return ''.join(
            [_literal_text(arg, resolve) for arg in node.args]
            + [_literal_text(kw.value, resolve) for kw in node.keywords]
        )
    return ''


def scan_source(source: str, rel_path: str, *, patterns=None) -> list[tuple[str, int, list[str]]]:
    """扫描单个源文件，返回 ``(rel_path, 行号, 命中片段)``；只看读调用，不误报写调用。"""
    tree = ast.parse(source)
    pending: dict[str, ast.AST] = {}
    for node in tree.body:
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
        ):
            pending[node.targets[0].id] = node.value
    resolved: dict[str, str] = {}
    resolving: set[str] = set()

    def resolve(name: str) -> str:
        if name in resolved:
            return resolved[name]
        node = pending.get(name)
        if node is None or name in resolving:
            return ''
        resolving.add(name)
        text = _literal_text(node, resolve)
        resolving.discard(name)
        resolved[name] = text
        return text

    violations = []
    for walk_node in ast.walk(tree):
        if not isinstance(walk_node, ast.Call):
            continue
        func = walk_node.func
        name = func.attr if isinstance(func, ast.Attribute) else getattr(func, 'id', '')
        if name not in READ_FUNCS:
            continue
        text = ''.join(
            [_literal_text(arg, resolve) for arg in walk_node.args]
            + [_literal_text(kw.value, resolve) for kw in walk_node.keywords]
        )
        hits = forbidden_hits(text, patterns=patterns)
        if hits:
            violations.append((rel_path, walk_node.lineno, hits))
    return violations


def scan_repository(roots=SCAN_ROOTS, *, patterns=None) -> list[tuple[str, int, list[str]]]:
    """扫描仓库内 ``src``/``tools``/``scripts``，返回全部命中。"""
    violations = []
    for root in roots:
        for py_file in sorted((REPO_ROOT / root).rglob('*.py')):
            if SKIP_PARTS & set(py_file.parts):
                continue
            rel_path = py_file.relative_to(REPO_ROOT).as_posix()
            violations.extend(
                scan_source(py_file.read_text(encoding='utf-8-sig'), rel_path, patterns=patterns)
            )
    return violations


def scan_entrypoints(paths=BACKTEST_ENTRYPOINTS) -> list[tuple[str, int, list[str]]]:
    """只扫回测入口的读调用，返回 ``(相对路径, 行号, 命中片段)``。

    这是实施计划 P1 验收「回测入口直接读黑名单路径的调用 = 0」的机检入口。
    不改动 ``read_parquet_frame`` 等数据层统一入口（评估文档 §二 已否决全仓改造）。
    """
    violations = []
    for rel in paths:
        path = REPO_ROOT / rel
        if not path.is_file():
            raise FileNotFoundError(f'回测入口不存在：{rel}')
        violations.extend(
            scan_source(path.read_text(encoding='utf-8-sig'), rel)
        )
    return violations


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='扫描 read_parquet 参数中的禁读路径字面量')
    parser.add_argument('--scan', action='store_true', help='扫描 src/tools/scripts')
    parser.add_argument('--entrypoints', action='store_true',
                        help='只扫回测入口（P1 验收机检）')
    args = parser.parse_args(argv)
    entry_only = args.entrypoints
    violations = scan_entrypoints() if entry_only else scan_repository()
    print(f'禁读清单 {len(FORBIDDEN_PATTERNS)} 条：{", ".join(FORBIDDEN_PATTERNS)}')
    if entry_only:
        print(f'回测入口 {len(BACKTEST_ENTRYPOINTS)} 个：{", ".join(BACKTEST_ENTRYPOINTS)}')
    if not violations:
        print('扫描结果：0 命中')
        return 0
    print(f'扫描结果：{len(violations)} 命中')
    for rel_path, line, hits in violations:
        print(f'  {rel_path}:{line}  {hits}')
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
