#!/usr/bin/env python3

"""
mypy 注解棘轮：未注解函数数量只允许下降，不允许增长。

P1-8：pyproject 已对 src.backtest / src.risk / src.api 强制
disallow_untyped_defs（这两处必须恒为 0），其余模块无法一次性补齐，
用「总数不超过基线」的棘轮防止债务反弹。

统计口径（与 mypy 的 untyped def 对齐）：
- 函数参数（含 *args / **kwargs）均无注解，且没有返回值注解，
  即一个注解都没有的函数；
- 只注解了部分参数或只注解返回值（mypy 判为 incomplete def）不计入，
  这类由 disallow_incomplete_defs 在核心目录单独把关。

新增带注解的函数不会触发失败；把已注解函数改回无注解、或新增无注解函数
会直接失败，此时应补充注解而不是抬高基线。
"""

import ast
import json
from pathlib import Path

SRC_ROOT = Path(__file__).resolve().parents[1] / 'src'

#: 棘轮基线：只允许下降。收口后请同步下调该值。
#: 本轮为 data/services 与 utils 两个目录补齐注解（含删除 macro/news 死代码）
#: 后的实测值（903 -> 845 -> 766 -> 708）。
#: 2026-11-23：为 177 个无参、无返回值的 self/cls 方法补 ``-> None`` 后 750 → 572，按棘轮同步下调
UNTYPED_BASELINE = 572

#: 已由 pyproject 强制注解的目录（一级或子目录相对路径），必须恒为 0
STRICT_DIRS = ('backtest', 'risk', 'api', 'data/services', 'utils')


def _function_is_untyped(node: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    """函数是否完全没有注解（参数与返回值都没有）。"""
    if node.returns is not None:
        return False

    args = node.args
    all_args = [*args.posonlyargs, *args.args, *args.kwonlyargs]
    all_args += [a for a in (args.vararg, args.kwarg) if a is not None]
    return all(arg.annotation is None for arg in all_args)


def _count_untyped(tree: ast.AST) -> int:
    return sum(
        1
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and _function_is_untyped(node)
    )


def _untyped_counts(root: Path) -> dict[str, int]:
    """按一级子目录统计未注解函数数量。"""
    counts: dict[str, int] = {}
    for path in root.rglob('*.py'):
        tree = ast.parse(path.read_text(encoding='utf-8'))
        count = _count_untyped(tree)
        if not count:
            continue
        bucket = path.relative_to(root).parts[0]
        counts[bucket] = counts.get(bucket, 0) + count
    return counts


def test_untyped_function_count_does_not_grow():
    counts = _untyped_counts(SRC_ROOT)
    total = sum(counts.values())

    assert total <= UNTYPED_BASELINE, (
        f'src 下未注解函数数从基线 {UNTYPED_BASELINE} 增长到 {total}，'
        f'请为新增函数补注解，而不是抬高基线。按目录：{counts}'
    )


def _count_in_directory(relative_dir: str) -> int:
    """统计某个相对目录（可多级）下未注解函数数。"""
    return sum(
        _count_untyped(ast.parse(path.read_text(encoding='utf-8')))
        for path in (SRC_ROOT / relative_dir).rglob('*.py')
    )


def test_strict_directories_have_no_untyped_functions():
    """pyproject 强制注解的目录里不允许出现完全无注解的函数。"""
    for directory in STRICT_DIRS:
        count = _count_in_directory(directory)
        assert count == 0, (
            f'src/{directory} 仍有 {count} 个无注解函数，'
            f'与 pyproject 的 disallow_untyped_defs 门禁不一致'
        )


def test_mypy_baseline_matches_measured_and_blocks_growth():
    """实测 mypy 错误数必须与基线记录一致，且基线不得被悄悄放大。

    不硬编码具体错误数（当前为 90）：基线升降后本测试自动跟随，只需同步基线文件。
    """
    from tools.mypy_ratchet import _check, _run_mypy, _snapshot

    baseline = json.loads(
        (Path(__file__).resolve().parents[1] / 'config' / 'mypy_baseline.json')
        .read_text(encoding='utf-8')
    )

    errors, stderr, exit_code = _run_mypy()
    assert exit_code in (0, 1), (
        f'mypy 执行失败（exit={exit_code}）：{stderr.strip()[-2000:]}'
    )
    snapshot = _snapshot(errors)

    # 1) 实测错误数 == 基线记录数；基线升降时改基线文件即可，无需改本测试。
    assert snapshot['total_errors'] == baseline['total_errors'], (
        f"实测 mypy 错误 {snapshot['total_errors']} 条与基线记录 "
        f"{baseline['total_errors']} 条不一致：错误减少请执行 "
        '`python tools/mypy_ratchet.py --write-baseline` 下调基线，增加则先修复。'
    )
    assert _check(snapshot, baseline) == []

    # 2) 防基线被悄悄放大：基线总数低于实测或出现基线外文件时，棘轮必须失败。
    inflated = {
        'total_errors': snapshot['total_errors'] + 1,
        'by_file': {**baseline['by_file'], 'src/__ratchet_probe__.py': 1},
    }
    assert _check(inflated, baseline), '基线被放大后棘轮仍放行'

    # 3) 临时条必须登记在基线内：temporary_* 段缺 deadline / files，
    #    或登记了基线中不存在的文件，都视为未登记临时条。
    temporary_sections = {
        key: section for key, section in baseline.items()
        if key.startswith('temporary_') and isinstance(section, dict)
    }
    for key, section in temporary_sections.items():
        assert section.get('deadline'), f'{key} 缺少 deadline，临时条未登记'
        assert section.get('files'), f'{key} 缺少 files，临时条未登记'
        unregistered = set(section['files']) - set(baseline['by_file'])
        assert not unregistered, (
            f'{key} 登记了基线中不存在的文件：{", ".join(sorted(unregistered))}'
        )
