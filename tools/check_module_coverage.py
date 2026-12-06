# [LEGACY] P2-1 冻结：不再新增通用功能；2026-12-06 按工程门禁 A1 增加
# ``--blocks`` 分档模式（复用同一套聚合逻辑，不另起脚本），其余保持冻结。
# 正式入口：tools/dataset_health_check.py（本脚本仍由正式入口内部调用，禁止删除）
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""模块级覆盖率门槛（V-13 落地工具 + CI 分档门槛）。

背景：全局 ``[tool.coverage.report] fail_under`` 只约束整套 src 的合计百分比，
关键链路可以被「其它目录覆盖率高」稀释。本工具按模块（目录前缀 / 单文件）汇总
``coverage json`` 的分子分母，并对照 ``[tool.coverage-gates]`` 里登记的
门槛逐个判定，任一不达标即退出 1。

两种模式：
- 默认（V-13，全量口径）：读取 ``[tool.coverage-gates] modules``，按行口径
  判定 ``src/backtest`` 73 / ``src/backtest/engine`` 89 / ``src/risk`` 85 /
  ``src/data/quality`` 76 / ``src/data/local_store`` 85；
- ``--blocks``（2026-12-06 工程门禁 A1）：读取 ``[tool.coverage-gates.overall]``
  与 ``[tool.coverage-gates.blocks.*]``，按「语句 + 分支」口径判定 CI 定向子集的
  整体下限 73 与四块分档下限。条目以 ``.py`` 结尾按单文件精确匹配，否则按目录前缀。

数值按实测值登记、只允许上调。

用法::

    # CI 分档（定向子集，--cov 含四块与 data 关键文件所在目录）
    python -m pytest <定向用例> --cov=... --cov-branch \
        --cov-report=json:coverage.json --cov-fail-under=0
    python tools/check_module_coverage.py --blocks --coverage-json coverage.json

    # 全量模块门槛（本地）
    python -m pytest --cov=src --cov-report=json:coverage.json --cov-fail-under=0
    python tools/check_module_coverage.py --coverage-json coverage.json

退出码：0 = 全部达标；1 = 有模块低于门槛，或覆盖率报告 / 配置缺失。
"""

from __future__ import annotations

import argparse
import json
import sys
import tomllib
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
PYPROJECT = REPO_ROOT / 'pyproject.toml'


def load_gates(pyproject_path: Path = PYPROJECT) -> dict[str, float]:
    """读取 ``[tool.coverage-gates] modules`` 的模块门槛表。"""
    data = tomllib.loads(pyproject_path.read_text(encoding='utf-8'))
    gates = (data.get('tool') or {}).get('coverage-gates') or {}
    modules = gates.get('modules') or {}
    if not modules:
        raise SystemExit(f'{pyproject_path} 缺少 [tool.coverage-gates] modules 配置')
    return {str(key).strip('/'): float(value) for key, value in modules.items()}


def load_block_config(pyproject_path: Path = PYPROJECT) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    """读取分档门槛配置：``(overall, blocks)``。

    ``overall`` 是整体下限（默认 scope 与模块门槛一致，口径为语句 + 分支）；
    ``blocks`` 是 ``{块名: {"label", "scopes", "floor"}}``，顺序按配置文件。
    """
    data = tomllib.loads(pyproject_path.read_text(encoding='utf-8'))
    gates = (data.get('tool') or {}).get('coverage-gates') or {}
    overall = gates.get('overall') or {}
    blocks = gates.get('blocks') or {}
    if not overall.get('scopes') or 'floor' not in overall:
        raise SystemExit(f'{pyproject_path} 缺少 [tool.coverage-gates.overall] scopes/floor 配置')
    if not blocks:
        raise SystemExit(f'{pyproject_path} 缺少 [tool.coverage-gates.blocks] 分档配置')
    for name, config in blocks.items():
        if not config.get('scopes') or 'floor' not in config:
            raise SystemExit(f'分档 {name} 缺少 scopes/floor 配置')
    return overall, blocks


def _normalize(path: str) -> str:
    return path.replace('\\', '/').lstrip('./')


def _matches(path: str, scope: str) -> bool:
    """``.py`` 结尾按单文件精确匹配，否则按目录前缀匹配。

    分档口径里「数据口径」要挑 data 层关键读入口与校验的单文件，
    不能把整目录（大量未覆盖的构建/同步代码）算进分母。
    """
    if scope.endswith('.py'):
        return path == scope
    return path.startswith(scope + '/')


def aggregate(files: dict[str, Any], module: str) -> tuple[int, int]:
    """按目录前缀汇总覆盖率，返回 ``(已覆盖语句数, 语句总数)``。

    只统计 ``files`` 里落在该模块目录下的文件；分母用 ``num_statements``
    （与 coverage 自身的百分比口径一致），不使用 ``percent_covered`` 直接平均，
    避免大小文件被等权处理。
    """
    return aggregate_scopes(files, [module])


def aggregate_scopes(files: dict[str, Any], scopes: list[str],
                     *, branches: bool = False) -> tuple[int, int]:
    """按多组前缀 / 单文件汇总覆盖率，返回 ``(已覆盖数, 总数)``。

    ``branches=True`` 时按「语句 + 分支」口径累加（与 ``--cov-branch`` 的
    ``percent_covered`` 一致），用于 CI 分档门槛；默认保持 V-13 的行口径。
    """
    covered = 0
    total = 0
    for raw_path, payload in files.items():
        path = _normalize(raw_path)
        if not any(_matches(path, scope) for scope in scopes):
            continue
        summary = payload.get('summary') or {}
        covered += int(summary.get('covered_lines') or 0)
        total += int(summary.get('num_statements') or 0)
        if branches:
            covered += int(summary.get('covered_branches') or 0)
            total += int(summary.get('num_branches') or 0)
    return covered, total


def percent(covered: int, total: int) -> float:
    return 100.0 * covered / total if total else 100.0


def check(coverage_json: Path, gates: dict[str, float]) -> list[tuple[str, int, int, float, float, bool]]:
    """返回逐模块判定结果：``(模块, 已覆盖, 总数, 实测百分比, 门槛, 是否达标)``。"""
    payload = json.loads(coverage_json.read_text(encoding='utf-8'))
    files = payload.get('files') or {}
    rows = []
    for module, threshold in gates.items():
        covered, total = aggregate(files, module)
        actual = percent(covered, total)
        # 分母为 0 说明报告里没有任何文件落在该模块前缀下：路径写错、
        # 目录改名、或 pytest 根本没收集到该目录的用例。此时 ``percent``
        # 按约定返回 100.0，若直接比较就会把「一条都没测」判成「全达标」，
        # 正是门槛要防的那种静默通过，故显式判为不达标。
        rows.append((module, covered, total, actual, threshold,
                     total > 0 and actual + 1e-9 >= threshold))
    return rows


def run_blocks(coverage_json: Path, overall: dict[str, Any],
               blocks: dict[str, dict[str, Any]]) -> int:
    """分档门槛判定：整体 + 四块各自独立，任一跌破即退出 1。"""
    payload = json.loads(coverage_json.read_text(encoding='utf-8'))
    files = payload.get('files') or {}
    rows: list[tuple[str, int, int, float, float, bool]] = []

    def judge(label: str, scopes: list[str], floor: float) -> None:
        covered, total = aggregate_scopes(files, scopes, branches=True)
        actual = percent(covered, total)
        # 分母为 0 说明该块在报告里一条文件都没命中：路径写错 / 目录改名 /
        # 用例没收集到。与 V-13 同理，显式判为不达标，避免静默通过。
        rows.append((label, covered, total, actual, floor,
                     total > 0 and actual + 1e-9 >= floor))

    judge('整体', list(overall['scopes']), float(overall['floor']))
    for name, config in blocks.items():
        judge(config.get('label') or name, list(config['scopes']), float(config['floor']))

    failed = False
    for label, covered, total, actual, floor, ok in rows:
        flag = 'PASS' if ok else 'FAIL'
        measured = f'{actual:6.2f}%' if total else '   n/a  '
        print(f'[coverage-gate] {flag} {label:<12} {covered:>6}/{total:<6} '
              f'= {measured}  下限 {floor:.0f}%')
        failed = failed or not ok
    return 1 if failed else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='模块级覆盖率门槛判定（V-13 / CI 分档）')
    parser.add_argument('--coverage-json', default='coverage.json',
                        help='coverage json 报告路径（默认 coverage.json）')
    parser.add_argument('--pyproject', default=str(PYPROJECT), help='门槛配置文件路径')
    parser.add_argument('--blocks', action='store_true',
                        help='按 [tool.coverage-gates.overall/blocks] 判定 CI 分档门槛')
    args = parser.parse_args(argv)

    coverage_json = Path(args.coverage_json)
    if not coverage_json.is_file():
        print(f'[coverage-gate] 找不到覆盖率报告: {coverage_json}', file=sys.stderr)
        return 1

    if args.blocks:
        overall, blocks = load_block_config(Path(args.pyproject))
        return run_blocks(coverage_json, overall, blocks)

    rows = check(coverage_json, load_gates(Path(args.pyproject)))
    failed = False
    for module, covered, total, actual, threshold, ok in rows:
        flag = 'PASS' if ok else 'FAIL'
        measured = f'{actual:6.2f}%' if total else '   n/a  '
        print(f'[coverage-gate] {flag} {module:<24} {covered:>6}/{total:<6} '
              f'= {measured}  门槛 {threshold:.0f}%')
        failed = failed or not ok
    return 1 if failed else 0


if __name__ == '__main__':
    raise SystemExit(main())
