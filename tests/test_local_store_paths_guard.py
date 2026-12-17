"""A1：列存根目录中央解析器 + 硬编码守卫。

- 新代码一律走 ``src.data.local_store.paths``（``store_root`` / ``default_store_root``）；
- 已存在的硬编码按文件级基线冻结（``tests/fixtures/local_store_hardcode_baseline.json``），
  只允许减少、不允许新增或加量；
- 本次未迁移完成的直接调用点登记在 ``work/handoff.md``，不在本用例内强行清零。
"""

from __future__ import annotations

import ast
import json
from pathlib import Path
from types import SimpleNamespace

from src.data.local_store import paths

ROOT = Path(__file__).resolve().parents[1]
BASELINE = ROOT / 'tests' / 'fixtures' / 'local_store_hardcode_baseline.json'
#: 中央解析器自身允许定义默认字面量
_EXEMPT = {'src/data/local_store/paths.py'}


def _collect(root: Path = ROOT) -> dict[str, int]:
    """统计 ``src/**/*.py`` 中硬编码 ``data/local_store`` 的出现次数（文件相对路径 → 次数）。"""
    found: dict[str, int] = {}
    for path in sorted((root / 'src').rglob('*.py')):
        rel = path.relative_to(root).as_posix()
        if rel in _EXEMPT:
            continue
        try:
            tree = ast.parse(path.read_text(encoding='utf-8'))
        except (OSError, SyntaxError):
            continue
        count = 0
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, str) \
                    and 'data/local_store' in node.value:
                count += 1
            # 覆盖 ``X / 'data' / 'local_store'`` 的路径拼接写法
            elif (isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div)
                  and isinstance(node.right, ast.Constant)
                  and node.right.value == 'local_store'):
                count += 1
        if count:
            found[rel] = count
    return found


def test_central_resolver_defaults_and_custom_path(tmp_path):
    assert paths.store_root() == paths.default_store_root()
    settings = SimpleNamespace(data=SimpleNamespace(local_store_path=str(tmp_path)))
    assert paths.store_root(settings) == tmp_path
    relative = SimpleNamespace(data=SimpleNamespace(local_store_path='data/echo_store'))
    assert paths.store_root(relative) == paths.project_root() / 'data' / 'echo_store'


def test_no_new_hardcoded_store_root():
    baseline: dict[str, int] = json.loads(BASELINE.read_text(encoding='utf-8'))
    current = _collect()
    new_files = sorted(set(current) - set(baseline))
    assert not new_files, f'新增硬编码 data/local_store：{new_files}（请改用 paths.store_root）'
    grew = {rel: (baseline[rel], count) for rel, count in current.items()
            if count > baseline.get(rel, 0)}
    assert not grew, f'硬编码数量增加（基线→当前）：{grew}'
