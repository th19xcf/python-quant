"""spec 装载与 manifest 落盘的公共小工具（三个复现 CLI 共用）。

装载一律复用 runner 的 ``recipe`` / ``spec`` 模块，不在这里重复解析规则：
配方走 ``parse_recipe_file``，spec 走 ``load_spec``，规范化字节统一取
``dump_spec``，保证 ``spec_sha256`` 与 run 记录同口径。
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Tuple

ROOT = Path(__file__).resolve().parents[3]


def load_spec_input(recipe: Path | None, spec: Path | None
                    ) -> Tuple[Dict[str, Any], bytes, bytes | None, Path]:
    from src.backtest.runner import recipe as recipe_mod
    from src.backtest.runner import spec as spec_mod
    from src.backtest.runner.errors import SpecError

    if recipe is None and spec is None:
        raise SpecError('必须给出 --recipe（人工入口）或 --spec（机器中间产物）')
    if recipe is not None:
        recipe_path = recipe if recipe.is_absolute() else ROOT / recipe
        parsed = recipe_mod.parse_recipe_file(recipe_path)
        return (parsed, recipe_mod.canonical_bytes(parsed),
                recipe_mod.recipe_bytes(recipe_path), recipe_path)
    assert spec is not None  # 上面已排除两者皆空的分支
    spec_path = spec if spec.is_absolute() else ROOT / spec
    parsed = spec_mod.load_spec(spec_path)
    return parsed, spec_mod.dump_spec(parsed), None, spec_path


def collect_repro(spec_bytes: bytes, recipe_bytes: bytes | None,
                  script: Path) -> Dict[str, Any]:
    from src.backtest.runner import records

    return records.collect_repro(spec_bytes, script, recipe_bytes)


def rel(path: Path) -> str:
    from src.backtest.runner import records

    return records.rel(Path(path))
