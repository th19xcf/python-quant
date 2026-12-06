"""tools 正式入口与 legacy 清单的契约测试（P2-1）。

校验四件事：
1. ``config/tools_entrypoints.json`` 覆盖 ``tools/*.py`` 全部脚本，且正式与 legacy 不重叠；
2. 每个正式入口 ``--help`` 可调用且退出码为 0；
3. 每个 legacy 脚本头部有 ``[LEGACY]`` 标记；
4. CI 对每个正式入口同时接了 ruff 与 ``--help`` 冒烟两步。
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
REGISTRY = ROOT / 'config' / 'tools_entrypoints.json'
CI = ROOT / '.github' / 'workflows' / 'ci.yml'
DOC = ROOT / 'docs' / 'tools正式入口与legacy清单_2026-12-05.md'


def _registry() -> dict:
    return json.loads(REGISTRY.read_text(encoding='utf-8'))


def _official_paths() -> list[str]:
    return [e['path'] for e in _registry()['official_entrypoints']]


def _legacy_paths() -> list[str]:
    return [p for g in _registry()['legacy_groups'] for p in g['scripts']]


def test_registry_covers_all_root_scripts():
    on_disk = {p.relative_to(ROOT).as_posix() for p in (ROOT / 'tools').glob('*.py')}
    official = set(_official_paths())
    legacy = set(_legacy_paths())
    assert not official & legacy, '正式入口与 legacy 重叠'
    assert official | legacy == on_disk, (
        f'未归类 {sorted(on_disk - official - legacy)}；'
        f'多余 {sorted((official | legacy) - on_disk)}')
    assert len(official) == 10
    assert len(legacy) == 185


def test_registry_doc_matches():
    assert DOC.is_file(), f'清单文档缺失：{DOC}'
    text = DOC.read_text(encoding='utf-8')
    for path in _official_paths():
        assert path in text, f'清单文档未列出正式入口：{path}'


def test_legacy_headers_present():
    missing = []
    for path in _legacy_paths():
        text = (ROOT / path).read_text(encoding='utf-8-sig', errors='ignore')
        if '[LEGACY]' not in text[:1200]:
            missing.append(path)
    assert not missing, f'缺少 [LEGACY] 头部：{missing[:10]}（共 {len(missing)}）'


@pytest.mark.parametrize('entry', _official_paths() or ['tools/maintenance_entry.py'])
def test_entrypoint_help(entry: str):
    env = {**os.environ, 'PYTHONIOENCODING': 'utf-8'}
    result = subprocess.run(
        [sys.executable, str(ROOT / entry), '--help'],
        cwd=str(ROOT), capture_output=True, text=True,
        encoding='utf-8', errors='replace', timeout=180, env=env)
    assert result.returncode == 0, (
        f'{entry} --help 退出码 {result.returncode}\n'
        f'stdout尾部：{result.stdout[-800:]}\nstderr尾部：{result.stderr[-1500:]}')
    assert result.stdout.strip(), f'{entry} --help 没有输出帮助文本'


def test_ci_gates_official_entrypoints():
    text = CI.read_text(encoding='utf-8')
    assert 'Ruff (tools official entrypoints)' in text
    assert 'Smoke --help (tools official entrypoints)' in text
    for path in _official_paths():
        assert path in text, f'CI 未对正式入口接 lint：{path}'
