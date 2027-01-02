"""tools 正式入口与 legacy 清单的契约测试（P2-1）。

校验四件事：
1. ``config/tools_entrypoints.json`` 覆盖 git 已跟踪的 ``tools/*.py`` 全部脚本，
   工作区未跟踪的新脚本不参与检查（避免并行会话在途文件造成假红），
   已跟踪但未登记仍会失败；
2. 每个正式入口 ``--help`` 可调用且退出码为 0；
3. 每个 legacy 脚本头部有 ``[LEGACY]`` 标记；
4. CI 对 ``tools/`` 整目录接 ruff（正式入口为子集）与对每个正式入口接 ``--help`` 冒烟两步。
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
CI = ROOT / '.github' / 'workflows' / 'ci.yml'
DOC = ROOT / 'docs' / 'tools正式入口与legacy清单_2026-12-05.md'


def _git(*args: str) -> str:
    result = subprocess.run(
        ['git', *args], cwd=str(ROOT), capture_output=True, text=True,
        encoding='utf-8', errors='replace')
    assert result.returncode == 0, (
        f'git {" ".join(args)} 失败：{result.stderr[-800:]}')
    return result.stdout


def _registry() -> dict:
    # 以已提交版本为准：工作区未提交的注册表改动不参与契约判定，
    # 与 CI 在干净检出上的输入一致，避免并行会话在途改动造成假红。
    return json.loads(_git('show', 'HEAD:config/tools_entrypoints.json'))


def _tracked_root_scripts() -> set[str]:
    # 只取 git 已跟踪的顶层 tools/*.py；未跟踪的新脚本不参与检查。
    prefix = 'tools/'
    return {
        line for line in _git('ls-files', '--', 'tools').splitlines()
        if line.startswith(prefix)
        and '/' not in line[len(prefix):]
        and line.endswith('.py')
    }


def _registry_diff(tracked: set[str], official: set[str],
                   legacy: set[str]) -> tuple[set[str], set[str]]:
    return tracked - official - legacy, (official | legacy) - tracked


def _official_paths() -> list[str]:
    return [e['path'] for e in _registry()['official_entrypoints']]


def _legacy_paths() -> list[str]:
    return [p for g in _registry()['legacy_groups'] for p in g['scripts']]


def test_registry_covers_all_tracked_scripts():
    tracked = _tracked_root_scripts()
    official = set(_official_paths())
    legacy = set(_legacy_paths())
    assert not official & legacy, '正式入口与 legacy 重叠'
    missing, extra = _registry_diff(tracked, official, legacy)
    assert not missing, f'已跟踪但未登记 {sorted(missing)}'
    assert not extra, f'已登记但未跟踪 {sorted(extra)}'
    # 2026-12-22 合法新增 tools/daily_audit_gate.py（日更双跑 / 对账两道数值门禁）：57 个。
    # 2026-12-27 新增 tools/build_dep_graph.py：58 个；同日补登记 7 个已跟踪未登记的研究 /
    # 内部模块进 legacy（无稳定 CLI 契约、mypy 未清零，故不升正式入口）：legacy 206 个。
    # 2026-12-29 补登记 tools/market_session_probe.py（当日行情探针，日更 market_probe 步）：59 个。
    assert len(official) == 59
    assert len(legacy) == 206


def _mypy_files() -> list[str]:
    data = tomllib.loads((ROOT / 'pyproject.toml').read_text(encoding='utf-8'))
    return list(data['tool']['mypy']['files'])


def test_official_entrypoints_are_in_mypy_scope():
    """正式入口必须逐个进入 mypy 检查范围，且不得把整个 tools/ 或 legacy 粗放纳入。"""
    mypy_files = set(_mypy_files())
    official = set(_official_paths())
    legacy = set(_legacy_paths())
    missing = sorted(official - mypy_files)
    assert not missing, f'正式入口未纳入 mypy：{missing}'
    assert 'tools' not in mypy_files, '禁止整目录纳入 tools/（会把 legacy 存量错误灌入门禁）'
    leaked = sorted(mypy_files & legacy)
    assert not leaked, f'legacy 脚本不得纳入 mypy：{leaked}'


def test_untracked_script_does_not_fail_contract():
    # 未跟踪文件不参与检查：在 tools/ 下临时落一个未跟踪脚本，
    # 它不应进入已跟踪集合，覆盖检查也不因此失败。
    probe = ROOT / 'tools' / '_untracked_entrypoint_probe.py'
    assert not probe.exists(), f'探针文件已存在，拒绝覆盖：{probe}'
    probe.write_text('# untracked probe\n', encoding='utf-8')
    try:
        tracked = _tracked_root_scripts()
        assert probe.relative_to(ROOT).as_posix() not in tracked
        missing, _ = _registry_diff(
            tracked, set(_official_paths()), set(_legacy_paths()))
        assert not missing
    finally:
        probe.unlink()


def test_tracked_but_unregistered_script_fails_contract():
    # 已跟踪但未登记仍会失败：用合成集合模拟新增已跟踪脚本未登记。
    missing, extra = _registry_diff(
        {'tools/registered_a.py', 'tools/registered_b.py',
         'tools/unregistered_new.py'},
        {'tools/registered_a.py'},
        {'tools/registered_b.py'},
    )
    assert missing == {'tools/unregistered_new.py'}
    assert not extra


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
    # 2027-01-02：ruff 口径由「逐个点名 59 个正式入口」改为整目录 `tools`，
    # 正式入口是其子集，故这里改判目录级覆盖（比逐条点名更强），不再维护
    # 第二份入口清单。
    assert 'Ruff (src + tests + tools)' in text, 'CI 未接入 ruff 步骤'
    assert 'ruff check src tests tools' in text, 'CI ruff 口径必须覆盖整个 tools/'
    assert 'Tools entrypoint registry coverage (new scripts must be registered)' in text
    assert 'Smoke --help (tools official entrypoints)' in text
