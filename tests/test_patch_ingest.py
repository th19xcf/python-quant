"""补丁包判重 / 临时树试叠 / 最小测试集的最小契约测试。

覆盖四件事：
1. 台账按 sha256 判重命中，未命中返回 None（留空哈希不算命中）；
2. 未落地的新包三态判为「未生效」并建议整包应用，台账命中则建议跳过；
3. ``--plan`` 在临时树里对干净包与冲突包分别给出预期结论；
4. ``--tests`` 按模块映射取最小集，未知模块回退默认集。
"""
from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from tools.patch_ingest import (
    DEFAULT_TESTS,
    LEDGER_COLUMNS,
    Package,
    inspect_package,
    ledger_hit,
    load_package,
    plan_package,
    read_ledger,
)
from tools.patch_ingest import tests_for_package as _min_tests

ROOT = Path(__file__).resolve().parents[1]


def _git(repo: Path, *args: str) -> str:
    result = subprocess.run(['git', '-C', str(repo), *args], capture_output=True,
                            text=True, encoding='utf-8', errors='replace')
    assert result.returncode == 0, f'git {" ".join(args)} 失败：{result.stderr[-400:]}'
    return result.stdout


@pytest.fixture()
def repo(tmp_path: Path) -> Path:
    """最小仓库：mod/a.txt 初值 one，HEAD 一次提交。"""
    path = tmp_path / 'repo'
    path.mkdir()
    _git(path, 'init', '-q')
    _git(path, 'config', 'user.email', 't@example.com')
    _git(path, 'config', 'user.name', 'tester')
    _git(path, 'config', 'core.autocrlf', 'false')
    (path / 'mod').mkdir()
    (path / 'mod' / 'a.txt').write_text('one\n', encoding='utf-8', newline='\n')
    _git(path, 'add', '.')
    _git(path, 'commit', '-qm', 'init')
    return path


def _make_patch(repo: Path, rel: str, new_text: str, name: str = 'pkg.patch') -> Path:
    """把 rel 改成 new_text 取 diff，再把文件还原，返回补丁路径（在仓库外）。"""
    target = repo / rel
    original = target.read_text(encoding='utf-8')
    target.write_text(new_text, encoding='utf-8', newline='\n')
    diff = _git(repo, 'diff', '--', rel)
    target.write_text(original, encoding='utf-8', newline='\n')
    patch = repo.parent / name
    patch.write_text(diff, encoding='utf-8', newline='\n')
    return patch


def _ledger(path: Path, row: list[str]) -> Path:
    path.write_text(','.join(LEDGER_COLUMNS) + '\n' + ','.join(row) + '\n',
                    encoding='utf-8')
    return path


def test_ledger_hit_dedupes_by_sha_and_ignores_blank(tmp_path: Path):
    sha = 'a' * 64
    csv_path = _ledger(tmp_path / 'ledger.csv',
                       ['pkg.patch', sha, '10', 'abc1234', '2026-12-20 10:00',
                        'src/ui', 'unknown', ''])
    rows = read_ledger(csv_path)
    hit = ledger_hit(rows, sha)
    assert hit is not None
    assert hit['落地提交号'] == 'abc1234'
    assert ledger_hit(rows, 'b' * 64) is None
    assert ledger_hit(rows, '') is None


def test_inspect_miss_recommends_apply(repo: Path):
    pkg = load_package(_make_patch(repo, 'mod/a.txt', 'two\n'))
    report = inspect_package(pkg, [], root=repo)
    assert report['state'] == '未生效'
    assert report['recommend'] == '整包应用'
    assert report['ledger_hit'] is None


def test_inspect_ledger_hit_recommends_skip(repo: Path):
    pkg = load_package(_make_patch(repo, 'mod/a.txt', 'two\n'))
    hit = {'包名': pkg.path.name, 'sha256': pkg.sha256, '字节数': str(pkg.size),
           '落地提交号': 'abc1234', '落地时间': '2026-12-20 10:00',
           '触碰模块': 'mod', '跑过的测试集': 'unknown', '备注': ''}
    report = inspect_package(pkg, [hit], root=repo)
    assert report['ledger_hit'] is not None
    assert report['recommend'].startswith('跳过')
    assert 'abc1234' in report['recommend']


def test_plan_clean_then_conflict(repo: Path, tmp_path: Path):
    clean = load_package(_make_patch(repo, 'mod/a.txt', 'two\n'))
    ok = plan_package(clean, root=repo, plan_root=tmp_path / 'plan')
    assert ok['clean'] is True
    assert ok['conflicts'] == {}

    # HEAD 已改成 three，再叠「one → two」的包应报冲突并落到具体文件
    (repo / 'mod' / 'a.txt').write_text('three\n', encoding='utf-8', newline='\n')
    _git(repo, 'commit', '-qam', 'third')
    bad = plan_package(clean, root=repo, plan_root=tmp_path / 'plan2')
    assert bad['clean'] is False
    assert 'mod/a.txt' in bad['conflicts']


def test_tests_mapping_and_fallback(tmp_path: Path):
    mapped = Package(tmp_path / 'x.patch', 'c' * 64, 0, 'patch',
                     ('src/ui/sector/base.py',), None)
    picked = _min_tests(mapped, root=ROOT)
    assert 'tests/test_ui_sector_tabs.py' in picked

    unknown = Package(tmp_path / 'y.patch', 'd' * 64, 0, 'patch',
                      ('unknown/module.py',), None)
    assert _min_tests(unknown, root=ROOT) == list(DEFAULT_TESTS)
