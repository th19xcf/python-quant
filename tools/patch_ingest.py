#!/usr/bin/env python3
"""补丁包判重与增量落地助手（只读，标准库）。

三条子命令，都不改真实工作区::

    python tools/patch_ingest.py --inspect <包>
    python tools/patch_ingest.py --plan <包>
    python tools/patch_ingest.py --tests <包>

``--inspect`` 输出 sha256 / 字节数 / 台账命中 / 包内文件 / 与 HEAD 的三态判定
（已生效 / 部分生效 / 未生效）与建议动作；``--plan`` 在
``work/_patch_plan/<sha256 前 8 位>/`` 的临时树（``git archive HEAD``）里跑
``git apply --check``，只报冲突面不落地；``--tests`` 按模块 → 测试映射给出最小测试集。

台账落在 ``docs/ops/patch_ledger.csv``，列固定为::

    包名,sha256,字节数,落地提交号,落地时间,触碰模块,跑过的测试集,备注

判重口径：``sha256`` 全等即视为同一补丁包（台账禁止留空哈希）。
流程与停手口径见 ``.trae/rules/20-patch-landing.md``。
"""
from __future__ import annotations

import argparse
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zipfile
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LEDGER_PATH = ROOT / 'docs' / 'ops' / 'patch_ledger.csv'
PLAN_ROOT = ROOT / 'work' / '_patch_plan'

LEDGER_COLUMNS = ('包名', 'sha256', '字节数', '落地提交号', '落地时间',
                  '触碰模块', '跑过的测试集', '备注')

DEFAULT_TESTS = ('tests/test_ci_quality_gates.py',)

# 模块前缀 → 最小测试集；按最长前缀优先匹配，未命中任何前缀时回退默认集。
MODULE_TESTS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ('src/ui/sector/', ('tests/test_ui_sector_tabs.py',
                        'tests/test_ui_sector_aggregate.py',
                        'tests/test_ui_sector_members_dialog.py',
                        'tests/test_ui_sector_navigation.py',
                        'tests/test_ui_smoke.py')),
    ('src/backtest/', ('tests/test_backtest_spec.py',
                       'tests/test_price_tick_execution.py',
                       'tests/test_pbo_dsr_report.py',
                       'tests/test_backtest_trust_benchmark.py')),
    ('src/risk/', ('tests/test_risk_limits.py', 'tests/test_portfolio_risk_local.py')),
    ('src/data/', ('tests/test_daily_quality_gate.py', 'tests/test_table_invariants.py',
                   'tests/test_data_closure_check.py', 'tests/test_industry_pit_probe.py')),
    ('src/sources/', ('tests/test_source_rate_limit.py',)),
    ('src/ui/', ('tests/test_ui_smoke.py',)),
    ('config/tools_entrypoints.json', ('tests/test_tools_entrypoints.py',)),
    ('config/test_offline_registry.json', ('tests/test_ci_quality_gates.py',)),
    ('tools/daily_update.py', ('tests/test_daily_update_guards.py',
                               'tests/test_daily_step_card.py')),
    ('pyproject.toml', ('tests/test_ci_quality_gates.py',)),
    ('.github/workflows/ci.yml', ('tests/test_ci_quality_gates.py',)),
)

_DIFF_HEAD = re.compile(r'^diff --git a/(\S+) b/(\S+)$')
_NEW_FILE = re.compile(r'^\+\+\+ b/(\S+)$')
_DELETED_FILE = re.compile(r'^--- a/(\S+)$')
_HUNK_HEAD = re.compile(r'^@@ -(\d+)')


@dataclass
class Package:
    """补丁包元信息：路径、指纹、包内文件与（若有）补丁正文。"""

    path: Path
    sha256: str
    size: int
    kind: str
    files: tuple[str, ...] = ()
    patch_text: str | None = None
    notes: list[str] = field(default_factory=list)


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b''):
            digest.update(chunk)
    return digest.hexdigest()


def patch_paths(text: str) -> tuple[str, ...]:
    """从补丁正文抽出被触碰的文件（新文件名优先，删除取旧文件名）。"""
    files: set[str] = set()
    for line in text.splitlines():
        match = _DIFF_HEAD.match(line)
        if match:
            files.add(match.group(2))
            continue
        match = _NEW_FILE.match(line)
        if match and match.group(1) != '/dev/null':
            files.add(match.group(1))
            continue
        match = _DELETED_FILE.match(line)
        if match and match.group(1) != '/dev/null':
            files.add(match.group(1))
    return tuple(sorted(files))


def load_package(path: str | Path) -> Package:
    """读入补丁包：.patch 直读正文，.zip 取包内补丁正文（无补丁则按整文件比较）。"""
    pkg = Path(path)
    if not pkg.is_file():
        raise FileNotFoundError(f'补丁包不存在：{pkg}')
    sha = sha256_of(pkg)
    size = pkg.stat().st_size
    suffix = pkg.suffix.lower()
    if suffix in ('.patch', '.diff'):
        # utf-8-sig：PowerShell 重定向产出的补丁首行可能带 BOM，否则首个 diff --git 不匹配
        text = pkg.read_text(encoding='utf-8-sig', errors='replace')
    elif suffix == '.zip':
        with zipfile.ZipFile(pkg) as archive:
            inner = [n for n in archive.namelist()
                     if n.lower().endswith(('.patch', '.diff'))]
            if inner:
                text = '\n'.join(archive.read(name).decode('utf-8-sig', 'replace')
                                 for name in inner)
            else:
                names = tuple(sorted(n for n in archive.namelist()
                                     if not n.endswith('/')))
                return Package(pkg, sha, size, 'zip-files', names, None,
                               ['包内无补丁正文，按整文件内容比对'])
    else:
        raise ValueError(f'不支持的包类型：{pkg.suffix}（只接受 .patch/.diff/.zip）')
    return Package(pkg, sha, size, 'patch', patch_paths(text), text)


def read_ledger(path: Path | None = None) -> list[dict[str, str]]:
    """读台账；文件不存在返回空表，缺列直接报错（防止列漂移）。"""
    target = path or LEDGER_PATH
    if not target.is_file():
        return []
    lines = target.read_text(encoding='utf-8-sig').splitlines()
    if not lines:
        return []
    header = [cell.strip() for cell in lines[0].split(',')]
    if tuple(header) != LEDGER_COLUMNS:
        raise ValueError(f'台账表头不符：{header}，应为 {list(LEDGER_COLUMNS)}')
    rows = []
    for line in lines[1:]:
        if not line.strip():
            continue
        cells = line.split(',')
        if len(cells) < len(LEDGER_COLUMNS):
            cells += [''] * (len(LEDGER_COLUMNS) - len(cells))
        rows.append(dict(zip(LEDGER_COLUMNS, (c.strip() for c in cells), strict=False)))
    return rows


def ledger_hit(rows: list[dict[str, str]], sha256: str) -> dict[str, str] | None:
    """按 sha256 全等判重；台账哈希留空视为未命中并提示补哈希。"""
    target = sha256.strip().lower()
    for row in rows:
        if row['sha256'].strip().lower() == target and target:
            return row
    return None


def _git(root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(['git', '-C', str(root), *args], capture_output=True,
                          text=True, encoding='utf-8', errors='replace')


def _head_blob(root: Path, rel: str) -> bytes | None:
    result = subprocess.run(['git', '-C', str(root), 'show', f'HEAD:{rel}'],
                            capture_output=True)
    if result.returncode != 0:
        return None
    return result.stdout


def _materialize(root: Path, files: tuple[str, ...], dest: Path) -> None:
    """把 HEAD 里这些文件的内容解到临时树，供 git apply --check 使用。"""
    for rel in files:
        blob = _head_blob(root, rel)
        if blob is None:
            continue
        target = dest / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(blob)


def _apply_check(tree: Path, patch_file: Path, reverse: bool) -> tuple[bool, str]:
    # GIT_CEILING_DIRECTORIES 挡住向上发现仓库：临时树在仓库内时，
    # 否则 git 会把路径解析到真实工作区根上，已生效的包被判成「可干净应用」。
    env = {**os.environ, 'GIT_CEILING_DIRECTORIES': str(tree.parent)}
    args = ['git', '-c', 'core.autocrlf=false', 'apply', '--check', '-p1']
    if reverse:
        args.append('--reverse')
    args.append(str(patch_file))
    result = subprocess.run(args, cwd=str(tree), capture_output=True, text=True,
                            encoding='utf-8', errors='replace', env=env)
    return result.returncode == 0, (result.stdout + result.stderr).strip()


def _file_sections(text: str) -> dict[str, str]:
    """把补丁按文件切成独立小节，供逐文件判定与逐 hunk 定位。"""
    sections: dict[str, list[str]] = {}
    current: str | None = None
    for line in text.splitlines():
        match = _DIFF_HEAD.match(line)
        if match:
            current = match.group(2)
            sections[current] = [line]
            continue
        if current is not None:
            sections[current].append(line)
    return {name: '\n'.join(lines) + '\n' for name, lines in sections.items()}


def _hunk_labels(section: str) -> list[str]:
    labels: list[str] = []
    for line in section.splitlines():
        if line.startswith('@@ '):
            match = _HUNK_HEAD.match(line)
            labels.append(match.group(1) if match else line)
    return labels


def _classify_by_patch(pkg: Package, root: Path, tree: Path,
                       patch_file: Path) -> dict[str, list[str]]:
    """逐文件用正反向 --check 判定：反向可打 → 已生效；正向可打 → 未生效。"""
    done: list[str] = []
    pending: list[str] = []
    unknown: list[str] = []
    sections = _file_sections(pkg.patch_text or '')
    for rel in pkg.files:
        section = sections.get(rel)
        if section is None:
            unknown.append(rel)
            continue
        probe = patch_file.parent / f'_probe_{hashlib.sha1(rel.encode()).hexdigest()[:8]}.patch'
        probe.write_text(section, encoding='utf-8', newline='\n')
        try:
            applied, _ = _apply_check(tree, probe, reverse=True)
            forward, _ = _apply_check(tree, probe, reverse=False)
        finally:
            probe.unlink(missing_ok=True)
        if applied and not forward:
            done.append(rel)
        elif forward and not applied:
            pending.append(rel)
        elif applied and forward:
            done.append(rel)
        else:
            unknown.append(rel)
    return {'已生效': done, '未生效': pending, '无法判定': unknown}


def _classify_by_content(pkg: Package, root: Path) -> dict[str, list[str]]:
    done: list[str] = []
    pending: list[str] = []
    unknown: list[str] = []
    with zipfile.ZipFile(pkg.path) as archive:
        for rel in pkg.files:
            blob = _head_blob(root, rel)
            payload = archive.read(rel)
            if blob is None:
                pending.append(rel)
            elif blob == payload:
                done.append(rel)
            else:
                pending.append(rel)
    return {'已生效': done, '未生效': pending, '无法判定': unknown}


def classify(pkg: Package, root: Path | None = None) -> dict[str, list[str]]:
    """与 HEAD 的三态判定，返回 {'已生效'/'未生效'/'无法判定': [文件]}。"""
    base = root or ROOT
    if pkg.patch_text is None:
        return _classify_by_content(pkg, base)
    with tempfile.TemporaryDirectory(prefix='patch_probe_') as holder:
        tree = Path(holder) / 'tree'
        tree.mkdir()
        _materialize(base, pkg.files, tree)
        patch_file = Path(holder) / 'pkg.patch'
        patch_file.write_text(pkg.patch_text, encoding='utf-8', newline='\n')
        return _classify_by_patch(pkg, base, tree, patch_file)


def overall_state(groups: dict[str, list[str]]) -> str:
    done = len(groups['已生效'])
    pending = len(groups['未生效'])
    unknown = len(groups['无法判定'])
    if done and not pending and not unknown:
        return '已生效'
    if pending and not done:
        return '未生效'
    if done or pending or unknown:
        return '部分生效'
    return '未生效'


def recommend(groups: dict[str, list[str]], hit: dict[str, str] | None) -> str:
    """建议动作：台账命中优先跳过；否则按已生效/未生效/无法判定三类决定取法。"""
    if hit is not None:
        return f'跳过：台账已登记，落地于 {hit["落地提交号"] or "unknown"}'
    done, pending, unknown = (len(groups['已生效']), len(groups['未生效']),
                              len(groups['无法判定']))
    if pending and not done:
        return '整包应用'
    if pending and done:
        return '只取增量：仅对未生效文件取 hunk'
    if done and not unknown:
        return '跳过：内容已在 HEAD'
    if unknown:
        return f'人工复核：{unknown} 个文件与 HEAD 不符且补丁不直接适用'
    return '整包应用'


def inspect_package(pkg: Package, rows: list[dict[str, str]] | None = None,
                    root: Path | None = None) -> dict[str, object]:
    hit = ledger_hit(rows if rows is not None else read_ledger(), pkg.sha256)
    groups = classify(pkg, root)
    state = overall_state(groups)
    return {
        'path': str(pkg.path),
        'sha256': pkg.sha256,
        'size': pkg.size,
        'kind': pkg.kind,
        'files': list(pkg.files),
        'ledger_hit': hit,
        'state': state,
        'groups': groups,
        'recommend': recommend(groups, hit),
    }


def tests_for_package(pkg: Package, root: Path | None = None) -> list[str]:
    """按模块前缀求最小测试集；无命中回退默认集，并过滤仓库里不存在的文件。"""
    base = root or ROOT
    picked: list[str] = []
    for rel in pkg.files:
        best: tuple[str, tuple[str, ...]] | None = None
        for prefix, tests in MODULE_TESTS:
            if rel == prefix or rel.startswith(prefix):
                if best is None or len(prefix) > len(best[0]):
                    best = (prefix, tests)
        if best is not None:
            picked.extend(best[1])
    unique = list(dict.fromkeys(picked))
    existing = [rel for rel in unique if (base / rel).is_file()]
    if not existing:
        return list(DEFAULT_TESTS)
    return existing


def plan_package(pkg: Package, root: Path | None = None,
                 plan_root: Path | None = None) -> dict[str, object]:
    """在 git archive HEAD 的临时树里试叠补丁，只报结果不落地。"""
    base = root or ROOT
    holder = plan_root or PLAN_ROOT
    tree = holder / pkg.sha256[:8]
    if tree.exists():
        shutil.rmtree(tree)
    tree.mkdir(parents=True)
    archive_file = holder / f'{pkg.sha256[:8]}.tar'
    # 只解出本包触碰的路径：全仓 archive 对大型仓库过慢，git apply 也只读这些文件。
    tracked = _git(base, 'ls-tree', '-r', '--name-only', 'HEAD', '--', *pkg.files)
    existing = [line for line in tracked.stdout.splitlines() if line.strip()]
    if existing:
        result = _git(base, 'archive', 'HEAD', '-o', str(archive_file), '--', *existing)
        if result.returncode != 0:
            raise RuntimeError(f'git archive 失败：{result.stderr[-500:]}')
        with tarfile.open(archive_file) as tar:
            tar.extractall(tree, filter='data')  # noqa: S202 —— 来源是本仓库 git archive
        archive_file.unlink(missing_ok=True)
    if pkg.patch_text is None:
        groups = _classify_by_content(pkg, base)
        return {'tree': str(tree), 'clean': True, 'conflicts': {},
                'state': overall_state(groups),
                'message': '包内无补丁正文，仅给出内容三态，不执行 git apply'}
    patch_file = holder / f'{pkg.sha256[:8]}.patch'
    patch_file.write_text(pkg.patch_text, encoding='utf-8', newline='\n')
    ok, output = _apply_check(tree, patch_file, reverse=False)
    conflicts: dict[str, list[str]] = {}
    if ok:
        message = '可干净应用：整包 git apply --check 通过'
    else:
        sections = _file_sections(pkg.patch_text)
        for rel, section in sections.items():
            probe = holder / f'_probe_{hashlib.sha1(rel.encode()).hexdigest()[:8]}.patch'
            probe.write_text(section, encoding='utf-8', newline='\n')
            try:
                file_ok, _ = _apply_check(tree, probe, reverse=False)
                if file_ok:
                    continue
                bad: list[str] = []
                head = section.splitlines(keepends=True)
                starts = [i for i, line in enumerate(head) if line.startswith('@@ ')]
                for index, start in enumerate(starts, start=1):
                    end = starts[index] if index < len(starts) else len(head)
                    single = ''.join(head[:starts[0]] + head[start:end])
                    probe.write_text(single, encoding='utf-8', newline='\n')
                    hunk_ok, _ = _apply_check(tree, probe, reverse=False)
                    if not hunk_ok:
                        label = _hunk_labels(head[start])[0] if _hunk_labels(head[start]) else str(index)
                        bad.append(f'hunk#{index}@{label}')
            finally:
                probe.unlink(missing_ok=True)
            conflicts[rel] = bad or ['整文件冲突（hunk 级定位失败）']
        message = f'存在冲突：{len(conflicts)} 个文件'
    return {'tree': str(tree), 'clean': ok, 'conflicts': conflicts,
            'raw': output, 'message': message}


def _print_inspect(report: dict[str, object]) -> None:
    print(f'包：{report["path"]}')
    print(f'sha256：{report["sha256"]}')
    print(f'字节数：{report["size"]}')
    hit = report['ledger_hit']
    if hit:
        print(f'台账：命中 → 提交 {hit["落地提交号"]}，落地时间 {hit["落地时间"]}')
    else:
        print('台账：未命中')
    files = report['files']
    print(f'包内文件（{len(files)}）：')
    for rel in files:  # type: ignore[union-attr]
        print(f'  - {rel}')
    print(f'三态判定：{report["state"]}')
    groups = report['groups']
    for key in ('已生效', '未生效', '无法判定'):
        items = groups[key]  # type: ignore[index]
        if items:
            print(f'  {key}（{len(items)}）：{", ".join(items)}')
    print(f'建议动作：{report["recommend"]}')


def _print_plan(report: dict[str, object]) -> None:
    print(f'临时树：{report["tree"]}')
    print(f'结论：{report["message"]}')
    conflicts = report['conflicts']
    for rel, hunks in conflicts.items():  # type: ignore[union-attr]
        print(f'  冲突 {rel}: {", ".join(hunks)}')


def _print_tests(pkg: Package, tests: list[str]) -> None:
    print(f'包：{pkg.path.name}（{len(pkg.files)} 个文件）')
    print(f'最小测试集（{len(tests)}）：')
    for rel in tests:
        print(f'  - {rel}')
    print('复跑：')
    print(f'  pytest {" ".join(tests)}')


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog='patch_ingest.py',
        description='补丁包判重 / 临时树试叠 / 最小测试集（只读，不改工作区）')
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--inspect', metavar='PKG', help='输出哈希、台账命中、包内文件、三态与建议动作')
    group.add_argument('--plan', metavar='PKG', help='在 work/_patch_plan/<hash8>/ 临时树里试叠并报冲突')
    group.add_argument('--tests', metavar='PKG', help='按模块映射输出最小测试集')
    parser.add_argument('--ledger', metavar='CSV', help=f'台账路径（默认 {LEDGER_PATH}）')
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.inspect:
            pkg = load_package(args.inspect)
            rows = read_ledger(Path(args.ledger) if args.ledger else None)
            _print_inspect(inspect_package(pkg, rows))
            return 0
        if args.plan:
            report = plan_package(load_package(args.plan))
            _print_plan(report)
            return 0 if report['clean'] else 1
        pkg = load_package(args.tests)
        _print_tests(pkg, tests_for_package(pkg))
        return 0
    except (FileNotFoundError, ValueError, RuntimeError) as exc:
        print(f'错误：{exc}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
