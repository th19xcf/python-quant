"""CI 质量门禁接线测试（覆盖率棘轮 + mypy 棘轮 + 裸捕获棘轮）。

只校验「入口确实接进了 CI」与基线文件可用，不重新跑 mypy / 覆盖率：

- 覆盖率下限必须是正数，且 `--cov` 口径包含迁出后的 `src/usecases`；
- mypy 必须由 `tools/mypy_ratchet.py --check` 执行，基线文件字段自洽；
- `pyproject.toml [tool.mypy] files` 必须覆盖 `src/usecases` 与 `src/advice`，
  否则新目录会从棘轮里静默逃逸；
- 裸捕获 / 盲捕获必须由 CI 的 `tools/ruff_blind_except_check.py --check` 执行：
  内部用 `ruff --ignore-noqa` 实测后与 `config/ruff_blind_except_baseline.json`
  逐文件计数比对，新增 noqa 不能绕过，计数增加即失败。
"""

from __future__ import annotations

import importlib.util
import json
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
CI = ROOT / '.github' / 'workflows' / 'ci.yml'
PYPROJECT = ROOT / 'pyproject.toml'
BASELINE = ROOT / 'config' / 'mypy_baseline.json'
RUFF_BASELINE = ROOT / 'config' / 'ruff_blind_except_baseline.json'
RUFF_CHECKER = ROOT / 'tools' / 'ruff_blind_except_check.py'
OFFLINE_REGISTRY = ROOT / 'config' / 'test_offline_registry.json'


def _ci_text() -> str:
    return CI.read_text(encoding='utf-8')


def _ui_test_files() -> set[str]:
    """以「模块级声明 Qt 依赖」为准识别 UI 测试文件，不靠文件名前缀。

    判据：模块级（行首无缩进）设置 ``QT_QPA_PLATFORM`` 或用
    ``pytest.importorskip`` 跳过 PySide6 / pyqtgraph。缺 gui 组时这类文件会
    整体静默 skip，因此必须逐个显式登记到 CI 的 UI 步骤里；方法体内局部
    import 的性能用例不算。
    """
    module_gate = re.compile(
        r"^pytest\.importorskip\(['\"](?:PySide6|pyqtgraph)")
    found = set()
    for path in (ROOT / 'tests').glob('test_*.py'):
        for line in path.read_text(encoding='utf-8').splitlines():
            if module_gate.match(line):
                found.add(path.name)
                break
            if line.startswith('os.environ.setdefault(') and 'QT_QPA_PLATFORM' in line:
                found.add(path.name)
                break
    return found


def _ui_step_block() -> str:
    text = _ci_text()
    assert 'UI tests (offscreen, gui group required)' in text, 'CI 未接入 UI 测试步骤'
    return text.split('UI tests (offscreen, gui group required)', 1)[1].split(
        '- name:', 1)[0]


def test_ui_step_covers_every_ui_test_file():
    """UI 步骤必须逐个列出所有 Qt 相关测试文件，缺一个就会静默跳过。"""
    block = _ui_step_block()
    commands = [line.replace('\\', ' ').strip() for line in block.splitlines()
                if line.strip().startswith(('pytest ', 'tests/'))]
    listed = {token.split('/')[-1] for line in commands
              for token in line.split() if token.startswith('tests/test_')}
    missing = sorted(_ui_test_files() - listed)
    assert not missing, f'UI 测试文件未登记进 CI UI 步骤（缺 gui 组会被静默 skip）：{missing}'
    stale = sorted(listed - _ui_test_files())
    assert not stale, f'CI UI 步骤登记了已不存在或非 UI 的测试文件：{stale}'


def test_ui_step_installs_gui_group_and_qt_runtime():
    """两个 job 都要装 gui 组与 Qt 运行库，UI 用例才真正执行而不是 skip。"""
    text = _ci_text()
    assert text.count('poetry install --with dev,gui') == 2, (
        'test 与 offline-full 两个 job 都必须装 gui 组')
    assert text.count('Install Qt runtime libraries') == 2, (
        '两个 job 都必须装 Qt 运行库，否则 import PySide6 直接失败')
    block = _ui_step_block()
    assert 'import PySide6' in block, 'UI 步骤未先断言 PySide6 真的可导入'
    assert '-rs' in block, 'UI 步骤未打印 skip 明细，静默跳过无从发现'


def test_backtest_selfchecks_wired_offline():
    """三条 --selfcheck 必须进 CI 且只跑离线口径，数据依赖命令不得混入。"""
    text = _ci_text()
    assert 'Backtest research selfchecks (offline)' in text, 'CI 未接入回测自检步骤'
    block = text.split('Backtest research selfchecks (offline)', 1)[1].split(
        '- name:', 1)[0]
    commands = [line.strip() for line in block.splitlines()
                if line.strip().startswith('python tools/')]
    assert commands == [
        'python tools/execution_ladder.py --selfcheck',
        'python tools/l6_walk_forward.py --selfcheck',
        'python tools/l9_attribution.py --selfcheck',
    ], f'回测自检命令不完整或混入数据依赖：{commands}'
    assert 'requires_data' not in block


def test_coverage_ratchet_wired_with_current_scope():
    text = _ci_text()
    # 整体 73 与四块分档统一由 --blocks 判定，pytest 侧关掉单一合计下限：
    # data 关键文件的分母并入后合计会失真，不能再用 --cov-fail-under=73 代判。
    assert 'tools/check_module_coverage.py --blocks' in text, 'CI 未接入覆盖率分档门槛'
    assert '--cov-report=json:coverage.json' in text, 'CI 未产出分档判定所需的 json'
    assert '--cov-fail-under=0' in text, '整体 73 已改由 --blocks 判定，不得再设单一合计下限'
    assert '--cov=src/usecases' in text, '覆盖率口径漏掉迁出的 src/usecases'
    assert '--cov=src/core' in text
    assert '--cov=src/data/services' in text, '数据口径分档缺少 data 读入口所在目录'
    # 2026-12-19 采集范围补全：因子（src/alpha、src/quant）与 L3 判决工具链
    # （tools/l3_*，由 pyproject include 收窄）必须在 CI 口径内，否则回归测不到。
    assert '--cov=src/alpha' in text, '覆盖率口径漏掉 src/alpha'
    assert '--cov=src/quant' in text, '覆盖率口径漏掉 src/quant'
    assert '--cov=tools' in text, '覆盖率口径漏掉 tools/l3_*'
    assert '--cov-branch' in text


def test_mypy_ratchet_wired():
    text = _ci_text()
    assert 'tools/mypy_ratchet.py --check' in text, 'CI 未接入 mypy 棘轮'
    assert 'Mypy ratchet' in text


def test_mypy_baseline_is_consistent():
    payload = json.loads(BASELINE.read_text(encoding='utf-8'))
    for key in ('measured_at', 'total_errors', 'by_file', 'by_module'):
        assert key in payload, f'基线缺少字段 {key}'
    assert payload['total_errors'] == sum(payload['by_file'].values())
    assert payload['total_errors'] == sum(payload['by_module'].values())


def test_mypy_config_covers_new_layers():
    config = tomllib.loads(PYPROJECT.read_text(encoding='utf-8'))
    files = config['tool']['mypy']['files']
    assert 'src/usecases' in files
    assert 'src/advice' in files


def _ruff_exe() -> str:
    found = shutil.which('ruff')
    if found:
        return found
    suffix = '.exe' if sys.platform == 'win32' else ''
    candidate = Path(sys.executable).with_name(f'ruff{suffix}')
    assert candidate.exists(), 'ruff 未安装，无法校验裸捕获门禁'
    return str(candidate)


def test_ruff_blind_except_gate_wired():
    text = _ci_text()
    assert 'tools/ruff_blind_except_check.py --check' in text, 'CI 未接入裸捕获/盲捕获门禁'
    tool = RUFF_CHECKER.read_text(encoding='utf-8')
    assert '--ignore-noqa' in tool, '门禁未忽略行内 noqa，新增豁免仍可绕过'
    assert 'ruff_blind_except_baseline.json' in tool, '门禁未指向冻结基线'


def test_ruff_blind_except_baseline_is_consistent():
    payload = json.loads(RUFF_BASELINE.read_text(encoding='utf-8'))
    for key in ('measured_at', 'reason', 'total', 'by_rule', 'by_file', 'violations'):
        assert key in payload, f'基线缺少字段 {key}'
    assert payload['total'] == len(payload['violations'])
    assert payload['total'] == sum(payload['by_file'].values())
    assert payload['total'] == sum(payload['by_rule'].values())
    assert payload['by_rule'].get('E722', 0) == 0
    for item in payload['violations']:
        assert item['rule'] in {'E722', 'BLE001'}
        assert (ROOT / item['file']).is_file(), f"基线文件不存在：{item['file']}"


def test_ruff_detects_new_bare_and_blind_except(tmp_path):
    samples = {
        'bare_except.py': (
            'def f():\n    try:\n        return 1\n    except:\n        return 2\n',
            'E722',
        ),
        'blind_except.py': (
            'def f():\n    try:\n        return 1\n    except Exception:\n        return 2\n',
            'BLE001',
        ),
    }
    for name, (source, expected) in samples.items():
        path = tmp_path / name
        path.write_text(source, encoding='utf-8')
        proc = subprocess.run(
            [_ruff_exe(), 'check', '--no-cache', '--config', str(PYPROJECT),
             '--output-format', 'json', str(path)],
            cwd=ROOT, capture_output=True, text=True, encoding='utf-8', check=False,
        )
        codes = {item['code'] for item in json.loads(proc.stdout or '[]')}
        assert expected in codes, f'{name} 未被 {expected} 拦截：{proc.stdout}'


def test_ruff_existing_violations_are_frozen():
    proc = subprocess.run(
        [_ruff_exe(), 'check', '--no-cache', '--select', 'E722,BLE001', '.'],
        cwd=ROOT, capture_output=True, text=True, encoding='utf-8', check=False,
    )
    assert proc.returncode == 0, f'存量冻结失效或新增违规：{proc.stdout}'


#: 两处盲捕获都带行内 noqa：只有 ``--ignore-noqa`` 才能把它们一起数出来。
_NOQA_SAMPLE = (
    'def f():\n'
    '    try:\n'
    '        return 1\n'
    '    except Exception:  # noqa: BLE001 - 已冻结\n'
    '        return 2\n'
    '\n\n'
    'def g():\n'
    '    try:\n'
    '        return 3\n'
    '    except Exception:  # noqa: BLE001 - 新增豁免\n'
    '        return 4\n'
)


def _write_tmp_baseline(tmp_path: Path, by_file: dict[str, int]) -> Path:
    total = sum(by_file.values())
    payload = {
        'measured_at': '2026-12-06',
        'reason': '测试用基线',
        'command': 'test',
        'ruff_version': 'test',
        'scope': ['.'],
        'total': total,
        'by_rule': {'E722': 0, 'BLE001': total},
        'by_file': by_file,
        'violations': [],
    }
    path = tmp_path / 'baseline.json'
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding='utf-8')
    return path


def _run_checker(root: Path, baseline: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(RUFF_CHECKER), '--check', '--root', str(root),
         '--baseline', str(baseline), '--scope', '.', '--ruff', _ruff_exe()],
        cwd=str(ROOT), capture_output=True, text=True, encoding='utf-8', check=False)


def test_ruff_checker_blocks_added_noqa(tmp_path):
    """存量 1 条、实际 2 条（新增一行 noqa）：计数增加必须失败。"""
    (tmp_path / 'sample.py').write_text(_NOQA_SAMPLE, encoding='utf-8')
    baseline = _write_tmp_baseline(tmp_path, {'sample.py': 1})

    proc = _run_checker(tmp_path, baseline)

    assert proc.returncode == 1, f'新增 noqa 未被拦截：{proc.stdout}{proc.stderr}'
    assert 'sample.py' in proc.stderr


def test_ruff_checker_passes_when_baseline_matches(tmp_path):
    (tmp_path / 'sample.py').write_text(_NOQA_SAMPLE, encoding='utf-8')
    baseline = _write_tmp_baseline(tmp_path, {'sample.py': 2})

    proc = _run_checker(tmp_path, baseline)

    assert proc.returncode == 0, f'基线一致却失败：{proc.stdout}{proc.stderr}'


# === 离线全量 job 与 requires_data 跳过机制（审查报告第 1 条） ===

def _offline_payload() -> dict:
    return json.loads(OFFLINE_REGISTRY.read_text(encoding='utf-8'))


def _conftest_module():
    spec = importlib.util.spec_from_file_location(
        'project_tests_conftest', ROOT / 'tests' / 'conftest.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _FakeItem:
    """最小 Item 替身：只需 path / nodeid / marker 三个接口。"""

    def __init__(self, path: Path, nodeid: str) -> None:
        self.path = path
        self.nodeid = nodeid
        self._markers = []

    def add_marker(self, marker) -> None:
        self._markers.append(marker)

    def get_closest_marker(self, name: str):
        for marker in self._markers:
            if marker.name == name:
                return marker
        return None


def test_offline_full_job_wired_and_targeted_job_kept():
    text = _ci_text()
    assert 'offline-full:' in text, 'CI 未新增离线全量 job'
    assert 'pytest -m "not requires_data' in text, '离线 job 未按 requires_data 排除数据用例'
    # 现有定向 job 原样保留（至少两处代表步骤仍在）
    assert 'pytest tests/test_cost_model_rates.py' in text
    assert 'tools/check_module_coverage.py --blocks' in text


def test_requires_data_marker_declared():
    config = tomllib.loads(PYPROJECT.read_text(encoding='utf-8'))
    markers = config['tool']['pytest']['ini_options']['markers']
    assert any(m.startswith('requires_data:') for m in markers), (
        'pyproject 未声明 requires_data 标记，-m 过滤会报 unknown marker')
    assert any(m.startswith('slow:') for m in markers), 'slow 标记被误删'


def test_offline_registry_is_consistent():
    payload = _offline_payload()
    assert payload['version'] == 1
    assert payload['marker'] == 'requires_data'
    registered = set(payload['registered'])
    assert registered, '登记表为空'
    for rel in registered:
        assert (ROOT / rel).is_file(), f'登记了不存在的测试文件：{rel}'
    for group in ('requires_data', 'known_failures'):
        for nodeid, entry in payload[group].items():
            rel = nodeid.split('::')[0]
            assert rel in registered, f'{group} 条目未登记文件：{nodeid}'
            assert entry.get('reason'), f'{group} 条目缺原因：{nodeid}'
    baseline = payload['baseline']
    for key in ('measured_at', 'commit', 'collected_files', 'collected_cases',
                'offline_passed', 'offline_skipped'):
        assert key in baseline, f'基线缺少字段 {key}'


def test_offline_guard_skips_requires_data_without_store(monkeypatch):
    module = _conftest_module()
    nodeid = next(iter(_offline_payload()['requires_data']))
    rel = nodeid.split('::')[0]
    monkeypatch.setattr(module, 'data_store_available', lambda: False)

    item = _FakeItem(ROOT / rel, nodeid)
    module.pytest_collection_modifyitems(None, [item])

    assert item.get_closest_marker('requires_data') is not None, '未按登记表打标记'
    assert item.get_closest_marker('skip') is not None, '缺数据时未自动跳过'


def test_offline_guard_keeps_requires_data_with_store(monkeypatch):
    module = _conftest_module()
    nodeid = next(iter(_offline_payload()['requires_data']))
    monkeypatch.setattr(module, 'data_store_available', lambda: True)

    item = _FakeItem(ROOT / nodeid.split('::')[0], nodeid)
    module.pytest_collection_modifyitems(None, [item])

    assert item.get_closest_marker('requires_data') is not None
    assert item.get_closest_marker('skip') is None, '有数据时不得跳过'


def test_offline_guard_warns_on_unregistered_file(monkeypatch):
    module = _conftest_module()
    monkeypatch.setattr(module, 'data_store_available', lambda: True)
    item = _FakeItem(ROOT / 'tests' / 'test_unregistered_probe.py',
                     'tests/test_unregistered_probe.py::test_x')

    with pytest.warns(pytest.PytestWarning, match='未登记'):
        module.pytest_collection_modifyitems(None, [item])

    assert item.get_closest_marker('skip') is None, '未登记只告警，不得跳过'


def test_data_store_available_probe(monkeypatch, tmp_path):
    module = _conftest_module()
    store = tmp_path / 'store'
    quotes = store / 'quotes'
    quotes.mkdir(parents=True)
    monkeypatch.delenv('QUANT_TEST_FORCE_OFFLINE', raising=False)
    monkeypatch.setenv('DATA__LOCAL_STORE_PATH', str(store))

    assert module.data_store_available() is False, '空 quotes 目录不应判为可用'
    (quotes / '000001.SH.parquet').write_bytes(b'')
    assert module.data_store_available() is True
    monkeypatch.setenv('QUANT_TEST_FORCE_OFFLINE', '1')
    assert module.data_store_available() is False, '强制离线开关未生效'
