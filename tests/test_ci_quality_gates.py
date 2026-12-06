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

import json
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CI = ROOT / '.github' / 'workflows' / 'ci.yml'
PYPROJECT = ROOT / 'pyproject.toml'
BASELINE = ROOT / 'config' / 'mypy_baseline.json'
RUFF_BASELINE = ROOT / 'config' / 'ruff_blind_except_baseline.json'
RUFF_CHECKER = ROOT / 'tools' / 'ruff_blind_except_check.py'


def _ci_text() -> str:
    return CI.read_text(encoding='utf-8')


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
