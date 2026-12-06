"""CI 质量门禁接线测试（覆盖率棘轮 + mypy 棘轮）。

只校验「入口确实接进了 CI」与基线文件可用，不重新跑 mypy / 覆盖率：

- 覆盖率下限必须是正数，且 `--cov` 口径包含迁出后的 `src/usecases`；
- mypy 必须由 `tools/mypy_ratchet.py --check` 执行，基线文件字段自洽；
- `pyproject.toml [tool.mypy] files` 必须覆盖 `src/usecases` 与 `src/advice`，
  否则新目录会从棘轮里静默逃逸。
"""

from __future__ import annotations

import json
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CI = ROOT / '.github' / 'workflows' / 'ci.yml'
PYPROJECT = ROOT / 'pyproject.toml'
BASELINE = ROOT / 'config' / 'mypy_baseline.json'


def _ci_text() -> str:
    return CI.read_text(encoding='utf-8')


def test_coverage_ratchet_wired_with_current_scope():
    text = _ci_text()
    assert '--cov-fail-under=73' in text, 'CI 覆盖率下限未设或与基线不一致'
    assert '--cov=src/usecases' in text, '覆盖率口径漏掉迁出的 src/usecases'
    assert '--cov=src/core' in text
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
