"""tools/related_tests.py 的映射规则与保守兜底契约测试。"""

from __future__ import annotations

from pathlib import Path

from tools.related_tests import select_tests


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8')


def test_changed_module_maps_by_exact_import(tmp_path: Path) -> None:
    _write(tmp_path / 'src' / 'advice' / 'factor_panel.py', '')
    _write(tmp_path / 'tests' / 'test_factor_panel_truncation.py',
           'from src.advice.factor_panel import compute_factor_panel\n')
    _write(tmp_path / 'tests' / 'test_unrelated.py', 'import os\n')

    targets, notes = select_tests(tmp_path, ['src/advice/factor_panel.py'])

    assert targets == ['tests/test_factor_panel_truncation.py']
    assert notes == []


def test_new_module_in_package_maps_by_parent_import(tmp_path: Path) -> None:
    _write(tmp_path / 'src' / 'advice' / 'new_module.py', '')
    _write(tmp_path / 'tests' / 'test_advice_panel.py',
           'from src.advice.factor_panel import compute_factor_panel\n')

    targets, notes = select_tests(tmp_path, ['src/advice/new_module.py'])

    assert targets == ['tests/test_advice_panel.py']
    assert notes == []


def test_changed_test_file_runs_itself(tmp_path: Path) -> None:
    _write(tmp_path / 'tests' / 'test_target.py', '')

    targets, notes = select_tests(tmp_path, ['tests/test_target.py'])

    assert targets == ['tests/test_target.py']
    assert notes == []


def test_unmapped_code_falls_back_to_whole_suite(tmp_path: Path) -> None:
    _write(tmp_path / 'src' / 'advice' / 'lonely.py', '')
    _write(tmp_path / 'tests' / 'test_unrelated.py', 'import os\n')

    targets, notes = select_tests(tmp_path, ['src/advice/lonely.py'])

    assert targets == ['tests']
    assert notes and 'lonely.py' in notes[0]


def test_root_config_falls_back_to_whole_suite(tmp_path: Path) -> None:
    _write(tmp_path / 'tests' / 'test_unrelated.py', 'import os\n')

    targets, notes = select_tests(tmp_path, ['pyproject.toml'])

    assert targets == ['tests']
    assert notes


def test_docs_and_data_changes_do_not_trigger_tests(tmp_path: Path) -> None:
    targets, notes = select_tests(tmp_path, ['docs/方案.md', 'work/records.csv'])

    assert targets == []
    assert notes == []
