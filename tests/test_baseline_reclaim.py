"""基线可回收检测：可回收 / 失配 / 临时超期 / 正常无告警。

覆盖 ``tools/ruff_blind_except_check.py`` 的 ``classify_entries`` /
``render_reclaim``，并校验 ruff 与 mypy 两个基线都带位置锚点与临时期限。
"""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path

from tools.ruff_blind_except_check import (
    classify_entries,
    reclaim_summary,
    render_reclaim,
)

ROOT = Path(__file__).resolve().parents[1]
RUFF_BASELINE = ROOT / 'config' / 'ruff_blind_except_baseline.json'
MYPY_BASELINE = ROOT / 'config' / 'mypy_baseline.json'
CHECKER = ROOT / 'tools' / 'ruff_blind_except_check.py'


def _ruff_exe() -> str:
    found = shutil.which('ruff')
    if found:
        return found
    suffix = '.exe' if sys.platform == 'win32' else ''
    candidate = Path(sys.executable).with_name(f'ruff{suffix}')
    assert candidate.exists(), 'ruff 未安装，无法校验可回收检测'
    return str(candidate)


def _entries(*, file: str, line: int, anchor: str) -> list[dict[str, object]]:
    return [{'file': file, 'line': line, 'rule': 'BLE001', 'anchor': anchor}]


def test_recyclable_when_source_fixed(tmp_path: Path):
    (tmp_path / 'sample.py').write_text(
        'def f():\n    return 1\n', encoding='utf-8')

    entries = classify_entries(
        _entries(file='sample.py', line=4, anchor='f'), [], tmp_path)

    assert entries[0]['status'] == 'recyclable'
    assert '源码该位置已无裸捕获' in entries[0]['detail']
    assert any('可回收' in line for line in render_reclaim('ruff', entries, date.today()))


def test_mismatch_when_file_or_function_gone(tmp_path: Path):
    (tmp_path / 'sample.py').write_text(
        'def renamed():\n    return 1\n', encoding='utf-8')

    deleted = classify_entries(
        _entries(file='missing.py', line=4, anchor='f'), [], tmp_path)
    renamed = classify_entries(
        _entries(file='sample.py', line=4, anchor='old_func'), [], tmp_path)

    assert deleted[0]['status'] == 'mismatch'
    assert '文件已删除' in deleted[0]['detail']
    assert renamed[0]['status'] == 'mismatch'
    assert '位置失配' in renamed[0]['detail']
    assert any('失配' in line for line in render_reclaim('ruff', renamed, date.today()))


def test_present_when_line_drifted_inside_same_function(tmp_path: Path):
    (tmp_path / 'sample.py').write_text(
        'def f():\n    try:\n        return 1\n    except Exception:\n        return 2\n',
        encoding='utf-8')

    entries = classify_entries(
        _entries(file='sample.py', line=2, anchor='f'),
        _entries(file='sample.py', line=4, anchor='f'),
        tmp_path,
    )

    assert entries[0]['status'] == 'present'
    assert '行号漂移' in entries[0]['detail']


def test_present_when_module_anchor_drifted(tmp_path: Path):
    (tmp_path / 'sample.py').write_text(
        'def f():\n    try:\n        pass\n    except Exception:\n        pass\n',
        encoding='utf-8')

    entries = classify_entries(
        _entries(file='sample.py', line=2, anchor='<module>'),
        _entries(file='sample.py', line=4, anchor='f'),
        tmp_path,
    )

    assert entries[0]['status'] == 'present'
    assert '同文件仍有同规则裸捕获' in entries[0]['detail']


def test_normal_entry_has_no_warning(tmp_path: Path):
    (tmp_path / 'sample.py').write_text(
        'def f():\n    return 1\n', encoding='utf-8')

    entries = classify_entries(
        _entries(file='sample.py', line=2, anchor='f'),
        _entries(file='sample.py', line=2, anchor='f'),
        tmp_path,
    )

    assert entries[0]['status'] == 'present'
    assert render_reclaim('ruff', entries, date.today()) == []
    assert '仍在 1' in reclaim_summary('ruff', entries, date.today())


def test_expired_temporary_warns_without_changing_exit_code(tmp_path: Path):
    (tmp_path / 'sample.py').write_text(
        'def f():\n'
        '    try:\n'
        '        return 1\n'
        '    except Exception:  # noqa: BLE001\n'
        '        return 2\n',
        encoding='utf-8',
    )
    baseline = {
        'measured_at': '2026-12-07',
        'reason': '测试用基线',
        'scope': ['.'],
        'total': 1,
        'by_rule': {'E722': 0, 'BLE001': 1},
        'by_file': {'sample.py': 1},
        'violations': [
            {'file': 'sample.py', 'line': 4, 'rule': 'BLE001', 'anchor': 'f'},
        ],
        'increments_test': {
            'note': '临时条',
            'deadline': '2020-01-01',
            'items': [{'file': 'sample.py', 'line': 4, 'reason': '测试'}],
        },
    }
    path = tmp_path / 'baseline.json'
    path.write_text(json.dumps(baseline, ensure_ascii=False), encoding='utf-8')

    proc = subprocess.run(
        [sys.executable, str(CHECKER), '--reclaim', '--root', str(tmp_path),
         '--baseline', str(path), '--scope', '.', '--ruff', _ruff_exe()],
        cwd=str(ROOT), capture_output=True, text=True, encoding='utf-8', check=False,
    )

    assert proc.returncode == 0, f'临时超期不应改变退出码：{proc.stdout}{proc.stderr}'
    assert '超期' in proc.stdout


def test_baselines_carry_anchor_and_temporary_deadline():
    ruff = json.loads(RUFF_BASELINE.read_text(encoding='utf-8'))
    assert ruff['total'] == len(ruff['violations'])
    assert all(item.get('anchor') for item in ruff['violations'])
    # 临时回写段可以为零（债清后整体移除）；只要存在，就必须带期限。
    increments = {key: value for key, value in ruff.items()
                  if key.startswith('increments_')}
    for section in increments.values():
        assert section['deadline']
        assert all(item.get('deadline') for item in section['items'])

    mypy = json.loads(MYPY_BASELINE.read_text(encoding='utf-8'))
    assert mypy['total_errors'] == len(mypy['violations'])
    assert all(item.get('anchor') for item in mypy['violations'])
    # 临时冻结段可以为零；只要存在，就必须带期限与文件清单。
    temporary = {key: value for key, value in mypy.items()
                 if key.startswith('temporary_')}
    for section in temporary.values():
        assert section['deadline']
        assert section['files']
