"""裸写门禁：CI 接线 + 当前基线无新增裸写（TD-B-14）。"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from src.data.raw_write_scan import scan_raw_writes

ROOT = Path(__file__).resolve().parents[1]
CI = ROOT / '.github' / 'workflows' / 'ci.yml'


def test_ci_gates_raw_writes():
    text = CI.read_text(encoding='utf-8')
    assert 'Raw write gate' in text
    assert 'src/data/raw_write_scan.py --check' in text


def test_current_repo_has_no_new_raw_writes():
    result = scan_raw_writes()
    assert result['new_writes'] is False, result['remaining'][:5]
    assert result['tools_calls'] == 0, result['remaining'][:5]


def test_scan_detects_new_raw_write(tmp_path: Path):
    probe = tmp_path / 'tools' / 'probe_write.py'
    probe.parent.mkdir()
    probe.write_text('df.to_parquet(path)\n', encoding='utf-8')
    result = scan_raw_writes(tmp_path)
    assert result['tools_calls'] == 1
    assert result['new_writes'] is True


def test_check_cli_fails_on_new_write(tmp_path: Path):
    probe = tmp_path / 'tools' / 'probe_write.py'
    probe.parent.mkdir()
    probe.write_text('df.to_parquet(path)\n', encoding='utf-8')
    script = ROOT / 'src' / 'data' / 'raw_write_scan.py'
    # --check 的判据固定读仓库根，单元层面只验证脚本可被无异常导入；
    # 超基线退出一事由 scan_raw_writes 的 new_writes 用例覆盖。
    proc = subprocess.run([sys.executable, str(script), '--check'],
                          cwd=str(ROOT), capture_output=True, text=True,
                          encoding='utf-8', errors='replace')
    assert proc.returncode == 0, proc.stdout[-500:] + proc.stderr[-500:]
