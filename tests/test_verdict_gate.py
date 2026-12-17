"""verdict.md 门禁与生成器回归用例（施工图 P1 闭合项）。

覆盖：完整 verdict 通过、缺/非有限 excess_dsr 拒绝、结论三选一、
生成器缺值标 MISSING 且不过门禁、CLI 退出码语义、以及 verdict 模板
已含主判据字段。
"""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from tools import finalize_commit as fc
from tools import verdict_gate as vg

LINEAGE_OK = (
    'lineage_id=' + 'a' * 12 + ' parent_lineage_id=none family_id=fam1 '
    'judge_seq=1 verdict=pass DSR=0.86 n_trials=1 data_end=2026-06-30 '
    'unfreeze=none v3=no_control\n'
    'evidence: ' + json.dumps({
        'K': 90, 'T_eff': 180, 'h': 2, 'K_seg': [30, 30, 30], 'B': 500,
        'batch_key': 'b', 'p_empirical': 0.01, 'M_batch': 1, 'v3_n': 0,
        'veto': 'none', 'diag_missing': 0, 'nw_lag': 6}) + '\n'
)

ROOT = Path(__file__).resolve().parents[1]


def _write(path: Path, text: str) -> Path:
    path.write_text(text, encoding='utf-8')
    return path


def test_selfcheck_all_pass():
    rows = vg.selfcheck()
    assert all(r['pass'] for r in rows), rows


def test_check_verdict_requires_excess_dsr():
    ok = ('- run_id: x\n- 对象: o\n- 本地现状: 已完成\n- 本轮判定: 通过\n'
          '- 关键数字: annual=0.05；excess_dsr=1.2（N=1）\n- 结论: 通过\n')
    assert vg.check_verdict(ok)['all_pass']
    assert vg.check_verdict(ok)['excess_dsr'] == 1.2
    no = ok.replace('excess_dsr=1.2（N=1）', 'dsr=1.2')
    assert not vg.check_verdict(no)['all_pass']
    nan = ok.replace('excess_dsr=1.2', 'excess_dsr=nan')
    assert not vg.check_verdict(nan)['all_pass']


def test_check_verdict_conclusion_three_way():
    base = ('- run_id: x\n- 对象: o\n- 本地现状: 已完成\n- 本轮判定: 通过\n'
            '- 关键数字: excess_dsr=1.2\n- 结论: {}\n')
    assert vg.check_verdict(base.format('有条件通过'))['all_pass']
    assert not vg.check_verdict(base.format('待复核'))['all_pass']


def test_build_verdict_missing_value_fails_gate():
    text = vg.build_verdict(run_id='x', obj='o', local_state='未开始',
                            decision='未执行', n_trials=1)
    assert 'excess_dsr=MISSING' in text
    assert not vg.check_verdict(text)['all_pass']


def test_build_verdict_with_value_passes_gate():
    text = vg.build_verdict(run_id='x', obj='o', local_state='已完成',
                            decision='通过', excess_dsr=1.5, n_trials=3,
                            conclusion='通过')
    assert vg.check_verdict(text)['all_pass']


def test_cli_check_exit_codes(tmp_path: Path):
    good = _write(tmp_path / 'good.md',
                  '- run_id: x\n- 对象: o\n- 本地现状: 已完成\n- 本轮判定: 通过\n'
                  '- 关键数字: excess_dsr=1.2\n- 结论: 通过\n')
    bad = _write(tmp_path / 'bad.md', '- run_id: x\n- 结论: 通过\n')
    py = ROOT / '.venv' / 'Scripts' / 'python.exe'
    exe = str(py) if py.is_file() else sys.executable
    gate = ROOT / 'tools' / 'verdict_gate.py'
    rc_ok = subprocess.run([exe, str(gate), '--check', str(good), '--json'],
                           capture_output=True, text=True).returncode
    rc_bad = subprocess.run([exe, str(gate), '--check', str(bad), '--json'],
                            capture_output=True, text=True).returncode
    assert rc_ok == 0 and rc_bad == 1


def test_verdict_template_has_primary_metric():
    text = (ROOT / 'src' / 'backtest' / 'runner' / 'verdict_template.md'
            ).read_text(encoding='utf-8')
    assert 'excess_dsr' in text
    assert 'RD-1' in text
    assert 'RD-11' in text


def test_verdict_template_matches_current_gate_contract():
    """模板必须与当前生成器、门禁字段和状态码一致，不得保留过期文案。"""
    text = (ROOT / 'src' / 'backtest' / 'runner' / 'verdict_template.md'
            ).read_text(encoding='utf-8')
    header = text.split('## 1.', 1)[0]
    for field in vg.REQUIRED_FIELDS:
        assert vg._has(header, field), f'模板表头缺必填字段：{field}'
    # 生成器与门禁均已存在，旧的「暂无生成器」说明必须删除。
    assert '暂无' not in text
    assert 'tools/verdict_gate.py --generate' in text
    assert 'tools/verdict_gate.py --check' in text
    assert '--check-repo' in text
    # 状态码与当前门禁同源：回测结论三选一、L3 verdict、data_basis.status。
    for code in ('通过', '不通过', '有条件通过'):
        assert code in text, f'模板缺结论状态码：{code}'
    for code in ('pass', 'eliminate', 'suspend'):
        assert code in text, f'模板缺 L3 verdict 状态码：{code}'
    for status in ('recorded', 'bound', 'unknown'):
        assert status in text, f'模板缺 data_basis.status 状态码：{status}'


def test_template_filled_with_valid_values_passes_gate():
    """模板补齐六项必填后能与 verdict_gate 对齐（含结论带说明的写法）。"""
    text = (ROOT / 'src' / 'backtest' / 'runner' / 'verdict_template.md'
            ).read_text(encoding='utf-8')
    filled = (text
              .replace('- run_id：', '- run_id：demo_run')
              .replace('- 对象：', '- 对象：etf_base')
              .replace('- 本地现状：', '- 本地现状：已跑通')
              .replace('- 本轮判定：', '- 本轮判定：通过')
              .replace('excess_dsr=<值>', 'excess_dsr=0.97')
              .replace('- 结论（三选一）：**通过 / 不通过 / 有条件通过**',
                       '- 结论（三选一）：通过'))
    assert vg.check_verdict(filled)['all_pass']


def test_append_finalize_row_blocks_verdict_without_excess_dsr(tmp_path: Path):
    """P1 验收：缺 excess_dsr 的 verdict，写入账本时被拒绝且不落行。"""
    from tools.task_ledger import append_finalize_row
    ledger = tmp_path / 'ledger.csv'
    bad = _write(tmp_path / 'verdict.md', '- run_id: x\n- 结论: 通过\n')
    try:
        append_finalize_row(ledger, commit='abcdef1234567890', verdict=bad)
    except RuntimeError as exc:
        assert '拒绝写入账本' in str(exc)
    else:
        raise AssertionError('缺 excess_dsr 的 verdict 应被拒绝')
    assert not ledger.is_file()


def test_append_finalize_row_passes_valid_verdict(tmp_path: Path):
    """合法 verdict 可入账，note 留 verdict_gate=pass 供复核。"""
    import csv as _csv

    from tools.task_ledger import append_finalize_row
    ledger = tmp_path / 'ledger.csv'
    good = _write(
        tmp_path / 'verdict.md',
        '- run_id: x\n- 对象: o\n- 本地现状: 已完成\n- 本轮判定: 通过\n'
        '- 关键数字: excess_dsr=1.2\n- 结论: 通过\n')
    state = append_finalize_row(ledger, commit='abcdef1234567890', verdict=good)
    assert state != 'duplicate'
    rows = list(_csv.DictReader(ledger.open(encoding='utf-8-sig', newline='')))
    assert len(rows) == 1
    assert 'verdict_gate=pass(excess_dsr=1.2)' in rows[0]['note']


def test_lineage_schema_is_single_source():
    report = vg.check_verdict(LINEAGE_OK)
    assert report['schema'] == 'l3-lineage'
    assert report['all_pass']
    assert report['excess_dsr'] == 0.86
    # 委派 l3_lineage_check：DSR<0.85 的 pass 必须被 RD-11 判据拒绝。
    assert not vg.check_verdict(LINEAGE_OK.replace('DSR=0.86', 'DSR=0.80'))[
        'all_pass']
    # 缺 evidence 行同样拒绝，而不是落回回测模板。
    broken = LINEAGE_OK.split('\n', 1)[0] + '\n'
    assert not vg.check_verdict(broken)['all_pass']


def test_check_repo_scans_lineage_dir(tmp_path: Path):
    good = tmp_path / 'a'
    good.mkdir()
    (good / 'verdict.md').write_text(LINEAGE_OK, encoding='utf-8')
    reports = vg.check_repo(tmp_path)
    assert len(reports) == 1 and reports[0]['all_pass']
    (good / 'verdict.md').write_text(
        LINEAGE_OK.replace('DSR=0.86', 'DSR=0.70'), encoding='utf-8')
    assert not vg.check_repo(tmp_path)[0]['all_pass']


def test_finalize_commit_gate_rejects_bad_verdict(tmp_path: Path, monkeypatch):
    (tmp_path / 'verdict.md').write_text('bad verdict\n', encoding='utf-8')
    monkeypatch.setattr(fc, 'ROOT', tmp_path)
    change = fc.Change('M', 'verdict.md')
    with pytest.raises(fc.FinalizeError):
        fc.check_selected_verdicts([change])


def test_finalize_commit_gate_accepts_lineage_verdict(tmp_path: Path,
                                                     monkeypatch):
    (tmp_path / 'verdict.md').write_text(LINEAGE_OK, encoding='utf-8')
    monkeypatch.setattr(fc, 'ROOT', tmp_path)
    fc.check_selected_verdicts([fc.Change('A', 'verdict.md')])
