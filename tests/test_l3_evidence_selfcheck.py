"""L3 判决证据自洽性自检工具回归用例。

覆盖：四份正式判决逐案全 pass、只读性（不改冻结产物）、
以及 spec_hash / DSR 被篡改时能被抓出。
"""
from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path

from tools import l3_evidence_selfcheck as sc
from tools.l3_contract import canonical_spec_hash


def _frozen_digests(d: Path) -> dict[str, str]:
    names = ('evidence.json', 'run_summary.json', 'preregistration.json', 'verdict.md')
    return {
        n: hashlib.sha256((d / n).read_bytes()).hexdigest()
        for n in names if (d / n).is_file()
    }


def test_formal_verdicts_all_pass():
    for name in sc.FORMAL_DIRS:
        d = sc.ROOT / 'docs' / 'evidence' / name
        report = sc.check_dir(d)
        assert report['all_pass'], f'{name} 自检失败：{report["failed"]}'
        cases = {it['case'] for it in report['checks']}
        assert {'spec_hash', 'dsr_recompute', 'empirical_p', 'state_gate',
                'calibration_gate'} <= cases
        # 校准门禁四行 + N=1 零基准逐行通过。
        gate = next(it for it in report['checks'] if it['case'] == 'calibration_gate')
        assert len(gate['rows']) == 5 and all(r['pass'] for r in gate['rows'])


def test_check_dir_is_read_only(tmp_path: Path):
    """核验过程不得改动已冻结产物（calibration_check.json 只在 main --apply 写）。"""
    src = sc.ROOT / 'docs' / 'evidence' / '4eee68f6a610_2026-12-11'
    d = tmp_path / 'ev'
    d.mkdir()
    for name in ('evidence.json', 'run_summary.json', 'preregistration.json',
                 'verdict.md', 'equity_curve.csv', 'drawdown.json'):
        if (src / name).is_file():
            (d / name).write_bytes((src / name).read_bytes())
    # equity_curve 路径是绝对路径，指向源目录，核验仍可读。
    before = _frozen_digests(d)
    sc.check_dir(d)
    assert _frozen_digests(d) == before
    assert not (d / sc.CHECK_NAME).exists()


def test_tampered_spec_hash_is_detected(tmp_path: Path):
    """prereg.spec 被改而 spec_hash 未同步时，spec_hash 项应判失败。"""
    src = sc.ROOT / 'docs' / 'evidence' / 'a8b43d5da8fd_2026-12-04'
    d = tmp_path / 'ev'
    d.mkdir()
    for name in ('evidence.json', 'run_summary.json', 'preregistration.json',
                 'verdict.md'):
        (d / name).write_bytes((src / name).read_bytes())
    pre = json.loads((d / 'preregistration.json').read_text(encoding='utf-8'))
    spec = copy.deepcopy(pre['spec'])
    spec['hold_period_h'] = spec.get('hold_period_h', 21) + 1
    assert canonical_spec_hash(spec) != pre['spec_hash']  # 前提：确实改出了不同 hash
    pre['spec'] = spec
    (d / 'preregistration.json').write_text(json.dumps(pre), encoding='utf-8')

    report = sc.check_dir(d)
    item = next(it for it in report['checks'] if it['case'] == 'spec_hash')
    assert item['pass'] is False
    assert 'spec_hash' in report['failed']


def test_classify_mismatch_is_detected(tmp_path: Path):
    """落盘 state 与固定门槛不符时，state_gate 项应判失败。"""
    src = sc.ROOT / 'docs' / 'evidence' / '495d58a5c8ab_2026-12-11'
    d = tmp_path / 'ev'
    d.mkdir()
    for name in ('evidence.json', 'run_summary.json', 'preregistration.json',
                 'verdict.md'):
        (d / name).write_bytes((src / name).read_bytes())
    rs = json.loads((d / 'run_summary.json').read_text(encoding='utf-8'))
    rs['state'] = 'STATISTICAL_PASS'  # DSR=0.2764 实际应 ELIMINATED
    (d / 'run_summary.json').write_text(json.dumps(rs), encoding='utf-8')

    report = sc.check_dir(d)
    item = next(it for it in report['checks'] if it['case'] == 'state_gate')
    assert item['pass'] is False
