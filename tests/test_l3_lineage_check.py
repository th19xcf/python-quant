"""L3 lineage 机械校验（tools/l3_lineage_check.py）的回归测试。

覆盖：
1. 合法两条 verdict（judge_seq 1/2、unfreeze 相等）；
2. 同一 lineage 超过 2 条、judge_seq 重复、schema 非法、unfreeze 不一致；
3. 历史 verdict（无 schema）忽略；
4. 预注册：任何已存在 lineage 一律拒绝，新 lineage 放行；
5. 重判（--verdict --judge-seq 2）：仅挂起且配额未用尽放行；
6. CLI 退出码。
"""

import json

from tools import l3_lineage_check as l3

L1 = 'a' * 12
L2 = 'b' * 12
DATA_END = '2026-12-31'


def _write(root, name, lineage, seq, verdict, *, dsr=0.86, n_trials=3,
           parent='none', unfreeze='none', data_end=DATA_END):
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        f'lineage_id={lineage} parent_lineage_id={parent} judge_seq={seq} '
        f'verdict={verdict} DSR={dsr} n_trials={n_trials} '
        f'data_end={data_end} unfreeze={unfreeze}\n# body\n',
        encoding='utf-8',
    )
    return path


def _candidate(tmp_path, lineage, seq, verdict, *, unfreeze='none'):
    return _write(tmp_path, f'candidate_{seq}.md', lineage, seq, verdict,
                  unfreeze=unfreeze)


def _records(root):
    records, errors = l3.load_verdicts(root)
    return records, l3.validate(records, errors)


def test_valid_two_judges(tmp_path):
    _write(tmp_path, 'a/verdict.md', L1, 1, 'suspend', unfreeze='extend_K30_judge2')
    _write(tmp_path, 'b/verdict.md', L1, 2, 'pass', unfreeze='extend_K30_judge2')
    records, errors = _records(tmp_path)
    assert len(records) == 2
    assert errors == []


def test_third_verdict_rejected(tmp_path):
    _write(tmp_path, 'a/verdict.md', L1, 1, 'suspend', unfreeze='extend_K30_judge2')
    _write(tmp_path, 'b/verdict.md', L1, 2, 'eliminate',
           unfreeze='extend_K30_judge2')
    _write(tmp_path, 'c/verdict.md', L1, 1, 'pass')
    _, errors = _records(tmp_path)
    assert any('超过上限' in message for message in errors)


def test_duplicate_judge_seq(tmp_path):
    _write(tmp_path, 'a/verdict.md', L1, 1, 'suspend', unfreeze='extend_K30_judge2')
    _write(tmp_path, 'b/verdict.md', L1, 1, 'pass')
    _, errors = _records(tmp_path)
    assert any('judge_seq 重复' in message for message in errors)


def test_unfreeze_mismatch(tmp_path):
    _write(tmp_path, 'a/verdict.md', L1, 1, 'suspend', unfreeze='extend_K30_judge2')
    _write(tmp_path, 'b/verdict.md', L1, 2, 'eliminate', unfreeze='other')
    _, errors = _records(tmp_path)
    assert any('unfreeze' in message and '不一致' in message for message in errors)


def test_judge_seq2_without_first(tmp_path):
    _write(tmp_path, 'a/verdict.md', L1, 2, 'pass')
    _, errors = _records(tmp_path)
    assert any('缺 judge_seq=1' in message for message in errors)


def test_judge_seq2_suspend_rejected(tmp_path):
    _write(tmp_path, 'a/verdict.md', L1, 1, 'suspend', unfreeze='extend_K30_judge2')
    _write(tmp_path, 'b/verdict.md', L1, 2, 'suspend',
           unfreeze='extend_K30_judge2')
    _, errors = _records(tmp_path)
    assert any('不得再判 suspend' in message for message in errors)


def test_suspend_without_unfreeze_rejected(tmp_path):
    _write(tmp_path, 'a/verdict.md', L1, 1, 'suspend')
    _, errors = _records(tmp_path)
    assert any('必须写非 none 的 unfreeze' in message for message in errors)


def test_pass_with_unfreeze_rejected(tmp_path):
    _write(tmp_path, 'a/verdict.md', L1, 1, 'pass', unfreeze='extend_K30_judge2')
    _, errors = _records(tmp_path)
    assert any('judge_seq=1 的 pass/eliminate 的 unfreeze 必须为 none' in message
               for message in errors)


def test_malformed_schema(tmp_path):
    path = tmp_path / 'bad' / 'verdict.md'
    path.parent.mkdir(parents=True)
    path.write_text('lineage_id=xyz judge_seq=3 verdict=maybe\n', encoding='utf-8')
    _, errors = _records(tmp_path)
    assert any('schema 不合法' in message for message in errors)


def test_old_verdict_without_schema_ignored(tmp_path):
    path = tmp_path / 'old' / 'verdict.md'
    path.parent.mkdir(parents=True)
    path.write_text('# Verdict：L3\n\n- 结论：淘汰\n', encoding='utf-8')
    records, errors = _records(tmp_path)
    assert records == []
    assert errors == []


def test_preregister_allows_new_lineage():
    allowed, reason = l3.preregister_status(L1, [])
    assert allowed is True
    assert '新 lineage' in reason


def test_preregister_rejects_eliminated():
    records = [l3.Verdict(path=None, lineage_id=L1, parent_lineage_id='none',
                           judge_seq=1, verdict='eliminate', dsr=0.7,
                           n_trials=3, data_end=DATA_END, unfreeze='none')]
    allowed, _ = l3.preregister_status(L1, records)
    assert allowed is False


def test_preregister_rejects_suspended():
    records = [l3.Verdict(path=None, lineage_id=L1, parent_lineage_id='none',
                           judge_seq=1, verdict='suspend', dsr=0.82,
                           n_trials=3, data_end=DATA_END,
                           unfreeze='extend_K30_judge2')]
    allowed, _ = l3.preregister_status(L1, records)
    assert allowed is False


def test_verdict_seq2_allowed_when_suspended_unused():
    records = [l3.Verdict(path=None, lineage_id=L1, parent_lineage_id='none',
                           judge_seq=1, verdict='suspend', dsr=0.82,
                           n_trials=3, data_end=DATA_END,
                           unfreeze='extend_K30_judge2')]
    allowed, reason = l3.verdict_status(L1, 2, 'extend_K30_judge2', records)
    assert allowed is True
    assert '配额未用尽' in reason


def test_verdict_seq2_rejected_when_quota_used():
    records = [
        l3.Verdict(path=None, lineage_id=L1, parent_lineage_id='none',
                   judge_seq=1, verdict='suspend', dsr=0.82, n_trials=3,
                   data_end=DATA_END, unfreeze='extend_K30_judge2'),
        l3.Verdict(path=None, lineage_id=L1, parent_lineage_id='none',
                   judge_seq=2, verdict='eliminate', dsr=0.82, n_trials=3,
                   data_end=DATA_END, unfreeze='extend_K30_judge2'),
    ]
    allowed, reason = l3.verdict_status(L1, 2, 'extend_K30_judge2', records)
    assert allowed is False
    assert '已用尽' in reason


def test_verdict_seq2_rejected_on_unfreeze_mismatch():
    records = [l3.Verdict(path=None, lineage_id=L1, parent_lineage_id='none',
                           judge_seq=1, verdict='suspend', dsr=0.82,
                           n_trials=3, data_end=DATA_END,
                           unfreeze='extend_K30_judge2')]
    allowed, reason = l3.verdict_status(L1, 2, 'other', records)
    assert allowed is False
    assert '不一致' in reason


def test_verdict_seq1_rejected_when_lineage_exists():
    records = [l3.Verdict(path=None, lineage_id=L1, parent_lineage_id='none',
                           judge_seq=1, verdict='pass', dsr=0.9, n_trials=3,
                           data_end=DATA_END, unfreeze='none')]
    allowed, _ = l3.verdict_status(L1, 1, 'none', records)
    assert allowed is False


def test_cli_check_ok(tmp_path):
    _write(tmp_path, 'a/verdict.md', L1, 1, 'pass')
    assert l3.main(['--dir', str(tmp_path), '--check']) == 0


def test_cli_spec_hash_rejected_for_existing(tmp_path, capsys):
    _write(tmp_path, 'a/verdict.md', L1, 1, 'eliminate')
    rc = l3.main(['--dir', str(tmp_path), '--spec-hash', L1 + 'c' * 52])
    assert rc == 2
    assert '拒绝' in capsys.readouterr().out


def test_cli_preregister_json_rejected(tmp_path, capsys):
    _write(tmp_path, 'a/verdict.md', L1, 1, 'eliminate')
    spec = tmp_path / 'spec.json'
    spec.write_text(json.dumps({'spec_hash': L1 + 'd' * 52}), encoding='utf-8')
    rc = l3.main(['--dir', str(tmp_path), '--preregister', str(spec)])
    assert rc == 2
    assert '拒绝' in capsys.readouterr().out


def test_cli_verdict_seq2_allowed(tmp_path, capsys):
    evidence = tmp_path / 'evidence'
    _write(evidence, 'a/verdict.md', L1, 1, 'suspend', unfreeze='extend_K30_judge2')
    candidate = _candidate(tmp_path, L1, 2, 'eliminate',
                           unfreeze='extend_K30_judge2')
    rc = l3.main(['--dir', str(evidence), '--verdict', str(candidate),
                  '--judge-seq', '2'])
    assert rc == 0
    assert '允许' in capsys.readouterr().out


def test_cli_verdict_seq2_rejected_after_eliminate(tmp_path, capsys):
    evidence = tmp_path / 'evidence'
    _write(evidence, 'a/verdict.md', L1, 1, 'eliminate')
    candidate = _candidate(tmp_path, L1, 2, 'pass')
    rc = l3.main(['--dir', str(evidence), '--verdict', str(candidate),
                  '--judge-seq', '2'])
    assert rc == 2
    assert '拒绝' in capsys.readouterr().out
