"""L3 lineage 机械校验（tools/l3_lineage_check.py）的回归测试。"""

import json

from tools import l3_lineage_check as l3

L1 = 'a' * 12
L2 = 'b' * 12
FAM = 'fam1'
D1 = '2026-06-30'
D2 = '2026-12-31'


def _write_verdict(root, name, lineage, seq, verdict, *, family=FAM,
                   dsr=0.86, n_trials=1, data_end=D1, unfreeze='none',
                   K=40, T_eff=80, p=0.01, M_batch=1, veto='none',
                   diag=0, parent='none', nw_lag=6):
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    first = (f'lineage_id={lineage} parent_lineage_id={parent} '
             f'family_id={family} judge_seq={seq} verdict={verdict} '
             f'DSR={dsr} n_trials={n_trials} data_end={data_end} '
             f'unfreeze={unfreeze}')
    evidence = {'K': K, 'T_eff': T_eff, 'p_empirical': p,
                'M_batch': M_batch, 'veto': veto, 'diag_missing': diag,
                'nw_lag': nw_lag}
    path.write_text(first + '\nevidence: ' + json.dumps(evidence) + '\n',
                    encoding='utf-8')
    return path


def _write_ledger(tmp_path, rows):
    path = tmp_path / 'families.json'
    path.write_text(json.dumps({'schema_version': 1, 'trials': rows}),
                    encoding='utf-8')
    return path


def _write_accepted(tmp_path, signals=None):
    path = tmp_path / 'accepted_signals.json'
    path.write_text(json.dumps({'schema_version': 1,
                                'signals': signals or []}),
                    encoding='utf-8')
    return path


def _trial(lineage=L1, family=FAM, n_seq=1):
    return {'family_id': family, 'lineage_id': lineage, 'n_seq': n_seq,
            'spec_hash': 'a' * 64, 'prereg_at': D1, 'status': 'passed'}


def _records(root):
    return l3.load_verdicts(root, explicit=True)


def test_valid_pass_and_ledger(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass')
    ledger = l3.load_families(_write_ledger(tmp_path, [_trial()]))
    records, errors = _records(evidence)
    assert l3.validate(records, errors, ledger) == []


def test_non_schema_new_verdict_is_error(tmp_path):
    evidence = tmp_path / 'evidence'
    path = evidence / 'new' / 'verdict.md'
    path.parent.mkdir(parents=True)
    path.write_text('# 标题\n\n结论：通过\n', encoding='utf-8')
    _, errors = _records(evidence)
    assert any('不是 lineage schema' in message for message in errors)


def test_missing_evidence_line_is_error(tmp_path):
    evidence = tmp_path / 'evidence'
    path = evidence / 'bad' / 'verdict.md'
    path.parent.mkdir(parents=True)
    path.write_text(
        f'lineage_id={L1} parent_lineage_id=none family_id={FAM} '
        f'judge_seq=1 verdict=pass DSR=0.86 n_trials=1 data_end={D1} '
        'unfreeze=none\n', encoding='utf-8')
    _, errors = _records(evidence)
    assert any('第二行必须是 evidence' in message for message in errors)


def test_third_verdict_rejected(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'suspend',
                   unfreeze='extend_K30_judge2', K=10, dsr=0.82)
    _write_verdict(evidence, 'b/verdict.md', L1, 2, 'eliminate',
                   unfreeze='extend_K30_judge2', K=35, dsr=0.78,
                   data_end=D2)
    _write_verdict(evidence, 'c/verdict.md', L1, 1, 'pass', K=40)
    ledger = l3.load_families(_write_ledger(tmp_path, [_trial()]))
    records, errors = _records(evidence)
    errors = l3.validate(records, errors, ledger)
    assert any('超过上限' in message for message in errors)


def test_duplicate_judge_seq(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'suspend',
                   unfreeze='extend_K30_judge2', K=10, dsr=0.82)
    _write_verdict(evidence, 'b/verdict.md', L1, 1, 'pass')
    ledger = l3.load_families(_write_ledger(tmp_path, [_trial()]))
    records, errors = _records(evidence)
    errors = l3.validate(records, errors, ledger)
    assert any('judge_seq 重复' in message for message in errors)


def test_unfreeze_mismatch(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'suspend',
                   unfreeze='extend_K30_judge2', K=10, dsr=0.82)
    _write_verdict(evidence, 'b/verdict.md', L1, 2, 'eliminate',
                   unfreeze='extend_data', K=35, dsr=0.78, data_end=D2)
    ledger = l3.load_families(_write_ledger(tmp_path, [_trial()]))
    records, errors = _records(evidence)
    errors = l3.validate(records, errors, ledger)
    assert any('unfreeze 与 judge_seq=1 不一致' in message for message in errors)


def test_seq2_requires_new_data(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'suspend',
                   unfreeze='extend_data', K=40, dsr=0.82, p=0.2)
    _write_verdict(evidence, 'b/verdict.md', L1, 2, 'eliminate',
                   unfreeze='extend_data', K=40, dsr=0.78, p=0.2,
                   data_end=D1)
    ledger = l3.load_families(_write_ledger(tmp_path, [_trial()]))
    records, errors = _records(evidence)
    errors = l3.validate(records, errors, ledger)
    assert any('extend_data 要求 data_end 或 K 严格增加' in message
               for message in errors)


def test_pass_requires_p_and_veto(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass', p=0.2)
    ledger = l3.load_families(_write_ledger(tmp_path, [_trial()]))
    records, errors = _records(evidence)
    errors = l3.validate(records, errors, ledger)
    assert any('pass 不满足' in message for message in errors)


def test_family_ntrials_mismatch(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass', n_trials=2)
    ledger = l3.load_families(_write_ledger(tmp_path, [_trial()]))
    records, errors = _records(evidence)
    errors = l3.validate(records, errors, ledger)
    assert any('n_trials=2' in message for message in errors)


def test_suspend_extend_k30_requires_small_k(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'suspend',
                   unfreeze='extend_K30_judge2', K=40, dsr=0.82)
    ledger = l3.load_families(_write_ledger(tmp_path, [_trial()]))
    records, errors = _records(evidence)
    errors = l3.validate(records, errors, ledger)
    assert any('extend_K30_judge2 但 K>=30' in message for message in errors)


def test_canonical_hash_and_preregister_cli(tmp_path, capsys):
    spec = {'ic': {'universe': 'PIT'}, 'groups': 10, 'h': 1}
    spec_hash = l3.canonical_spec_hash(spec)
    payload = {'family_id': FAM, 'spec': spec, 'spec_hash': spec_hash}
    path = tmp_path / 'spec.json'
    path.write_text(json.dumps(payload), encoding='utf-8')
    ledger = _write_ledger(tmp_path, [])
    accepted = _write_accepted(tmp_path)
    rc = l3.main(['--preregister', str(path), '--families', str(ledger),
                  '--accepted', str(accepted)])
    assert rc == 0
    assert '预期 n_seq=1' in capsys.readouterr().out


def test_preregister_hash_mismatch(tmp_path, capsys):
    payload = {'family_id': FAM, 'spec': {'h': 1}, 'spec_hash': 'a' * 64}
    path = tmp_path / 'spec.json'
    path.write_text(json.dumps(payload), encoding='utf-8')
    ledger = _write_ledger(tmp_path, [])
    accepted = _write_accepted(tmp_path)
    rc = l3.main(['--preregister', str(path), '--families', str(ledger),
                  '--accepted', str(accepted)])
    assert rc == 1
    assert '重算不一致' in capsys.readouterr().out


def test_preregister_rejects_existing_lineage(tmp_path, capsys):
    spec = {'h': 1}
    spec_hash = l3.canonical_spec_hash(spec)
    payload = {'family_id': FAM, 'spec': spec, 'spec_hash': spec_hash}
    path = tmp_path / 'spec.json'
    path.write_text(json.dumps(payload), encoding='utf-8')
    lineage = spec_hash[:12]
    ledger = _write_ledger(tmp_path, [_trial(lineage=lineage)])
    accepted = _write_accepted(tmp_path)
    rc = l3.main(['--preregister', str(path), '--families', str(ledger),
                  '--accepted', str(accepted)])
    assert rc == 2
    assert '拒绝' in capsys.readouterr().out


def test_cli_verdict_seq2_allowed(tmp_path, capsys):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'suspend',
                   unfreeze='extend_K30_judge2', K=10, dsr=0.82)
    candidate = _write_verdict(tmp_path, 'candidate.md', L1, 2, 'eliminate',
                               unfreeze='extend_K30_judge2', K=35,
                               dsr=0.78, data_end=D2)
    ledger = _write_ledger(tmp_path, [_trial()])
    accepted = _write_accepted(tmp_path)
    rc = l3.main(['--dir', str(evidence), '--verdict', str(candidate),
                  '--judge-seq', '2', '--families', str(ledger),
                  '--accepted', str(accepted)])
    assert rc == 0
    assert '允许' in capsys.readouterr().out


def test_accepted_manifest_validation(tmp_path):
    bad = tmp_path / 'accepted.json'
    bad.write_text(json.dumps({'signals': [{'name': 'x'}]}), encoding='utf-8')
    errors = l3.validate_accepted(bad)
    assert any('缺字段' in message for message in errors)
