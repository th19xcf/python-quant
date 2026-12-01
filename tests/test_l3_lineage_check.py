"""L3 lineage 机械校验（tools/l3_lineage_check.py）的回归测试。

覆盖：
1. 合法两条 verdict（judge_seq 1/2）；
2. 同一 lineage 超过 2 条、judge_seq 重复、schema 非法；
3. 历史 verdict（无 schema）忽略；
4. 预注册：已淘汰拒绝、挂起且配额未用尽放行、配额已用尽拒绝；
5. CLI 退出码：--check / --spec-hash / --preregister。
"""

import json

from tools import l3_lineage_check as l3

L1 = 'a' * 12
L2 = 'b' * 12


def _write(root, name, lineage, seq, verdict, *, dsr=0.86, n_trials=3,
           parent='none'):
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        f'lineage_id={lineage} parent_lineage_id={parent} judge_seq={seq} '
        f'verdict={verdict} DSR={dsr} n_trials={n_trials}\n# body\n',
        encoding='utf-8',
    )
    return path


def _records(root):
    records, errors = l3.load_verdicts(root)
    return records, l3.validate(records, errors)


def test_valid_two_judges(tmp_path):
    _write(tmp_path, 'a/verdict.md', L1, 1, 'suspend')
    _write(tmp_path, 'b/verdict.md', L1, 2, 'pass')
    records, errors = _records(tmp_path)
    assert len(records) == 2
    assert errors == []


def test_third_verdict_rejected(tmp_path):
    _write(tmp_path, 'a/verdict.md', L1, 1, 'suspend')
    _write(tmp_path, 'b/verdict.md', L1, 2, 'eliminate')
    _write(tmp_path, 'c/verdict.md', L1, 1, 'pass')
    _, errors = _records(tmp_path)
    assert any('超过上限' in message for message in errors)


def test_duplicate_judge_seq(tmp_path):
    _write(tmp_path, 'a/verdict.md', L1, 1, 'suspend')
    _write(tmp_path, 'b/verdict.md', L1, 1, 'pass')
    _, errors = _records(tmp_path)
    assert any('judge_seq 重复' in message for message in errors)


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


def test_preregister_rejected_for_eliminated():
    records = [l3.Verdict(path=None, lineage_id=L1, parent_lineage_id='none',
                           judge_seq=1, verdict='eliminate', dsr=0.7,
                           n_trials=3)]
    allowed, reason = l3.preregister_status(L1, records)
    assert allowed is False
    assert '终局判决 eliminate' in reason


def test_preregister_allowed_for_suspended_with_quota_unused():
    records = [l3.Verdict(path=None, lineage_id=L1, parent_lineage_id='none',
                           judge_seq=1, verdict='suspend', dsr=0.82,
                           n_trials=3)]
    allowed, reason = l3.preregister_status(L1, records)
    assert allowed is True
    assert '配额未用尽' in reason


def test_preregister_rejected_when_quota_used():
    records = [
        l3.Verdict(path=None, lineage_id=L1, parent_lineage_id='none',
                   judge_seq=1, verdict='suspend', dsr=0.82, n_trials=3),
        l3.Verdict(path=None, lineage_id=L1, parent_lineage_id='none',
                   judge_seq=2, verdict='suspend', dsr=0.83, n_trials=3),
    ]
    allowed, reason = l3.preregister_status(L1, records)
    assert allowed is False
    assert '配额已用尽' in reason


def test_cli_check_ok(tmp_path):
    _write(tmp_path, 'a/verdict.md', L1, 1, 'pass')
    assert l3.main(['--dir', str(tmp_path), '--check']) == 0


def test_cli_spec_hash_rejected_for_eliminated(tmp_path, capsys):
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
