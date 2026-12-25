"""L3 lineage 机械校验（tools/l3_lineage_check.py）的回归测试。"""

import json

import pytest

from tools import l3_lineage_check as l3

L1 = 'a' * 12
L2 = 'b' * 12
FAM = 'fam1'
BATCH = 'batch-1'
D1 = '2026-06-30'
D2 = '2026-12-31'
ACCEPTED = {
    'seq': 1,
    'lineage_id': L2,
    'name': 'accepted-signal',
    'signal_definition': 'demo',
    'holdings_series_path': 'config/demo_holdings.csv',
    'ic_series_path': 'config/demo_ic.csv',
    'accepted_date': D1,
}


def _write_verdict(root, name, lineage, seq, verdict, *, family=FAM,
                   dsr=0.86, n_trials=1, data_end=D1, unfreeze='none',
                   v3='compared', K=90, T_eff=180, h=2, K_seg=None, B=500,
                   batch_key=BATCH, p=0.01, M_batch=1, v3_n=1, veto='none',
                   diag=0, parent='none', nw_lag=6, sample_limited=None):
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    first = (f'lineage_id={lineage} parent_lineage_id={parent} '
             f'family_id={family} judge_seq={seq} verdict={verdict} '
             f'DSR={dsr} n_trials={n_trials} data_end={data_end} '
             f'unfreeze={unfreeze} v3={v3}')
    evidence = {'K': K, 'T_eff': T_eff, 'h': h,
                'K_seg': list(K_seg if K_seg is not None else [30, 30, 30]),
                'B': B, 'batch_key': batch_key, 'p_empirical': p,
                'M_batch': M_batch, 'v3_n': v3_n, 'veto': veto,
                'diag_missing': diag, 'nw_lag': nw_lag}
    if sample_limited is not None:
        evidence['sample_limited'] = sample_limited
    path.write_text(first + '\nevidence: ' + json.dumps(evidence) + '\n',
                    encoding='utf-8')
    return path


def _write_ledger(tmp_path, events):
    path = tmp_path / 'families.json'
    path.write_text(json.dumps({'schema_version': 1, 'events': events}),
                    encoding='utf-8')
    return path


def _write_accepted(tmp_path, signals=None, watermark=None):
    path = tmp_path / 'accepted_signals.json'
    payload = [dict(ACCEPTED)] if signals is None else [dict(x) for x in signals]
    for index, item in enumerate(payload, 1):
        item.setdefault('seq', index)
    high = len(payload) if watermark is None else watermark
    path.write_text(json.dumps({'schema_version': 1,
                                'high_watermark': high,
                                'signals': payload}), encoding='utf-8')
    return path


def _prereg(lineage=L1, family=FAM, n_seq=1, batch=BATCH,
            spec_hash='a' * 64):
    return {'event': 'preregister', 'family_id': family, 'lineage_id': lineage,
            'n_seq': n_seq, 'spec_hash': spec_hash, 'batch_key': batch,
            'at': D1}


def _verdict_event(lineage=L1, family=FAM, n_seq=1, judge_seq=1,
                   verdict='pass', n_trials=1, batch=BATCH):
    return {'event': 'verdict', 'family_id': family, 'lineage_id': lineage,
            'n_seq': n_seq, 'spec_hash': 'a' * 64, 'batch_key': batch,
            'at': D1, 'judge_seq': judge_seq, 'verdict': verdict,
            'n_trials': n_trials}


def _accepted_event(seq=1, lineage=L2):
    return {'event': 'accepted', 'family_id': FAM, 'lineage_id': lineage,
            'seq': seq, 'at': D1}


def _spec(**overrides):
    spec = {
        'hold_period_h': 1,
        'signal_definition': {
            'input_fields': ['close', 'hfq_factor'],
            'lookback': 20,
            'lag': 1,
            'transform_params': {
                'winsorize': 'none',
                'winsorize_threshold': None,
                'standardize': 'zscore',
                'missing': 'drop',
                'formula_digest': 'a' * 64,
                'formula_canonicalizer_version': 'L3-FORMULA-CANON-v1',
                'formula_digest_algorithm': 'sha256',
                'formula_registry_version': 'L3-FORMULA-REG-v1',
            },
        },
        'ic_definition': {'method': 'spearman'},
        'stock_universe': {'index': '000985.CSI'},
        'nw_lag_rule': l3.NW_LAG_RULE,
        'n_groups': 10,
        'segment_splits': list(l3.SEGMENT_SPLITS),
        'nominal_portfolio': {'name': 'cs_top_decile_long'},
        'null_distribution': {'method': 'block_bootstrap', 'B': 500,
                              'block_len': 4, 'batch_key': BATCH},
        'exit_rules': dict(l3.EXIT_RULES),
        'etf_round_trip_bp': 16.5,
        'direction': 'long',
        'v_rule': 'V1 持有期/有效交易日数',
        'benchmark_definition': {
            'benchmark_code': 'equal_weight_all_market',
            'benchmark_return_type': 'total_return',
            'benchmark_weighting': 'equal_weight',
            'benchmark_rebalance': 't_plus_1_open_equal_weight_rebuild',
            'benchmark_dividend': 'reinvest_on_ex_date',
        },
    }
    spec.update(overrides)
    return spec


def _validate(tmp_path, evidence, ledger_events, accepted=None):
    records, errors = l3.load_verdicts(evidence)
    signals, accepted_errors = l3.load_accepted(
        _write_accepted(tmp_path, accepted))
    raw = list(ledger_events)
    if signals and not any(row['event'] == 'accepted' for row in raw):
        raw.append(_accepted_event())
    events = l3.load_families(_write_ledger(tmp_path, raw))
    return l3.validate(records, errors, events, signals, accepted_errors)


def test_valid_pass_and_ledger(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'foo/verdict.md', L1, 1, 'pass')
    errors = _validate(tmp_path, evidence,
                       [_prereg(), _verdict_event()])
    assert errors == []


def test_empty_accepted_allows_pass_with_no_control(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass',
                   v3='no_control', v3_n=0)
    errors = _validate(tmp_path, evidence, [_prereg(), _verdict_event()],
                       accepted=[])
    assert errors == []


def test_nonempty_accepted_requires_compared(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass',
                   v3='no_control', v3_n=0)
    errors = _validate(tmp_path, evidence, [_prereg(), _verdict_event()])
    assert any('引导期 pass 在清单非空后' in message for message in errors)


def test_default_scan_includes_non_l3_directory(tmp_path):
    evidence = tmp_path / 'evidence'
    path = evidence / 'not_l3' / 'verdict.md'
    path.parent.mkdir(parents=True)
    path.write_text('# 标题\n\n结论：通过\n', encoding='utf-8')
    _, errors = l3.load_verdicts(evidence)
    assert any('不是 lineage schema' in message for message in errors)


def test_missing_evidence_line_is_error(tmp_path):
    evidence = tmp_path / 'evidence'
    path = evidence / 'bad' / 'verdict.md'
    path.parent.mkdir(parents=True)
    path.write_text(
        f'lineage_id={L1} parent_lineage_id=none family_id={FAM} '
        f'judge_seq=1 verdict=pass DSR=0.86 n_trials=1 data_end={D1} '
        'unfreeze=none v3=compared\n', encoding='utf-8')
    _, errors = l3.load_verdicts(evidence)
    assert any('第二行必须是 evidence' in message for message in errors)


def test_evidence_rejects_teff_dimension_mismatch(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass',
                   K=40, T_eff=40, h=2)
    _, errors = l3.load_verdicts(evidence)
    assert any('K 必须等于 floor(T_eff/h)' in message for message in errors)


def test_evidence_rejects_kseg_sum_mismatch(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass',
                   K=90, K_seg=[30, 30, 20])
    _, errors = l3.load_verdicts(evidence)
    assert any('K_seg 之和必须等于 K' in message for message in errors)


def test_pass_rejects_k_below_30(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass',
                   K=20, T_eff=40, K_seg=[7, 7, 6])
    errors = _validate(tmp_path, evidence, [_prereg(), _verdict_event()])
    assert any('pass 要求 K>=30' in message for message in errors)


def test_pass_rejects_short_segment(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass',
                   K=90, K_seg=[40, 40, 10])
    errors = _validate(tmp_path, evidence, [_prereg(), _verdict_event()])
    assert any('K_seg 均 >=30' in message for message in errors)


def test_empty_family_table_rejects_verdict(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass')
    errors = _validate(tmp_path, evidence, [])
    assert any('未在族表登记' in message for message in errors)
    assert any('--import-preregistration' in message for message in errors)


def test_family_ntrials_counted_per_family(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass', family=FAM,
                   M_batch=2)
    _write_verdict(evidence, 'b/verdict.md', L2, 1, 'pass', family='fam2',
                   M_batch=2)
    events = [_prereg(lineage=L1, family=FAM, n_seq=1),
              _prereg(lineage=L2, family='fam2', n_seq=1),
              _verdict_event(lineage=L1, family=FAM, n_seq=1),
              _verdict_event(lineage=L2, family='fam2', n_seq=1)]
    assert _validate(tmp_path, evidence, events) == []


def test_below_500_bootstrap_requires_sample_limited(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass', B=100)
    _, errors = l3.load_verdicts(evidence)
    assert any('B 小于 500' in message and '人工复核' in message
               for message in errors)

    limited = tmp_path / 'limited'
    _write_verdict(limited, 'a/verdict.md', L1, 1, 'pass', B=100,
                   sample_limited=True)
    _, limited_errors = l3.load_verdicts(limited)
    assert not any('B 小于 500' in message for message in limited_errors)


def test_accept_signal_rejects_below_500_without_manual_review(
        tmp_path, capsys):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass', B=100,
                   sample_limited=True)
    _write_verdict(evidence, 'b/verdict.md', L2, 1, 'pass', B=100,
                   sample_limited=True)
    ledger = _write_ledger(tmp_path, [_prereg(lineage=L2)])
    accepted = _write_accepted(tmp_path, signals=[])
    signal = tmp_path / 'signal.json'
    signal.write_text(json.dumps({k: v for k, v in ACCEPTED.items()
                                  if k != 'seq'}), encoding='utf-8')
    code = l3.main(['--dir', str(evidence), '--accept-signal', str(signal),
                    '--families', str(ledger), '--accepted', str(accepted)])
    assert code == 2
    assert 'B<500' in capsys.readouterr().out


def test_pass_rejects_batch_key_mismatch(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass',
                   batch_key='other-batch')
    errors = _validate(tmp_path, evidence, [_prereg(), _verdict_event()])
    assert any('batch_key 与族表不一致' in message for message in errors)


def test_m_batch_must_equal_batch_count(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass', M_batch=1)
    events = [_prereg(), _prereg(lineage=L2, n_seq=2), _verdict_event()]
    errors = _validate(tmp_path, evidence, events)
    assert any('M_batch=1' in message for message in errors)


def test_manifest_cleared_or_shortened_is_error(tmp_path):
    _, errors = l3.load_accepted(_write_accepted(tmp_path, watermark=2))
    assert any('清单被清空或缩短' in message for message in errors)

    signals, accepted_errors = l3.load_accepted(_write_accepted(tmp_path))
    events = l3.load_families(_write_ledger(
        tmp_path, [_accepted_event(1), _accepted_event(2, lineage=L1)]))
    errors = l3.validate([], [], events, signals, accepted_errors)
    assert any('禁止清空或缩短' in message for message in errors)


def test_seq2_bootstrap_must_recompute_v3(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass',
                   v3='no_control', v3_n=0)
    _write_verdict(evidence, 'b/verdict.md', L1, 2, 'pass', n_trials=2,
                   v3='compared', v3_n=1)
    events = [_prereg(), _verdict_event(), _accepted_event()]
    errors = _validate(tmp_path, evidence, events)
    assert not any('重算 V3' in message for message in errors)

    _write_verdict(evidence, 'b/verdict.md', L1, 2, 'pass', n_trials=2,
                   v3='no_control', v3_n=0)
    errors = _validate(tmp_path, evidence, events)
    assert any('重算 V3' in message or 'v3=compared' in message
               for message in errors)


def test_fourth_verdict_rejected(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'suspend',
                   unfreeze='extend_K30_judge2', K=10, T_eff=20, K_seg=[4, 3, 3],
                   dsr=0.82)
    _write_verdict(evidence, 'b/verdict.md', L1, 2, 'eliminate',
                   unfreeze='extend_K30_judge2', dsr=0.78, data_end=D2,
                   n_trials=2)
    _write_verdict(evidence, 'c/verdict.md', L1, 3, 'pass', n_trials=3)
    _write_verdict(evidence, 'd/verdict.md', L1, 3, 'pass', n_trials=3)
    events = [_prereg(), _verdict_event(verdict='suspend'),
              _verdict_event(judge_seq=2, verdict='eliminate', n_seq=2,
                             n_trials=2), _accepted_event()]
    errors = _validate(tmp_path, evidence, events)
    assert any('超过上限' in message for message in errors)


def test_judge_seq_four_rejected(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 4, 'pass')
    _, errors = l3.load_verdicts(evidence)
    assert any('首行 schema 不合法' in message for message in errors)


def test_duplicate_judge_seq(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'suspend',
                   unfreeze='extend_K30_judge2', K=10, T_eff=20, K_seg=[4, 3, 3],
                   dsr=0.82)
    _write_verdict(evidence, 'b/verdict.md', L1, 1, 'pass')
    errors = _validate(tmp_path, evidence, [_prereg(), _verdict_event()])
    assert any('judge_seq 重复' in message for message in errors)


def test_unfreeze_mismatch(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'suspend',
                   unfreeze='extend_K30_judge2', K=10, T_eff=20, K_seg=[4, 3, 3],
                   dsr=0.82)
    _write_verdict(evidence, 'b/verdict.md', L1, 2, 'eliminate',
                   unfreeze='extend_data', dsr=0.78, data_end=D2, n_trials=2)
    events = [_prereg(), _verdict_event(verdict='suspend'),
              _verdict_event(judge_seq=2, verdict='eliminate', n_seq=2,
                             n_trials=2), _accepted_event()]
    errors = _validate(tmp_path, evidence, events)
    assert any('unfreeze 与 judge_seq=1 不一致' in message for message in errors)


def test_seq2_requires_new_data(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'suspend',
                   unfreeze='extend_data', dsr=0.82, p=0.2)
    _write_verdict(evidence, 'b/verdict.md', L1, 2, 'eliminate',
                   unfreeze='extend_data', dsr=0.78, p=0.2, n_trials=2)
    events = [_prereg(), _verdict_event(verdict='suspend'),
              _verdict_event(judge_seq=2, verdict='eliminate', n_seq=2,
                             n_trials=2), _accepted_event()]
    errors = _validate(tmp_path, evidence, events)
    assert any('extend_data 要求 data_end/K/K_seg 严格增加' in message
               for message in errors)


def test_suspend_short_k_requires_extend_k30(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'suspend',
                   unfreeze='extend_data', K=10, T_eff=20, K_seg=[4, 3, 3],
                   dsr=0.82)
    errors = _validate(tmp_path, evidence,
                       [_prereg(), _verdict_event(verdict='suspend')])
    assert any('必须 extend_K30_judge2' in message for message in errors)


def test_suspend_extend_k30_requires_short_window(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'suspend',
                   unfreeze='extend_K30_judge2', dsr=0.82)
    errors = _validate(tmp_path, evidence,
                       [_prereg(), _verdict_event(verdict='suspend')])
    assert any('但 K>=30' in message for message in errors)


def test_eliminate_in_suspend_band_is_error(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'eliminate', dsr=0.82)
    errors = _validate(tmp_path, evidence,
                       [_prereg(), _verdict_event(verdict='eliminate')])
    assert any('应挂起而非淘汰' in message for message in errors)


def test_family_ntrials_mismatch(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass', n_trials=2)
    errors = _validate(tmp_path, evidence, [_prereg(), _verdict_event()])
    assert any('n_trials=2' in message for message in errors)


def test_preregister_writes_family_ledger(tmp_path, capsys):
    ledger = _write_ledger(tmp_path, [])
    accepted = _write_accepted(tmp_path, signals=[])
    evidence = tmp_path / 'evidence'
    evidence.mkdir()
    first = _spec()
    path = tmp_path / 'spec.json'
    path.write_text(json.dumps({'family_id': FAM, 'spec': first,
                                'spec_hash': l3.canonical_spec_hash(first),
                                'batch_key': BATCH}), encoding='utf-8')
    args = ['--dir', str(evidence), '--preregister', str(path),
            '--families', str(ledger), '--accepted', str(accepted)]
    assert l3.main(args) == 0
    assert '已登记预注册 n_seq=1' in capsys.readouterr().out
    events = l3.load_families(ledger)
    assert len(events) == 1
    assert events[0]['event'] == 'preregister'
    assert events[0]['n_seq'] == 1
    assert events[0]['batch_key'] == BATCH

    second = _spec(hold_period_h=2)
    path.write_text(json.dumps({'family_id': FAM, 'spec': second,
                                'spec_hash': l3.canonical_spec_hash(second),
                                'batch_key': BATCH}), encoding='utf-8')
    assert l3.main(args) == 0
    assert '已登记预注册 n_seq=2' in capsys.readouterr().out
    assert len(l3.load_families(ledger)) == 2


def test_preregister_nseq_is_per_family(tmp_path, capsys):
    ledger = _write_ledger(tmp_path, [])
    accepted = _write_accepted(tmp_path, signals=[])
    evidence = tmp_path / 'evidence'
    evidence.mkdir()
    args = ['--dir', str(evidence), '--preregister', str(tmp_path / 'spec.json'),
            '--families', str(ledger), '--accepted', str(accepted)]
    for family, hold in ((FAM, 1), ('fam2', 2)):
        spec = _spec(hold_period_h=hold)
        (tmp_path / 'spec.json').write_text(
            json.dumps({'family_id': family, 'spec': spec,
                        'spec_hash': l3.canonical_spec_hash(spec),
                        'batch_key': BATCH}), encoding='utf-8')
        assert l3.main(args) == 0
    events = l3.load_families(ledger)
    assert [row['n_seq'] for row in events] == [1, 1]
    assert [row['family_id'] for row in events] == [FAM, 'fam2']


def test_import_preregistration_backfills_executed_verdict(tmp_path, capsys):
    spec = _spec()
    spec_hash = l3.canonical_spec_hash(spec)
    lineage = spec_hash[:12]
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', lineage, 1, 'pass',
                   v3='no_control', v3_n=0)
    ledger = _write_ledger(tmp_path, [])
    accepted = _write_accepted(tmp_path, signals=[])
    prereg = tmp_path / 'preregistration.json'
    prereg.write_text(json.dumps({'family_id': FAM, 'spec': spec,
                                  'spec_hash': spec_hash,
                                  'batch_key': BATCH}), encoding='utf-8')
    args = ['--dir', str(evidence), '--import-preregistration', str(prereg),
            '--families', str(ledger), '--accepted', str(accepted)]
    assert l3.main(args) == 0
    assert '已补登记预注册' in capsys.readouterr().out
    events = l3.load_families(ledger)
    assert events[0]['event'] == 'preregister'
    assert events[0]['n_seq'] == 1
    assert events[0]['family_id'] == FAM
    assert events[0]['source'].endswith('preregistration.json')

    assert l3.main(args) == 2  # 同 spec_hash 重复补登记
    verdict_args = ['--dir', str(evidence),
                    '--verdict', str(evidence / 'a' / 'verdict.md'),
                    '--judge-seq', '1', '--families', str(ledger),
                    '--accepted', str(accepted)]
    assert l3.main(verdict_args) == 0
    assert len(l3.load_families(ledger)) == 2
    assert l3.main(['--dir', str(evidence), '--families', str(ledger),
                    '--accepted', str(accepted)]) == 0


def test_verdict_accepts_relative_path(tmp_path, monkeypatch):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass',
                   v3='no_control', v3_n=0)
    ledger = _write_ledger(tmp_path, [_prereg()])
    accepted = _write_accepted(tmp_path, signals=[])
    monkeypatch.chdir(tmp_path)
    rc = l3.main(['--dir', str(evidence), '--verdict', 'evidence/a/verdict.md',
                  '--judge-seq', '1', '--families', str(ledger),
                  '--accepted', str(accepted)])
    assert rc == 0
    assert len(l3.load_families(ledger)) == 2


def test_verdict_batch_backfills_all_pending(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'pass',
                   v3='no_control', v3_n=0, M_batch=2)
    _write_verdict(evidence, 'b/verdict.md', L2, 1, 'pass', family='fam2',
                   v3='no_control', v3_n=0, M_batch=2)
    ledger = _write_ledger(tmp_path, [_prereg(lineage=L1),
                                      _prereg(lineage=L2, family='fam2')])
    accepted = _write_accepted(tmp_path, signals=[])
    rc = l3.main(['--dir', str(evidence),
                  '--verdict', str(evidence / 'a' / 'verdict.md'),
                  '--verdict', str(evidence / 'b' / 'verdict.md'),
                  '--judge-seq', '1', '--families', str(ledger),
                  '--accepted', str(accepted)])
    assert rc == 0
    assert len(l3.load_families(ledger)) == 4
    assert l3.main(['--dir', str(evidence), '--families', str(ledger),
                    '--accepted', str(accepted)]) == 0


def test_preregister_rejects_stub_spec(tmp_path, capsys):
    spec = {'h': 1}
    path = tmp_path / 'spec.json'
    path.write_text(json.dumps({'family_id': FAM, 'spec': spec,
                                'spec_hash': l3.canonical_spec_hash(spec),
                                'batch_key': BATCH}), encoding='utf-8')
    ledger = _write_ledger(tmp_path, [])
    accepted = _write_accepted(tmp_path, signals=[])
    evidence = tmp_path / 'evidence'
    evidence.mkdir()
    rc = l3.main(['--dir', str(evidence), '--preregister', str(path),
                  '--families', str(ledger), '--accepted', str(accepted)])
    assert rc == 1
    assert 'spec 缺 14 个定义键' in capsys.readouterr().out
    assert l3.load_families(ledger) == []


def _preregister_args(tmp_path, evidence, ledger, accepted, spec, **extra):
    path = tmp_path / 'spec.json'
    payload = {'family_id': FAM, 'spec': spec,
               'spec_hash': l3.canonical_spec_hash(spec),
               'batch_key': BATCH}
    payload.update(extra)
    path.write_text(json.dumps(payload), encoding='utf-8')
    return ['--dir', str(evidence), '--preregister', str(path),
            '--families', str(ledger), '--accepted', str(accepted)]


def test_preregister_requires_fourteen_keys(tmp_path, capsys):
    spec = _spec()
    spec.pop('direction')
    ledger = _write_ledger(tmp_path, [])
    accepted = _write_accepted(tmp_path, signals=[])
    evidence = tmp_path / 'evidence'
    evidence.mkdir()
    rc = l3.main(_preregister_args(tmp_path, evidence, ledger, accepted, spec))
    assert rc == 1
    out = capsys.readouterr().out
    assert '14 个定义键' in out and 'direction' in out


def test_preregister_requires_signal_subfields(tmp_path, capsys):
    spec = _spec()
    spec['signal_definition'].pop('lag')
    ledger = _write_ledger(tmp_path, [])
    accepted = _write_accepted(tmp_path, signals=[])
    evidence = tmp_path / 'evidence'
    evidence.mkdir()
    rc = l3.main(_preregister_args(tmp_path, evidence, ledger, accepted, spec))
    assert rc == 1
    assert 'signal_definition 缺子字段' in capsys.readouterr().out


def test_preregister_requires_benchmark_subfields(tmp_path, capsys):
    spec = _spec()
    spec['benchmark_definition'].pop('benchmark_dividend')
    ledger = _write_ledger(tmp_path, [])
    accepted = _write_accepted(tmp_path, signals=[])
    evidence = tmp_path / 'evidence'
    evidence.mkdir()
    rc = l3.main(_preregister_args(tmp_path, evidence, ledger, accepted, spec))
    assert rc == 1
    assert 'benchmark_definition 缺子字段' in capsys.readouterr().out


def test_preregister_rejects_duplicate_spec_hash(tmp_path, capsys):
    spec = _spec()
    ledger = _write_ledger(
        tmp_path, [_prereg(lineage=L1,
                           spec_hash=l3.canonical_spec_hash(spec))])
    accepted = _write_accepted(tmp_path, signals=[])
    evidence = tmp_path / 'evidence'
    evidence.mkdir()
    rc = l3.main(_preregister_args(tmp_path, evidence, ledger, accepted, spec))
    assert rc == 2
    out = capsys.readouterr().out
    assert 'spec_hash 重复' in out and '退出码 2' in out


def test_preregister_allows_reopen_bypass(tmp_path, capsys):
    spec = _spec()
    ledger = _write_ledger(
        tmp_path, [_prereg(lineage=L1,
                           spec_hash=l3.canonical_spec_hash(spec))])
    accepted = _write_accepted(tmp_path, signals=[])
    evidence = tmp_path / 'evidence'
    evidence.mkdir()
    rc = l3.main(_preregister_args(
        tmp_path, evidence, ledger, accepted, spec,
        upstream_elimination_rule=7,
        uncomputable_reason='协方差不可逆',
        fix_scope='harness_only'))
    assert rc == 0
    events = l3.load_families(ledger)
    assert len(events) == 2
    assert events[-1]['lineage_id'] != L1
    assert events[-1]['spec_hash'] == l3.canonical_spec_hash(spec)


def test_judge_seq_three_allowed(tmp_path):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 3, 'pass')
    records, errors = l3.load_verdicts(evidence)
    assert errors == []
    assert records[0].judge_seq == 3


def test_preregister_hash_mismatch(tmp_path, capsys):
    spec = _spec()
    path = tmp_path / 'spec.json'
    path.write_text(json.dumps({'family_id': FAM, 'spec': spec,
                                'spec_hash': 'a' * 64,
                                'batch_key': BATCH}), encoding='utf-8')
    ledger = _write_ledger(tmp_path, [])
    accepted = _write_accepted(tmp_path, signals=[])
    evidence = tmp_path / 'evidence'
    evidence.mkdir()
    rc = l3.main(['--dir', str(evidence), '--preregister', str(path),
                  '--families', str(ledger), '--accepted', str(accepted)])
    assert rc == 1
    assert '重算不一致' in capsys.readouterr().out


def test_preregister_rejects_existing_lineage(tmp_path, capsys):
    spec = _spec()
    lineage = l3.canonical_spec_hash(spec)[:12]
    path = tmp_path / 'spec.json'
    path.write_text(json.dumps({'family_id': FAM, 'spec': spec,
                                'spec_hash': l3.canonical_spec_hash(spec),
                                'batch_key': BATCH}), encoding='utf-8')
    ledger = _write_ledger(tmp_path, [_prereg(lineage=lineage)])
    accepted = _write_accepted(tmp_path, signals=[])
    evidence = tmp_path / 'evidence'
    evidence.mkdir()
    rc = l3.main(['--dir', str(evidence), '--preregister', str(path),
                  '--families', str(ledger), '--accepted', str(accepted)])
    assert rc == 2
    assert '拒绝' in capsys.readouterr().out


def test_spec_exclusion_construction_requires_exclude_pct():
    spec = _spec()
    spec['nominal_portfolio'] = {
        'name': 'exclusion', 'exclude_pct': 0.2, 'rank_field': 'signal_score',
        'weight_scheme': 'equal_weight_after_exclusion'}
    spec['benchmark_definition']['benchmark_rebalance'] = 'same_rebalance_t1_open'
    assert l3._validate_spec(spec, BATCH) == []
    nominal = spec['nominal_portfolio']
    nominal.pop('exclude_pct')
    assert 'exclusion 必须写死 exclude_pct（0<p<1 的数值）' in l3._validate_spec(
        spec, BATCH)
    nominal['exclude_pct'] = 1.2
    assert 'exclusion 必须写死 exclude_pct（0<p<1 的数值）' in l3._validate_spec(
        spec, BATCH)
    nominal['exclude_pct'] = 0.2
    nominal.pop('rank_field')
    assert 'exclusion 必须写死 rank_field（剔除所依信号分值字段）' in l3._validate_spec(
        spec, BATCH)


def test_cli_verdict_seq2_requires_ntrials_two(tmp_path, capsys):
    evidence = tmp_path / 'evidence'
    _write_verdict(evidence, 'a/verdict.md', L1, 1, 'suspend',
                   unfreeze='extend_K30_judge2', K=10, T_eff=20, K_seg=[4, 3, 3],
                   dsr=0.82)
    candidate = _write_verdict(tmp_path, 'candidate.md', L1, 2, 'eliminate',
                               unfreeze='extend_K30_judge2', dsr=0.78,
                               data_end=D2, n_trials=1)
    ledger = _write_ledger(tmp_path, [_prereg(), _verdict_event(verdict='suspend'),
                                     _accepted_event()])
    accepted = _write_accepted(tmp_path)
    args = ['--dir', str(evidence), '--verdict', str(candidate),
            '--judge-seq', '2', '--families', str(ledger),
            '--accepted', str(accepted)]
    assert l3.main(args) == 2
    assert '应为 2' in capsys.readouterr().out

    candidate = _write_verdict(tmp_path, 'candidate.md', L1, 2, 'eliminate',
                               unfreeze='extend_K30_judge2', dsr=0.78,
                               data_end=D2, n_trials=2)
    assert l3.main(args) == 0
    assert '已登记判决事件 n_seq=2' in capsys.readouterr().out
    assert len(l3.load_families(ledger)) == 4


def test_accept_signal_appends_manifest_and_event(tmp_path, capsys):
    evidence = tmp_path / 'evidence'
    evidence.mkdir()
    ledger = _write_ledger(tmp_path, [_prereg(lineage=L1), _prereg(lineage=L2,
                                                                  n_seq=2)])
    accepted = _write_accepted(tmp_path, signals=[])
    signal = tmp_path / 'signal.json'
    signal.write_text(json.dumps({k: v for k, v in ACCEPTED.items()
                                  if k != 'seq'}), encoding='utf-8')
    args = ['--dir', str(evidence), '--accept-signal', str(signal),
            '--families', str(ledger), '--accepted', str(accepted)]
    assert l3.main(args) == 0
    assert '已接受信号' in capsys.readouterr().out
    payload = json.loads(accepted.read_text(encoding='utf-8'))
    assert payload['high_watermark'] == 1
    assert payload['signals'][0]['seq'] == 1
    assert any(row['event'] == 'accepted' and row['seq'] == 1
               for row in l3.load_families(ledger))
    assert l3.main(args) == 2


def test_spec_hash_requires_64_hex(tmp_path, capsys):
    ledger = _write_ledger(tmp_path, [])
    accepted = _write_accepted(tmp_path, signals=[])
    evidence = tmp_path / 'evidence'
    evidence.mkdir()
    rc = l3.main(['--dir', str(evidence), '--spec-hash', 'abc',
                  '--families', str(ledger), '--accepted', str(accepted)])
    assert rc == 1
    assert '64 位十六进制' in capsys.readouterr().out


def test_accepted_manifest_validation(tmp_path):
    bad = tmp_path / 'accepted.json'
    bad.write_text(json.dumps({'signals': [{'name': 'x'}]}), encoding='utf-8')
    _, errors = l3.load_accepted(bad)
    assert any('high_watermark' in message or '缺字段' in message
               for message in errors)


def test_lineage_collision_check_is_bidirectional():
    assert l3._lineage_conflict('a' * 16, {'a' * 12})
    assert l3._lineage_conflict('a' * 12, {'a' * 16})
    assert not l3._lineage_conflict('a' * 12, {'b' * 12})


def test_verdict_state_mapping_is_single_source():
    """族表 pass 与台账 STATISTICAL_PASS 只有一个映射来源。"""
    mapping = l3.contract.VERDICT_STATE
    assert mapping == {'pass': 'STATISTICAL_PASS',
                       'eliminate': 'ELIMINATED', 'suspend': 'SUSPENDED'}
    assert 'PASS' not in mapping.values()


def test_load_families_normalizes_legacy_pass_state(tmp_path):
    """历史判决事件缺 state：读取时按映射补 STATISTICAL_PASS，不改写文件。"""
    events = l3.load_families(
        _write_ledger(tmp_path, [_verdict_event(verdict='pass')]))
    assert events[0]['state'] == 'STATISTICAL_PASS'


def test_load_families_rejects_pass_recorded_as_accepted(tmp_path):
    """verdict=pass 若被记成已接受 PASS，加载即拒绝（修复前静默通过）。"""
    row = dict(_verdict_event(verdict='pass'), state='PASS')
    with pytest.raises(ValueError, match='STATISTICAL_PASS'):
        l3.load_families(_write_ledger(tmp_path, [row]))


def test_verdict_event_records_mapped_state():
    """新写入的判决事件带 state，且 pass 只落 STATISTICAL_PASS。"""
    record = l3.Verdict(path=None, lineage_id=L1, parent_lineage_id='none',
                        family_id=FAM, judge_seq=1, verdict='pass', dsr=0.86,
                        n_trials=1, data_end=D1, unfreeze='none',
                        v3='compared', evidence={})
    event = l3._verdict_event(record, 1, BATCH, 'a' * 64)
    assert event['verdict'] == 'pass'
    assert event['state'] == 'STATISTICAL_PASS'
