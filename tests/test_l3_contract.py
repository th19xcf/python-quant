"""L3 契约与产物写入器（tools/l3_contract.py）的定向测试。"""

import json

import pytest

from tools import l3_contract as contract
from tools import l3_lineage_check as l3
from tools import l3_verdict_writer as writer
from tools.l3_shadow_guard import ShadowIsolationError

L1 = 'a' * 12
SPEC = 'c' * 64
FAM = 'fam1'
BATCH = 'batch-1'
D1 = '2026-12-05'
D2 = '2026-12-06'


def _fields(**overrides):
    values = {
        'root_lineage_id': L1,
        'lineage_id': L1,
        'parent_lineage_id': 'none',
        'family_id': FAM,
        'family_epoch': 1,
        'family_snapshot_hash': 'b' * 64,
        'family_snapshot_at': '2026-12-06T09:00:00Z',
        'family_snapshot_head': 'genesis',
        'judge_seq': 1,
        'rerun_index': 1,
        'state': 'STATISTICAL_PASS',
        'verdict': 'pass',
        'DSR': 0.9,
        'n_trials': 1,
        'data_end': D1,
        'unfreeze': 'none',
        'spec_hash': SPEC,
        'judged_at': D2,
    }
    values.update(overrides)
    return values


def _evidence(**overrides):
    payload = {
        'root_lineage_id': L1,
        'lineage_id': L1,
        'parent_lineage_id': 'none',
        'family_id': FAM,
        'family_epoch': 1,
        'epoch_membership': [{'record_id': 'r-001', 'family_epoch': 1}],
        'epoch_membership_hash': 'd' * 64,
        'family_snapshot_hash': 'b' * 64,
        'family_snapshot_at': '2026-12-06T09:00:00Z',
        'family_snapshot_head': 'genesis',
        'judge_seq': 1,
        'rerun_index': 1,
        'state': 'STATISTICAL_PASS',
        'verdict': 'pass',
        'review_status': '未复核',
        'state_change': [{'from': 'NONE', 'to': 'STATISTICAL_PASS',
                          'reason': 'PASS_BRANCH', 'at': D2,
                          'operator': 'test'}],
        'spec_hash': SPEC,
        'threshold_version': 'L3-THRESH-v1',
        'DSR': 0.9,
        'n_trials': 1,
        'stat': 2.0,
        'p_empirical': 0.01,
        'p_stage': 1,
        'B': 500,
        'B_final': 500,
        'epoch_valid_record_ids': ['r-001'],
        'epoch_excluded_records': [],
        'n_trials_breakdown': {'active_trial_hashes': 1, 'reopen_events': 0,
                               'void_records': 0, 'family_events': 0,
                               'corrections': 0},
        'rng_algorithm': 'philox',
        'rng_version': 'v1',
        'rng_seed': 42,
        'resample_version': 'L3-RESAMPLE-v1',
        'n_unique_null_samples': 500,
        'n_duplicate_null_samples': 0,
        'p_expand_blocked': False,
        'data_end': D1,
        'segment_rule': 'default_three',
        'segment_boundaries': ['2015-12-31', '2020-12-31'],
        'segment_snapshot': {'T': 180, 'segments': [60, 60, 60]},
        'segment_actual': {'T': 180, 'segments': [60, 60, 60]},
        'K': 90,
        'K_full': 90,
        'K_void': 0,
        'K_void_ratio': 0.0,
        'K_seg': [30, 30, 30],
        'K_void_seg': [0, 0, 0],
        'T_eff': 180,
        'tail_days': 0,
        'h': 2,
        'shift_count': 0,
        'signal_definition': {'input_fields': ['close']},
        'formula_canonicalizer_version': 'L3-FORMULA-CANON-v1',
        'formula_digest_algorithm': 'sha256',
        'formula_registry_version': 'v1',
        'direction': 'long',
        'nw_lag': 6,
        'v_rule': 'V1',
        'null_distribution': {'name': 'permutation'},
        'execution_rule': {'signal': 'close', 'fill': 'next_open'},
        'cost_model': {'round_trip_bp': 16.5},
        'turnover_model': {'mode': 'target'},
        'benchmark_definition': {
            'benchmark_code': 'cash_0', 'benchmark_return_type': 'zero',
            'benchmark_weighting': 'none', 'benchmark_rebalance': 'none',
            'benchmark_dividend': 'none'},
        'benchmark_sensitivity': '未接线',
        'benchmark_cost_treatment': 'none',
        'cash_return_main': 0.0,
        'cash_return_sensitivity': 'NA',
        'cash_return_sensitivity_source': '未接线',
        'group_boundary_rule': 'decile',
        'target_turnover': 0.0,
        'actual_turnover': 0.0,
        'turnover_gap': 0.0,
        'unfilled_orders': [],
        'cash_reconciliation': {},
        'price_source': 'hfq',
        'adjustment_audit': {},
        'veto': 'none',
        'diag_missing': 0,
        'diag_values': {'diag_1': 0.1},
        'accepted_list_hash': 'none',
        'dsr_25bp': 'NA',
        'dsr_zero_recovery': 'NA',
        'dsr_cash_sensitivity': 'NA',
        'delisting_recovery_rule': 'none',
        'delisting_recovery_basis': 'none',
        'delisting_price_rule': 'none',
        'st_source': 'exchange',
        'uncomputable_reason': '',
        'data_state': '数据充分',
        'family_status': 'OPEN',
        'approval_id': '',
        'approval_digest': '',
        'approved_at': '',
        'manual_review': '未复核',
        'review_reason_code': '',
        'review_reason_detail': '',
        'fix_scope': '',
        'reopen_index': 0,
        'batch_key': BATCH,
        'M_batch': 1,
        'v3_n': 0,
    }
    payload.update(overrides)
    return payload


def _na_case():
    fields = _fields(state='DATA_INSUFFICIENT', verdict='none', DSR='NA')
    evidence = _evidence(
        state='DATA_INSUFFICIENT', verdict='none', DSR='NA',
        data_state='数据不足', uncomputable_reason='段窗口不足',
        K=0, K_full=0, K_seg=[0, 0, 0], K_void_seg=[0, 0, 0],
        T_eff=0, p_empirical=1.0, diag_missing=10)
    return fields, evidence


def _families(tmp_path, spec_hash=SPEC, family=FAM):
    path = tmp_path / 'families.json'
    path.write_text(json.dumps({'schema_version': 1, 'events': [{
        'event': 'preregister', 'family_id': family, 'lineage_id': L1,
        'n_seq': 1, 'spec_hash': spec_hash, 'batch_key': BATCH,
        'at': D1}]}), encoding='utf-8')
    return path


def _accepted(tmp_path):
    path = tmp_path / 'accepted_signals.json'
    path.write_text(json.dumps({'schema_version': 1, 'high_watermark': 0,
                                'signals': []}), encoding='utf-8')
    return path


def _write(path, fields, evidence):
    path.write_text(contract.build_verdict_document(fields, evidence),
                    encoding='utf-8')
    return path


def test_verdict_schema_has_18_ordered_fields():
    assert len(contract.VERDICT_FIELDS) == 18
    assert contract.VERDICT_FIELD_NAMES == (
        'root_lineage_id', 'lineage_id', 'parent_lineage_id', 'family_id',
        'family_epoch', 'family_snapshot_hash', 'family_snapshot_at',
        'family_snapshot_head', 'judge_seq', 'rerun_index', 'state',
        'verdict', 'DSR', 'n_trials', 'data_end', 'unfreeze', 'spec_hash',
        'judged_at')
    assert all(spec.required for spec in contract.VERDICT_FIELDS)


def test_render_parse_roundtrip_and_byte_stability():
    fields, evidence = _fields(), _evidence()
    first = contract.build_verdict_document(fields, evidence)
    second = contract.build_verdict_document(fields, evidence)
    assert first == second
    parsed_fields, parsed_evidence = contract.parse_verdict_document(first)
    assert contract.render_verdict_line(parsed_fields) == first.splitlines()[0]
    assert parsed_evidence['K'] == 90


def test_missing_field_rejected():
    values = _fields()
    del values['rerun_index']
    with pytest.raises(contract.ContractError, match='rerun_index'):
        contract.validate_verdict_fields(values)


def test_type_error_rejected():
    values = _fields(judge_seq='x')
    with pytest.raises(contract.ContractError):
        contract.validate_verdict_fields(values)
    line = ' '.join(f'{spec.name}={_fields()[spec.name]}'
                    for spec in contract.VERDICT_FIELDS)
    line = line.replace('n_trials=1', 'n_trials=abc')
    with pytest.raises(contract.ContractError):
        contract.parse_verdict_line(line)


def test_line_and_evidence_version_mismatch_rejected():
    fields, evidence = _fields(), _evidence()
    evidence['spec_hash'] = 'e' * 64
    with pytest.raises(contract.ContractError, match='spec_hash'):
        contract.build_verdict_document(fields, evidence)


def test_below_500_requires_sample_limited_but_allows_numeric_p():
    fields = _fields()
    evidence = _evidence(B=399, B_final=399, sample_limited=True)
    validated = contract.validate_evidence(evidence, fields)
    assert validated['sample_limited'] is True
    assert validated['p_empirical'] == pytest.approx(0.01)

    del evidence['sample_limited']
    with pytest.raises(contract.ContractError, match='sample_limited'):
        contract.validate_evidence(evidence, fields)


def test_evidence_missing_field_rejected():
    fields, evidence = _fields(), _evidence()
    del evidence['data_end']
    with pytest.raises(contract.ContractError, match='data_end'):
        contract.validate_evidence(evidence, fields)


def test_dsr_na_allowed_and_passed_by_check(tmp_path):
    fields, evidence = _na_case()
    path = _write(tmp_path / 'verdict.md', fields, evidence)
    loaded, loaded_evidence = contract.load_verdict_document(path)
    assert loaded['DSR'] == 'NA'
    assert loaded_evidence['data_state'] == '数据不足'
    code = l3.main(['--dir', str(tmp_path),
                    '--families', str(_families(tmp_path)),
                    '--accepted', str(_accepted(tmp_path))])
    assert code == 0


def test_duplicate_write_is_idempotent_and_conflict_rejected(tmp_path):
    fields, evidence = _fields(), _evidence()
    path = tmp_path / 'verdict.md'
    assert contract.write_verdict_document(path, fields, evidence) is True
    before = path.read_bytes()
    assert contract.write_verdict_document(path, fields, evidence) is False
    assert path.read_bytes() == before
    changed = dict(fields, judged_at='2026-12-07')
    with pytest.raises(contract.VerdictExistsError):
        contract.write_verdict_document(path, changed, evidence)
    assert path.read_bytes() == before


def test_cli_check_missing_field_returns_2(tmp_path):
    fields, evidence = _fields(), _evidence()
    path = tmp_path / 'verdict.md'
    text = contract.build_verdict_document(fields, evidence)
    path.write_text(text.replace(' rerun_index=1', ''), encoding='utf-8')
    assert writer.main(['--check', str(path)]) == 2


def test_lineage_verdict_accepts_generated_schema(tmp_path):
    fields, evidence = _fields(), _evidence()
    path = _write(tmp_path / 'verdict.md', fields, evidence)
    code = l3.main(['--verdict', str(path), '--judge-seq', '1',
                    '--dir', str(tmp_path),
                    '--families', str(_families(tmp_path)),
                    '--accepted', str(_accepted(tmp_path))])
    assert code == 0
    events = json.loads((tmp_path / 'families.json').read_text(
        encoding='utf-8'))['events']
    assert events[-1]['event'] == 'verdict'
    assert events[-1]['spec_hash'] == SPEC


def test_lineage_verdict_rejects_family_spec_hash_mismatch(tmp_path):
    fields, evidence = _fields(), _evidence()
    path = _write(tmp_path / 'verdict.md', fields, evidence)
    families = _families(tmp_path, spec_hash='f' * 64)
    code = l3.main(['--verdict', str(path), '--judge-seq', '1',
                    '--dir', str(tmp_path),
                    '--families', str(families),
                    '--accepted', str(_accepted(tmp_path))])
    assert code == 1


def test_shadow_idempotency_key():
    assert (contract.shadow_idempotency_key('510300', D1, 'v1')
            == '510300|2026-12-05|v1')
    assert (contract.shadow_idempotency_key(' 510300 ', D1, 'v1')
            == contract.shadow_idempotency_key('510300', D1, 'v1'))
    assert (contract.shadow_idempotency_key('510300', D1, 'v2')
            != contract.shadow_idempotency_key('510300', D1, 'v1'))


def test_shadow_write_requires_prefix_and_shadow_root(tmp_path):
    fields = _fields(family_id='shadow:fam1')
    evidence = _evidence(family_id='shadow:fam1')
    with pytest.raises(ShadowIsolationError):
        contract.write_verdict_document(
            tmp_path / 'work' / 'shadow' / 'verdict.md', fields, evidence,
            shadow=True)
    target = contract.SHADOW_ROOT / '_test_s1' / 'verdict.md'
    try:
        assert contract.write_verdict_document(
            target, fields, evidence, shadow=True) is True
    finally:
        target.unlink(missing_ok=True)


def test_shadow_marked_payload_cannot_write_evidence():
    fields = _fields(family_id='shadow:fam1')
    target = contract.SHADOW_ROOT.parents[1] / 'docs' / 'evidence' / '_s1_guard' / 'verdict.md'
    with pytest.raises(ShadowIsolationError):
        contract.write_verdict_document(target, fields, _evidence(), shadow=False)
    assert not target.exists()


def test_preregistration_hash_matches_lineage_check(tmp_path):
    spec = {
        'hold_period_h': 2,
        'signal_definition': {'input_fields': ['close'], 'lookback': 20,
                              'lag': 1, 'transform_params': {}},
        'ic_definition': {'method': 'spearman'},
        'stock_universe': {'scope': 'all'},
        'nw_lag_rule': contract.NW_LAG_RULE,
        'n_groups': 10,
        'segment_splits': list(contract.SEGMENT_SPLITS),
        'nominal_portfolio': {'name': 'ts_long_flat'},
        'null_distribution': {'name': 'permutation'},
        'exit_rules': dict(contract.EXIT_RULES),
        'etf_round_trip_bp': 16.5,
        'direction': 'long',
        'v_rule': 'V1',
        'benchmark_definition': dict(
            contract.BENCHMARK_FIXED['ts_long_flat']),
    }
    payload = contract.build_preregistration(spec, FAM, BATCH)
    assert payload['spec_hash'] == l3.canonical_spec_hash(spec)
    path = tmp_path / 'preregistration.json'
    assert contract.write_preregistration(path, payload) is True
    assert contract.write_preregistration(path, payload) is False
    assert contract.validate_preregistration(json.loads(
        path.read_text(encoding='utf-8')))['spec_hash'] == payload['spec_hash']


UNFILLED = [{'date': D1, 'code': '000001.SZ', 'side': 'buy',
             'reason': 'limit_up', 'blocked_by': 'limit_up', 'qty': 1000,
             'window_id': 0}]


def _external(ref):
    """外置形态 evidence：去掉内联 unfilled_orders，加三键。"""
    evidence = _evidence()
    evidence.pop('unfilled_orders')
    evidence.update(ref)
    return evidence


def test_unfilled_orders_inline_form_still_passes(tmp_path):
    path = tmp_path / 'verdict.md'
    assert contract.write_verdict_document(path, _fields(), _evidence()) is True
    _, evidence = contract.load_verdict_document(path)
    assert evidence['unfilled_orders'] == []
    assert not any(key in evidence for key in
                   contract.UNFILLED_ORDERS_EXTERNAL_KEYS)


def test_unfilled_orders_external_form_passes(tmp_path):
    path = tmp_path / 'verdict.md'
    ref = contract.write_unfilled_orders(path, UNFILLED)
    assert ref['unfilled_orders_count'] == 1
    assert (tmp_path / ref['unfilled_orders_ref']).is_file()
    contract.write_verdict_document(path, _fields(), _external(ref))
    _, evidence = contract.load_verdict_document(path)
    assert 'unfilled_orders' not in evidence
    assert evidence['unfilled_orders_count'] == 1
    assert evidence['unfilled_orders_sha256'] == ref['unfilled_orders_sha256']
    # 同一 orders 重复写入幂等跳过，摘要不变
    assert contract.write_unfilled_orders(path, UNFILLED) == ref


def test_unfilled_orders_default_write_is_external(tmp_path):
    path = tmp_path / 'verdict.md'
    ref = contract.write_unfilled_orders(path, UNFILLED)
    assert set(ref) == set(contract.UNFILLED_ORDERS_EXTERNAL_KEYS)
    assert 'unfilled_orders' not in ref
    assert (tmp_path / contract.unfilled_orders_ref_name(path)).is_file()


def test_unfilled_orders_inline_requires_explicit_flag(tmp_path):
    path = tmp_path / 'verdict.md'
    payload = contract.write_unfilled_orders(path, UNFILLED, inline=True)
    assert payload == {'unfilled_orders': UNFILLED}
    assert not any(key in payload for key in
                   contract.UNFILLED_ORDERS_EXTERNAL_KEYS)
    assert not (tmp_path / contract.unfilled_orders_ref_name(path)).exists()


def test_unfilled_orders_external_missing_file_rejected(tmp_path):
    path = tmp_path / 'verdict.md'
    ref = contract.write_unfilled_orders(path, UNFILLED)
    (tmp_path / ref['unfilled_orders_ref']).unlink()
    with pytest.raises(contract.ContractError) as exc:
        contract.write_verdict_document(path, _fields(), _external(ref))
    assert '不存在' in str(exc.value)
    assert ref['unfilled_orders_ref'] in str(exc.value)


def test_unfilled_orders_external_digest_and_count_mismatch_rejected(tmp_path):
    path = tmp_path / 'verdict.md'
    ref = contract.write_unfilled_orders(path, UNFILLED)
    external = tmp_path / ref['unfilled_orders_ref']
    original = external.read_bytes()
    external.write_bytes(original.replace(b'limit_up', b'suspended'))
    with pytest.raises(contract.ContractError) as exc:
        contract.write_verdict_document(path, _fields(), _external(ref))
    assert 'unfilled_orders_sha256' in str(exc.value)
    assert ref['unfilled_orders_sha256'] in str(exc.value)
    # 只改 count 声明：sha256 对得上，条数对不上必须报错
    external.write_bytes(original)
    with pytest.raises(contract.ContractError) as exc:
        contract.write_verdict_document(
            path, _fields(),
            _external(dict(ref, unfilled_orders_count=2)))
    assert 'unfilled_orders_count' in str(exc.value)
    assert '2' in str(exc.value) and '1' in str(exc.value)


def test_unfilled_orders_both_or_neither_form_rejected(tmp_path):
    path = tmp_path / 'verdict.md'
    ref = contract.write_unfilled_orders(path, UNFILLED)
    with pytest.raises(contract.ContractError):
        contract.build_verdict_document(
            _fields(), _evidence(unfilled_orders=UNFILLED, **ref),
            base_dir=tmp_path)
    evidence = _evidence()
    evidence.pop('unfilled_orders')
    with pytest.raises(contract.ContractError):
        contract.build_verdict_document(_fields(), evidence, base_dir=tmp_path)


def test_lineage_check_reads_external_unfilled_orders(tmp_path):
    path = tmp_path / 'verdict.md'
    ref = contract.write_unfilled_orders(path, UNFILLED)
    contract.write_verdict_document(path, _fields(), _external(ref))
    record = l3.parse_verdict(path)
    assert record.evidence['unfilled_orders_count'] == 1
    assert record.verdict == 'pass'
    (tmp_path / ref['unfilled_orders_ref']).write_bytes(b'[]\n')
    with pytest.raises(ValueError) as exc:
        l3.parse_verdict(path)
    assert 'unfilled_orders_sha256' in str(exc.value)


def test_judgement_flags_split_statistical_and_economic():
    """统计显著但净超额为负：两字段并列，不得互相替代。"""
    flags = contract.judgement_flags('STATISTICAL_PASS', -0.0693)
    assert flags['statistical_pass'] is True
    assert flags['economic_positive'] is False
    assert flags['verdict_label'] == 'STATISTICAL_PASS'
    positive = contract.judgement_flags('STATISTICAL_PASS', 0.0123)
    assert positive['statistical_pass'] is True
    assert positive['economic_positive'] is True
    # 净超额不可得：记 None（不可判），不得用 False 或常数顶替
    assert contract.judgement_flags('STATISTICAL_PASS', None)[
        'economic_positive'] is None


def test_pending_review_label_not_mixed_with_pass():
    """PENDING_REVIEW 在输出层保留原状态名，不与 STATISTICAL_PASS 混同。"""
    stat = contract.judgement_flags('STATISTICAL_PASS', 0.01)
    pending = contract.judgement_flags('PENDING_REVIEW', 0.01)
    assert pending['statistical_pass'] is True
    assert pending['verdict_label'] == 'PENDING_REVIEW'
    assert stat['verdict_label'] != pending['verdict_label']
