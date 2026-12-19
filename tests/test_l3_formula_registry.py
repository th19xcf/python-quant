"""L3 公式登记表（``tools/l3_formula_registry.py``）的回归测试。

覆盖标准 §6.1：两入口同摘要同 ``spec_hash``、换运算换摘要、规范化口径、
未登记/冲突拒绝，以及 ``l3_contract`` 的预注册校验接线。
"""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

from tools import l3_contract as contract
from tools import l3_formula_registry as registry

ROOT = Path(__file__).resolve().parents[1]
EP_PREREG = ROOT / 'docs' / 'evidence' / '4eee68f6a610_2026-12-12' / 'preregistration.json'


def _entry(formula_id: str) -> dict:
    return registry.entries()[(formula_id, 1)]


def _transform(formula_id: str, *, with_id: bool = True) -> dict:
    entry = _entry(formula_id)
    transform = {
        'winsorize': 'none',
        'winsorize_threshold': None,
        'standardize': 'zscore',
        'missing': 'drop',
        'formula_canonicalizer_version': 'L3-FORMULA-CANON-v1',
        'formula_digest_algorithm': 'sha256',
        'formula_registry_version': 'L3-FORMULA-REG-v1',
        'formula_digest': entry['formula_digest'],
    }
    if with_id:
        transform['formula_id'] = formula_id
        transform['formula_version'] = 1
    return transform


def _spec(formula_id: str, *, with_id: bool = True) -> dict:
    entry = _entry(formula_id)
    return {
        'signal_definition': {
            'input_fields': list(entry['input_fields']),
            'lookback': entry['lookback'],
            'lag': 1,
            'transform_params': _transform(formula_id, with_id=with_id),
        }
    }


def test_registry_keeps_legacy_six_signals_with_recomputable_digests():
    """登记表只追加：最初 6 条必须在册且摘要可复算；新增条目见候选补齐用例。"""
    payload = registry.load_registry()
    table = registry.entries(payload)
    legacy = {('turnover_20', 1), ('ep', 1), ('buy_hold', 1),
              ('momentum_20', 1), ('ep_neutral', 1), ('v_ivol_60', 1)}
    assert legacy <= set(table)
    for entry in table.values():
        assert registry.formula_digest(entry['canonical']) == entry['formula_digest']
    assert table[('turnover_20', 1)]['status'] == 'economic'
    assert table[('ep', 1)]['status'] == 'economic'
    assert table[('ep_neutral', 1)]['status'] == 'economic'
    assert table[('v_ivol_60', 1)]['status'] == 'economic'
    assert table[('buy_hold', 1)]['status'] == 'engineering_benchmark'
    assert table[('momentum_20', 1)]['status'] == 'engineering_benchmark'


def test_existing_economic_digests_match_contracts():
    assert _entry('turnover_20')['formula_digest'] == (
        '09cdff039eeed86a283191e276de10781fde1b05c8b8333912283bb77e89b29d')
    assert _entry('ep')['formula_digest'] == (
        '270e41a006db0fdb98e4ee7b084e5d89fae810eee26f1c5db9794f89bda3ff32')


@pytest.mark.parametrize('formula_id', ['turnover_20', 'ep', 'buy_hold',
                                        'momentum_20', 'ep_neutral',
                                        'v_ivol_60'])
def test_two_entry_points_share_digest_and_spec_hash(formula_id):
    with_id = registry.resolve(_transform(formula_id, with_id=True))
    digest_only = registry.resolve(_transform(formula_id, with_id=False))
    assert with_id['formula_digest'] == digest_only['formula_digest']
    assert contract.canonical_spec_hash(_spec(formula_id, with_id=True)) == (
        contract.canonical_spec_hash(_spec(formula_id, with_id=False)))


def test_changing_operation_changes_digest_and_spec_hash():
    momentum = _spec('momentum_20', with_id=False)
    volatility = copy.deepcopy(momentum)
    other_digest = registry.formula_digest('rolling_std(x1,window=20)')
    volatility['signal_definition']['transform_params']['formula_digest'] = other_digest
    assert other_digest != momentum['signal_definition']['transform_params']['formula_digest']
    assert contract.canonical_spec_hash(momentum) != contract.canonical_spec_hash(volatility)


def test_canonicalizer_strips_whitespace_comments_and_rounds_constants():
    text = '  divide( x1 , shift(x1, 20) ) - 1  # 20 日动量\n'
    assert registry.canonical_expression(text) == 'divide(x1,shift(x1,20))-1'
    assert registry.formula_digest(text) == _entry('momentum_20')['formula_digest']
    assert registry.canonical_expression('constant(1.0000000000004)') == 'constant(1)'
    assert registry.canonical_expression('x1*100') == 'x1*100'


def test_resolve_rejects_unknown_and_conflicting_entries():
    unknown = _transform('ep')
    unknown['formula_id'] = 'no_such_formula'
    with pytest.raises(registry.FormulaRegistryError):
        registry.resolve(unknown)
    bad_version = _transform('ep')
    bad_version['formula_version'] = 2
    with pytest.raises(registry.FormulaRegistryError):
        registry.resolve(bad_version)
    conflict = _transform('ep')
    conflict['formula_digest'] = 'a' * 64
    with pytest.raises(registry.FormulaRegistryError):
        registry.resolve(conflict)
    unregistered = _transform('ep', with_id=False)
    unregistered['formula_digest'] = 'b' * 64
    with pytest.raises(registry.FormulaRegistryError):
        registry.resolve(unregistered)
    missing_both = _transform('ep', with_id=False)
    missing_both.pop('formula_digest')
    with pytest.raises(registry.FormulaRegistryError):
        registry.resolve(missing_both)


def test_panel_for_maps_all_six_signals():
    expected = {'turnover_20': 'turnover_20', 'ep': 'ep',
                'buy_hold': 'buy_hold', 'momentum_20': 'momentum_20',
                'ep_neutral': 'ep_neutral', 'v_ivol_60': 'v_ivol_60'}
    for formula_id, panel in expected.items():
        assert registry.panel_for(_transform(formula_id)) == panel
    assert registry.panel_for({'formula_digest': 'b' * 64}) is None


def test_contract_accepts_registered_pair_and_rejects_tampered_digest():
    payload = json.loads(EP_PREREG.read_text(encoding='utf-8'))
    spec = copy.deepcopy(payload['spec'])
    spec['signal_definition']['transform_params']['formula_id'] = 'ep'
    spec['signal_definition']['transform_params']['formula_version'] = 1
    spec['signal_definition']['input_fields'] = list(_entry('ep')['input_fields'])
    candidate = {'family_id': payload['family_id'], 'spec': spec,
                 'batch_key': payload['batch_key'],
                 'spec_hash': contract.canonical_spec_hash(spec)}
    assert contract.validate_preregistration(candidate)['spec_hash'] == candidate['spec_hash']

    tampered = copy.deepcopy(spec)
    tampered['signal_definition']['transform_params']['formula_digest'] = 'a' * 64
    with pytest.raises(contract.ContractError, match='公式登记解析失败'):
        contract.canonical_spec_hash(tampered)
