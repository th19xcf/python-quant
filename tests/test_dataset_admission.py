"""入库准入检查（DP-04 / DP-38）单测：三条件缺失场景与 strict 退出码。"""

from __future__ import annotations

from types import SimpleNamespace

import tools.check_dataset_admission as admission


def _contract(key: str, *, columns=('a', 'b'), units=None, nulls=None,
              unknown=(), manifest='p/manifest.json',
              pattern='p/*.parquet') -> SimpleNamespace:
    return SimpleNamespace(
        key=key, columns=columns,
        units={'a': '元'} if units is None else units,
        max_null_ratio={'a': 0.1} if nulls is None else nulls,
        unit_unknown=unknown, manifest=manifest, pattern=pattern)


def _rule(key: str, *, pk=('a',), nulls=None, declared=True) -> SimpleNamespace:
    return SimpleNamespace(key=key, primary_key=pk,
                           max_null_ratio={'a': 0.1} if nulls is None else nulls,
                           declared=declared)


def _inventory(**over) -> dict:
    base = {'declared': ['t'], 'undeclared': [], 'unit_unknown': {},
            'semantic_only': [], 'total': 1}
    base.update(over)
    return base


def _conditions(gaps):
    return {gap.condition for gap in gaps}


def test_clean_contract_has_no_gap():
    gaps = admission.evaluate([_contract('t')], {'t': _rule('t')}, _inventory())
    assert gaps == []


def test_condition1_undeclared_and_unit_unknown():
    gaps = admission.evaluate(
        [_contract('t')], {'t': _rule('t')},
        _inventory(undeclared=['t'], unit_unknown={'t': ['cash_amount']}))
    assert '1' in _conditions(gaps)
    details = ' '.join(gap.detail for gap in gaps)
    assert '未声明语义契约' in details and '单位未决' in details


def test_condition2_dimension_gaps():
    contract = _contract('t', columns=(), units={}, nulls={}, manifest=None,
                         pattern='')
    gaps = admission.evaluate([contract], {'t': _rule('t', pk=())},
                              _inventory())
    conditions = _conditions(gaps)
    assert {'2:D1', '2:D2', '2:D6'} <= conditions
    # 主键与空值上限都缺失时，条件 3 也必须报出
    assert '3' in conditions


def test_condition3_a13_error():
    gaps = admission.evaluate([_contract('t')], {'t': _rule('t')},
                              _inventory(), a13_errors={'t': 2})
    assert '3:A13' in _conditions(gaps)


def test_strict_exit_code(monkeypatch):
    contract = _contract('t', columns=(), units={}, nulls={}, manifest=None)
    monkeypatch.setattr(admission, '_collect', lambda root: (
        [contract], {'t': _rule('t', pk=())}, _inventory(), {}))

    assert admission.main(['--root', 'x']) == 0        # 默认只报告
    assert admission.main(['--root', 'x', '--strict']) == 1  # 缺项非零退出


def test_report_at_most_five_lines():
    gaps = admission.evaluate([_contract('t')], {'t': _rule('t')},
                              _inventory(undeclared=['t']))
    lines = admission.format_report(gaps, 1, admission.ROOT, 'report')
    assert len(lines) <= 5
