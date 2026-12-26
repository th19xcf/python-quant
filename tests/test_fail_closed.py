"""统一 fail-closed 闸用例（TODO-0082）。"""

from __future__ import annotations

import inspect
import json

import pytest

from src.utils import fail_closed as fc


def test_assert_pass_raises_and_audits(tmp_path):
    audit_path = tmp_path / 'fail_closed.jsonl'
    with pytest.raises(fc.FailClosedError, match='未通过'):
        fc.assert_pass(['缺价 3 行'], stage='校验', audit_path=audit_path)
    records = [json.loads(line) for line in
               audit_path.read_text(encoding='utf-8').splitlines()]
    assert records[0]['stage'] == '校验'


def test_assert_pass_allows_empty(tmp_path):
    fc.assert_pass([], stage='校验', audit_path=tmp_path / 'a.jsonl')


def test_guard_turns_exception_into_stop(tmp_path):
    def boom():
        raise OSError('读不到 parquet')

    with pytest.raises(fc.FailClosedError, match='执行异常'):
        fc.guard('对账', boom, audit_path=tmp_path / 'a.jsonl')


def test_guard_turns_false_into_stop(tmp_path):
    with pytest.raises(fc.FailClosedError):
        fc.guard('门禁', lambda: False, audit_path=tmp_path / 'a.jsonl')
    assert fc.guard('门禁', lambda: True, audit_path=tmp_path / 'a.jsonl') is True


def test_unknown_verdict_is_not_pass(tmp_path):
    with pytest.raises(fc.FailClosedError, match='判定未知'):
        fc.require_pass('awaiting_settlement', stage='对账',
                        audit_path=tmp_path / 'a.jsonl')
    assert fc.require_pass('match', stage='对账') == 'match'


def test_fail_closed_main_converts_exception_to_nonzero(tmp_path):
    def broken():
        raise RuntimeError('boom')

    assert fc.fail_closed_main(broken, audit_path=tmp_path / 'a.jsonl') == 1


@pytest.mark.parametrize(('returned', 'expected'),
                         [(None, 0), (0, 0), (2, 2), (True, 0), (False, 1)])
def test_fail_closed_main_preserves_codes(returned, expected):
    assert fc.fail_closed_main(lambda: returned) == expected


def test_no_env_switch_to_bypass():
    source = inspect.getsource(fc)
    assert 'os.environ' not in source
    assert 'getenv' not in source
    assert 'allow_fail' not in source
