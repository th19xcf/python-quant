"""幂等原语用例（TODO-0079）：等价键、重复写跳过、记账去重。"""

from __future__ import annotations

import json

import pytest

from src.utils.idempotency import (
    IdempotencyLedger,
    dedupe_orders,
    dedupe_rows,
    order_key,
    write_csv_if_changed,
)

COLUMNS = ['signal_date', 'ts_code', 'side', 'shares']


def _order(code='000001.SZ', side='buy', shares=100, day='2026-12-26'):
    return {'signal_date': day, 'ts_code': code, 'side': side, 'shares': shares}


def test_order_key_normalizes_case_and_numeric_type():
    assert order_key(_order()) == order_key(
        {'signal_date': ' 2026-12-26 ', 'ts_code': '000001.sz', 'side': 'BUY',
         'shares': 100.0})


def test_dedupe_orders_keeps_first_and_counts_dropped():
    rows = [_order(), _order(shares=100.0), _order(side='sell')]
    kept, dropped = dedupe_orders(rows)
    assert dropped == 1
    assert [row['side'] for row in kept] == ['buy', 'sell']


def test_dedupe_rows_keeps_first_occurrence():
    kept, dropped = dedupe_rows(rows=[{'k': 'a'}, {'k': 'a'}, {'k': 'b'}],
                                key_fn=lambda row: row['k'])
    assert dropped == 1
    assert [row['k'] for row in kept] == ['a', 'b']


def test_write_csv_if_changed_skips_identical_content(tmp_path):
    path = tmp_path / 'orders.csv'
    assert write_csv_if_changed(path, [_order(), _order()], COLUMNS) is True
    body = path.read_text(encoding='utf-8')
    assert body.count('000001.SZ') == 1  # 输入里的重复行已折叠
    assert write_csv_if_changed(path, [_order()], COLUMNS) is False
    assert path.read_text(encoding='utf-8') == body
    assert not list(tmp_path.glob('*.tmp'))


def test_ledger_record_is_once(tmp_path):
    path = tmp_path / 'ledger.jsonl'
    ledger = IdempotencyLedger(path, scope='paper')
    assert ledger.record('paper_mid|2026-12-26', {'orders': 3}) is True
    assert ledger.record('paper_mid|2026-12-26') is False
    rows = [json.loads(line) for line in path.read_text(encoding='utf-8').splitlines()]
    assert len(rows) == 1


def test_ledger_visible_across_instances(tmp_path):
    path = tmp_path / 'ledger.jsonl'
    IdempotencyLedger(path, scope='paper').record('k1')
    assert IdempotencyLedger(path, scope='paper').seen('k1') is True
    assert IdempotencyLedger(path, scope='other').seen('k1') is False


def test_corrupt_ledger_fails_closed(tmp_path):
    path = tmp_path / 'ledger.jsonl'
    path.write_text('{"scope": "paper", "key": "k1"}\nnot-json\n', encoding='utf-8')
    with pytest.raises(ValueError, match='幂等流水损坏'):
        IdempotencyLedger(path, scope='paper').seen('k1')


def test_sha256_bytes_single_implementation():
    """三处入口必须是同一对象，且对同一输入返回同一摘要。"""
    import hashlib

    from src.backtest.repro import fingerprint
    from src.utils import hashing, idempotency

    assert idempotency.sha256_bytes is hashing.sha256_bytes
    assert fingerprint.sha256_bytes is hashing.sha256_bytes
    payload = b'{"name":"demo","rows":3}'
    expected = hashlib.sha256(payload).hexdigest()
    assert idempotency.sha256_bytes(payload) == expected
    assert fingerprint.sha256_bytes(payload) == expected
    assert hashing.sha256_bytes(payload) == expected
