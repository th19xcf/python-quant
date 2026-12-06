"""L3 取数与样本冻结（tools/l3_frozen_sample.py）的定向测试。"""

import json
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from tools import l3_contract as contract
from tools import l3_frozen_sample as freeze

START = '2024-01-02'
END = '2024-01-05'
DATES = [date(2024, 1, 2), date(2024, 1, 3), date(2024, 1, 4), date(2024, 1, 5)]
CLOSES = {
    '510050.SH': [1.00, 1.10, 1.20, 1.30],
    '510300.SH': [2.00, 2.10, 2.20, 2.30],
}


def _frame(closes, dates=DATES, **extra):
    columns = {'date': list(dates), 'close': list(closes)}
    columns.update(extra)
    return pl.DataFrame(columns)


def _frames(**overrides):
    return {code: _frame(closes) for code, closes in {**CLOSES, **overrides}.items()}


def _provider(frames=None):
    payload = _frames() if frames is None else frames

    def fetch(codes, start, end, frequency, adjustment, as_of):
        return {code: payload[code] for code in codes if code in payload}

    return fetch


def _spec(codes=('510050.SH',), start=START, fields=('close',)):
    return {
        'hold_period_h': 21,
        'signal_definition': {'input_fields': list(fields)},
        'stock_universe': {'codes': list(codes), 'start': start},
    }


def test_build_is_byte_stable_for_same_input():
    spec = _spec()
    first = freeze.build_frozen_sample(spec, END, provider=_provider())
    second = freeze.build_frozen_sample(spec, END, provider=_provider())
    assert first == second
    assert json.dumps(first, sort_keys=True) == json.dumps(second, sort_keys=True)
    assert len(first['fingerprint']) == 64


def test_load_twice_returns_identical_frames():
    frozen = freeze.build_frozen_sample(_spec(), END, provider=_provider())
    first = freeze.load_frozen_sample(frozen, provider=_provider())
    second = freeze.load_frozen_sample(frozen, provider=_provider())
    assert set(first) == {'510050.SH'}
    assert first['510050.SH'].equals(second['510050.SH'])
    assert first['510050.SH'].height == 4


def test_extra_rows_outside_window_do_not_break_replay():
    frozen = freeze.build_frozen_sample(_spec(), END, provider=_provider())
    shifted = {
        '510050.SH': _frame(
            [9.9, *CLOSES['510050.SH'], 8.8],
            dates=[date(2023, 12, 29), *DATES, date(2024, 1, 8)]),
    }
    frames = freeze.load_frozen_sample(frozen, provider=_provider(shifted))
    assert frames['510050.SH'].height == 4
    assert frames['510050.SH']['date'].min() == date(2024, 1, 2)


def test_in_window_change_is_explicitly_non_reproducible():
    frozen = freeze.build_frozen_sample(_spec(), END, provider=_provider())
    changed = {'510050.SH': _frame([1.00, 1.11, 1.20, 1.30])}
    with pytest.raises(freeze.FreezeMismatchError, match='不可复现'):
        freeze.load_frozen_sample(frozen, provider=_provider(changed))


def test_missing_symbol_at_replay_is_non_reproducible():
    frozen = freeze.build_frozen_sample(
        _spec(codes=('510050.SH', '510300.SH')), END, provider=_provider())
    only_one = {'510050.SH': _frame(CLOSES['510050.SH'])}
    with pytest.raises(freeze.FreezeMismatchError, match='510300.SH'):
        freeze.load_frozen_sample(frozen, provider=_provider(only_one))


def test_replay_ignores_unfrozen_extra_symbols():
    frozen = freeze.build_frozen_sample(_spec(), END, provider=_provider())
    frames = freeze.load_frozen_sample(frozen, provider=_provider())
    assert set(frames) == {'510050.SH'}


def test_missing_input_field_fails_explicitly():
    spec = _spec(fields=('close', 'volume'))
    provider = _provider({'510050.SH': _frame(CLOSES['510050.SH'])})
    with pytest.raises(freeze.FreezeDataError, match='volume'):
        freeze.build_frozen_sample(spec, END, provider=provider)


def test_tail_range_gap_fails_explicitly():
    short = {'510050.SH': _frame(CLOSES['510050.SH'][:3], dates=DATES[:3])}
    with pytest.raises(freeze.FreezeDataError, match='区间越界'):
        freeze.build_frozen_sample(_spec(), END, provider=_provider(short))


def test_head_range_gap_fails_explicitly():
    spec = _spec(start='2024-01-01')
    with pytest.raises(freeze.FreezeDataError, match='区间越界'):
        freeze.build_frozen_sample(spec, END, provider=_provider())


def test_null_input_field_fails_explicitly():
    broken = {'510050.SH': _frame([1.0, None, 1.2, 1.3])}
    with pytest.raises(freeze.FreezeDataError, match='空值'):
        freeze.build_frozen_sample(_spec(), END, provider=_provider(broken))


def test_tampered_series_hash_is_rejected():
    frozen = freeze.build_frozen_sample(_spec(), END, provider=_provider())
    frozen['symbols'][0]['sha256'] = '0' * 64
    with pytest.raises(freeze.FreezeMismatchError, match='series_hash'):
        freeze.load_frozen_sample(frozen, provider=_provider())


def test_tampered_fingerprint_is_rejected():
    frozen = freeze.build_frozen_sample(_spec(), END, provider=_provider())
    frozen['fingerprint'] = 'f' * 64
    with pytest.raises(freeze.FreezeMismatchError, match='fingerprint'):
        freeze.load_frozen_sample(frozen, provider=_provider())


def test_unknown_key_is_rejected():
    frozen = freeze.build_frozen_sample(_spec(), END, provider=_provider())
    frozen['extra'] = 1
    with pytest.raises(freeze.FreezeError, match='冻结描述键不合法'):
        freeze.load_frozen_sample(frozen, provider=_provider())


def test_start_after_end_is_rejected():
    with pytest.raises(freeze.FreezeError, match='不得晚于终点'):
        freeze.build_frozen_sample(_spec(start='2024-02-01'), END,
                                   provider=_provider())


def test_frozen_evidence_maps_into_contract_keys():
    frozen = freeze.build_frozen_sample(_spec(), END, provider=_provider())
    evidence = freeze.frozen_evidence(frozen)
    assert set(evidence) == {'data_end', 'price_source', 'adjustment_audit'}
    assert evidence['data_end'] == END
    assert evidence['adjustment_audit'] == frozen
    assert contract.EVIDENCE_FIELDS['adjustment_audit'].kind == 'dict'
    assert contract.EVIDENCE_FIELDS['price_source'].kind == 'str'
    assert contract.EVIDENCE_FIELDS['data_end'].kind == 'date'


def test_qfq_degradation_lands_inside_adjustment_audit():
    records = [
        {'ts_code': '510050.SH', 'verdict': 'dividend_no_factor', 'kind': 'ETF'},
        {'ts_code': '510300.SH', 'verdict': 'unconfirmed_coverage', 'kind': 'ETF'},
    ]

    def provider(codes, start, end, frequency, adjustment, as_of):
        return _frames(), records

    frozen = freeze.build_frozen_sample(_spec(), END, provider=provider)
    assert frozen['qfq_degradation'] == {
        'count': 2, 'codes': ['510050.SH', '510300.SH']}
    evidence = freeze.frozen_evidence(frozen)
    assert evidence['adjustment_audit']['qfq_degradation'] == {
        'count': 2, 'codes': ['510050.SH', '510300.SH']}
    assert 'qfq_degradation' not in evidence


def test_provider_without_degradation_writes_empty_audit():
    frozen = freeze.build_frozen_sample(_spec(), END, provider=_provider())
    assert frozen['qfq_degradation'] == {'count': 0, 'codes': []}


def test_frozen_with_degradation_replays():
    def provider(codes, start, end, frequency, adjustment, as_of):
        return _frames(), [{'ts_code': '510050.SH'}]

    frozen = freeze.build_frozen_sample(_spec(), END, provider=provider)
    frames = freeze.load_frozen_sample(frozen, provider=_provider())
    assert set(frames) == {'510050.SH'}


# 显式豁免：只允许下列两个工具直接读取 parquet，均仅限标定/验证场景，
# 不得进入生产取数路径。理由与边界逐条写死，禁止通配符、目录级或数量级豁免；
# 新增任何文件都必须先经评审并同步本表与 test_parquet_direct_read_exemptions_do_not_grow。
PARQUET_DIRECT_READ_EXEMPTIONS: dict[str, str] = {
    'l3_scale_bench.py': (
        '规模压测标定：需要未经取数层加工的原始 parquet 度量真实 IO/内存与'
        '逐阶段耗时，走取数层会引入缓存与额外开销、破坏标定口径；'
        '仅用于压测标定，不得进入生产取数路径'),
    'l3_vs_backtest_equivalence.py': (
        '回测对拍参照系：直接读取原始行情以绕开被测的取数与回测实现，'
        '避免把被测逻辑带进参照侧、造成自证循环；'
        '仅用于等价性验证，不得进入生产取数路径'),
}


def test_l3_tools_do_not_read_parquet_directly():
    root = Path(__file__).resolve().parents[1]
    legacy = {'l3_single_signal_check.py'}  # 已标 [LEGACY] 的退役脚本，另行登记
    allowed = legacy | set(PARQUET_DIRECT_READ_EXEMPTIONS)
    offenders = [
        path.name for path in sorted((root / 'tools').glob('l3_*.py'))
        if path.name not in allowed
        and 'read_parquet' in path.read_text(encoding='utf-8')
    ]
    assert offenders == [], (
        f'以下 L3 工具直接读取 parquet 且未获显式豁免：{offenders}；'
        '如确需直读，须在 PARQUET_DIRECT_READ_EXEMPTIONS 写明文件路径、理由与边界')


def test_parquet_direct_read_exemptions_do_not_grow():
    expected = {'l3_scale_bench.py', 'l3_vs_backtest_equivalence.py'}
    assert set(PARQUET_DIRECT_READ_EXEMPTIONS) == expected, (
        '豁免名单不得扩大：只允许压测与对拍两个工具，'
        f'实际为 {sorted(PARQUET_DIRECT_READ_EXEMPTIONS)}')
    for name, reason in PARQUET_DIRECT_READ_EXEMPTIONS.items():
        assert not any(ch in name for ch in '*?[]'), f'豁免不得使用通配符：{name}'
        assert reason.strip(), f'{name} 的豁免理由不得为空'
        assert '不得进入生产取数路径' in reason, f'{name} 的豁免缺少适用边界'
