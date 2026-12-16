"""外部源探活（tools/external_source_probe.py）的回归测试。

覆盖：
1. 源端推进 → ``ok``；
2. 未推进但 ≤4 个交易日 → ``ok_with_lag``，不标 ``degraded``；
3. ≥5 个交易日未推进 → ``degraded``（gate 行含源名与停滞天数）；
4. 请求失败 → ``probe_failed`` + 原因，且链 rc 不受影响。
"""

import json
from datetime import date

import polars as pl

from tools import external_source_probe as esp


def _local_parquet(tmp_path, last: str):
    path = tmp_path / 'local.parquet'
    pl.DataFrame({'date': [date.fromisoformat(last)]}).write_parquet(path)
    return path


def _spec(tmp_path, last: str, fetch):
    return esp.SourceSpec('sw_industry', '测试源', _local_parquet(tmp_path, last), fetch)


def test_source_advanced_is_ok(tmp_path):
    """源端最新可用日期 > 本地末日期 → ok，停滞 0。"""
    spec = _spec(tmp_path, '2026-12-15', lambda: date(2026, 12, 16))
    item = esp.probe_one(spec, reference_day=date(2026, 12, 16))

    assert item['status'] == 'ok'
    assert item['stalled_trading_days'] == 0
    assert item['last_available_date'] == '2026-12-16'
    assert set(item) >= {'source', 'last_available_date', 'probe_at',
                         'stalled_trading_days', 'status'}


def test_lag_within_threshold_not_degraded(tmp_path, monkeypatch):
    """未推进但 ≤4 个交易日 → ok_with_lag，且不产出 degraded 标记。"""
    monkeypatch.setattr(esp, 'stalled_trading_days', lambda local, ref: 4)
    spec = _spec(tmp_path, '2026-12-09', lambda: date(2026, 12, 9))

    item = esp.probe_one(spec, reference_day=date(2026, 12, 15))
    assert item['status'] == 'ok_with_lag'
    assert item['stalled_trading_days'] == 4
    assert not any(line.startswith('[gate]') for line in esp.format_lines([item]))


def test_stalled_five_trading_days_is_degraded(tmp_path, monkeypatch):
    """连续 5 个交易日未推进 → degraded，gate 行写明源名与停滞天数。"""
    monkeypatch.setattr(esp, 'stalled_trading_days', lambda local, ref: 5)
    spec = _spec(tmp_path, '2026-12-08', lambda: date(2026, 12, 8))

    item = esp.probe_one(spec, reference_day=date(2026, 12, 15))
    assert item['status'] == 'degraded'
    assert item['stalled_trading_days'] == 5

    lines = esp.format_lines([item])
    assert any(line.startswith('[gate] degraded: sw_industry') for line in lines)
    assert any('5 个交易日未推进' in line for line in lines)


def test_probe_failure_marks_probe_failed_without_breaking_chain(tmp_path, monkeypatch):
    """请求失败只记 probe_failed + 原因，run_probe/main 仍 rc=0（链结果不变）。"""
    def boom(*args, **kwargs):
        raise esp.ProbeError('HTTP 429')

    state = tmp_path / 'external_source_probe.json'
    specs = (esp.SourceSpec('sw_industry', '测试源A', tmp_path / 'a.parquet', boom),
             esp.SourceSpec('margin', '测试源B', tmp_path / 'b.parquet', boom))
    monkeypatch.setattr(esp, 'SOURCES', specs)

    results = esp.run_probe(reference_day=date(2026, 12, 16), state_path=state,
                            throttle=0)
    assert [item['status'] for item in results] == ['probe_failed', 'probe_failed']
    assert all(item['error'] == 'HTTP 429' for item in results)
    assert all(item['last_available_date'] is None for item in results)

    payload = json.loads(state.read_text(encoding='utf-8'))
    assert payload['reference_day'] == '2026-12-16'
    assert [item['source'] for item in payload['sources']] == ['sw_industry', 'margin']

    assert esp.main(['--state-path', str(state), '--reference-day', '2026-12-16']) == 0

    lines = esp.format_lines(results)
    assert all('status=probe_failed' in line for line in lines)
    assert not any(line.startswith('[gate]') for line in lines)
