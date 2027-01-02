"""源端字段漂移探针的回归测试（离线，注入假抓取器）。"""

from datetime import date

import pandas as pd

from tools.source_drift_probe import (
    alerts_path,
    baseline_path,
    load_baseline,
    run_probe,
)

SAMPLE = date(2026, 11, 27)
MONTH_END = date(2026, 11, 30)


def _df(*, close=10.0, volume=100.0, amount=1000.0):
    return pd.DataFrame({
        '日期': ['2026-11-27'], '开盘': [9.9], '收盘': [close],
        '最高': [10.1], '最低': [9.8], '成交量': [volume], '成交额': [amount],
    })


def _raise(message):
    def fetcher(_day):
        raise ConnectionError(message)

    return fetcher


def _run(tmp_path, month, frame=None, exc=None, *, fill_missing=False,
         month_end=None, sample=SAMPLE, specs=None):
    def fetcher(_day):
        if exc is not None:
            raise exc
        return frame

    return run_probe(tmp_path, month=month, sample_date=sample,
                     specs=specs or {'probe_x': fetcher}, throttle=0,
                     sleep=lambda _s: None, fill_missing=fill_missing,
                     month_end=month_end)


def test_first_run_builds_baseline_without_alert(tmp_path):
    result = _run(tmp_path, '2026-11', _df())
    assert result['alerts'] == []
    assert result['baselined'] == ['probe_x']
    baseline = load_baseline(tmp_path)
    assert '2026-11' in baseline['probe_x']
    assert baseline_path(tmp_path).is_file()


def test_threshold_breach_raises_alert(tmp_path):
    _run(tmp_path, '2026-10', _df(volume=100.0))
    # 成交量全变 0（零值占比 0 → 1），收盘出现空值（非空率下降）
    result = _run(tmp_path, '2026-11', _df(close=None, volume=0.0))
    metrics = {(a['field'], a['metric']) for a in result['alerts']}
    assert ('成交量', 'zero_ratio') in metrics
    assert ('收盘', 'nonnull_rate') in metrics


def test_rate_limit_stops_and_preserves_baseline(tmp_path):
    _run(tmp_path, '2026-11', _df())
    result = _run(tmp_path, '2026-12', exc=RuntimeError('HTTP 429 rate limit'))
    assert result['rate_limited'] is True
    baseline = load_baseline(tmp_path)
    assert '2026-11' in baseline['probe_x']
    assert '2026-12' not in baseline['probe_x']


def test_same_month_rerun_does_not_accumulate(tmp_path):
    _run(tmp_path, '2026-11', _df(volume=100.0))
    result = _run(tmp_path, '2026-11', _df(volume=250.0))
    assert result['alerts'] == []
    months = load_baseline(tmp_path)['probe_x']
    assert list(months) == ['2026-11']
    # 同月覆盖为最新样本，不追加
    assert months['2026-11']['fields']['成交量']['magnitude'] == 250.0


def test_fill_missing_only_probes_absent(tmp_path):
    _run(tmp_path, '2026-11', _df())  # probe_x 已有本月基线
    calls = []

    def probe_y(_day):
        calls.append('probe_y')
        return _df()

    result = run_probe(tmp_path, month='2026-11', sample_date=SAMPLE,
                       specs={'probe_x': lambda _d: (_ for _ in ()).throw(
                           AssertionError('已成功接口不应重采')),
                           'probe_y': probe_y},
                       throttle=0, sleep=lambda _s: None, fill_missing=True)
    skipped = {item['interface']: item['reason'] for item in result['skipped']}
    assert skipped['probe_x'] == 'already_baselined_this_month'
    assert result['baselined'] == ['probe_y']
    assert calls == ['probe_y']


def test_fill_missing_all_present_skips_all(tmp_path):
    _run(tmp_path, '2026-11', _df())
    calls = []
    result = run_probe(tmp_path, month='2026-11', sample_date=SAMPLE,
                       specs={'probe_x': lambda _d: calls.append(1) or _df()},
                       throttle=0, sleep=lambda _s: None, fill_missing=True)
    assert calls == []
    assert result['baselined'] == []
    assert result['skipped'][0]['reason'] == 'already_baselined_this_month'


def test_fill_missing_repeat_does_not_overwrite_success(tmp_path):
    _run(tmp_path, '2026-11', _df(volume=100.0))
    # 第二次带 fill-missing 且样本值不同：应跳过，原成功值不被覆盖
    _run(tmp_path, '2026-11', _df(volume=250.0), fill_missing=True)
    months = load_baseline(tmp_path)['probe_x']
    assert list(months) == ['2026-11']
    assert months['2026-11']['fields']['成交量']['magnitude'] == 100.0


def test_month_end_missing_emits_alert(tmp_path):
    result = run_probe(
        tmp_path, month='2026-11', sample_date=MONTH_END,
        specs={
            'probe_x': _raise('RemoteDisconnected: Remote end closed connection without response'),
            'probe_y': _raise('getaddrinfo failed: Name or service not known'),
        },
        throttle=0, sleep=lambda _s: None, fill_missing=True, month_end=True)
    alert = result['month_end_alert']
    assert alert is not None
    assert alert['missing'] == ['probe_x', 'probe_y']
    assert alert['causes']['probe_x'] == 'source_refusal'
    assert alert['causes']['probe_y'] == 'local_network'
    assert alerts_path(tmp_path).is_file()
