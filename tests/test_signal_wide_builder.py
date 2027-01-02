"""技术信号历史宽表 builder（src/quant/signal_wide.py）的最小用例。

覆盖三件事：
1. 宽表列名 / 列序 / 信号布尔列 dtype 与「一码一动作」一致性；
2. 分区 + sidecar manifest 的 rows / bytes / sha256 / columns / coverage 自洽；
3. 同一输入重写两次，分区 sha256 不变（可复现）。

不读真实列存，全部用合成行情，离线可跑。
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, timedelta

import polars as pl

from src.quant import signal_wide as sw


def _synthetic(n: int = 320) -> pl.DataFrame:
    dates = [date(2024, 1, 1) + timedelta(days=i) for i in range(n)]
    close = [10.0 + i * 0.01 + ((i * 37) % 11) * 0.2 for i in range(n)]
    return pl.DataFrame({
        'date': dates,
        'high': [c * 1.02 for c in close],
        'low': [c * 0.98 for c in close],
        'close': close,
        'volume': [1_000_000.0 + (i % 7) * 100_000.0 for i in range(n)],
    })


def test_compute_symbol_columns_and_flags():
    out = sw.compute_symbol(_synthetic(), '000001.SZ')
    assert tuple(out.columns) == sw.OUTPUT_COLUMNS
    assert out.height == len(_synthetic())
    assert out['date'].is_sorted() and out['ts_code'].n_unique() == 1
    for column in sw.SIGNAL_COLUMNS.values():
        assert out.schema[column] == pl.Boolean
    for trigger, column in sw.SIGNAL_COLUMNS.items():
        expected = out.filter(pl.col('trigger_type') == trigger).height
        assert int(out[column].sum()) == expected
    flags = out.select(pl.sum_horizontal(
        [pl.col(c).cast(pl.Int8) for c in sw.SIGNAL_COLUMNS.values()]).alias('n'))['n']
    assert flags.max() <= 1, '同一天最多落一个动作（v3 优先级保证）'


def test_manifest_matches_partitions(tmp_path):
    base = sw.compute_symbol(_synthetic(), '000001.SZ').head(60)
    other = base.with_columns(pl.lit('600000.SH').alias('ts_code'))
    parts = {2024: base, 2025: other}
    stats = {'quote_files': 2, 'codes': 2, 'excluded_superseded': 0, 'failed': []}
    dataset = tmp_path / 'signals' / 'technical_wide'

    sw.write_partitions(parts, dataset)
    window = {'start': '2024-01-01', 'end': None}
    payload = json.loads(sw.write_manifest(
        dataset, window=window, stats=stats).read_text(encoding='utf-8'))

    assert payload['role'] == 'auxiliary'
    assert payload['rows'] == 120
    assert payload['columns'] == list(sw.OUTPUT_COLUMNS)
    assert payload['coverage']['codes'] == 2
    assert payload['coverage']['quote_files'] == 2
    assert payload['coverage']['coverage_ratio'] == 1.0
    assert payload['coverage']['date_min'] == str(base['date'].min())
    for entry in payload['files']:
        path = dataset / entry['path']
        assert entry['bytes'] == path.stat().st_size
        assert entry['sha256'] == hashlib.sha256(path.read_bytes()).hexdigest()

    before = {entry['path']: entry['sha256'] for entry in payload['files']}
    sw.write_partitions(parts, dataset)
    again = json.loads(sw.write_manifest(
        dataset, window=window, stats=stats).read_text(encoding='utf-8'))
    assert {entry['path']: entry['sha256'] for entry in again['files']} == before
