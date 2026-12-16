"""量纲豁免落地：审计按行读取豁免表并单列 exempted。"""
from __future__ import annotations

import csv
from datetime import date as _date

import polars as pl

from tools.error_oriented_audit import (
    Finding,
    dimension_exemption_keys,
    split_dimension_hits,
)


def _write_exemptions(path, rows: list[tuple[str, str, str, str, str]]) -> None:
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.writer(handle, lineterminator='\n')
        writer.writerow(['rule_id', 'ts_code', 'trade_date', 'reason', 'created_at', 'expires'])
        for row in rows:
            writer.writerow(row)


def _hits() -> pl.DataFrame:
    return pl.DataFrame({
        'ts_code': ['600601.SH', '600601.SH', '000001.SZ'],
        'date': ['1991-01-03', '1994-05-06', '2015-03-02'],
        'ratio': [4.0, 100.0, 100.0],
        'med': [100.0, 100.0, 1.0],
    }).with_columns(pl.col('date').str.to_date('%Y-%m-%d'))


def test_exempt_keys_only_listed_rule_ids(tmp_path):
    path = tmp_path / 'quality_exemptions.csv'
    _write_exemptions(path, [
        ('volume_unit_shares', '600601.SH', '1991-01-03', '1990–1992 volume 以股计', '2026-12-16T00:00:00', ''),
        ('amount_scale_unresolved', '600601.SH', '1994-05-06', 'amount 错位', '2026-12-16T00:00:00', ''),
        ('unrelated_rule', '000001.SZ', '2015-03-02', '其它规则', '2026-12-16T00:00:00', ''),
    ])
    keys = dimension_exemption_keys(path=path)
    assert keys.height == 2
    assert set(keys['ts_code'].to_list()) == {'600601.SH'}


def test_expired_exemption_not_applied(tmp_path):
    path = tmp_path / 'quality_exemptions.csv'
    _write_exemptions(path, [
        ('volume_unit_shares', '600601.SH', '1991-01-03', '已过期', '2026-12-16T00:00:00', '2026-12-01'),
    ])
    assert dimension_exemption_keys(path=path).height == 0


def test_hit_exempted_leaves_count(tmp_path):
    path = tmp_path / 'quality_exemptions.csv'
    _write_exemptions(path, [
        ('volume_unit_shares', '600601.SH', '1991-01-03', '1990–1992 volume 以股计', '2026-12-16T00:00:00', ''),
        ('amount_scale_unresolved', '600601.SH', '1994-05-06', 'amount 错位', '2026-12-16T00:00:00', ''),
    ])
    exempted, remaining = split_dimension_hits(_hits(), dimension_exemption_keys(path=path))
    assert exempted.height == 2
    assert remaining.height == 1
    assert remaining['ts_code'].to_list() == ['000001.SZ']


def test_hit_not_listed_still_counted(tmp_path):
    path = tmp_path / 'quality_exemptions.csv'
    _write_exemptions(path, [
        ('volume_unit_shares', '600601.SH', '1991-01-03', '仅覆盖早期行', '2026-12-16T00:00:00', ''),
    ])
    exempted, remaining = split_dimension_hits(_hits(), dimension_exemption_keys(path=path))
    assert exempted.height == 1
    assert set(remaining['ts_code'].to_list()) == {'600601.SH', '000001.SZ'}
    assert remaining.filter(pl.col('ts_code') == '600601.SH')['date'].to_list() == [_date(1994, 5, 6)]


def test_empty_keys_keep_all_hits(tmp_path):
    path = tmp_path / 'quality_exemptions.csv'
    _write_exemptions(path, [])
    exempted, remaining = split_dimension_hits(_hits(), dimension_exemption_keys(path=path))
    assert exempted.height == 0
    assert remaining.height == 3


def test_add_exempted_does_not_inflate_rows():
    finding = Finding(4, 'dimension', '量纲异常', '', '', '', '')
    finding.add('quotes/stock', '字段', 2, [{'ts_code': 'A'}])
    finding.add_exempted('quotes/stock', '字段', 3, [{'ts_code': 'B'}], '豁免表命中')
    assert finding.rows == 2
    assert finding.exempted_rows == 3
    assert finding.details[-1]['状态'].startswith('exempted')
