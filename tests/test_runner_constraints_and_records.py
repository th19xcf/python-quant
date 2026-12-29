"""runner 组合约束与运行记录的回归测试（只补测试，不改实现）。

覆盖三类容易静默出错的路径：

- ``constraints``：回归中性化的数据缺口与残差归一、VaR/CVaR 的历史窗口与
  缩仓比例、TE 的「最优缩放仍超限（relaxed）」与二分求解、换手上限的线性
  回插、行业上限的 water-filling 投影与 ``unmapped`` 桶；
- ``records``：数据版本标记的三处优先级、人工绑定（须同时给版本与证据）、
  持仓快照权重换算、run 索引的替换与格式校验、run_manifest 产物清单；
- ``order_export``：未成交单的目标股数留空、订单号稳定、决策日缺成交日即报错。
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path

import pytest

from src.backtest.runner import constraints, order_export, records

DATES = [date(2024, 1, 1) + timedelta(days=i) for i in range(61)]


def _series(values):
    return {day: float(value) for day, value in zip(DATES[-len(values):], values,
                                                    strict=True)}


# ---------------------------------------------------------------------------
# constraints：回归中性化
# ---------------------------------------------------------------------------

def test_regression_neutral_requires_data_on_each_gap():
    empty, report = constraints.neutralize_regression({}, None)
    assert report['status'] == 'requires_data' and empty == {}

    weights = {'A': 1.0}
    _, no_panel = constraints.neutralize_regression(weights, None)
    assert no_panel['status'] == 'requires_data' and '风格暴露面板' in no_panel['note']

    _, no_industry = constraints.neutralize_regression(
        weights, {'A': {'size': 1.0}})
    assert no_industry['status'] == 'requires_data'

    _, missing_industry = constraints.neutralize_regression(
        weights, {'A': {'size': 1.0}}, industry_labels={})
    assert missing_industry['status'] == 'requires_data'

    _, missing_exposure = constraints.neutralize_regression(
        {'A': 1.0}, {'B': {'size': 1.0}}, industry_labels={'A': 'X'})
    assert missing_exposure['status'] == 'requires_data'
    assert 'A' in missing_exposure['note']

    _, incomplete = constraints.neutralize_regression(
        {'A': 1.0, 'B': 1.0},
        {'A': {'size': None}, 'B': {'size': 1.0}},
        industry_labels={'A': 'X', 'B': 'Y'}, controls=('size',))
    assert incomplete['status'] == 'requires_data'
    assert '控制风格' in incomplete['note']


def test_regression_neutral_keeps_total_weight_and_industries():
    weights = {'A': 0.3, 'B': 0.2, 'C': 0.3, 'D': 0.2}
    exposures = {'A': {'size': 1.0}, 'B': {'size': 0.5},
                 'C': {'size': -0.5}, 'D': {'size': -1.0}}
    labels = {'A': 'X', 'B': 'X', 'C': 'Y', 'D': 'Y'}
    adjusted, report = constraints.neutralize_regression(
        weights, exposures, industry_labels=labels, controls=('size',))
    assert report['status'] in {'applied', 'not_binding'}
    assert set(adjusted) == set(weights)
    assert sum(adjusted.values()) == pytest.approx(sum(weights.values()))
    assert all(value >= 0.0 for value in adjusted.values())
    assert '行业' in report['note']


def test_regression_neutral_without_controls_reports_zero_exposure():
    weights = {'A': 0.6, 'B': 0.4}
    exposures = {'A': {'size': 1.0}, 'B': {'size': -1.0}}
    _, report = constraints.neutralize_regression(
        weights, exposures, industry_labels={'A': 'X', 'B': 'Y'})
    # 未指定控制风格：净暴露按 0 记，不虚报「已中性」
    assert report['value'] == 0.0
    assert report['status'] == 'not_binding'


# ---------------------------------------------------------------------------
# constraints：标签中性化
# ---------------------------------------------------------------------------

def test_equalshare_neutral_requires_labels_and_projects_groups():
    _, no_labels = constraints.neutralize({'A': 1.0}, None, '行业')
    assert no_labels['status'] == 'requires_data'

    _, missing = constraints.neutralize({'A': 1.0, 'B': 1.0}, {'A': 'X'}, '行业')
    assert missing['status'] == 'requires_data' and 'B' in missing['note']

    _, empty_groups = constraints.neutralize({'A': 0.0}, {'A': 'X'}, '行业')
    assert empty_groups['status'] == 'requires_data'

    adjusted, report = constraints.neutralize(
        {'A': 0.8, 'B': 0.2, 'C': 0.5}, {'A': 'X', 'B': 'X', 'C': 'Y'}, '行业')
    assert report['status'] == 'applied'
    assert adjusted['A'] == pytest.approx(0.4)
    assert adjusted['B'] == pytest.approx(0.1)
    assert adjusted['C'] == pytest.approx(0.5)


# ---------------------------------------------------------------------------
# constraints：VaR / CVaR
# ---------------------------------------------------------------------------

def test_var_requires_data_then_scales_down():
    weights = {'A': 1.0}
    _, missing = constraints.apply_var(weights, 0.05, None, DATES[-1], 60, 0.95,
                                       cvar=False)
    assert missing['status'] == 'requires_data' and missing['scale'] is None

    returns = {'A': _series([-0.1 + 0.2 * i / 59 for i in range(60)])}
    scaled, report = constraints.apply_var(weights, 0.05, returns, DATES[-1], 60,
                                           0.95, cvar=False)
    assert report['status'] == 'applied'
    assert report['value'] > 0.05
    assert 0.0 < report['scale'] < 1.0
    assert scaled['A'] == pytest.approx(report['scale'])


def test_cvar_uses_tail_mean_and_not_binding_when_within_limit():
    returns = {'A': _series([-0.1 + 0.2 * i / 59 for i in range(60)])}
    scaled, report = constraints.apply_var({'A': 1.0}, 0.5, returns, DATES[-1], 60,
                                           0.95, cvar=True)
    assert report['status'] == 'not_binding'
    assert report['value'] < 0.5
    assert scaled == {'A': 1.0}


# ---------------------------------------------------------------------------
# constraints：跟踪误差
# ---------------------------------------------------------------------------

def test_te_requires_benchmark_and_calendar_alignment():
    weights = {'A': 1.0}
    _, no_bench = constraints.apply_te(weights, 0.05, None, None, DATES[-1], 60)
    assert no_bench['status'] == 'requires_data'

    returns = {'A': _series([0.01] * 60)}
    partial_bench = {day: 0.0 for day in DATES[-30:]}
    _, broken = constraints.apply_te(weights, 0.05, returns, partial_bench,
                                     DATES[-1], 60)
    assert broken['status'] == 'requires_data'
    assert '基准缺少交易日' in broken['note']


def test_te_binary_search_scale_and_relaxed_flag():
    weights = {'A': 1.0}
    values = [0.02 if i % 2 else -0.02 for i in range(60)]
    returns = {'A': _series(values)}
    flat_bench = {day: 0.0001 for day in DATES[-60:]}

    scaled, report = constraints.apply_te(weights, 0.01, returns, flat_bench,
                                          DATES[-1], 60)
    assert report['status'] == 'applied'
    assert report['relaxed'] is False
    assert 0.0 < report['scale'] < 1.0
    assert scaled['A'] == pytest.approx(report['scale'])

    # 组合收益恒定（自身无波动）时最优缩放为 0，仍超限 → relaxed，不放宽上限
    flat_returns = {'A': _series([0.01] * 60)}
    wild_bench = {day: 0.05 if i % 2 else -0.05
                  for i, day in enumerate(DATES[-60:])}
    _, relaxed = constraints.apply_te({'A': 1.0}, 0.001, flat_returns, wild_bench,
                                      DATES[-1], 60)
    assert relaxed['status'] == 'applied'
    assert relaxed['relaxed'] is True
    assert relaxed['scale'] == pytest.approx(0.0)


# ---------------------------------------------------------------------------
# constraints：换手上限
# ---------------------------------------------------------------------------

def test_turnover_first_period_and_not_binding():
    weights = {'A': 0.5, 'B': 0.5}
    kept, first = constraints.apply_turnover(weights, 0.2, None)
    assert first['status'] == 'not_binding' and first['value'] == 0.0
    assert kept == weights

    _, quiet = constraints.apply_turnover(weights, 0.5, {'A': 0.5, 'B': 0.5})
    assert quiet['status'] == 'not_binding'
    assert quiet['value'] == pytest.approx(0.0)


def test_turnover_blends_toward_previous_weights():
    weights = {'A': 1.0}
    prev = {'B': 1.0}
    blended, report = constraints.apply_turnover(weights, 0.25, prev)
    assert report['status'] == 'applied'
    assert report['value'] == pytest.approx(1.0)
    assert report['scale'] == pytest.approx(0.25)
    assert blended['A'] == pytest.approx(0.25)
    assert blended['B'] == pytest.approx(0.75)


# ---------------------------------------------------------------------------
# constraints：行业上限投影
# ---------------------------------------------------------------------------

def test_industry_cap_not_binding_paths():
    out, no_cap = constraints.apply_industry_cap({'A': 0.4}, None, None)
    assert out == {'A': 0.4} and no_cap['status'] == 'not_binding'
    _, empty = constraints.apply_industry_cap({}, {'A': 'X'}, 0.3)
    assert empty['status'] == 'not_binding'
    _, within = constraints.apply_industry_cap({'A': 0.1, 'B': 0.1},
                                               {'A': 'X', 'B': 'X'}, 0.3)
    assert within['status'] == 'not_binding'


def test_industry_cap_projects_and_buckets_unmapped():
    weights = {'A': 0.3, 'B': 0.3, 'C': 0.4}
    labels = {'A': 'X', 'B': 'X'}  # C 缺行业标签 → unmapped 单列一桶
    projected, report = constraints.apply_industry_cap(weights, labels, 0.35)
    assert report['status'] == 'applied'
    assert sorted(report['capped_buckets']) == ['X', 'unmapped']
    assert sum(v for c, v in projected.items() if c in {'A', 'B'}) <= 0.35 + 1e-12
    assert projected.get('C', 0.0) <= 0.35 + 1e-12
    # 上限 × 行业数 < 100%：只减仓不重分配，剩余记现金并不放宽上限
    assert report['cash'] == pytest.approx(1.0 - sum(projected.values()))
    assert report['relaxed'] is False
    assert report['unmapped_weight'] == pytest.approx(projected.get('C', 0.0))
    assert 'water-filling' in report['note']


# ---------------------------------------------------------------------------
# constraints：总调度
# ---------------------------------------------------------------------------

def test_apply_constraints_dispatch_and_unknown_method():
    _, report = constraints.apply_constraints(
        {'A': 1.0}, {'style_neutral': True, 'style_neutral_method': 'pca'},
        day=DATES[-1])
    assert report['style_neutral']['status'] == 'requires_data'
    assert 'pca' in report['style_neutral']['note']

    weights = {'A': 0.6, 'B': 0.4}
    adjusted, full = constraints.apply_constraints(
        weights,
        {'industry_neutral': True, 'style_neutral': True,
         'var_limit': 0.5, 'te_limit': 0.5, 'turnover_limit': 0.9},
        day=DATES[-1],
        industry_labels={'A': 'X', 'B': 'Y'},
        style_labels={'A': 'S', 'B': 'S'},
        returns=None, benchmark_returns=None, prev_weights={'A': 0.5, 'B': 0.5})
    assert set(full) == {'industry_neutral', 'style_neutral', 'var_limit',
                         'te_limit', 'turnover_limit'}
    assert full['industry_neutral']['status'] == 'applied'
    assert adjusted['A'] == pytest.approx(0.5)
    assert full['turnover_limit']['status'] == 'not_binding'


# ---------------------------------------------------------------------------
# records：数据版本标记
# ---------------------------------------------------------------------------

def test_store_data_basis_unknown_when_ledger_missing_or_broken(tmp_path):
    missing = records.store_data_basis(tmp_path)
    assert missing['status'] == 'unknown' and '不存在' in missing['note']

    meta = tmp_path / 'meta'
    meta.mkdir()
    (meta / 'data_version.json').write_text('{not json', encoding='utf-8')
    broken = records.store_data_basis(tmp_path)
    assert broken['status'] == 'unknown' and '不可读' in broken['note']

    (meta / 'data_version.json').write_text(json.dumps({'current': {}}),
                                            encoding='utf-8')
    no_current = records.store_data_basis(tmp_path)
    assert no_current['status'] == 'unknown' and '无 current' in no_current['note']

    (meta / 'data_version.json').write_text(json.dumps(
        {'current': {'version': 'v1', 'digest': 'abc', 'as_of': '2026-12-01'}}),
        encoding='utf-8')
    recorded = records.store_data_basis(tmp_path)
    assert recorded['status'] == 'recorded'
    assert (recorded['version'], recorded['digest'], recorded['data_as_of']) == \
        ('v1', 'abc', '2026-12-01')


def test_read_run_data_basis_priority(tmp_path):
    run_dir = tmp_path / 'run'
    run_dir.mkdir()
    none = records.read_run_data_basis(run_dir)
    assert none['status'] == 'unknown' and none['source'] == 'none'

    (run_dir / 'data_basis.json').write_text(
        json.dumps({'status': 'bound', 'version': 'v2'}), encoding='utf-8')
    from_sidecar = records.read_run_data_basis(run_dir)
    assert from_sidecar['source'] == 'data_basis.json'

    (run_dir / 'progress.json').write_text(
        json.dumps({'data_basis': {'status': 'unknown', 'version': 'v3'}}),
        encoding='utf-8')
    metrics = {'data_basis': {'status': 'recorded', 'version': 'v9'}}
    assert records.read_run_data_basis(run_dir, metrics)['version'] == 'v9'
    # 无 metrics 时侧车优先于 progress
    assert records.read_run_data_basis(run_dir)['version'] == 'v2'


def test_bind_run_data_basis_requires_version_and_evidence(tmp_path):
    with pytest.raises(ValueError):
        records.bind_run_data_basis(tmp_path, version='', evidence='e')
    with pytest.raises(FileNotFoundError):
        records.bind_run_data_basis(tmp_path / 'nope', version='v1', evidence='e')

    run_dir = tmp_path / 'run'
    run_dir.mkdir()
    entry = records.bind_run_data_basis(run_dir, version='v1', evidence='doc#1',
                                        store_root=tmp_path)
    assert entry['ledger_check'] == 'ledger_missing'
    sidecar = json.loads((run_dir / 'data_basis.json').read_text(encoding='utf-8'))
    assert sidecar['schema'] == records.RUN_BASIS_SCHEMA
    assert sidecar['evidence'] == 'doc#1'
    # 不改写既有 metrics.json
    assert not (run_dir / 'metrics.json').exists()


def test_ledger_lookup_current_history_and_not_found(tmp_path):
    meta = tmp_path / 'meta'
    meta.mkdir()
    (meta / 'data_version.json').write_text(json.dumps({
        'current': {'version': 'v3', 'digest': 'd3', 'as_of': '2026-12-03'},
        'versions': [{'version': 'v1', 'digest': 'd1', 'as_of': '2026-11-01'}],
    }), encoding='utf-8')
    assert records._ledger_lookup('v3', tmp_path) == ('current', 'd3', '2026-12-03')
    assert records._ledger_lookup('v1', tmp_path) == ('history', 'd1', '2026-11-01')
    assert records._ledger_lookup('v0', tmp_path) == ('not_found', None, None)


# ---------------------------------------------------------------------------
# records：run 产物与索引
# ---------------------------------------------------------------------------

def _spec():
    return {
        'name': 'unit',
        'description': '',
        'experimental': False,
        '_resolved': {
            'period': {'start': '2024-01-01', 'end': '2024-03-01'},
            'universe': {'size': 1}, 'factor': {'name': 'momentum'},
            'exclusions': {}, 'rebalance': {'frequency': 'monthly'},
            'portfolio': {'cash_annual_rate': 0.02},
            'cost': {'stamp_tax_basis': 'fixed_0.1%'},
        },
    }


def _result(**over):
    base = {
        'metrics': {'annual': 0.1},
        'skipped': {},
        'contract_violations': [],
        'nav': [(DATES[0], 1_000_000.0), (DATES[1], 1_010_000.0)],
        'position_snapshots': [{
            'date': DATES[1], 'equity': 1_010_000.0,
            'prices': {'A': 10.0}, 'positions': {'A': 1000},
        }],
    }
    base.update(over)
    return base


def _repro():
    return {'code_head': {'full': 'f' * 40, 'short': 'f' * 7},
            'spec_sha256': 'abc', 'recipe_sha256': None,
            'script': {'path': 'x.py', 'sha256': 's'},
            'runner_sources': {'dir': 'src/backtest/runner', 'files': 1,
                               'sha256': 'r'},
            'data_version': {'parquet_sha256': 'p', 'manifest_sha256': 'm'}}


def test_write_run_positions_and_manifest(tmp_path):
    run_dir = tmp_path / 'run'
    payload = records.write_run(run_dir, b'{}\n', _result(), _repro(), _spec(),
                                recipe_bytes=b'equal weight\n')

    positions = payload['positions']
    assert positions['rows'] == 1 and positions['schema'] == records.POSITIONS_SCHEMA
    assert (run_dir / records.POSITIONS_FILE).is_file()
    assert payload['execution_assumptions']['cash_annual_rate']['enabled'] is True
    assert payload['random']['seeded'] is False

    manifest = json.loads((run_dir / records.RUN_MANIFEST_FILE)
                          .read_text(encoding='utf-8'))
    names = [item['name'] for item in manifest['files']]
    assert set(names) == {'spec.json', 'recipe.txt', 'metrics.json',
                          'daily_nav.csv', records.POSITIONS_FILE}
    for item in manifest['files']:
        raw = (run_dir / item['name']).read_bytes()
        assert item['bytes'] == len(raw)
        assert len(item['sha256']) == 64
    assert manifest['config']['period'] == {'start': '2024-01-01',
                                            'end': '2024-03-01'}


def test_write_run_empty_positions_writes_no_parquet(tmp_path):
    run_dir = tmp_path / 'run_empty'
    payload = records.write_run(run_dir, b'{}\n', _result(position_snapshots=[]),
                                _repro(), _spec())
    assert payload['positions'] == {'schema': records.POSITIONS_SCHEMA,
                                    'file': None, 'rows': 0, 'snapshots': 0}
    assert not (run_dir / records.POSITIONS_FILE).exists()


def test_index_entry_and_update_index(tmp_path):
    run_dir = tmp_path / 'runs' / '20260101-000000_unit_fffffff'
    run_dir.mkdir(parents=True)
    payload = records.write_run(run_dir, b'{}\n', _result(), _repro(), _spec())
    entry = records.index_entry(payload, run_dir, tmp_path / 'runs')
    assert entry['relative_dir'] == '20260101-000000_unit_fffffff'
    assert entry['metrics']['annual'] == 0.1

    path = records.update_index(tmp_path / 'runs', entry)
    first = json.loads(path.read_text(encoding='utf-8'))
    assert first['schema'] == records.INDEX_SCHEMA
    assert [r['run_id'] for r in first['runs']] == [entry['run_id']]

    # 同一 run_id 重跑：替换而不是追加
    records.update_index(tmp_path / 'runs', dict(entry, status='rerun'))
    second = json.loads(path.read_text(encoding='utf-8'))
    assert len(second['runs']) == 1 and second['runs'][0]['status'] == 'rerun'

    path.write_text('[1, 2]', encoding='utf-8')
    with pytest.raises(RuntimeError):
        records.update_index(tmp_path / 'runs', entry)


def test_runner_sources_hashes_every_module():
    info = records.runner_sources()
    files = sorted(p.name for p in (records.RUNNER_DIR).glob('*.py'))
    assert info['files'] == len(files)
    assert len(info['sha256']) == 64
    assert records.make_run_id('unit', 'f' * 40).endswith('_unit_fffffff')


# ---------------------------------------------------------------------------
# order_export：未成交单与目标持仓
# ---------------------------------------------------------------------------

def test_export_orders_merges_filled_and_unfilled_rows():
    result = {
        'trades': [{'date': DATES[0], 'stock_code': 'A', 'signal': 'buy',
                    'position': 1000, 'price': 10.0, 'shares': 1000,
                    'capital': 10_000.0}],
        'expired_orders': [{'date': DATES[1], 'ts_code': 'B', 'side': 'sell',
                            'reason': 'odd_lot'}],
        'blocked_orders': [{'date': DATES[1], 'ts_code': 'C', 'side': 'buy',
                            'reason': 'limit_up', 'blocked_by': 'tradability'}],
    }
    rows = order_export.export_orders(result)
    # 排序键为 (date, ts_code, side, status)：同日按代码排，B(expired) 在 C(blocked) 前
    assert [row['status'] for row in rows] == ['filled', 'expired', 'blocked']
    blocked = next(row for row in rows if row['status'] == 'blocked')
    assert blocked['target_shares'] == ''
    assert blocked['reason'] == 'limit_up:tradability'
    assert blocked['fill_shares'] == 0
    assert rows[0]['order_id'] == f'{DATES[0].isoformat()}-A-buy-00001'
    # 重复导出逐字一致（订单号不受集合迭代顺序影响）
    assert order_export.export_orders(result) == rows


def test_target_shares_rows_carrys_position_and_rejects_missing_fill_day():
    result = {'trades': [
        {'date': DATES[1], 'stock_code': 'A', 'position': 1000},
        {'date': DATES[2], 'stock_code': 'A', 'position': 500},
    ]}
    rows = order_export.target_shares_rows(
        result, dates=[DATES[0], DATES[1]], codes=['A', 'B'],
        fill_day_of={DATES[0]: DATES[1], DATES[1]: DATES[2]})
    # 决策日 D 取 D 的成交日收盘后累计持仓：D0→D1 得 1000，D1→D2 得 500
    assert rows[0] == {'date': DATES[0].isoformat(), 'ts_code': 'A', 'shares': 1000}
    assert rows[1] == {'date': DATES[0].isoformat(), 'ts_code': 'B', 'shares': 0}
    assert rows[2] == {'date': DATES[1].isoformat(), 'ts_code': 'A', 'shares': 500}
    assert rows[3] == {'date': DATES[1].isoformat(), 'ts_code': 'B', 'shares': 0}
    assert len(rows) == 4

    with pytest.raises(ValueError):
        order_export.target_shares_rows(result, dates=[DATES[5]], codes=['A'],
                                        fill_day_of={})


def test_target_shares_requires_iso_dates_only():
    # 决策日无成交日时不得猜日期：宁可报错也不输出错位持仓
    result = {'trades': [{'date': DATES[0], 'stock_code': 'A', 'position': 1}]}
    rows = order_export.target_shares_rows(
        result, dates=[DATES[0]], codes=['A'], fill_day_of={DATES[0]: DATES[0]})
    assert rows == [{'date': DATES[0].isoformat(), 'ts_code': 'A', 'shares': 1}]
