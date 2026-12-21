"""三向口径对拍骨架的单元回归（本项目 run / golden / 外部导出）。

全部离线：三份结果都是合成 JSON / CSV，不依赖本地行情，也不安装任何外部
回测引擎。验证对齐口径、逐项差异、首个不一致定位、容差边界与缺列 / 缺文件
时的状态与要求清单。
"""
from __future__ import annotations

import json

import pytest

from src.backtest.repro import reconcile as core
from tools.repro import reconcile as cli

FIELD_MAP_RQALPHA = {
    'date': 'date',
    'symbol': 'order_book_id',
    'quantity': 'last_quantity',
    'cost': 'commission',
    'equity': 'unit_net_value',
    'metrics.total_return': 'total_returns',
    'metrics.max_drawdown': 'max_drawdown',
    'metrics.turnover': 'turnover',
    'metrics.trade_count': 'trade_count',
    'metrics.total_cost': 'total_cost',
}

CSV_HEADER = ('date,order_book_id,last_quantity,commission,unit_net_value,'
              'total_returns,max_drawdown,turnover,trade_count,total_cost')


def result_payload() -> dict:
    return {
        'metrics': {
            'total_return': 0.25,
            'max_drawdown': -0.12,
            'turnover': 3.5,
            'trade_count': 2,
            'total_cost': 120.0,
        },
        'equity': {
            '2024-01-02': 1.0,
            '2024-01-03': 1.01,
            '2024-01-04': 1.02,
        },
        'trades': [
            {'date': '2024-01-02', 'symbol': '600000.SH',
             'quantity': 100, 'cost': 50.0},
            {'date': '2024-01-04', 'symbol': '600000.SH',
             'quantity': -100, 'cost': 70.0},
        ],
    }


def _write_json(path, payload):
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding='utf-8')
    return path


def _write_csv(path, rows, header=CSV_HEADER):
    lines = [header, *rows]
    path.write_text('\n'.join(lines) + '\n', encoding='utf-8')
    return path


def matched_external_rows() -> list[str]:
    return [
        '2024-01-02,600000.SH,100,50,1.0,0.25,-0.12,3.5,2,120',
        '2024-01-03,600000.SH,0,0,1.01,0.25,-0.12,3.5,2,120',
        '2024-01-04,600000.SH,-100,70,1.02,0.25,-0.12,3.5,2,120',
    ]


@pytest.fixture()
def three_way(tmp_path):
    run = _write_json(tmp_path / 'run.json', result_payload())
    golden = _write_json(tmp_path / 'golden.json', result_payload())
    external = _write_csv(tmp_path / 'rqalpha.csv', matched_external_rows())
    return tmp_path, run, golden, external


def test_three_way_fully_matched(three_way, tmp_path):
    _, run, golden, external = three_way
    mapping = _write_json(tmp_path / 'map.json', FIELD_MAP_RQALPHA)
    payload = core.reconcile(run, golden, external,
                             field_map=cli.load_field_map(mapping))
    assert payload['status'] == core.STATUS_MATCHED
    assert payload['first_mismatch'] is None
    assert payload['requires'] == []
    assert [row['item'] for row in payload['items']] == list(core.METRIC_ITEMS)
    assert payload['sources']['external']['trades'] == 2
    assert payload['pairs']['run_vs_external']['equity']['points'] == 3
    assert payload['pairs']['run_vs_golden']['status'] == core.STATUS_MATCHED


def test_single_point_drift_locates_first_mismatch(three_way):
    _, run, golden, _ = three_way
    drifted = result_payload()
    drifted['equity']['2024-01-03'] = 1.0105
    payload = core.reconcile(run, drifted, None)
    assert payload['status'] == core.STATUS_MISMATCH
    first = payload['first_mismatch']
    assert first['pair'] == 'run_vs_golden'
    assert first['kind'] == 'equity'
    assert first['key'] == '2024-01-03'
    assert first['rel_diff'] == pytest.approx(0.0005 / 1.0105)
    equity = payload['pairs']['run_vs_golden']['equity']
    assert equity['mismatches'] == 1
    assert equity['points'] == 3


def test_metric_item_drift_reported_before_series(three_way):
    _, run, golden, _ = three_way
    drifted = result_payload()
    drifted['metrics']['total_cost'] = 121.0
    payload = core.reconcile(run, drifted, None)
    first = payload['first_mismatch']
    assert first['kind'] == 'metric'
    assert first['key'] == 'total_cost'
    costs = next(row for row in payload['items'] if row['item'] == 'total_cost')
    assert costs['status'] == core.STATUS_MISMATCH


def test_trade_missing_on_one_side_is_mismatch(three_way):
    _, run, golden, _ = three_way
    trimmed = result_payload()
    trimmed['trades'] = trimmed['trades'][:1]
    trimmed['metrics']['trade_count'] = 1
    payload = core.reconcile(run, trimmed, None)
    assert payload['status'] == core.STATUS_MISMATCH
    trades = payload['pairs']['run_vs_golden']['trades']
    assert trades['only_left'] == ['2024-01-04|600000.SH']
    kinds = {diff['kind'] for diff in trades['diffs']}
    assert kinds == {'trade_missing'}


def test_relative_tolerance_boundary(three_way):
    _, run, _, _ = three_way
    within = result_payload()
    within['equity']['2024-01-03'] = 1.01 * (1 + 1e-6)
    payload = core.reconcile(run, within, None, rel_tol=1e-6)
    assert payload['pairs']['run_vs_golden']['status'] == core.STATUS_MATCHED

    beyond = result_payload()
    beyond['equity']['2024-01-03'] = 1.01 * (1 + 2e-6)
    payload = core.reconcile(run, beyond, None, rel_tol=1e-6)
    assert payload['pairs']['run_vs_golden']['status'] == core.STATUS_MISMATCH
    assert payload['first_mismatch']['key'] == '2024-01-03'


def test_absolute_tolerance_boundary(three_way):
    _, run, _, _ = three_way
    golden = result_payload()
    golden['equity']['2024-01-03'] = 1.010001
    relaxed = core.reconcile(run, golden, None, rel_tol=0.0, abs_tol=1e-6)
    assert relaxed['pairs']['run_vs_golden']['status'] == core.STATUS_MATCHED
    strict = core.reconcile(run, golden, None, rel_tol=0.0, abs_tol=9e-7)
    assert strict['pairs']['run_vs_golden']['status'] == core.STATUS_MISMATCH


def test_negative_tolerance_rejected(three_way):
    _, run, golden, _ = three_way
    with pytest.raises(ValueError):
        core.reconcile(run, golden, None, rel_tol=-1e-6)


def test_missing_external_file_is_not_executed(three_way):
    _, run, golden, _ = three_way
    payload = core.reconcile(run, golden, '/no/such/rqalpha_export.csv')
    assert payload['status'] == core.STATUS_NOT_EXECUTED
    assert payload['sources']['external']['status'] == core.STATUS_NOT_EXECUTED
    assert any('rqalpha_export.csv' in item for item in payload['requires'])
    assert payload['pairs']['run_vs_external']['status'] == core.STATUS_NOT_EXECUTED
    # 不伪造：外部来源没有拿到任何数值
    assert payload['sources']['external']['metrics'] == {}
    assert payload['sources']['external']['trades'] == 0


def test_missing_external_column_lists_required_fields(three_way, tmp_path):
    _, run, golden, _ = three_way
    bad = _write_csv(tmp_path / 'bad.csv',
                     ['2024-01-02,100,50'],
                     header='date,last_quantity,commission')
    payload = core.reconcile(run, golden, bad,
                             field_map=cli.load_field_map(
                                 _write_json(tmp_path / 'm.json',
                                             FIELD_MAP_RQALPHA)))
    assert payload['status'] == core.STATUS_NOT_EXECUTED
    requires = ' '.join(payload['requires'])
    assert 'order_book_id' in requires
    assert payload['sources']['external']['trades'] == 0


def test_missing_run_file_is_not_executed(three_way):
    _, _, golden, _ = three_way
    payload = core.reconcile('/no/such/run.json', golden, None)
    assert payload['status'] == core.STATUS_NOT_EXECUTED
    assert payload['pairs']['run_vs_golden']['status'] == core.STATUS_NOT_EXECUTED
    run_item = payload['items'][0]['run']
    assert run_item is None


def test_cli_exit_codes_and_output(three_way, tmp_path, capsys):
    _, run, golden, external = three_way
    mapping = _write_json(tmp_path / 'map.json', FIELD_MAP_RQALPHA)
    out = tmp_path / 'reconcile_out.json'
    code = cli.main(['--run', str(run), '--golden', str(golden),
                     '--external', str(external), '--map', str(mapping),
                     '--out', str(out)])
    assert code == 0
    payload = json.loads(out.read_text(encoding='utf-8'))
    assert payload['status'] == core.STATUS_MATCHED
    assert '三向对拍' in capsys.readouterr().out


def test_cli_mismatch_exit_code(three_way, tmp_path):
    _, run, _, _ = three_way
    drifted = result_payload()
    drifted['equity']['2024-01-03'] = 1.5
    golden = _write_json(tmp_path / 'golden_drift.json', drifted)
    code = cli.main(['--run', str(run), '--golden', str(golden)])
    assert code == 6


def test_cli_not_executed_exit_code(three_way):
    _, run, golden, _ = three_way
    code = cli.main(['--run', str(run), '--golden', str(golden)])
    assert code == 3


def test_cli_rejects_broken_field_map(three_way, tmp_path):
    _, run, golden, external = three_way
    broken = tmp_path / 'broken_map.json'
    broken.write_text('[]', encoding='utf-8')
    code = cli.main(['--run', str(run), '--golden', str(golden),
                     '--external', str(external), '--map', str(broken)])
    assert code == 2
