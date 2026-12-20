"""绩效报告层单测：合成净值/交易记录，覆盖正常、空数据、缺失日期、回撤区间。

全部离线、无 data/local_store 依赖；不触碰回测引擎与数据目录。
"""

from __future__ import annotations

import json
import math
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.backtest.performance.performance_analyzer import annualized_return
from src.backtest.reporting import (
    build_performance_report,
    equity_curve_to_series,
    load_result_payload,
    render_html,
    render_markdown,
)
from src.backtest.reporting.quantstats_adapter import (
    crosscheck_metrics,
    quantstats_available,
)
from tools import performance_report as cli


def _equity_records(periods: int = 750, seed: int = 7) -> list[dict[str, object]]:
    """2023-01-02 起的确定性日频净值（固定随机种子，可复现）。"""
    rng = np.random.default_rng(seed)
    index = pd.bdate_range('2023-01-02', periods=periods)
    returns = 0.0004 + rng.normal(0.0, 0.01, periods)
    values = 1_000_000.0 * np.cumprod(1.0 + returns)
    return [{'date': day.strftime('%Y-%m-%d'), 'equity': float(value)}
            for day, value in zip(index, values, strict=True)]


def _trades_records() -> list[dict[str, object]]:
    """两笔买卖配对：买入 1000 元、卖出 1050 元，成本各 5 元。"""
    return [
        {'date': '2023-01-04', 'signal': 'buy', 'price': 10.0, 'shares': 100,
         'cost': 5.0, 'stock_code': '000001.SZ'},
        {'date': '2023-03-06', 'signal': 'sell', 'price': 10.5, 'shares': 100,
         'cost': 5.2, 'stock_code': '000001.SZ'},
    ]


def _report(records: list[dict[str, object]], trades: object = None, **kwargs):
    return build_performance_report(records, trades=trades,
                                    title='单测绩效报告', **kwargs)


def test_normal_report_metrics_are_consistent():
    records = _equity_records()
    report = _report(records, _trades_records(), crosscheck=False)

    assert report.status == 'ok'
    assert report.missing == []
    summary = report.metrics['summary']
    equity = report.equity
    assert equity is not None
    initial, final = float(equity.iloc[0]), float(equity.iloc[-1])
    days = int((equity.index[-1] - equity.index[0]).days)

    assert summary['cumulative_return'] == pytest.approx(final / initial - 1.0)
    assert summary['annual_return'] == pytest.approx(
        annualized_return(initial, final, days))
    assert summary['nav_final'] == pytest.approx(final / initial)
    assert summary['volatility'] > 0
    assert math.isfinite(summary['sharpe'])
    assert math.isfinite(summary['sortino'])

    drawdown = equity / equity.cummax() - 1.0
    assert summary['max_drawdown'] == pytest.approx(abs(float(drawdown.min())))
    assert summary['calmar'] == pytest.approx(
        summary['annual_return'] / summary['max_drawdown'])

    monthly_growth = math.prod(1.0 + item['return']
                               for item in report.metrics['monthly'])
    annual_growth = math.prod(1.0 + item['return']
                              for item in report.metrics['annual'])
    assert monthly_growth == pytest.approx(final / initial)
    assert annual_growth == pytest.approx(final / initial)
    assert {item['year'] for item in report.metrics['annual']} == {2023, 2024, 2025}

    turnover = report.metrics['turnover']
    cost = report.metrics['cost']
    assert turnover is not None and cost is not None
    average_equity = float(equity.mean())
    years = days / 365.25
    assert turnover['one_way'] == pytest.approx(1000.0 / average_equity / years)
    assert turnover['two_way'] == pytest.approx(2050.0 / average_equity / years)
    assert cost['total'] == pytest.approx(10.2)
    assert cost['bps'] == pytest.approx(10.2 / 2050.0 * 1e4)
    assert cost['trade_rows'] == 2


def test_empty_equity_requires_data_without_numbers():
    report = _report([])

    assert report.status == 'requires_data'
    assert report.requires_data
    assert report.metrics == {}
    assert 'equity_curve' in report.missing

    page = render_html(report, plotly_mode='cdn')
    markdown = render_markdown(report)
    assert 'status: requires_data' in page
    assert 'requires_data' in markdown
    assert '累计收益' not in page
    assert '累计收益' not in markdown


def test_single_point_requires_data():
    report = _report([{'date': '2024-01-02', 'equity': 100.0}])

    assert report.status == 'requires_data'
    assert report.metrics == {}
    assert '至少需要 2 个' in '；'.join(report.diagnostics['reasons'])


def test_missing_dates_are_skipped_and_counted():
    records = [
        {'date': '2024-01-02', 'equity': 100.0},
        {'date': None, 'equity': 101.0},
        {'date': 'not-a-date', 'equity': 102.0},
        {'date': '2024-01-04', 'equity': 103.0},
        {'date': '2024-01-05', 'equity': 104.0},
        {'date': '2024-01-08', 'equity': 105.0},
    ]
    report = _report(records, crosscheck=False)

    assert report.status == 'ok'
    diagnostics = report.diagnostics['equity']
    assert diagnostics['input_rows'] == 6
    assert diagnostics['kept_rows'] == 4
    assert diagnostics['skipped_invalid_date'] == 2
    assert diagnostics['max_gap_days'] == 3  # 01-05 → 01-08 跨周末
    assert len(report.equity) == 4


def test_duplicate_dates_keep_last_value():
    records = [
        {'date': '2024-01-02', 'equity': 100.0},
        {'date': '2024-01-03', 'equity': 101.0},
        {'date': '2024-01-03', 'equity': 102.0},
        {'date': '2024-01-04', 'equity': 103.0},
    ]
    normalized = equity_curve_to_series(records)

    assert normalized.diagnostics['duplicate_dates'] == 1
    assert list(normalized.series.to_numpy()) == [100.0, 102.0, 103.0]


def test_single_day_drawdown():
    records = [
        {'date': '2024-01-02', 'equity': 100.0},
        {'date': '2024-01-03', 'equity': 110.0},
        {'date': '2024-01-04', 'equity': 109.0},
    ]
    report = _report(records, crosscheck=False)

    summary = report.metrics['summary']
    assert summary['max_drawdown'] == pytest.approx(1.0 / 110.0)
    episode = report.metrics['drawdown']['episodes'][0]
    assert episode['peak_date'] == '2024-01-03'
    assert episode['trough_date'] == '2024-01-04'
    assert episode['recovery_date'] is None
    assert episode['depth'] == pytest.approx(-1.0 / 110.0)
    assert summary['max_dd_peak_date'] == '2024-01-03'
    assert summary['max_dd_trough_date'] == '2024-01-04'


def test_multi_day_drawdown_episode_and_recovery():
    records = [
        {'date': '2024-01-02', 'equity': 100.0},
        {'date': '2024-01-03', 'equity': 110.0},
        {'date': '2024-01-04', 'equity': 99.0},
        {'date': '2024-01-05', 'equity': 100.0},
        {'date': '2024-01-08', 'equity': 105.0},
        {'date': '2024-01-09', 'equity': 112.0},
    ]
    report = _report(records, crosscheck=False)

    summary = report.metrics['summary']
    assert summary['max_drawdown'] == pytest.approx(11.0 / 110.0)
    episode = report.metrics['drawdown']['episodes'][0]
    assert episode['peak_date'] == '2024-01-03'
    assert episode['trough_date'] == '2024-01-04'
    assert episode['recovery_date'] == '2024-01-09'
    assert episode['length_days'] == 6
    assert summary['max_dd_duration_days'] == 6
    assert summary['max_dd_recovery_date'] == '2024-01-09'


def test_trades_not_provided_marks_section_requires_data():
    report = _report(_equity_records(periods=60), trades=None, crosscheck=False)

    assert report.status == 'ok'
    assert report.missing == ['trades']
    assert report.metrics['turnover'] is None
    assert report.metrics['cost'] is None
    assert 'requires_data：未提供交易记录' in render_markdown(report)


def test_empty_trade_list_is_zero_turnover():
    report = _report(_equity_records(periods=60), trades=[], crosscheck=False)

    assert report.status == 'ok'
    assert report.missing == []
    assert report.metrics['turnover']['one_way'] == 0.0
    assert report.metrics['cost']['total'] == 0.0
    assert report.metrics['cost']['bps'] is None


def test_renderers_embed_charts_and_metrics(tmp_path: Path):
    report = _report(_equity_records(), _trades_records(), crosscheck=False)

    page = render_html(report, plotly_mode='inline')
    markdown = render_markdown(report)
    assert '<html' in page
    assert '单测绩效报告' in page
    assert 'equity-chart' in page
    assert 'Plotly' in page
    assert len(page) > 1_000_000  # plotly.js 内联，离线可打开
    assert '| 累计收益 |' in markdown
    assert '## 五、换手与成本' in markdown

    html_path = tmp_path / 'report.html'
    md_path = tmp_path / 'report.md'
    html_path.write_text(page, encoding='utf-8')
    md_path.write_text(markdown, encoding='utf-8')
    assert html_path.stat().st_size > 1_000_000
    assert md_path.stat().st_size > 500


def test_quantstats_crosscheck_is_optional_and_degrades():
    equity = _report(_equity_records(periods=120), crosscheck=False).equity
    assert equity is not None
    result = crosscheck_metrics(equity)

    if quantstats_available():
        assert result is not None
        assert {'sharpe', 'sortino', 'max_drawdown'} <= set(result['metrics'])
    else:
        assert result is None


def test_load_result_payload_accepts_runner_nav_shape(tmp_path: Path):
    payload = {
        'nav': [['2024-01-02', 100.0], ['2024-01-03', 101.0]],
        'trades': _trades_records(),
        'title': 'runner 结果',
    }
    path = tmp_path / 'run.json'
    path.write_text(json.dumps(payload), encoding='utf-8')

    equity, trades, meta = load_result_payload(path)
    assert equity == payload['nav']
    assert trades == payload['trades']
    assert meta['title'] == 'runner 结果'


def test_run_metrics_section_aligns_with_runner_metrics():
    records = _equity_records(periods=120)
    trades = _trades_records()
    base = _report(records, trades, crosscheck=False)
    summary = base.metrics['summary']
    run_metrics = {
        'annual': summary['annual_return'],
        'max_drawdown': -summary['max_drawdown'],
        'final_equity': summary['final_equity'],
        'turnover_one_way': base.metrics['turnover']['one_way'],
        'cost_total': base.metrics['cost']['total'],
        'trades': 2,
    }
    report = build_performance_report(
        records, trades=trades, title='对照', crosscheck=False,
        run_metrics=run_metrics)

    markdown = render_markdown(report)
    page = render_html(report, plotly_mode='cdn')
    assert '与 run 记录对照' in page
    assert '## 七、与 run 记录对照' in markdown
    assert '| 年化收益 |' in markdown
    assert '| 0.000000 |' in markdown  # 同口径下差异为 0
    assert '与 run 记录对照' not in render_markdown(base)


def test_cli_writes_reports_and_returns_zero(tmp_path: Path):
    result_path = tmp_path / 'run.json'
    result_path.write_text(json.dumps({
        'equity_curve': _equity_records(periods=120),
        'trades': _trades_records(),
    }), encoding='utf-8')

    code = cli.main(['--result', str(result_path), '--plotly', 'cdn'])

    assert code == 0
    assert (tmp_path / 'run_performance.html').is_file()
    assert (tmp_path / 'run_performance.md').is_file()


def test_cli_returns_requires_data_code(tmp_path: Path):
    result_path = tmp_path / 'empty.json'
    result_path.write_text(json.dumps({'equity_curve': []}), encoding='utf-8')

    code = cli.main(['--result', str(result_path), '--out-html',
                     str(tmp_path / 'empty.html'), '--out-md',
                     str(tmp_path / 'empty.md')])

    assert code == 3
    assert 'requires_data' in (tmp_path / 'empty.html').read_text(encoding='utf-8')


def test_cli_rejects_missing_inputs():
    assert cli.main([]) == 1


def _equity_from_returns(returns: list[float]) -> list[dict[str, object]]:
    """已知收益序列 → 净值曲线（首点 100，末尾收益数与输入一一对应）。"""
    index = pd.bdate_range('2024-01-02', periods=len(returns) + 1)
    values = np.concatenate([[100.0], 100.0 * np.cumprod(1.0 + np.asarray(returns))])
    return [{'date': day.strftime('%Y-%m-%d'), 'equity': float(value)}
            for day, value in zip(index, values, strict=True)]


def test_distribution_and_risk_metrics_known_sequence():
    """已知收益序列 [1%,2%,3%,10%]：偏度/峰度/波动/Sharpe 与手算一致。"""
    report = _report(_equity_from_returns([0.01, 0.02, 0.03, 0.10]),
                     crosscheck=False)
    summary = report.metrics['summary']

    assert summary['skew'] == pytest.approx(1.7636326148038883)
    assert summary['kurtosis'] == pytest.approx(3.2280000000000015)
    assert summary['annual_return'] == pytest.approx(12240.787823162138)
    assert summary['volatility'] == pytest.approx(0.6480740698407866)
    assert summary['sharpe'] == pytest.approx(15.553777676178864)
    assert summary['max_drawdown'] == pytest.approx(0.0)
    # 全正收益：无回撤 → Calmar 无定义；无下行偏差 → Sortino 无定义（不填 0）
    assert summary['calmar'] is None
    assert summary['sortino'] is None


def test_sortino_and_calmar_known_sequence():
    """已知含负收益序列：Sortino=9.5247、Calmar=177.7538（手算固定值）。"""
    report = _report(_equity_from_returns([0.02, -0.01, 0.03, -0.02, 0.01]),
                     crosscheck=False)
    summary = report.metrics['summary']

    assert summary['sortino'] == pytest.approx(9.524704719832526)
    assert summary['calmar'] == pytest.approx(177.75383109873727)
    assert summary['annual_return'] == pytest.approx(3.5550766219747487)
    assert summary['max_drawdown'] == pytest.approx(0.02)
    assert summary['skew'] == pytest.approx(-0.23551393640880594)
    assert summary['kurtosis'] == pytest.approx(-1.9632233639805303)


def test_zero_volatility_metrics_stay_none():
    """零波动净值：波动记 0，Sharpe/Sortino/Calmar/偏度/峰度均 None（不填 0）。"""
    records = [{'date': day, 'equity': 100.0} for day in
               ('2024-01-02', '2024-01-03', '2024-01-04', '2024-01-05',
                '2024-01-08')]
    report = _report(records, crosscheck=False)
    summary = report.metrics['summary']

    assert summary['volatility'] == pytest.approx(0.0)
    assert summary['sharpe'] is None
    assert summary['sortino'] is None
    assert summary['calmar'] is None
    assert summary['skew'] is None
    assert summary['kurtosis'] is None


def test_benchmark_missing_marks_requires_data_and_pbo_not_executed():
    report = _report(_equity_from_returns([0.01, -0.02, 0.03]), crosscheck=False)

    block = report.metrics['benchmark']
    assert block['status'] == 'requires_data'
    assert block['ir'] is None
    assert block['te'] is None

    pbo = report.metrics['pbo']
    assert pbo['status'] == 'not_executed'
    assert pbo['pbo'] is None
    assert 'l6_robustness' in pbo['generate_command']

    markdown = render_markdown(report)
    page = render_html(report, plotly_mode='cdn')
    assert 'requires_data' in markdown
    assert 'not_executed' in markdown
    assert 'IR/TE/PBO' in page
    assert 'not_executed' in page


def test_benchmark_relative_ir_te_known_values():
    """基准恒为 100（零收益）：IR/TE 等于策略自身的 Sharpe/波动，观测数按对齐计。"""
    returns = [0.02, -0.01, 0.03, -0.02, 0.01]
    bench_days = pd.bdate_range('2024-01-01', periods=7)
    benchmark = [{'date': day.strftime('%Y-%m-%d'), 'equity': 100.0}
                 for day in bench_days]
    report = _report(_equity_from_returns(returns), benchmark=benchmark,
                     crosscheck=False)

    block = report.metrics['benchmark']
    assert block['status'] == 'executed'
    assert block['observations'] == 5
    assert block['te'] == pytest.approx(0.3291808013842849)
    assert block['ir'] == pytest.approx(4.593220484431882)
    assert block['excess_annual'] == pytest.approx(1.512)


def test_slippage_sensitivity_three_tiers_anchor_to_base():
    report = _report(_equity_records(periods=120), _trades_records(),
                     crosscheck=False)
    block = report.metrics['slippage']
    summary = report.metrics['summary']

    assert block['status'] == 'executed'
    assert [item['cost_multiplier'] for item in block['tiers']] == [0.5, 1.0, 2.0]
    base = block['tiers'][1]
    assert base['annual_return'] == pytest.approx(summary['annual_return'])
    assert base['max_drawdown'] == pytest.approx(summary['max_drawdown'])
    assert base['volatility'] == pytest.approx(summary['volatility'])
    assert base['sharpe'] == pytest.approx(summary['sharpe'])
    assert block['tiers'][2]['annual_return'] < block['tiers'][0]['annual_return']


def test_capacity_estimate_uses_adv_and_participation_cap():
    trades = [
        {'date': '2024-01-03', 'signal': 'buy', 'price': 10.0, 'shares': 100,
         'cost': 1.0, 'stock_code': 'A', 'adv': 100_000.0},
        {'date': '2024-01-03', 'signal': 'buy', 'price': 10.0, 'shares': 100,
         'cost': 1.0, 'stock_code': 'A', 'adv': 100_000.0},
        {'date': '2024-01-04', 'signal': 'buy', 'price': 20.0, 'shares': 100,
         'cost': 1.0, 'stock_code': 'B', 'adv': 50_000.0},
    ]
    report = _report(_equity_from_returns([0.01, 0.02, 0.03, 0.01, 0.02]),
                     trades=trades, crosscheck=False)
    block = report.metrics['capacity']

    assert block['status'] == 'executed'
    assert block['participation_cap'] == pytest.approx(0.10)
    assert block['portfolio_capacity'] == pytest.approx(10_000.0)
    assert block['binding_stock'] == 'B'
    by_stock = {item['stock_code']: item for item in block['stocks']}
    assert by_stock['A']['weight'] == pytest.approx(0.5)
    assert by_stock['B']['weight'] == pytest.approx(0.5)
    assert by_stock['A']['capacity'] == pytest.approx(20_000.0)


def test_capacity_requires_adv_column():
    trades = [{'date': '2024-01-03', 'signal': 'buy', 'price': 10.0,
               'shares': 100, 'cost': 1.0, 'stock_code': 'A'}]
    report = _report(_equity_from_returns([0.01, 0.02, 0.03]), trades=trades,
                     crosscheck=False)

    block = report.metrics['capacity']
    assert block['status'] == 'requires_data'
    assert block['portfolio_capacity'] is None
    assert 'adv' in block['reason']
    assert 'requires_data' in render_markdown(report)


def test_report_contains_extended_blocks_and_snake_case_fields():
    report = _report(_equity_records(periods=120), _trades_records(),
                     crosscheck=False)
    metrics = report.metrics

    assert {'distribution', 'benchmark', 'capacity', 'slippage', 'pbo'} <= set(metrics)
    for key in ('sortino', 'calmar', 'skew', 'kurtosis'):
        assert key in metrics['summary']
    for key in ('status', 'ir', 'te', 'excess_annual', 'observations',
                'annualization_factor'):
        assert key in metrics['benchmark']
    for key in ('status', 'tiers', 'multipliers'):
        assert key in metrics['slippage']
    for key in ('status', 'participation_cap', 'portfolio_capacity',
                'binding_stock', 'stock_count', 'stocks'):
        assert key in metrics['capacity']
    for key in ('status', 'pbo', 'pbo_state', 'source', 'generate_command'):
        assert key in metrics['pbo']
    for block in (metrics['benchmark'], metrics['slippage'],
                  metrics['capacity'], metrics['pbo']):
        assert all(isinstance(key, str) and key == key.lower() for key in block)

    markdown = render_markdown(report)
    page = render_html(report, plotly_mode='cdn')
    assert '## 九、IR/TE/PBO' in markdown
    assert '## 十、容量估算' in markdown
    assert '## 十一、滑点敏感性' in markdown
    for token in ('IR/TE/PBO', '容量估算', '滑点敏感性'):
        assert token in page


def test_pbo_block_reads_local_result_file(tmp_path: Path):
    pbo_path = tmp_path / 'pbo_result.json'
    pbo_path.write_text(json.dumps({
        'schema': 'l6-robustness-verdict-v2', 'pbo': 0.25,
        'pbo_state': 'executed', 'excess_dsr': 0.9,
    }), encoding='utf-8')
    payload = json.loads(pbo_path.read_text(encoding='utf-8'))
    report = _report(_equity_from_returns([0.01, 0.02, 0.03]),
                     pbo=payload, pbo_source=str(pbo_path), crosscheck=False)

    pbo = report.metrics['pbo']
    assert pbo['status'] == 'executed'
    assert pbo['pbo'] == pytest.approx(0.25)
    assert pbo['excess_dsr'] == pytest.approx(0.9)
    assert str(pbo_path) in render_markdown(report)


def test_cli_accepts_benchmark_and_pbo_inputs(tmp_path: Path):
    result_path = tmp_path / 'run.json'
    result_path.write_text(json.dumps({
        'equity_curve': _equity_records(periods=120),
        'trades': _trades_records(),
    }), encoding='utf-8')
    bench_path = tmp_path / 'bench.csv'
    pd.DataFrame({
        'date': pd.bdate_range('2023-01-02', periods=130).strftime('%Y-%m-%d'),
        'close': 100.0,
    }).to_csv(bench_path, index=False)
    pbo_path = tmp_path / 'pbo.json'
    pbo_path.write_text(json.dumps({'pbo': 0.2, 'pbo_state': 'executed'}),
                        encoding='utf-8')

    code = cli.main(['--result', str(result_path), '--benchmark', str(bench_path),
                     '--pbo', str(pbo_path), '--plotly', 'cdn'])

    assert code == 0
    page = (tmp_path / 'run_performance.html').read_text(encoding='utf-8')
    markdown = (tmp_path / 'run_performance.md').read_text(encoding='utf-8')
    assert 'IR/TE/PBO' in page
    assert '| PBO |' in markdown
    assert '0.200' in markdown
