"""Markdown 渲染器：与 HTML 同源的指标表，便于入库/贴进工单。

缺失值一律写 ``—``；``requires_data`` 状态只输出提示与数据质量，不出指标表。
"""

from __future__ import annotations

import math
from typing import Any

from .quantstats_adapter import CROSSCHECK_KEYS
from .report import PerformanceReport


def _fmt(value: Any, digits: int = 2, suffix: str = '') -> str:
    """数值格式化：``None`` / NaN 显示破折号。"""
    if value is None:
        return '—'
    if isinstance(value, str):
        return value
    number = float(value)
    if math.isnan(number) or math.isinf(number):
        return '—'
    return f'{number:,.{digits}f}{suffix}'


def _pct(value: Any, digits: int = 2) -> str:
    """小数 → 百分数文本。"""
    if value is None:
        return '—'
    return _fmt(float(value) * 100.0, digits, '%')


def _table(header: list[str], rows: list[list[str]]) -> str:
    """渲染 Markdown 表格。"""
    lines = ['| ' + ' | '.join(header) + ' |',
             '|' + '|'.join(['---'] * len(header)) + '|']
    lines.extend('| ' + ' | '.join(row) + ' |' for row in rows)
    return '\n'.join(lines)


_RUN_COMPARE = (
    ('年化收益', 'annual_return', 'annual', 1.0),
    ('最大回撤', 'max_drawdown', 'max_drawdown', -1.0),
    ('期末权益', 'final_equity', 'final_equity', 1.0),
    ('年换手（单边）', 'turnover_one_way', 'turnover_one_way', 1.0),
    ('年换手（双边）', 'turnover_two_way', 'turnover_two_way', 1.0),
    ('成本总额', 'cost_total', 'cost_total', 1.0),
    ('交易笔数', 'trades', 'trades', 1.0),
)


def _own_run_values(report: PerformanceReport) -> dict[str, Any]:
    """报告侧可与 run 记录逐项对齐的指标值。"""
    summary = report.metrics['summary']
    turnover = report.metrics.get('turnover') or {}
    cost = report.metrics.get('cost') or {}
    return {
        'annual_return': summary['annual_return'],
        'max_drawdown': summary['max_drawdown'],
        'final_equity': summary['final_equity'],
        'turnover_one_way': turnover.get('one_way'),
        'turnover_two_way': turnover.get('two_way'),
        'cost_total': cost.get('total'),
        'trades': cost.get('trade_rows'),
    }


def _run_compare_section(report: PerformanceReport) -> str:
    """与结果 JSON 的 runner ``metrics`` 对照；无共同字段时返回空串。"""
    run = report.run_metrics or {}
    if not run:
        return ''
    own = _own_run_values(report)
    rows = []
    for label, own_key, run_key, sign in _RUN_COMPARE:
        if run_key not in run or own.get(own_key) is None:
            continue
        own_value = float(own[own_key])
        run_value = float(run[run_key])
        delta = own_value - sign * run_value
        digits = 0 if run_key == 'trades' else 6
        rows.append([label, _fmt(own_value, digits), _fmt(run_value, digits),
                     _fmt(delta, digits)])
    if not rows:
        return ''
    return ('## 七、与 run 记录对照\n\n'
            + _table(['指标', '本报告', 'run 记录', '差异'], rows)
            + '\n\nrun 记录取自结果 JSON 的 `metrics` 块（runner 口径、小数）；'
            '最大回撤按绝对值对齐，差异为「本报告 − run 记录」。')


def _summary_section(report: PerformanceReport) -> str:
    summary = report.metrics['summary']
    drawdown = report.metrics['drawdown']
    rows = [
        ['累计收益', _pct(summary['cumulative_return'])],
        ['年化收益', _pct(summary['annual_return'])],
        ['年化波动', _pct(summary['volatility'])],
        ['Sharpe', _fmt(summary['sharpe'], 2)],
        ['Sortino', _fmt(summary['sortino'], 2)],
        ['最大回撤', _pct(summary['max_drawdown'])],
        ['Calmar', _fmt(summary['calmar'], 2)],
        ['期末净值', _fmt(summary['nav_final'], 4)],
        ['区间', f"{summary['start']} ~ {summary['end']}"],
        ['日历天数 / 观测数',
         f"{summary['days']} / {_fmt(summary['observations'], 0)}"],
        ['期初 / 期末权益',
         f"{_fmt(summary['initial_equity'])} / {_fmt(summary['final_equity'])}"],
        ['最大回撤区间',
         f"{summary['max_dd_peak_date'] or '—'} → "
         f"{summary['max_dd_trough_date'] or '—'}"],
        ['最大回撤修复日', summary['max_dd_recovery_date'] or '未修复'],
        ['最大回撤历时(天)', _fmt(summary['max_dd_duration_days'], 0)],
        ['最长水下(天)', _fmt(drawdown['longest_underwater_days'], 0)],
        ['当前回撤', _pct(drawdown['current'])],
        [f"{drawdown['rolling_window']} 期滚动最差回撤",
         _pct(drawdown['rolling_worst_last'])],
        ['单日最优 / 最差',
         f"{_pct(summary['best_day'])} / {_pct(summary['worst_day'])}"],
        ['上涨日占比', _pct(summary['positive_day_ratio'])],
    ]
    note = ''
    if summary['days'] < 365:
        note = (f"\n\n区间仅 {summary['days']} 个自然日（不足一年），年化收益/"
                '波动/Calmar 为按复利外推的结果，不宜直接与长周期业绩比较。')
    return '## 一、核心指标\n\n' + _table(['指标', '值'], rows) + note


def _monthly_section(report: PerformanceReport) -> str:
    monthly = {(item['year'], item['month']): item['return']
               for item in report.metrics['monthly']}
    annual = {item['year']: item['return'] for item in report.metrics['annual']}
    years = sorted({year for year, _ in monthly})
    if not years:
        return '## 二、月度收益\n\n无月度数据。'
    rows = []
    for year in years:
        row = [str(year)]
        row.extend(_pct(monthly.get((year, month))) for month in range(1, 13))
        row.append(_pct(annual.get(year)))
        rows.append(row)
    header = ['年份'] + [f'{month}月' for month in range(1, 13)] + ['全年']
    return '## 二、月度收益\n\n' + _table(header, rows)


def _annual_section(report: PerformanceReport) -> str:
    annual = report.metrics['annual']
    if not annual:
        return '## 三、年度收益\n\n无年度数据。'
    rows = [[str(item['year']), _pct(item['return'])] for item in annual]
    return '## 三、年度收益\n\n' + _table(['年份', '收益'], rows)


def _drawdown_section(report: PerformanceReport) -> str:
    episodes = report.metrics['drawdown']['episodes']
    if not episodes:
        return '## 四、回撤区间\n\n区间内无回撤。'
    rows = [[item['peak_date'], item['trough_date'], _pct(item['depth']),
             item['recovery_date'] or '未修复', str(item['length_days'])]
            for item in episodes]
    return (f'## 四、回撤区间（最深 {len(episodes)} 段）\n\n'
            + _table(['峰值日', '谷底日', '深度', '修复日', '历时(天)'], rows))


def _turnover_section(report: PerformanceReport) -> str:
    turnover = report.metrics['turnover']
    cost = report.metrics['cost']
    if turnover is None or cost is None:
        return ('## 五、换手与成本\n\n'
                'requires_data：未提供交易记录，换手与成本段跳过（不估算、不填 0）。')
    rows = [
        ['年换手（单边）', _fmt(turnover['one_way'], 2, ' ×')],
        ['年换手（双边）', _fmt(turnover['two_way'], 2, ' ×')],
        ['买入 / 卖出成交额',
         f"{_fmt(turnover['buy_notional'])} / {_fmt(turnover['sell_notional'])}"],
        ['平均权益', _fmt(turnover['average_equity'])],
        ['成本总额', _fmt(cost['total'])],
        ['成本 / 成交额 (bps)', _fmt(cost['bps'], 2)],
        ['成本占毛利比', _pct(cost['share_of_gross'])],
        ['年化成本 / 平均权益', _fmt(cost['annual_pct'], 2, '%')],
        ['交易笔数', _fmt(cost['trade_rows'], 0)],
    ]
    return '## 五、换手与成本\n\n' + _table(['指标', '值'], rows)


def _quality_section(report: PerformanceReport) -> str:
    equity = report.diagnostics.get('equity', {})
    trades = report.diagnostics.get('trades', {})
    rows = [
        ['净值输入行数', _fmt(equity.get('input_rows'), 0)],
        ['净值保留行数', _fmt(equity.get('kept_rows'), 0)],
        ['无效日期被剔除', _fmt(equity.get('skipped_invalid_date'), 0)],
        ['无效/非有限净值被剔除', _fmt(equity.get('skipped_invalid_value'), 0)],
        ['非正净值被剔除', _fmt(equity.get('skipped_non_positive'), 0)],
        ['重复日期（保留最后一条）', _fmt(equity.get('duplicate_dates'), 0)],
        ['最大日历缺口(天)', _fmt(equity.get('max_gap_days'), 0)],
        ['超 15 天缺口段数', _fmt(equity.get('long_gaps'), 0)],
    ]
    if trades.get('provided'):
        rows.extend([
            ['交易输入行数', _fmt(trades.get('input_rows'), 0)],
            ['交易保留行数', _fmt(trades.get('kept_rows'), 0)],
            ['交易字段无效被剔除', _fmt(trades.get('skipped_invalid_fields'), 0)],
            ['未知方向被剔除', _fmt(trades.get('skipped_unknown_signal'), 0)],
        ])
    else:
        rows.append(['交易记录', '未提供（requires_data）'])
    return '## 六、数据质量\n\n' + _table(['检查项', '值'], rows)


def _crosscheck_section(report: PerformanceReport) -> str:
    crosscheck = report.crosscheck
    if not crosscheck:
        return ('## 八、QuantStats 交叉校验\n\n'
                '可选交叉校验未启用：未安装 quantstats 或收益序列过短。')
    own = report.metrics['summary']
    rows = [[key, _fmt(own.get(key), 6), _fmt(crosscheck['metrics'].get(key), 6)]
            for key in CROSSCHECK_KEYS]
    return ('## 八、QuantStats 交叉校验\n\n'
            + _table(['指标', '本报告', 'quantstats'], rows)
            + f"\n\n来源：{crosscheck['source']}")


def render_markdown(report: PerformanceReport) -> str:
    """渲染 Markdown 报告全文。"""
    header = [f'# {report.title}', '',
              f'- 生成时间：{report.generated_at}']
    if report.source:
        header.append(f'- 数据源：{report.source}')
    if report.metrics:
        header.append(f"- 口径：{report.metrics['frequency']} 频率 / 年化因子 "
                      f"{report.metrics['annualization_factor']} / 数值单位 "
                      f"{report.metrics['units']} / 无风险利率 "
                      f"{report.metrics['risk_free_rate']}")
    else:
        header.append('- 口径：requires_data（无可用净值，未计算任何指标）')

    if report.requires_data:
        reasons = '；'.join(report.diagnostics.get('reasons', []))
        body = [
            '',
            f"**status: requires_data** — 缺少可用数据：{'、'.join(report.missing)}",
            '',
            reasons,
            '',
            '本报告不输出任何指标数值，请补齐净值曲线后重新生成。',
            '',
            _quality_section(report),
        ]
        return '\n'.join(header + body) + '\n'

    sections = [
        _summary_section(report),
        _monthly_section(report),
        _annual_section(report),
        _drawdown_section(report),
        _turnover_section(report),
        _quality_section(report),
    ]
    compare = _run_compare_section(report)
    if compare:
        sections.append(compare)
    sections.append(_crosscheck_section(report))
    footer = ('## 九、口径说明\n\n'
              '- 收益/波动/回撤/换手/成本均为小数口径，表格按百分数展示；\n'
              '- 年化收益与最大回撤复用 `performance_analyzer` 的唯一实现'
              '（365.25 日历天）；\n'
              '- Sharpe/Sortino 按频率年化，无风险利率折算到单期；\n'
              '- 换手 = 成交额 / 平均权益 / 年（单边用买入，双边用买卖合计）；\n'
              '- 成本占比 = 成本 / 成交额(bps)、成本 / 毛利、年化成本 / 平均权益；\n'
              '- 净值不足两点的输入只输出 requires_data 提示，不补造数值。')
    return '\n'.join(header + [''] + sections + ['', footer]) + '\n'
