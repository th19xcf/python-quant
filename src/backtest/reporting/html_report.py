"""HTML 渲染器：单文件绩效报告，默认内联 plotly.js，可离线双击打开。

只做展示：所有数值来自 ``PerformanceReport.metrics``，缺失一律显示 ``—``，
不使用占位数字；``requires_data`` 状态只渲染提示与数据质量，不出指标表。
"""

from __future__ import annotations

import html
import math
from typing import Any

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from .quantstats_adapter import CROSSCHECK_KEYS
from .report import PerformanceReport

_CSS = """
:root { color-scheme: light; }
body { font-family: -apple-system, "Segoe UI", "PingFang SC", "Microsoft YaHei",
       sans-serif; margin: 0; background: #f5f6f8; color: #1f2937; }
.wrap { max-width: 1180px; margin: 0 auto; padding: 24px 20px 56px; }
header h1 { font-size: 22px; margin: 0 0 6px; }
.meta { color: #6b7280; font-size: 13px; margin: 0 0 18px; }
section { background: #fff; border: 1px solid #e5e7eb; border-radius: 10px;
          padding: 16px 18px; margin-bottom: 16px; }
h2 { font-size: 16px; margin: 0 0 12px; border-left: 4px solid #2563eb;
     padding-left: 8px; }
.cards { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr));
         gap: 12px; }
.card { background: #f9fafb; border: 1px solid #eef0f3; border-radius: 8px;
        padding: 10px 12px; }
.card .label { color: #6b7280; font-size: 12px; }
.card .value { font-size: 20px; font-weight: 600; margin-top: 4px; }
.card .neg { color: #dc2626; }
table { border-collapse: collapse; width: 100%; font-size: 13px; }
th, td { border-bottom: 1px solid #eef0f3; padding: 6px 8px; text-align: right; }
th:first-child, td:first-child { text-align: left; }
th { color: #4b5563; font-weight: 600; background: #f9fafb; }
tr:hover td { background: #f8fafc; }
.notice { border-left: 4px solid #f59e0b; background: #fffbeb; padding: 12px 14px;
          border-radius: 6px; color: #92400e; }
.muted { color: #6b7280; font-size: 12px; }
footer { color: #6b7280; font-size: 12px; line-height: 1.7; }
code { background: #f3f4f6; padding: 1px 4px; border-radius: 4px; }
"""


def _fmt(value: Any, digits: int = 2, suffix: str = '') -> str:
    """数值格式化：``None`` / NaN 显示破折号，不伪造 0。"""
    if value is None:
        return '—'
    if isinstance(value, str):
        return html.escape(value)
    number = float(value)
    if math.isnan(number) or math.isinf(number):
        return '—'
    return f'{number:,.{digits}f}{suffix}'


def _pct(value: Any, digits: int = 2) -> str:
    """小数 → 百分数文本。"""
    if value is None:
        return '—'
    return _fmt(float(value) * 100.0, digits, '%')


def _card(label: str, value: str, negative: bool = False) -> str:
    klass = 'value neg' if negative else 'value'
    return (f'<div class="card"><div class="label">{html.escape(label)}</div>'
            f'<div class="{klass}">{value}</div></div>')


def _summary_cards(report: PerformanceReport) -> str:
    summary = report.metrics['summary']
    cumulative = summary['cumulative_return']
    cards = [
        _card('累计收益', _pct(cumulative), cumulative < 0),
        _card('年化收益', _pct(summary['annual_return']),
              summary['annual_return'] < 0),
        _card('年化波动', _pct(summary['volatility'])),
        _card('Sharpe', _fmt(summary['sharpe'], 2)),
        _card('Sortino', _fmt(summary['sortino'], 2)),
        _card('最大回撤', _pct(summary['max_drawdown']), True),
        _card('Calmar', _fmt(summary['calmar'], 2)),
        _card('期末净值', _fmt(summary['nav_final'], 4)),
    ]
    return '<div class="cards">' + ''.join(cards) + '</div>'


_RUN_COMPARE = (
    ('年化收益', 'annual_return', 'annual', 1.0),
    ('最大回撤', 'max_drawdown', 'max_drawdown', -1.0),
    ('期末权益', 'final_equity', 'final_equity', 1.0),
    ('年换手（单边）', 'turnover_one_way', 'turnover_one_way', 1.0),
    ('年换手（双边）', 'turnover_two_way', 'turnover_two_way', 1.0),
    ('成本总额', 'cost_total', 'cost_total', 1.0),
    ('交易笔数', 'trades', 'trades', 1.0),
)


def _short_window_note(report: PerformanceReport) -> str:
    """区间不足一年时提示：年化指标属短窗外推，不宜与长周期业绩直接比较。"""
    days = report.metrics['summary']['days']
    if days >= 365:
        return ''
    return (f'<p class="muted">区间仅 {days} 个自然日（不足一年），年化收益/波动/'
            'Calmar 为按复利外推的结果，不宜直接与长周期业绩比较。</p>')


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


def _run_compare_table(report: PerformanceReport) -> str:
    """与结果 JSON 的 runner ``metrics`` 逐项对照；无共同字段时返回空串。"""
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
        rows.append(f'<tr><td>{html.escape(label)}</td>'
                    f'<td>{_fmt(own_value, digits)}</td>'
                    f'<td>{_fmt(run_value, digits)}</td>'
                    f'<td>{_fmt(delta, digits)}</td></tr>')
    if not rows:
        return ''
    return ('<table><tr><th>指标</th><th>本报告</th><th>run 记录</th>'
            '<th>差异</th></tr>' + ''.join(rows) + '</table>'
            '<p class="muted">run 记录取自结果 JSON 的 <code>metrics</code> 块'
            '（runner 口径、小数）；最大回撤按绝对值对齐，差异为'
            '「本报告 − run 记录」。</p>')


def _summary_table(report: PerformanceReport) -> str:
    summary = report.metrics['summary']
    rows = [
        ('区间', f"{summary['start']} ~ {summary['end']}"),
        ('日历天数 / 年数', f"{summary['days']} / {summary['years']:.2f}"),
        ('收益观测数', _fmt(summary['observations'], 0)),
        ('期初 / 期末权益', f"{_fmt(summary['initial_equity'])} / "
                           f"{_fmt(summary['final_equity'])}"),
        ('最大回撤区间', f"{summary['max_dd_peak_date'] or '—'} → "
                        f"{summary['max_dd_trough_date'] or '—'}"),
        ('最大回撤修复日', summary['max_dd_recovery_date'] or '未修复'),
        ('最大回撤历时(天)', _fmt(summary['max_dd_duration_days'], 0)),
        ('最长水下(天)', _fmt(report.metrics['drawdown']['longest_underwater_days'],
                            0)),
        ('当前回撤', _pct(report.metrics['drawdown']['current'])),
        ('单日最优 / 最差', f"{_pct(summary['best_day'])} / "
                            f"{_pct(summary['worst_day'])}"),
        ('上涨日占比', _pct(summary['positive_day_ratio'])),
        ('偏度', _fmt(summary['skew'], 3)),
        ('峰度（超额）', _fmt(summary['kurtosis'], 3)),
    ]
    body = ''.join(f'<tr><td>{html.escape(k)}</td><td>{v}</td></tr>'
                   for k, v in rows)
    return f'<table>{body}</table>'


def _monthly_table(report: PerformanceReport) -> str:
    monthly = {(item['year'], item['month']): item['return']
               for item in report.metrics['monthly']}
    annual = {item['year']: item['return'] for item in report.metrics['annual']}
    years = sorted({year for year, _ in monthly})
    if not years:
        return '<p class="muted">无月度数据。</p>'
    head = ('<tr><th>年份</th>'
            + ''.join(f'<th>{m}月</th>' for m in range(1, 13))
            + '<th>全年</th></tr>')
    rows = []
    for year in years:
        cells = ''.join(
            f'<td>{_pct(monthly.get((year, month)))}</td>'
            for month in range(1, 13))
        rows.append(f'<tr><td>{year}</td>{cells}'
                    f'<td>{_pct(annual.get(year))}</td></tr>')
    return f'<table>{head}{"".join(rows)}</table>'


def _annual_table(report: PerformanceReport) -> str:
    annual = report.metrics['annual']
    if not annual:
        return '<p class="muted">无年度数据。</p>'
    body = ''.join(
        f'<tr><td>{item["year"]}</td><td>{_pct(item["return"])}</td></tr>'
        for item in annual)
    return f'<table><tr><th>年份</th><th>收益</th></tr>{body}</table>'


def _drawdown_table(report: PerformanceReport) -> str:
    episodes = report.metrics['drawdown']['episodes']
    if not episodes:
        return '<p class="muted">区间内无回撤。</p>'
    body = ''.join(
        f'<tr><td>{item["peak_date"]}</td><td>{item["trough_date"]}</td>'
        f'<td>{_pct(item["depth"])}</td>'
        f'<td>{item["recovery_date"] or "未修复"}</td>'
        f'<td>{item["length_days"]}</td></tr>'
        for item in episodes)
    return ('<table><tr><th>峰值日</th><th>谷底日</th><th>深度</th>'
            f'<th>修复日</th><th>历时(天)</th></tr>{body}</table>')


def _turnover_table(report: PerformanceReport) -> str:
    turnover = report.metrics['turnover']
    cost = report.metrics['cost']
    if turnover is None or cost is None:
        return ('<div class="notice">requires_data：未提供交易记录，'
                '换手与成本段跳过（不估算、不填 0）。</div>')
    rows = [
        ('年换手（单边）', _fmt(turnover['one_way'], 2, ' ×')),
        ('年换手（双边）', _fmt(turnover['two_way'], 2, ' ×')),
        ('买入 / 卖出成交额', f"{_fmt(turnover['buy_notional'])} / "
                             f"{_fmt(turnover['sell_notional'])}"),
        ('平均权益', _fmt(turnover['average_equity'])),
        ('成本总额', _fmt(cost['total'])),
        ('成本 / 成交额 (bps)', _fmt(cost['bps'], 2)),
        ('成本占毛利比', _pct(cost['share_of_gross'])),
        ('年化成本 / 平均权益', _fmt(cost['annual_pct'], 2, '%')),
        ('交易笔数', _fmt(cost['trade_rows'], 0)),
    ]
    body = ''.join(f'<tr><td>{html.escape(k)}</td><td>{v}</td></tr>'
                   for k, v in rows)
    return f'<table>{body}</table>'


def _quality_table(report: PerformanceReport) -> str:
    equity = report.diagnostics.get('equity', {})
    trades = report.diagnostics.get('trades', {})
    rows = [
        ('净值输入行数', _fmt(equity.get('input_rows'), 0)),
        ('净值保留行数', _fmt(equity.get('kept_rows'), 0)),
        ('无效日期被剔除', _fmt(equity.get('skipped_invalid_date'), 0)),
        ('无效/非有限净值被剔除', _fmt(equity.get('skipped_invalid_value'), 0)),
        ('非正净值被剔除', _fmt(equity.get('skipped_non_positive'), 0)),
        ('重复日期（保留最后一条）', _fmt(equity.get('duplicate_dates'), 0)),
        ('最大日历缺口(天)', _fmt(equity.get('max_gap_days'), 0)),
        ('超 15 天缺口段数', _fmt(equity.get('long_gaps'), 0)),
    ]
    if trades.get('provided'):
        rows.extend([
            ('交易输入行数', _fmt(trades.get('input_rows'), 0)),
            ('交易保留行数', _fmt(trades.get('kept_rows'), 0)),
            ('交易字段无效被剔除', _fmt(trades.get('skipped_invalid_fields'), 0)),
            ('未知方向被剔除', _fmt(trades.get('skipped_unknown_signal'), 0)),
        ])
    else:
        rows.append(('交易记录', '未提供（requires_data）'))
    body = ''.join(f'<tr><td>{html.escape(k)}</td><td>{v}</td></tr>'
                   for k, v in rows)
    return f'<table>{body}</table>'


def _crosscheck_table(report: PerformanceReport) -> str:
    crosscheck = report.crosscheck
    if not crosscheck:
        return ('<p class="muted">可选交叉校验未启用：未安装 quantstats '
                '或收益序列过短。</p>')
    own = report.metrics['summary']
    body = []
    for key in CROSSCHECK_KEYS:
        value = crosscheck['metrics'].get(key)
        mine = own.get(key)
        body.append(
            f'<tr><td>{html.escape(key)}</td><td>{_fmt(mine, 6)}</td>'
            f'<td>{_fmt(value, 6)}</td></tr>')
    return ('<table><tr><th>指标</th><th>本报告</th><th>quantstats</th></tr>'
            f'{"".join(body)}</table>'
            f'<p class="muted">来源：{html.escape(crosscheck["source"])}</p>')


def _relative_table(report: PerformanceReport) -> str:
    """IR / TE / PBO 区块：基准缺失标 requires_data，PBO 缺失标 not_executed。"""
    block = report.metrics['benchmark']
    pbo = report.metrics.get('pbo') or {}
    rows = [
        ('信息比率 IR', _fmt(block.get('ir'), 3)),
        ('跟踪误差 TE', _pct(block.get('te'))),
        ('年化超额收益', _pct(block.get('excess_annual'))),
        ('基准对齐观测数', _fmt(block.get('observations'), 0)),
        ('PBO', _fmt(pbo.get('pbo'), 3)),
        ('PBO 状态', html.escape(pbo.get('status') or 'not_executed')),
        ('PBO 来源', html.escape(pbo.get('source') or '—')),
        ('DSR（选中试验）', _fmt(pbo.get('dsr'), 3)),
        ('DSR 状态', html.escape(pbo.get('dsr_state') or '—')),
        ('试验数 / 收益期数',
         f"{_fmt(pbo.get('n_candidates'), 0)} / {_fmt(pbo.get('n_periods'), 0)}"),
        ('CSCV 块数', _fmt(pbo.get('n_blocks'), 0)),
    ]
    body = ''.join(f'<tr><td>{html.escape(k)}</td><td>{v}</td></tr>'
                   for k, v in rows)
    notes = []
    if block.get('status') != 'executed':
        notes.append('<div class="notice">requires_data：'
                     f"{html.escape(block.get('reason', '基准缺失'))}；"
                     'IR/TE 不填 0。</div>')
    if pbo.get('status') != 'executed':
        notes.append('<div class="notice">not_executed：'
                     f"{html.escape(pbo.get('reason', '未找到本地 PBO 计算结果'))}<br>"
                     '生成命令：<code>'
                     f"{html.escape(pbo.get('generate_command') or '')}"
                     '</code></div>')
    return ''.join(notes) + f'<table>{body}</table>'


def _capacity_table(report: PerformanceReport) -> str:
    block = report.metrics['capacity']
    if block.get('status') != 'executed':
        return ('<div class="notice">requires_data：'
                f"{html.escape(block.get('reason', '缺少 ADV 输入'))}；"
                '容量不估算、不填 0。</div>')
    rows = [
        ('ADV 参与率上限', _pct(block['participation_cap'])),
        ('组合容量', _fmt(block['portfolio_capacity'])),
        ('绑定个股', html.escape(block['binding_stock'] or '—')),
        ('覆盖个股数', _fmt(block['stock_count'], 0)),
    ]
    body = ''.join(f'<tr><td>{k}</td><td>{v}</td></tr>' for k, v in rows)
    stock_rows = ''.join(
        f'<tr><td>{html.escape(item["stock_code"])}</td>'
        f'<td>{_pct(item["weight"])}</td><td>{_fmt(item["adv"])}</td>'
        f'<td>{_fmt(item["capacity"])}</td></tr>'
        for item in block['stocks'])
    return (f'<table>{body}</table><div style="margin-top:12px"><table>'
            '<tr><th>个股</th><th>权重</th><th>ADV</th><th>单票容量</th></tr>'
            f'{stock_rows}</table></div>')


def _slippage_table(report: PerformanceReport) -> str:
    block = report.metrics['slippage']
    if block.get('status') != 'executed':
        return ('<div class="notice">requires_data：'
                f"{html.escape(block.get('reason', '缺少交易记录'))}；不填 0。</div>")
    rows = ''.join(
        f'<tr><td>{item["cost_multiplier"]:g}×</td>'
        f'<td>{_pct(item["annual_return"])}</td>'
        f'<td>{_pct(item["volatility"])}</td>'
        f'<td>{_fmt(item["sharpe"], 2)}</td>'
        f'<td>{_pct(item["max_drawdown"])}</td>'
        f'<td>{html.escape("ok" if item["status"] == "executed" else item["status"])}'
        '</td></tr>'
        for item in block['tiers'])
    return ('<table><tr><th>成本倍数</th><th>年化收益</th><th>年化波动</th>'
            '<th>Sharpe</th><th>最大回撤</th><th>状态</th></tr>'
            + rows + '</table><p class="muted">口径：净值扣减（倍数 − 1）× '
            '累计成本后按原频率重算；1× 档与核心指标同口径。</p>')


def _equity_figure(report: PerformanceReport) -> go.Figure:
    equity = report.equity
    if equity is None:
        raise ValueError('requires_data 报告不渲染图表')
    nav = equity / float(equity.iloc[0])
    drawdown = report.metrics['drawdown']
    dd_days = pd.to_datetime([day for day, _ in drawdown['series']])
    dd_values = [value * 100.0 for _, value in drawdown['series']]
    fig = make_subplots(rows=2, cols=1, shared_xaxes=True,
                        row_heights=[0.6, 0.4], vertical_spacing=0.09,
                        subplot_titles=('累计净值', '回撤与滚动最差回撤（%）'))
    fig.add_trace(
        go.Scatter(x=nav.index, y=nav.to_numpy(dtype=float), name='累计净值',
                   line={'color': '#2563eb', 'width': 1.6}),
        row=1, col=1)
    fig.add_trace(
        go.Scatter(x=dd_days, y=dd_values, name='回撤', fill='tozeroy',
                   line={'color': '#dc2626', 'width': 1}),
        row=2, col=1)
    rolling = drawdown['rolling_worst']
    if rolling:
        fig.add_trace(
            go.Scatter(
                x=pd.to_datetime([day for day, _ in rolling]),
                y=[value * 100.0 for _, value in rolling],
                name=f"{drawdown['rolling_window']} 期滚动最差回撤",
                line={'color': '#f59e0b', 'width': 1.2, 'dash': 'dot'}),
            row=2, col=1)
    fig.update_layout(height=620, template='plotly_white', hovermode='x unified',
                      margin={'l': 56, 'r': 20, 't': 48, 'b': 40},
                      legend={'orientation': 'h', 'y': 1.06, 'x': 0})
    fig.update_yaxes(title_text='净值', row=1, col=1)
    fig.update_yaxes(title_text='%', row=2, col=1)
    return fig


def _figure_html(fig: go.Figure, include_plotlyjs: str | bool, div_id: str) -> str:
    """把图渲染成 HTML 片段；plotly.js 只随第一张图引入一次。"""
    return fig.to_html(full_html=False, include_plotlyjs=include_plotlyjs,
                       div_id=div_id,
                       config={'displaylogo': False, 'responsive': True})


def render_html(report: PerformanceReport, *, plotly_mode: str = 'inline') -> str:
    """渲染报告 HTML；``plotly_mode`` 为 ``inline``（默认，离线可用）或 ``cdn``。"""
    if plotly_mode not in ('inline', 'cdn'):
        raise ValueError(f"plotly_mode 必须是 'inline' 或 'cdn'，实际 {plotly_mode!r}")
    title = html.escape(report.title)
    meta_bits = [f'生成时间 {report.generated_at}']
    if report.source:
        meta_bits.append(f'数据源 {html.escape(report.source)}')
    if report.metrics:
        units = report.metrics['units']
        meta_bits.append(f"频率 {report.metrics['frequency']} / 年化因子 "
                         f"{report.metrics['annualization_factor']} / 数值单位 {units}")
    meta = ' · '.join(meta_bits)

    blocks: list[str] = []
    if report.requires_data:
        missing = '、'.join(html.escape(item) for item in report.missing)
        reasons = '；'.join(html.escape(item)
                           for item in report.diagnostics.get('reasons', []))
        blocks.append(
            '<section><div class="notice"><strong>status: requires_data</strong>'
            f'<br>缺少可用数据：{missing}<br>{reasons}'
            '<br>本报告不输出任何指标数值，请补齐净值曲线后重新生成。</div>'
            '</section>')
        blocks.append('<section><h2>数据质量</h2>'
                      f'{_quality_table(report)}</section>')
    else:
        blocks.append('<section><h2>核心指标</h2>'
                      f'{_summary_cards(report)}'
                      f'<div style="margin-top:14px">{_summary_table(report)}</div>'
                      f'{_short_window_note(report)}</section>')
        chart = _figure_html(_equity_figure(report), plotly_mode, 'equity-chart')
        blocks.append(f'<section><h2>净值与回撤</h2>{chart}</section>')
        blocks.append(f'<section><h2>月度收益</h2>{_monthly_table(report)}'
                      '</section>')
        blocks.append(f'<section><h2>年度收益</h2>{_annual_table(report)}'
                      '</section>')
        blocks.append('<section><h2>回撤区间（最深 '
                      f'{len(report.metrics["drawdown"]["episodes"])} 段）</h2>'
                      f'{_drawdown_table(report)}</section>')
        blocks.append(f'<section><h2>换手与成本</h2>{_turnover_table(report)}'
                      '</section>')
        blocks.append(f'<section><h2>数据质量</h2>{_quality_table(report)}'
                      '</section>')
        compare = _run_compare_table(report)
        if compare:
            blocks.append(f'<section><h2>与 run 记录对照</h2>{compare}</section>')
        blocks.append('<section><h2>QuantStats 交叉校验（可选）</h2>'
                      f'{_crosscheck_table(report)}</section>')
        blocks.append('<section><h2>IR/TE/PBO</h2>'
                      f'{_relative_table(report)}</section>')
        blocks.append('<section><h2>容量估算（ADV × 参与率上限）</h2>'
                      f'{_capacity_table(report)}</section>')
        blocks.append('<section><h2>滑点敏感性（成本 0.5× / 1× / 2×）</h2>'
                      f'{_slippage_table(report)}</section>')

    footer = (
        '<footer><strong>口径</strong>：收益/波动/回撤/换手/成本均为小数口径，'
        '页面按百分数展示；年化收益与最大回撤复用 '
        '<code>performance_analyzer</code> 的唯一实现（365.25 日历天）；'
        'Sharpe/Sortino 按频率年化，无风险利率折算到单期；'
        'Sortino = 超额均值 / 下行偏差 × √年化因子；Calmar = 年化收益 / 最大回撤；'
        'IR = 超额均值 / 超额标准差 × √年化因子；TE = 超额标准差 × √年化因子；'
        '偏度/峰度为收益序列三阶/四阶标准化矩（峰度为超额峰度）；'
        '换手 = 成交额 / 平均权益 / 年（单边用买入，双边用买卖合计）；'
        '成本占比 = 成本 / 成交额(bps)、成本 / 毛利、年化成本 / 平均权益；'
        '单票容量 = ADV × 参与率上限 / 组合内权重，组合容量取各票最小值；'
        '滑点敏感性按净值扣减（倍数 − 1）× 累计成本重算，1× 与核心指标一致；'
        '基准/ADV/PBO 结果缺失时标 requires_data / not_executed，不填 0。'
        '净值不足两点的输入只输出 requires_data 提示，不补造数值。</footer>')

    return ('<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width, initial-scale=1">'
            f'<title>{title}</title><style>{_CSS}</style></head><body><div class="wrap">'
            f'<header><h1>{title}</h1><p class="meta">{meta}</p></header>'
            + ''.join(blocks) + footer + '</div></body></html>')
