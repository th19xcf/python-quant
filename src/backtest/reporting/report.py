"""报告编排：输入归一化 + 指标计算 + 可选 QuantStats 校验 → ``PerformanceReport``。

状态口径
--------
- ``ok``：净值至少两个有效点，可产出完整指标。
- ``requires_data``：净值缺失或不足两点；``metrics`` 为空，渲染层只输出提示，
  绝不补造数值。
- ``missing`` 列出本次缺失的数据块：``equity_curve`` 直接决定 ``status``，
  ``trades`` 只影响换手与成本段。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import pandas as pd

from .extended_metrics import DEFAULT_PARTICIPATION_CAP, pbo_block
from .inputs import equity_curve_to_series, trades_to_frame
from .metrics import compute_metrics
from .robustness import DEFAULT_N_BLOCKS

STATUS_OK = 'ok'
STATUS_REQUIRES_DATA = 'requires_data'

#: 可从 runner ``metrics``（对外唯一口径，小数）摘出来做对照的键
RUN_METRIC_KEYS = ('annual', 'max_drawdown', 'final_equity', 'turnover_one_way',
                   'turnover_two_way', 'cost_total', 'trades')


def run_metrics_from_meta(meta: dict[str, Any]) -> dict[str, Any] | None:
    """从结果 JSON 的 ``metrics`` 块摘出可对照的 runner 指标。

    引擎 ``performance`` 是内部诊断的百分数口径（``PerformanceAnalyzer`` 注释
    明确不得对外引用），因此不参与对照。
    """
    candidate = meta.get('metrics')
    if not isinstance(candidate, dict) or not candidate:
        return None
    values = {key: candidate[key] for key in RUN_METRIC_KEYS if key in candidate}
    return values or None


@dataclass(frozen=True)
class PerformanceReport:
    """报告数据载体：指标、数据质量计数与原始序列（渲染层只读）。"""

    title: str
    status: str
    missing: list[str] = field(default_factory=list)
    metrics: dict[str, Any] = field(default_factory=dict)
    diagnostics: dict[str, Any] = field(default_factory=dict)
    equity: pd.Series | None = None
    trades: pd.DataFrame | None = None
    benchmark: pd.Series | None = None
    benchmark_source: str | None = None
    pbo: dict[str, Any] | None = None
    pbo_source: str | None = None
    generated_at: str = ''
    source: str | None = None
    crosscheck: dict[str, Any] | None = None
    run_metrics: dict[str, Any] | None = None

    @property
    def requires_data(self) -> bool:
        """净值数据不足以计算指标（``status == requires_data``）。"""
        return self.status == STATUS_REQUIRES_DATA


def build_performance_report(equity_curve: Any, *, trades: Any = None,
                             benchmark: Any = None,
                             benchmark_source: str | None = None,
                             pbo: dict[str, Any] | None = None,
                             pbo_source: str | None = None,
                             pbo_matrix: pd.DataFrame | None = None,
                             pbo_matrix_source: str | None = None,
                             pbo_n_blocks: int = DEFAULT_N_BLOCKS,
                             pbo_n_trials: int | None = None,
                             pbo_periods_per_year: int = 12,
                             title: str = '回测绩效报告',
                             frequency: str = 'daily',
                             risk_free_rate: float = 0.0,
                             rolling_window: int = 252,
                             top_drawdowns: int = 5,
                             participation_cap: float = DEFAULT_PARTICIPATION_CAP,
                             source: str | None = None,
                             crosscheck: bool = True,
                             run_metrics: dict[str, Any] | None = None
                             ) -> PerformanceReport:
    """归一化输入并计算指标，返回可渲染的报告对象。

    Args:
        equity_curve: 净值曲线（list[dict] / list[[date, equity]] / Series / DataFrame）。
        trades: 交易记录；``None`` 表示未提供，``[]`` 表示提供了但无成交。
        benchmark: 基准净值（归一化 Series 或与净值同形态的记录）；缺失时
            IR/TE 标 ``requires_data``，不填 0。
        benchmark_source: 基准来源描述（文件路径）。
        pbo: 本地 PBO 计算结果（``tools/l6_robustness.py --out`` 产物）；
            缺失时报告写 ``not_executed`` 并给生成命令，不自行重算。
        pbo_source: PBO 结果文件路径。
        pbo_matrix: 多试验收益矩阵（行 = 期间，列 = 试验）；给出时现场算
            CSCV PBO 与 DSR，优先级高于 ``pbo`` 结果文件。
        pbo_matrix_source: 收益矩阵来源描述（文件路径）。
        pbo_n_blocks: CSCV 块数（偶数，短样本自动降块）。
        pbo_n_trials: DSR 的试验数 N；缺省取矩阵列数。
        pbo_periods_per_year: 收益频率（月频 12，仅记录）。
        title: 报告标题。
        frequency: 净值频率，决定风险指标年化因子。
        risk_free_rate: 年化无风险利率（小数）。
        rolling_window: 滚动回撤窗口（按期数计）。
        top_drawdowns: 报告展示的最差回撤区间条数。
        source: 数据来源描述（文件路径等）。
        crosscheck: 是否在已安装 quantstats 时附加交叉校验。
        run_metrics: runner ``metrics`` 摘录（可选），用于报告与 run 记录对照。
    """
    normalized = None if equity_curve is None else equity_curve_to_series(equity_curve)
    equity = normalized.series if normalized is not None else pd.Series(dtype=float)
    diagnostics: dict[str, Any] = {
        'equity': normalized.diagnostics if normalized is not None
        else {'provided': False}
    }
    missing: list[str] = []
    reasons: list[str] = []

    if normalized is None:
        missing.append('equity_curve')
        reasons.append('输入中未找到净值曲线（equity_curve / nav / equity 均缺失）')
    elif len(equity) < 2:
        missing.append('equity_curve')
        reasons.append(
            f'净值有效点仅 {len(equity)} 个（至少需要 2 个），无法计算收益与回撤；'
            '请检查输入文件或回测区间')

    trade_frame = None
    if trades is None:
        missing.append('trades')
        diagnostics['trades'] = {'provided': False}
    else:
        normalized_trades = trades_to_frame(trades)
        trade_frame = normalized_trades.frame
        diagnostics['trades'] = {'provided': True, **normalized_trades.diagnostics}

    normalized_benchmark: pd.Series | None = None
    if benchmark is not None:
        if isinstance(benchmark, pd.Series):
            normalized_benchmark = benchmark if not benchmark.empty else None
        else:
            parsed_benchmark = equity_curve_to_series(benchmark).series
            normalized_benchmark = parsed_benchmark if not parsed_benchmark.empty \
                else None

    metrics: dict[str, Any] = {}
    if 'equity_curve' not in missing:
        metrics = compute_metrics(
            equity, trades=trade_frame, benchmark=normalized_benchmark,
            frequency=frequency, risk_free_rate=risk_free_rate,
            rolling_window=rolling_window, top_drawdowns=top_drawdowns,
            participation_cap=participation_cap)
        metrics['pbo'] = pbo_block(
            pbo, pbo_source, matrix=pbo_matrix, matrix_source=pbo_matrix_source,
            n_blocks=pbo_n_blocks, n_trials=pbo_n_trials,
            periods_per_year=pbo_periods_per_year)

    computed_crosscheck = None
    if crosscheck and metrics:
        from .quantstats_adapter import crosscheck_metrics

        computed_crosscheck = crosscheck_metrics(equity)

    if reasons:
        diagnostics['reasons'] = reasons

    return PerformanceReport(
        title=title,
        status=STATUS_REQUIRES_DATA if 'equity_curve' in missing else STATUS_OK,
        missing=missing,
        metrics=metrics,
        diagnostics=diagnostics,
        equity=equity if not equity.empty else None,
        trades=trade_frame,
        benchmark=normalized_benchmark,
        benchmark_source=benchmark_source,
        pbo=pbo,
        pbo_source=pbo_source,
        generated_at=datetime.now().astimezone().isoformat(timespec='seconds'),
        source=source,
        crosscheck=computed_crosscheck,
        run_metrics=run_metrics,
    )
