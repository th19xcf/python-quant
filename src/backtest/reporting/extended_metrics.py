"""扩展绩效指标（报告层）：分布、基准相对、容量与滑点敏感性。

口径
----
- 所有比率与波动一律**小数**（``0.12`` = 12%），年化因子复用报告层的
  ``resolve_periods_per_year`` 结果，不另设一套。
- 数据不足一律返回 ``None`` + ``status=requires_data``，**不填 0**：
  基准缺失不把 IR/TE 记 0，ADV 缺失不把容量记 0。
- PBO/DSR 优先用多试验收益矩阵现场算（``robustness.cscv_pbo_dsr``）；未给矩阵
  时只做本地结果文件的归一化展示，文件缺失标 ``not_executed`` 并给生成命令。

公式（逐项一句话）
------------------
- Sortino：超额收益均值 / 下行偏差 × √年化因子（下行偏差取超额负部平方均值开方）。
- Calmar：年化收益 / 最大回撤（回撤为正的绝对值）。
- IR：日超额收益均值 / 超额标准差 × √年化因子。
- TE：日超额收益标准差 × √年化因子。
- 偏度 / 峰度：收益序列的三阶 / 四阶标准化矩（峰度为超额峰度，Fisher）。
- 换手：成交额 / 平均权益 / 年（见 ``metrics._turnover_block``）。
- 单票容量：该票 ADV × 参与率上限 / 组合内权重（权重 = 该票峰值日成交额 / 各票峰值之和）。
- 组合容量：各票容量最小值（绑定票即最小者）。
- 滑点敏感性：净值 −（倍数 − 1）× 累计成本，再按原口径重算年化/波动/Sharpe/回撤。
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from src.backtest.performance.performance_analyzer import (
    annualized_return,
    max_drawdown_curve,
)
from src.risk.rules import DEFAULT_RISK_LIMITS

from .robustness import DEFAULT_N_BLOCKS, cscv_pbo_dsr

STATUS_EXECUTED = 'executed'
STATUS_REQUIRES_DATA = 'requires_data'
STATUS_NOT_EXECUTED = 'not_executed'

#: ADV 参与率上限默认值（唯一来源：风控默认限额表）
DEFAULT_PARTICIPATION_CAP = float(DEFAULT_RISK_LIMITS['max_adv_participation'])

#: 滑点敏感性三档成本倍数
SLIPPAGE_MULTIPLIERS = (0.5, 1.0, 2.0)

#: 本地 PBO 计算结果默认落点（由 ``tools/l6_robustness.py --out`` 生成）
DEFAULT_PBO_PATH = 'reports/pbo/pbo_result.json'
PBO_GENERATE_COMMAND = ('python tools/l6_robustness.py --family-id <family_id> '
                        f'--out {DEFAULT_PBO_PATH}')

#: 收益矩阵直出的命令提示（``--pbo-matrix`` 路径）
PBO_MATRIX_COMMAND = ('python tools/performance_report.py --result <run.json> '
                      '--pbo-matrix <收益矩阵.csv>')

#: 容量估算表最多展示的个股条数
CAPACITY_TABLE_LIMIT = 20


def distribution_stats(returns: pd.Series) -> dict[str, Any]:
    """收益分布：偏度与超额峰度；样本不足 3 或零波动时返回 ``None``。"""
    observations = int(len(returns))
    block: dict[str, Any] = {'skew': None, 'kurtosis': None,
                             'observations': observations}
    if observations < 3:
        return block
    std = float(returns.std(ddof=1))
    if not np.isfinite(std) or std == 0.0:
        return block
    block['skew'] = float(returns.skew())
    block['kurtosis'] = float(returns.kurt())
    return block


def benchmark_relative(equity: pd.Series, returns: pd.Series,
                       benchmark: pd.Series | None,
                       factor: int) -> dict[str, Any]:
    """相对基准的 IR / TE：基准按净值日期前向填充对齐，缺失期不补造。"""
    block: dict[str, Any] = {
        'status': STATUS_REQUIRES_DATA,
        'ir': None,
        'te': None,
        'excess_mean': None,
        'excess_annual': None,
        'observations': 0,
        'annualization_factor': factor,
    }
    if benchmark is None or len(benchmark) < 2:
        block['reason'] = '未提供基准净值（--benchmark），IR/TE 不计算'
        return block
    aligned_bench = benchmark.reindex(equity.index, method='ffill')
    bench_returns = aligned_bench.pct_change(fill_method=None)
    frame = pd.concat(
        [returns.rename('strategy'), bench_returns.rename('benchmark')],
        axis=1, join='inner').dropna()
    if len(frame) < 2:
        block['reason'] = (f'策略与基准对齐后仅 {len(frame)} 个共同观测'
                           '（至少需要 2 个），IR/TE 不计算')
        return block
    excess = frame['strategy'] - frame['benchmark']
    std = float(excess.std(ddof=1))
    block['status'] = STATUS_EXECUTED
    block['observations'] = int(len(excess))
    block['excess_mean'] = float(excess.mean())
    block['excess_annual'] = float(excess.mean() * factor)
    if np.isfinite(std):
        block['te'] = float(std * np.sqrt(factor))
        if std > 0:
            block['ir'] = float(excess.mean() / std * np.sqrt(factor))
    return block


def slippage_sensitivity(equity: pd.Series, trades: pd.DataFrame | None,
                         factor: int, risk_free_rate: float = 0.0
                         ) -> dict[str, Any]:
    """成本 0.5× / 1× / 2× 三档：净值扣减增量成本后重算核心风险收益指标。"""
    block: dict[str, Any] = {'status': STATUS_REQUIRES_DATA, 'tiers': [],
                             'multipliers': list(SLIPPAGE_MULTIPLIERS)}
    if trades is None:
        block['reason'] = '未提供交易记录，无法做成本敏感性（不估算、不填 0）'
        return block
    days = int((equity.index[-1] - equity.index[0]).days)
    daily_cost = trades.groupby(trades['date'].dt.normalize())['cost'].sum()
    cumulative = daily_cost.reindex(equity.index).fillna(0.0).cumsum()
    rf_period = risk_free_rate / factor
    tiers: list[dict[str, Any]] = []
    for multiplier in SLIPPAGE_MULTIPLIERS:
        adjusted = equity - (multiplier - 1.0) * cumulative
        tier: dict[str, Any] = {
            'cost_multiplier': multiplier,
            'annual_return': None,
            'volatility': None,
            'sharpe': None,
            'max_drawdown': None,
            'status': STATUS_EXECUTED,
        }
        if len(adjusted) < 2 or bool((adjusted <= 0).any()):
            tier['status'] = 'invalid'
            tier['reason'] = '扣除增量成本后净值不足两点或出现非正值'
            tiers.append(tier)
            continue
        adjusted_returns = adjusted.pct_change(fill_method=None).dropna()
        std = float(adjusted_returns.std(ddof=1))
        tier['annual_return'] = float(annualized_return(
            float(adjusted.iloc[0]), float(adjusted.iloc[-1]), days))
        tier['volatility'] = float(std * np.sqrt(factor)) if np.isfinite(std) else None
        if np.isfinite(std) and std > 0:
            tier['sharpe'] = float(
                (adjusted_returns.mean() - rf_period) / std * np.sqrt(factor))
        worst, _ = max_drawdown_curve(
            zip(adjusted.index, adjusted.to_numpy(dtype=float), strict=True))
        tier['max_drawdown'] = abs(float(worst))
        tiers.append(tier)
    block['status'] = STATUS_EXECUTED
    block['tiers'] = tiers
    return block


def capacity_estimate(trades: pd.DataFrame | None, *,
                      participation_cap: float = DEFAULT_PARTICIPATION_CAP
                      ) -> dict[str, Any]:
    """按 ADV 与参与率上限估算单票容量与组合容量。

    交易表需带可选 ``adv`` 列（该票当日成交额均值，货币单位）；缺失即
    ``requires_data``，不用成交额倒推 ADV（会循环自证）。
    """
    block: dict[str, Any] = {
        'status': STATUS_REQUIRES_DATA,
        'participation_cap': float(participation_cap),
        'portfolio_capacity': None,
        'binding_stock': None,
        'stock_count': 0,
        'stocks': [],
    }
    if trades is None or len(trades) == 0:
        block['reason'] = '无成交记录，无法估算容量'
        return block
    if 'adv' not in trades.columns or trades['adv'].isna().all():
        block['reason'] = ('交易记录缺少 adv 列（该票成交额均值），容量不估算；'
                           '请在 --trades CSV 增加 adv 列后重跑')
        return block
    usable = trades.loc[trades['adv'].notna()].copy()
    if usable.empty:
        block['reason'] = '交易记录 adv 列全为空，容量不估算'
        return block
    usable['notional'] = usable['price'] * usable['shares']
    usable['stock_code'] = usable['stock_code'].fillna('').replace('', 'UNKNOWN')
    daily = usable.groupby(['stock_code', usable['date'].dt.normalize()],
                           as_index=False)['notional'].sum()
    peak = daily.groupby('stock_code')['notional'].max()
    total_peak = float(peak.sum())
    adv = usable.groupby('stock_code')['adv'].median()
    rows: list[dict[str, Any]] = []
    for stock in peak.index:
        weight = float(peak[stock]) / total_peak if total_peak > 0 else None
        adv_value = float(adv[stock]) if np.isfinite(adv[stock]) else None
        capacity = (adv_value * float(participation_cap) / weight
                    if weight and weight > 0 and adv_value is not None else None)
        rows.append({
            'stock_code': str(stock),
            'peak_daily_notional': float(peak[stock]),
            'weight': weight,
            'adv': adv_value,
            'capacity': capacity,
        })
    rows.sort(key=lambda item: (item['capacity'] is None,
                                item['capacity'] if item['capacity'] is not None else 0.0))
    binding = rows[0] if rows and rows[0]['capacity'] is not None else None
    block.update({
        'status': STATUS_EXECUTED,
        'portfolio_capacity': binding['capacity'] if binding else None,
        'binding_stock': binding['stock_code'] if binding else None,
        'stock_count': int(len(rows)),
        'stocks': rows[:CAPACITY_TABLE_LIMIT],
    })
    return block


def pbo_block(payload: dict[str, Any] | None, source: str | None, *,
              matrix: pd.DataFrame | None = None,
              matrix_source: str | None = None,
              n_blocks: int = DEFAULT_N_BLOCKS,
              n_trials: int | None = None,
              periods_per_year: int = 12) -> dict[str, Any]:
    """PBO / DSR 区块：优先用收益矩阵直出，其次读本地结果文件。

    - ``matrix`` 给出时现场算 CSCV PBO 与 DSR（``robustness.cscv_pbo_dsr``），
      算不出仍标 ``not_executed`` + 原因；
    - 未给矩阵时沿用本地结果文件（``tools/l6_robustness.py --out`` 产物），
      文件缺失或 PBO 为空标 ``not_executed``，不自行重算。

    既有键（``status`` / ``pbo`` / ``pbo_state`` / ``excess_dsr`` / ``source`` /
    ``generate_command``）顺序不变，新增键一律追加在后。
    """
    block: dict[str, Any] = {
        'status': STATUS_NOT_EXECUTED,
        'pbo': None,
        'pbo_state': None,
        'excess_dsr': None,
        'source': source,
        'generate_command': PBO_GENERATE_COMMAND,
        'dsr': None,
        'dsr_state': None,
        'n_trials': None,
        'n_candidates': None,
        'n_periods': None,
        'n_blocks': None,
        'n_blocks_requested': None,
        'selected_trial': None,
        'method': 'cscv',
    }
    if matrix is not None:
        computed = cscv_pbo_dsr(matrix, n_blocks=n_blocks, n_trials=n_trials,
                                periods_per_year=periods_per_year)
        for key in ('status', 'pbo', 'pbo_state', 'dsr', 'dsr_state', 'n_trials',
                    'n_candidates', 'n_periods', 'n_blocks', 'selected_trial'):
            block[key] = computed[key]
        block['n_blocks_requested'] = computed['n_blocks_requested']
        block['source'] = matrix_source
        block['generate_command'] = PBO_MATRIX_COMMAND
        if computed['status'] != STATUS_EXECUTED:
            block['reason'] = computed['reason'] or '收益矩阵无法算出 PBO/DSR'
        return block
    if payload is None:
        block['reason'] = ('未找到本地 PBO 计算结果文件'
                           f'（默认 {DEFAULT_PBO_PATH}），也未提供收益矩阵'
                           '（--pbo-matrix），报告不自行重算')
        return block
    pbo = payload.get('pbo')
    block['pbo_state'] = payload.get('pbo_state')
    block['excess_dsr'] = payload.get('excess_dsr')
    if pbo is None:
        block['reason'] = ('本地 PBO 结果中 pbo 为空（pbo_state='
                           f"{payload.get('pbo_state')}），未产出可用数值")
        return block
    block['status'] = STATUS_EXECUTED
    block['pbo'] = float(pbo)
    return block
