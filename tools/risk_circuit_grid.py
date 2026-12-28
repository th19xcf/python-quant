# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 无稳定 CLI 契约（内部计算 / 研究模块），只读运行；不纳入 mypy 与冒烟门禁
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""回撤熔断阈值敏感性网格：参数定义、引擎装配与结果汇总（纯计算，无 I/O）。

用途：回答「熔断阈值取 10%/15%/20%、窗口取 252/504 日，风险指标会差多少」，
只作证据，不改主口径、不改默认阈值。矩阵口径与
``work/risk_gate_ab/run_ab.py::build_risk_engine`` 的 B 组一致（停牌校验 +
单票 10% + 回撤熔断 + 现金不透支），唯一变量是熔断的 ``limit`` / ``window``，
因此每一格都能与 2026-12-17 的 A/B 对照逐项对齐。

实跑入口在 ``work/risk_circuit_grid/run_grid.py``（复用 run_ab 的数据装配，
同一批数据连跑 6 格）；本模块只提供可单测的纯逻辑。
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, List, Sequence

from src.risk.rules import (
    DEFAULT_RISK_LIMITS,
    MaxDrawdownCircuit,
    MaxPositionWeight,
    MinCashReserve,
    NoSuspendedTrade,
    RiskEngine,
)

#: 熔断回撤上限档位（0.10 = 回撤 10% 即停止开新仓）
GRID_DRAWDOWN_LIMITS: Sequence[float] = (0.10, 0.15, 0.20)
#: 回撤回看窗口（交易日）
GRID_WINDOWS: Sequence[int] = (252, 504)

#: 输出表列名（中文，人读；顺序即渲染顺序）
TABLE_COLUMNS: Sequence[str] = (
    '档位标签', '熔断上限', '回看窗口', '年化收益', '最大回撤', '最大回撤日',
    'Sharpe', '年化波动', '被拦下单数', '成交笔数', '被拦下单比例')


def grid_cells() -> List[Dict[str, Any]]:
    """返回 3×2 全网格（上限从宽到严、窗口由短到长），顺序固定可复现。"""
    cells: List[Dict[str, Any]] = []
    for limit in GRID_DRAWDOWN_LIMITS:
        for window in GRID_WINDOWS:
            cells.append({
                'label': f'dd{round(limit * 100):02d}_w{window}',
                'limit': float(limit),
                'window': int(window),
            })
    return cells


def build_circuit_engine(limit: float, window: int) -> RiskEngine:
    """装配与 B 组同口径的引擎，只替换熔断的阈值与窗口。

    不含行业类规则（行业 PIT 全历史覆盖未补齐，装配即 fail-closed，见
    ``docs/数据缺口登记.md`` G-091），也不读 ``config/portfolio_risk_limits.json``，
    避免随包配置（影子期、恢复冷却）干扰敏感性结论。
    """
    return RiskEngine([
        NoSuspendedTrade(),
        MaxPositionWeight(DEFAULT_RISK_LIMITS['max_position_weight']),
        MaxDrawdownCircuit(float(limit), int(window)),
        # 0.0 = 不允许透支，与 B 组一致（非零下限属另一口径，本网格不引入）
        MinCashReserve(0.0),
    ])


def rule_parameters(engine: RiskEngine) -> Dict[str, Any]:
    """回读引擎里熔断规则的实际参数，防止「传进去了但没生效」。"""
    for rule in engine.rules:
        if rule.name == 'max_drawdown_circuit':
            return {'limit': float(rule.limit), 'window': int(rule.window)}
    raise RuntimeError('引擎里没有 max_drawdown_circuit 规则，网格参数无法核对')


def summarize_cell(cell: Dict[str, Any], metrics: Dict[str, Any],
                   sharpe: Dict[str, Any], rejected: int,
                   filled: int) -> Dict[str, Any]:
    """把单格回测结果压成一行（年化 / 最大回撤 / Sharpe / 被拦下单比例）。

    ``metrics`` 取 ``pipeline.performance_metrics``（对外唯一口径），
    ``sharpe`` 取日频年化（rf=0）。被拦比例分母 = 被拦 + 成交，与对照报告
    「占候选 17.92%」同口径。
    """
    candidates = int(rejected) + int(filled)
    return {
        'label': cell['label'],
        'drawdown_limit': float(cell['limit']),
        'window': int(cell['window']),
        'annual': metrics['annual'],
        'max_drawdown': metrics['max_drawdown'],
        'max_dd_date': metrics['max_dd_date'],
        'sharpe': round(float(sharpe['sharpe']), 6),
        'ann_vol': round(float(sharpe['ann_vol']), 6),
        'rejected_orders': int(rejected),
        'filled_orders': int(filled),
        'rejected_share': (int(rejected) / candidates) if candidates else 0.0,
    }


def render_markdown(rows: Iterable[Dict[str, Any]]) -> str:
    """渲染中文表头的结果表（人读交付物，落 work/）。"""
    lines = ['| ' + ' | '.join(TABLE_COLUMNS) + ' |',
             '|' + '|'.join(['---'] * len(TABLE_COLUMNS)) + '|']
    for row in rows:
        lines.append('| ' + ' | '.join([
            row['label'],
            f"{row['drawdown_limit']:.0%}",
            str(row['window']),
            f"{row['annual']:.4%}",
            f"{row['max_drawdown']:.4%}",
            row['max_dd_date'],
            f"{row['sharpe']:.4f}",
            f"{row['ann_vol']:.4%}",
            str(row['rejected_orders']),
            str(row['filled_orders']),
            f"{row['rejected_share']:.2%}",
        ]) + ' |')
    return '\n'.join(lines)


__all__ = [
    'GRID_DRAWDOWN_LIMITS',
    'GRID_WINDOWS',
    'TABLE_COLUMNS',
    'build_circuit_engine',
    'grid_cells',
    'render_markdown',
    'rule_parameters',
    'summarize_cell',
]
