#!/usr/bin/env python3
"""L5 执行阶梯 R0–R4 的口径编排与衰减分解（施工图 P0）。

本工具**不另写引擎**：五档回测统一复用 ``src.backtest.runner.pipeline.run_engine``
与 ``CostModel``。这里只做施工图真正缺的两件事：

1. 把一份 spec 的成本/执行配置，按 R0→R4 逐级派生出五份配置；
2. 把五档结果按成本项分解，检查「未解释差异 < 2pp」等验收判据。

阶梯顺序（落实施工图评估 §9.4②：时点与滑点分列，使每档差异可分解）：

==========  ================================================  ==========================
档位        相对上一档新增                                     配置开关
==========  ================================================  ==========================
R0          理想：收盘成交、零成本                              cost=zero, timing=close
R1          加佣金 / 印花税 / 过户费（时点仍为收盘）             cost=fee_only, timing=close
R2          单独引入 T+1 开盘成交（不加滑点）                   cost=fee_only, timing=t1_open
R3          加滑点 + 涨跌停/停牌不可成交 + 整手                  cost=fee_slippage, timing=t1_open, constraints=full
R4          加冲击成本与容量约束                                cost=full, timing=t1_open, constraints=full
==========  ================================================  ==========================

这样 R1→R2 的差值只含「成交时点」，R2→R3 只含「滑点 + 成交约束」，R3→R4
只含「冲击」，每一档都能落到具体成本项，避免原模板把时点与滑点混在一档
导致「未解释差异 <2pp」无法验证。

``run_ladder`` 会真正消费本表的 ``timing`` / ``constraints``：收盘档把
``open`` 换成 ``close`` 并把信号前移一个交易日，无约束档关闭涨跌停/停牌
拦截与整手取整（``pipeline.run_engine(constraints=...)``）。两档配置若未
被消费，R1 与 R2 会退化成逐字相同的 spec。

用法::

    python tools/execution_ladder.py --spec <resolved-spec.json> --json      # 输出五档配置
    python tools/execution_ladder.py --selfcheck                             # 口径自检
    python tools/execution_ladder.py --run --out <ladder.csv>                 # 真实跑五档（etf_base）
    python tools/execution_ladder.py --run --object dividend --out <ladder.csv>
    python tools/execution_ladder.py --capacity --out <capacity.csv>
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, cast

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

RUNGS = ('R0', 'R1', 'R2', 'R3', 'R4')

from src.backtest.costs.cost_model import (  # noqa: E402
    RESEARCH_COMMISSION_BPS,
    RESEARCH_SLIPPAGE_BPS,
)

# 每档的语义标签与相对上一档的新增项（用于 ladder.csv / 差异分解）
RUNG_ADDED = {
    'R0': '基线：收盘成交、零成本',
    'R1': '佣金 + 印花税 + 过户费（成交时点不变）',
    'R2': 'T+1 开盘成交（仅成交时点，不含滑点）',
    'R3': '滑点 + 涨跌停/停牌拦截 + 整手取整',
    'R4': '冲击成本（按参与率）+ 容量约束',
}

# 成本开关：fee=佣金/印花税/过户费；slip=滑点；impact=冲击
_COST_SWITCHES = {
    'R0': {'fee': False, 'slip': False, 'impact': False},
    'R1': {'fee': True, 'slip': False, 'impact': False},
    'R2': {'fee': True, 'slip': False, 'impact': False},
    'R3': {'fee': True, 'slip': True, 'impact': False},
    'R4': {'fee': True, 'slip': True, 'impact': True},
}

# 成交时点与约束：R0/R1 收盘、R2 起 T+1 开盘；R3 起全约束
_TIMING = {'R0': 'close', 'R1': 'close', 'R2': 't1_open',
           'R3': 't1_open', 'R4': 't1_open'}
_CONSTRAINTS = {'R0': 'none', 'R1': 'none', 'R2': 'none',
                'R3': 'full', 'R4': 'full'}


def ladder_cost_overrides(rung: str) -> dict[str, Any]:
    """生成某档相对 spec 成本的覆盖字典（供 ``CostModel.set_params`` 使用）。

    只返回成本侧重写；时点/约束属于执行规则，由 ``ladder_execution_config``
    表达。这里刻意不传成交价相关字段，避免两个配置源各写一套。
    """
    if rung not in RUNGS:
        raise ValueError(f'未知档位: {rung}')
    sw = _COST_SWITCHES[rung]
    return {
        'commission_rate': None if not sw['fee'] else 'spec',
        'stamp_tax_basis': 'fixed_0.0%' if not sw['fee'] else 'spec',
        'slippage_bps': 0.0 if not sw['slip'] else 'spec',
        'impact_coef': 0.0 if not sw['impact'] else 'spec',
        '_switches': sw,
    }


def ladder_execution_config(rung: str) -> dict[str, str]:
    """生成某档的成交时点 / 执行约束配置。"""
    if rung not in RUNGS:
        raise ValueError(f'未知档位: {rung}')
    return {'timing': _TIMING[rung], 'constraints': _CONSTRAINTS[rung]}


def build_ladder_config(spec: dict[str, Any]) -> dict[str, Any]:
    """基于一份已解析 spec，产出五档配置（不执行回测）。

    返回的每档含 ``cost``（覆盖字典）与 ``execution``（时点/约束），
    以及 ``added`` 语义标签。测试可直接断言配置单调性，无需跑引擎。
    """
    resolved = spec.get('_resolved', spec)
    cost = dict(resolved.get('cost') or {})
    ladder: dict[str, Any] = {}
    for rung in RUNGS:
        ov = ladder_cost_overrides(rung)
        applied = dict(cost)
        for key, val in ov.items():
            if key == '_switches':
                continue
            if val == 'spec':
                continue  # 沿用 spec 原值（applied 里已有该键）
            applied[key] = val
        # R0 的 commission_rate=None 表示零佣金，但不是删键；min_commission
        # 等未覆盖项沿用 spec。确保关键键在所有档位都存在，便于分解。
        applied.setdefault('slippage_bps', cost.get('slippage_bps', 0.0))
        applied.setdefault('impact_coef', cost.get('impact_coef', 0.0))
        ladder[rung] = {
            'added': RUNG_ADDED[rung],
            'cost': applied,
            'execution': ladder_execution_config(rung),
        }
    return ladder


def decompose_ladder(metrics: dict[str, dict[str, float]], *,
                     capital_bps: float | None = None) -> dict[str, Any]:
    """把五档年化按新增成本项分解，检验「未解释差异 < 2pp」。

    参数
    ----
    metrics : ``{rung: {'annual': float, 'cost_bps': float, ...}}``
    capital_bps : 可选的资金档；容量曲线逐档调用时用于标识。

    返回每档的年化差值（pp）、理论成本项差（由 ``cost_bps`` 折算），
    以及 ``unexplained_pp`` 与 ``pass``。
    """
    missing = [r for r in RUNGS if r not in metrics]
    if missing:
        raise ValueError(f'缺少档位指标: {missing}')
    rows: list[dict[str, Any]] = []
    for prev, curr in zip(RUNGS, RUNGS[1:], strict=False):
        d_annual = (metrics[curr]['annual'] - metrics[prev]['annual']) * 100.0
        d_cost = metrics[curr].get('cost_bps', 0.0) - metrics[prev].get('cost_bps', 0.0)
        # cost_bps 是「每次成交额的费率」(bp)，年化拖累 = 费率 × 年双边换手次数。
        # 换手取引擎实测 turnover_two_way（不能用 12 次/年硬编码：低频 ETF 等权
        # 年换手不足 1，硬编码会把可解释成本压到接近 0，制造假「未解释差」）。
        turn = metrics[curr].get('turnover_two_way') or metrics[prev].get('turnover_two_way') or 0.0
        explained = -d_cost * turn / 100.0
        unexplained = d_annual - explained
        rows.append({
            'from': prev, 'to': curr,
            'delta_annual_pp': round(d_annual, 4),
            'delta_cost_bps': round(d_cost, 4),
            'explained_pp': round(explained, 4),
            'unexplained_pp': round(unexplained, 4),
            'added': RUNG_ADDED[curr],
        })
    return {
        'capital_bps': capital_bps,
        'rows': rows,
        'max_unexplained_pp': max(abs(r['unexplained_pp']) for r in rows),
        'pass': max(abs(r['unexplained_pp']) for r in rows) < 2.0,
    }


def blocked_order_ratio(n_trades: int, n_failed: int) -> float:
    """成交失败率 = 失败单 / (成交单 + 失败单)。

    失败单不会出现在 ``trades`` 里，分母必须把它们补回来；旧口径
    ``blocked / trades`` 会在成交少、阻塞多时低估失败率。``n_failed`` 必须
    含两类失败：挂单簿 ``blocked_orders`` 与涨跌停/停牌作废的
    ``expired_orders(reason='not_tradable')``——只传前者会让失败率恒 0。
    """
    denom = int(n_trades) + int(n_failed)
    return round(int(n_failed) / denom, 6) if denom > 0 else 0.0


def summarize_checks(checks: list[dict[str, Any]]) -> dict[str, Any]:
    """汇总验收项：``pass=None`` 是未评估，不得当作通过。"""
    failed = [c['case'] for c in checks if c['pass'] is False]
    unverified = [c['case'] for c in checks if c['pass'] is None]
    return {'all_pass': not failed and not unverified,
            'failed': failed, 'unverified': unverified}


def verify_acceptance(metrics: dict[str, dict[str, float]], *,
                      plan_round_trip_bps: float = 16.5,
                      tolerance_bps: float = 3.0) -> list[dict[str, Any]]:
    """施工图 P0 的六项验收判据（逐项返回 pass，供 verdict 引用）。"""
    checks: list[dict[str, Any]] = []
    a0, a4 = metrics['R0']['annual'], metrics['R4']['annual']
    decay = (a0 - a4) / a0 if a0 > 0 else float('nan')
    checks.append({'case': 'R0→R4 年化衰减 ≤70%', 'got': round(decay, 4),
                   'pass': a0 > 0 and decay <= 0.70})

    block_rate = metrics['R4'].get('blocked_order_ratio')
    checks.append({'case': 'R4 成交失败率 <5%', 'got': block_rate,
                   'pass': block_rate is not None and block_rate < 0.05})

    dec = decompose_ladder(metrics)
    checks.append({'case': '相邻档未解释差异 <2pp',
                   'got': dec['max_unexplained_pp'], 'pass': dec['pass']})

    # 实盘执行口径是 R3（费率+滑点+约束，冲击已含在滑点内）；R4 的冲击是
    # 容量分析显式建模的附加项，不应与实盘 16.5bp 预算直接比。
    # 口径换算：engine 的 cost_bps = 总成本 / 双边总成交额；实盘 16.5bp 是
    # 「一次买入+一次卖出合计占单次金额」。故往返 bp = cost_bps × 2。
    r3_bps = metrics['R3'].get('cost_bps')
    r3_round_trip = r3_bps * 2 if r3_bps is not None else None
    checks.append({'case': f'R3（实盘口径）往返成本与 {plan_round_trip_bps}bp 相差 ≤{tolerance_bps}bp',
                   'got': r3_round_trip, 'raw_cost_bps': r3_bps,
                   'pass': (r3_round_trip is not None
                            and abs(r3_round_trip - plan_round_trip_bps) <= tolerance_bps)})

    share = metrics['R4'].get('cost_share_of_gross')
    checks.append({'case': '计划规模下总成本占毛收益 ≤30%',
                   'got': share, 'pass': share is not None and share <= 0.30})

    # 同一 spec 两次运行的 ladder.csv 哈希一致性由调用方比对，这里只标注要求
    checks.append({'case': '同 spec 两次 ladder.csv 哈希一致',
                   'got': 'caller-managed', 'pass': None})
    return checks


# ---------------------------------------------------------------------------
# 真实执行器：复用既有引擎跑 etf_base 五档，不另写引擎（D1）。
# 数据来自 switch_timing.load_legs（fund 前复权，引擎 input_contract 兼容），
# schedules 用 pipeline.build_schedules 月末三等权，撮合/成本全走 run_engine。
# ---------------------------------------------------------------------------

ETF_BASE = ('510300.SH', '511010.SH', '518880.SH')
DEFAULT_PERIOD = {'start': '2021-01-04', 'end': '2026-11-13',
                  'warmup_start': '2020-08-01'}
# 实盘口径（docs/实盘配置_2026-11-22.md 第 66 行）：往返 16.5bp =
# 佣金 2.5bp×2（5bp）+ 滑点 5.75bp×2（11.5bp）；ETF 免印花税与过户费，
# 冲击已含在滑点内，impact_coef=0 不另叠加。
# 分项来自 cost_model.py 的统一成本口径，禁止在此重写拆法。
# 注意：SpecCostModel 的 slippage_bps 是单边滑点，故取 5.75；
# commission_rate 是单边佣金率，取 0.00025（2.5bp）。
BASE_COST = {
    'commission_rate': RESEARCH_COMMISSION_BPS / 1e4, 'min_commission': 5.0,
    'slippage_bps': RESEARCH_SLIPPAGE_BPS, 'impact_coef': 0.0,
    'stamp_tax_basis': 'fixed_0.0%',  # ETF 免印花税
}

#: P0 动作「先对 etf_base 跑，再对 dividend 跑，最后跑合并组合」的对象口径。
#: dividend sleeve 已按 5073115c 淘汰并权重归零；combined 是结构对照，不是实盘权重。
OBJECTS: dict[str, tuple[str, ...]] = {
    'etf_base': ETF_BASE,
    'dividend': ('510880.SH',),
    'combined': ETF_BASE + ('510880.SH',),
}
OBJECT_NOTES = {
    'etf_base': '实盘 ETF 底仓三只等权，月末收盘决策、T+1 开盘再平衡（README）。',
    'dividend': '红利 sleeve 单标的执行诊断；该 sleeve 已按 5073115c 淘汰、'
                '权重归零，前向自 2026-12 起不再持有，本结果不构成策略结论。',
    'combined': 'ETF 底仓 + 红利 sleeve 四只等权结构对照；实盘冻结配置下 '
                'dividend 权重=0，合并组合实际退化为 etf_base；此处仅验证'
                '执行器对不同 codes 的通用性，不作策略结论。',
}


def real_cost_for(rung: str, base: dict[str, Any] | None = None) -> dict[str, Any]:
    """把档位开关翻成引擎可直接消费的真实 cost dict（零/费/滑/冲击）。"""
    if rung not in RUNGS:
        raise ValueError(f'未知档位: {rung}')
    sw = _COST_SWITCHES[rung]
    b = dict(base or BASE_COST)
    b.pop('_ladder_impact', None)  # 阶梯专用键，不下传引擎 cost
    cost = dict(b)
    cost['commission_rate'] = 0.0 if not sw['fee'] else b['commission_rate']
    cost['min_commission'] = 0.0 if not sw['fee'] else b.get('min_commission', 5.0)
    cost['stamp_tax_basis'] = 'fixed_0.0%' if not sw['fee'] else b['stamp_tax_basis']
    cost['slippage_bps'] = 0.0 if not sw['slip'] else b['slippage_bps']
    cost['impact_coef'] = 0.0 if not sw['impact'] else b['impact_coef']
    return cost


def _close_fill_view(data: dict[str, Any]) -> dict[str, Any]:
    """把开盘价列替换为同 bar 收盘价，供「收盘成交」档使用。

    引擎在信号次一 bar 的开盘撮合，替换后同一路径即按该 bar 收盘价成交；
    只改 ``open`` / ``raw_open``（成对替换），不碰 close/high/low/volume，
    盯市与停牌口径不变。返回新 DataFrame，原面板不被改写。
    """
    import polars as pl

    out: dict[str, Any] = {}
    for code, df in data.items():
        exprs = [pl.col(src).alias(dst) for dst, src in
                 (('open', 'close'), ('raw_open', 'raw_close'))
                 if dst in df.columns and src in df.columns]
        out[code] = df.with_columns(exprs) if exprs else df
    return out


def _shift_signals(schedules: dict[str, dict[Any, Any]],
                   prev_day: dict[Any, Any]) -> dict[str, dict[Any, Any]]:
    """把信号日整体前移一个交易日（配合 ``_close_fill_view``）。

    引擎「信号次日撮合」；前移后，原卖腿日与原买腿日的成交分别落在卖腿日、
    调仓日收盘，持有期（调仓日集合）与 T+1 开盘档完全一致。首个交易日元
    前一日时该条信号被丢弃（实际数据中调仓日均远离首日）。
    """
    shifted: dict[str, dict[Any, Any]] = {}
    for code, sig in schedules.items():
        shifted[code] = {prev_day[day]: item for day, item in sig.items()
                         if day in prev_day}
    return shifted


def run_ladder(
    codes: tuple[str, ...] = ETF_BASE,
    period: dict[str, str] | None = None,
    base_cost: dict[str, Any] | None = None,
    capital: float = 1e8,
    data: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """真实跑五档，返回 ``{rung: metrics}`` 与运行元数据。

    复用 ``switch_timing.load_legs`` 取 ETF 前复权行情（也可由 ``data`` 直接
    注入合成/测试面板），``compute.build_calendar`` 与
    ``pipeline.build_schedules`` 构造月末三等权调度，逐档按
    ``ladder_execution_config`` 真正切换成交时点与撮合约束后调
    ``pipeline.run_engine``；指标取 ``pipeline.performance_metrics``（对外唯一口径）。

    成交时点的实现（不新建第二套引擎）：引擎在信号次一 bar 的开盘撮合，
    因此「收盘成交」档把 ``open``/``raw_open`` 替换为 ``close``/``raw_close``
    并把信号日整体前移一个交易日，使成交落在原定调仓日收盘；「T+1 开盘」
    档保持原信号与原始开盘价。持有期（调仓日集合）两档完全一致。
    """
    import os
    os.environ.setdefault('LOGURU_LEVEL', 'ERROR')
    from datetime import date

    from src.backtest.runner import compute, pipeline
    from src.quant.strategy_lab.switch_timing import load_legs
    from src.risk.portfolio_limits import PortfolioRiskLimits

    # 阶梯是纯成本对照实验：显式关闭组合风险限额，既不读取随包配置
    # （其 enabled/shadow 会随实盘开关变化），也满足 run_engine 对
    # constraints='none' 与启用限额不可共存的前置校验。
    ladder_limits = PortfolioRiskLimits(enabled=False)

    period = dict(period or DEFAULT_PERIOD)
    start = date.fromisoformat(period['start'])
    end = date.fromisoformat(period['end'])
    if data is None:
        data = load_legs(list(codes), start, end)
    _, month_ends, prev_day = compute.build_calendar(data)
    days = compute.rebalance_days(
        month_ends, 'monthly', date.fromisoformat(period['start']))
    if not days:
        raise RuntimeError('调仓日为空：检查区间与 ETF 行情覆盖')
    path = {d: list(codes) for d in days}
    schedules = pipeline.build_schedules(path, prev_day, 0.01)
    close_data = _close_fill_view(data)
    close_schedules = _shift_signals(schedules, prev_day)

    metrics: dict[str, dict[str, float]] = {}
    run_meta: dict[str, Any] = {}
    # R4 的冲击是容量分析显式建模项：实盘口径 impact_coef=0（含在滑点内），
    # 阶梯实验用一个小的显式系数让「加冲击」这一档可观测，默认 0.005。
    impact_for_r4 = float(cast(float, (base_cost or BASE_COST).get('_ladder_impact', 0.005)))
    for rung in RUNGS:
        cfg = ladder_execution_config(rung)
        cost = real_cost_for(rung, base_cost)
        if rung == 'R4':
            cost['impact_coef'] = impact_for_r4
        spec = {'_resolved': {
            'portfolio': {
                'initial_capital': capital, 'lot_size': 100,
                'pooled_cash': True, 'cash_buffer': 0.01,
                'cash_annual_rate': 0.015,
            },
            'cost': cost,
            'period': period,
            'dividend_tax': {'enabled': False},
        }}
        close_fill = cfg['timing'] == 'close'
        result, used, secs = pipeline.run_engine(
            close_data if close_fill else data,
            close_schedules if close_fill else schedules,
            spec, None, None, constraints=cfg['constraints'],
            risk_limits=ladder_limits)
        path_sizes = [len(v) for v in path.values()]
        m = pipeline.performance_metrics(result, spec, path_sizes)
        blocked = len(result.get('blocked_orders') or [])
        expired_items = result.get('expired_orders') or []
        expired = len(expired_items)
        # 涨跌停/停牌拦截导致的作废（与 zero_order 等正常空单分开统计）
        not_tradable = sum(1 for e in expired_items
                           if e.get('reason') == 'not_tradable')
        trades_n = len(result.get('trades') or [])
        # 成交失败 = 挂单簿阻塞 + 涨跌停/停牌作废；只数 blocked 会让失败率恒 0。
        failed_fills = blocked + not_tradable
        m['blocked_order_ratio'] = blocked_order_ratio(trades_n, failed_fills)
        metrics[rung] = m
        lot_size = 100 if cfg['constraints'] == 'full' else 1
        shares = [int(t.get('shares') or 0) for t in (result.get('trades') or [])]
        run_meta[rung] = {
            'cost': cost, 'engine_seconds': round(secs, 2),
            'used': used, 'rebalance_days': len(days),
            'timing': cfg['timing'], 'constraints': cfg['constraints'],
            'lot_size': lot_size, 'blocked_orders': blocked,
            'expired_orders': expired, 'expired_not_tradable': not_tradable,
            'failed_fills': failed_fills,
            # 整手偏离笔数：R3 起必须为 0（lot_size=100 取整），R0–R2 为 lot_size=1
            'lot_violations': sum(1 for s in shares if s % 100),
        }
    return {'metrics': metrics, 'meta': run_meta,
            'codes': list(codes), 'period': period, 'capital': capital}


def run_capacity(
    capitals: tuple[float, ...] = (1e6, 1e7, 5e7, 1e8, 5e8),
    codes: tuple[str, ...] = ETF_BASE,
    period: dict[str, str] | None = None,
    base_cost: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """容量曲线：逐资金档跑 R4，记录年化与冲击占毛收益比。

    复用与 ``run_ladder`` 相同的数据/schedules，只改 initial_capital：参与率
    （成交额 / adv20）随资金规模上升，冲击成本按 ``impact_coef × sqrt(参与率)``
    增长。实盘口径 impact 含在滑点内，此处用阶梯显式冲击系数（默认 0.005）
    让容量效应可观测；判据取「计划规模下冲击占毛收益 ≤30%」。
    """
    import os
    os.environ.setdefault('LOGURU_LEVEL', 'ERROR')
    from datetime import date

    from src.backtest.runner import compute, pipeline
    from src.quant.strategy_lab.switch_timing import load_legs
    from src.risk.portfolio_limits import PortfolioRiskLimits

    # 阶梯是纯成本对照实验：显式关闭组合风险限额，既不读取随包配置
    # （其 enabled/shadow 会随实盘开关变化），也满足 run_engine 对
    # constraints='none' 与启用限额不可共存的前置校验。
    ladder_limits = PortfolioRiskLimits(enabled=False)

    period = dict(period or DEFAULT_PERIOD)
    data = load_legs(list(codes), date.fromisoformat(period['start']),
                     date.fromisoformat(period['end']))
    _, month_ends, prev_day = compute.build_calendar(data)
    days = compute.rebalance_days(month_ends, 'monthly',
                                  date.fromisoformat(period['start']))
    path = {d: list(codes) for d in days}
    schedules = pipeline.build_schedules(path, prev_day, 0.01)
    impact = float(cast(float, (base_cost or BASE_COST).get('_ladder_impact', 0.005)))
    rows: list[dict[str, Any]] = []
    for cap in capitals:
        cost = real_cost_for('R4', base_cost)
        cost['impact_coef'] = impact
        spec = {'_resolved': {
            'portfolio': {'initial_capital': cap, 'lot_size': 100,
                          'pooled_cash': True, 'cash_buffer': 0.01,
                          'cash_annual_rate': 0.015},
            'cost': cost, 'period': period,
            'dividend_tax': {'enabled': False},
        }}
        result, _, secs = pipeline.run_engine(data, schedules, spec, None, None,
                                              risk_limits=ladder_limits)
        m = pipeline.performance_metrics(result, spec, [len(v) for v in path.values()])
        share = m.get('cost_share_of_gross')
        rows.append({
            'capital': cap, 'annual': m.get('annual'),
            'max_drawdown': m.get('max_drawdown'),
            'cost_bps': m.get('cost_bps'),
            'cost_share_of_gross': share,
            'engine_seconds': round(secs, 2),
        })
    plan_share = next((r['cost_share_of_gross'] for r in rows
                       if abs(r['capital'] - 1e8) < 1), None)
    return {
        'schema': 'l5-capacity-curve-v1',
        'codes': list(codes), 'period': period, 'impact_coef': impact,
        'rows': rows,
        'plan_scale_share': plan_share,
        'pass': plan_share is not None and plan_share <= 0.30,
        'note': '冲击为显式建模附加项（实盘口径 impact_coef=0，含在滑点内）；'
                '参与率随 capital 上升，判据取计划规模 1 亿元处'
                '总成本占毛收益（cost_share_of_gross）。',
    }


def write_ladder_csv(payload: dict[str, Any], out: Path) -> None:
    """把五档指标写成 ladder.csv（列固定，便于逐档分解与哈希比对）。"""
    import csv

    # engine_seconds 是非确定性耗时元数据，不进可复现 csv（否则同 spec 两次
    # 哈希必不相同）；它保留在 verdict.json 的 meta 里供性能观察。
    cols = ['rung', 'added', 'annual', 'max_drawdown', 'cost_bps',
            'cost_total', 'turnover_two_way', 'trades',
            'blocked_order_ratio', 'cost_share_of_gross',
            'rebalances']
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open('w', encoding='utf-8', newline='') as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for rung in RUNGS:
            m = payload['metrics'][rung]
            w.writerow({
                'rung': rung, 'added': RUNG_ADDED[rung],
                'annual': m.get('annual'), 'max_drawdown': m.get('max_drawdown'),
                'cost_bps': m.get('cost_bps'), 'cost_total': m.get('cost_total'),
                'turnover_two_way': m.get('turnover_two_way'),
                'trades': m.get('trades'),
                'blocked_order_ratio': m.get('blocked_order_ratio'),
                'cost_share_of_gross': m.get('cost_share_of_gross'),
                'rebalances': m.get('rebalances'),
            })


def selfcheck() -> list[dict[str, Any]]:
    """口径自检：验证五档成本开关单调、时点按预期切换。"""
    from pathlib import Path as _P

    dummy_cost = {'commission_rate': 0.0003, 'min_commission': 5.0,
                  'slippage_bps': 16.5, 'impact_coef': 0.5,
                  'stamp_tax_basis': 'historical'}
    dummy = {'cost': dummy_cost, '_resolved': {'cost': dummy_cost}}
    ladder = build_ladder_config(dummy)
    rows: list[dict[str, Any]] = []

    rows.append({'case': '五档齐全', 'pass': set(ladder) == set(RUNGS)})
    rows.append({'case': 'R0 零成本',
                 'pass': (ladder['R0']['cost']['slippage_bps'] == 0.0
                          and ladder['R0']['cost']['impact_coef'] == 0.0
                          and ladder['R0']['cost']['stamp_tax_basis'] == 'fixed_0.0%')})
    rows.append({'case': 'R1→R2 仅时点变化、成本配置不变',
                 'pass': (ladder['R1']['cost'] == ladder['R2']['cost']
                          and ladder['R1']['execution']['timing'] == 'close'
                          and ladder['R2']['execution']['timing'] == 't1_open')})
    rows.append({'case': 'R2→R3 仅新增滑点与约束',
                 'pass': (ladder['R2']['cost']['slippage_bps'] == 0.0
                          and ladder['R3']['cost']['slippage_bps'] == 16.5
                          and ladder['R3']['execution']['constraints'] == 'full')})
    rows.append({'case': 'R3→R4 仅新增冲击',
                 'pass': (ladder['R3']['cost']['impact_coef'] == 0.0
                          and ladder['R4']['cost']['impact_coef'] == 0.5)})
    rows.append({'case': 'R0–R2 无撮合约束、R3 起全约束',
                 'pass': (all(ladder[r]['execution']['constraints'] == 'none'
                              for r in ('R0', 'R1', 'R2'))
                          and all(ladder[r]['execution']['constraints'] == 'full'
                                  for r in ('R3', 'R4')))})
    # 真实执行成本映射：R0 全零 / R1 费率 / R2 同 R1 / R3 加滑点 / R4 加冲击。
    real = {r: real_cost_for(r) for r in RUNGS}
    rows.append({'case': '真实映射 R0 全零',
                 'pass': (real['R0']['commission_rate'] == 0.0
                          and real['R0']['slippage_bps'] == 0.0
                          and real['R0']['impact_coef'] == 0.0
                          and real['R0']['stamp_tax_basis'] == 'fixed_0.0%')})
    rows.append({'case': '真实映射 R1/R2 成本一致（差异只在时点，见执行配置）',
                 'pass': real['R1'] == real['R2']})
    # 实盘 BASE_COST 的 impact_coef=0（冲击含在滑点内）；阶梯的 R4 冲击是
    # run_ladder 里通过 _ladder_impact 单独注入，不体现在 real_cost_for 映射。
    rows.append({'case': '真实映射逐级单调',
                 'pass': (real['R1']['commission_rate'] > 0
                          and real['R2']['slippage_bps'] == 0
                          and real['R3']['slippage_bps'] > 0
                          and real['R3']['impact_coef'] == 0
                          and real['R4']['impact_coef'] == 0)})
    rows.append({'case': 'P0 三对象齐全且都有口径说明',
                 'pass': (set(OBJECTS) == {'etf_base', 'dividend', 'combined'}
                          and all(OBJECTS[k] for k in OBJECTS)
                          and set(OBJECT_NOTES) == set(OBJECTS))})
    rows.append({'case': 'dividend 淘汰与权重归零口径已标注',
                 'pass': ('淘汰' in OBJECT_NOTES['dividend']
                          and '权重归零' in OBJECT_NOTES['dividend']
                          and '不作策略结论' in OBJECT_NOTES['combined'])})
    return rows


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='L5 执行阶梯配置与衰减分解')
    ap.add_argument('--spec', help='已解析 spec JSON；不传只输出口径')
    ap.add_argument('--json', action='store_true', help='输出 JSON')
    ap.add_argument('--selfcheck', action='store_true', help='运行口径自检')
    ap.add_argument('--run', action='store_true', help='真实跑五档')
    ap.add_argument('--capacity', action='store_true', help='真实跑容量曲线（逐资金档 R4）')
    ap.add_argument('--object', choices=sorted(OBJECTS), default='etf_base',
                    help='P0 三类对象：etf_base / dividend / combined')
    ap.add_argument('--out', type=Path, help='--run/--capacity 的 CSV 落盘路径')
    ap.add_argument('--verdict-out', type=Path, help='--run/--capacity 的 verdict JSON 路径')
    args = ap.parse_args(argv)

    if args.selfcheck:
        rows = selfcheck()
        ok = all(r['pass'] for r in rows)
        if args.json:
            print(json.dumps({'all_pass': ok, 'checks': rows}, ensure_ascii=False, indent=2))
        else:
            for r in rows:
                print(f"[{'OK' if r['pass'] else 'FAIL'}] {r['case']}")
        return 0 if ok else 1

    if args.capacity:
        cap = run_capacity(codes=OBJECTS[args.object])
        if args.out:
            import csv

            args.out.parent.mkdir(parents=True, exist_ok=True)
            with args.out.open('w', encoding='utf-8', newline='') as f:
                w = csv.DictWriter(f, fieldnames=['capital', 'annual', 'max_drawdown',
                                                  'cost_bps', 'cost_share_of_gross'])
                w.writeheader()
                for r in cap['rows']:
                    w.writerow({k: r[k] for k in w.fieldnames})
        if args.verdict_out:
            args.verdict_out.parent.mkdir(parents=True, exist_ok=True)
            args.verdict_out.write_text(
                json.dumps(cap, ensure_ascii=False, indent=2) + '\n',
                encoding='utf-8')
        print(json.dumps(cap, ensure_ascii=False, indent=2))
        return 0 if cap['pass'] else 1

    if args.run:
        payload = run_ladder(codes=OBJECTS[args.object])
        if args.out:
            write_ladder_csv(payload, args.out)
        checks = verify_acceptance(payload['metrics'])
        dec = decompose_ladder(payload['metrics'])
        summary = summarize_checks(checks)
        verdict = {
            'schema': 'l5-execution-ladder-verdict-v1',
            'state': 'executed',
            'object': args.object,
            'object_note': OBJECT_NOTES[args.object],
            'codes': payload['codes'], 'period': payload['period'],
            'capital': payload['capital'],
            'metrics': {r: {k: m.get(k) for k in
                            ('annual', 'max_drawdown', 'cost_bps', 'trades',
                             'blocked_order_ratio', 'cost_share_of_gross')}
                        for r, m in payload['metrics'].items()},
            'decomposition': dec,
            'acceptance': checks,
            'all_pass': summary['all_pass'],
            'failed_checks': summary['failed'],
            'unverified_checks': summary['unverified'],
            'note': '同 spec 两次哈希一致性由调用方比对 ladder.csv 验证；'
                    '未验证项计入 unverified_checks，不当作通过。',
        }
        if args.verdict_out:
            args.verdict_out.parent.mkdir(parents=True, exist_ok=True)
            args.verdict_out.write_text(
                json.dumps(verdict, ensure_ascii=False, indent=2) + '\n',
                encoding='utf-8')
        print(json.dumps(verdict, ensure_ascii=False, indent=2))
        return 0 if verdict['all_pass'] else 1

    if not args.spec:
        ap.error('需 --spec 或 --selfcheck 或 --run')

    spec = json.loads(Path(args.spec).read_text(encoding='utf-8'))
    ladder = build_ladder_config(spec)
    out = {'schema': 'l5-execution-ladder-v1', 'rungs': ladder}
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
