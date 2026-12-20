"""结果构建协作对象（拆分自 execution_core，行为与字段逐位不变）。"""

from __future__ import annotations

from collections import Counter
from typing import TYPE_CHECKING, Any, Dict, List, Tuple

from loguru import logger

from src.backtest.engine.fills import FILL_MODEL_PARTIAL, summarize_partial_fills
from src.backtest.engine.input_contract import (
    OUT_DATE,
    OUT_TS_CODE,
    describe_contracts,
)
from src.backtest.engine.limit_table_rules import LimitTableRules
from src.backtest.performance.performance_analyzer import PerformanceAnalyzer
from src.core.market_rules import ST_UNKNOWN_POLICY_KEEP

if TYPE_CHECKING:
    from src.backtest.engine.execution_types import RunContext


class ResultBuilder:
    """结果构建职责：组装回测结果字典、风控摘要与完成日志。

    只读取 ``RunContext`` 的既有状态并计算汇总指标，不参与撮合、成本与
    账本写入；结果键集合与字段名与委托前逐位一致。
    """

    def __init__(self, performance_analyzer: PerformanceAnalyzer) -> None:
        self.performance_analyzer = performance_analyzer

    def build(
        self, *, initial_capital: float, ctx: RunContext,
        slow_path_strategies: List[Dict[str, str]],
        st_unknown: bool, st_unknown_bars: List[Tuple[str, Any]],
        result_meta: Dict[str, Any] | None,
    ) -> Dict[str, Any]:
        """组装结果字典（含 fill_confidence / st_unknown / result_meta 合并）并输出完成日志。"""
        equity_curve = ctx.equity_curve
        final_equity = equity_curve[-1]['equity'] if equity_curve else initial_capital
        total_return = (final_equity - initial_capital) / initial_capital * 100

        performance = self.performance_analyzer.analyze(equity_curve, ctx.trades)
        risk_summary = self._build_risk_summary(ctx)
        risk_gate = self._build_risk_gate(ctx)

        result: Dict[str, Any] = {
            'initial_capital': initial_capital,
            'final_equity': final_equity,
            'total_return': total_return,
            'trades': ctx.trades,
            'equity_curve': equity_curve,
            # 记录层：成交日收盘持仓快照（归因落 positions.parquet 用）
            'position_snapshots': ctx.position_snapshots,
            'performance': performance,
            'risk_summary': risk_summary,
            'risk_gate': risk_gate,
            'rejected_orders': ctx.rejected_orders,
            'expired_orders': ctx.expired_orders,
            # 作废原因计数：让「因跌停/停牌卖不出而作废」可直接统计
            'expired_reason_counts': dict(
                Counter(item.get('reason') for item in ctx.expired_orders)),
            # 3b：跌停/停牌卖不出时的逐次受阻记录与原因计数
            'blocked_orders': ctx.blocked_orders,
            'blocked_reason_counts': dict(
                Counter(item.get('blocked_by') for item in ctx.blocked_orders)),
            # A20：被新信号覆盖的挂单独立记账，不再混入 expired_orders
            'overwritten_orders': ctx.overwritten_orders,
            # A13：被持仓状态过滤、未形成委托的信号
            'filtered_signals': ctx.filtered_signals,
            # 最终持仓直接取自 AccountBook 账本（唯一真源），
            # 不在引擎侧用 trades 反推，避免账本外再维护一份持仓状态
            'positions': dict(ctx.book.positions),
            # 慢速路径标记：非空表示这些策略未实现 generate_signals_vectorized，
            # 信号走了逐 bar Python 调用；空列表表示全部走向量化路径
            'slow_path_strategies': slow_path_strategies,
            # 契约摘要：本次回测实际使用的列契约（换源对照 / 审计用）
            'input_contract': describe_contracts(),
            # ST 状态未知时成交假设偏乐观/保守不可全信；open 列已由契约强制，
            # 不再有"缺列回填 close"的降级路径
            'fill_confidence': 'low' if st_unknown else 'high',
            # ST 状态是否未知：True 表示本次回测按板块默认幅度判定涨跌停，
            # 逐笔 fill_confidence 也相应为 low，调用方应据此解读成交假设
            'st_unknown': st_unknown,
            # G8：回测的 ST 未知策略固定为 keep（与选股侧默认 drop 不同源），
            # 显式写入结果，避免消费方把两条路径的宽严口径混用
            'st_unknown_policy': ST_UNKNOWN_POLICY_KEEP,
            # A14：逐条 (标的, 日期) 审计记录，替代单一全局 bool 的信息丢失
            'st_unknown_bars': [
                {OUT_TS_CODE: code, OUT_DATE: day} for code, day in st_unknown_bars
            ],
            # 除权除息逐笔记账日志：现金分红、送转股数、配股认购/放弃，
            # 未传事件表时为空列表（与修复前结果结构保持兼容）
            'corporate_actions': ctx.corporate_action_log,
            # 已实现现金分红合计（税后），供绩效归因直接引用
            'dividend_cash_total': sum(
                float(item.get('cash_dividend', 0.0)) for item in ctx.corporate_action_log
            ),
            # 现金分红税前总额与代扣税额（个股分档 / 基金免税口径）
            'dividend_cash_gross_total': sum(
                float(item.get('cash_dividend_gross', 0.0))
                for item in ctx.corporate_action_log
            ),
            'dividend_tax_total': sum(
                float(item.get('dividend_tax', 0.0))
                for item in ctx.corporate_action_log
            ),
            'dividend_tax_policy': (
                ctx.dividend_tax_policy.describe()
                if ctx.dividend_tax_policy is not None
                else {'mode': 'flat', 'flat_rate': ctx.dividend_tax_rate}),
        }
        if ctx.fill_model == FILL_MODEL_PARTIAL:
            # 部分成交专属键：默认 all_or_none 模式下不产出，旧结果键集合逐位不变
            result['unfilled'] = ctx.unfilled_orders
            result['partial_fill_stats'] = summarize_partial_fills(
                self._partial_records(ctx),
                max_participation=ctx.max_participation,
                max_days=ctx.max_days)
        if isinstance(ctx.rules, LimitTableRules):
            # D4：涨跌停表/自算回退与命中拦截计数随结果导出，使「本次回测实际
            # 用的是表还是 A 侧自算、回退多少」可从产物直接读出，不再只存在于
            # 进程内的类级可变字典。非表路径不新增键，结果键集合保持逐位一致。
            result['limit_table_stats'] = ctx.rules.stats_snapshot()
        if ctx.book.pooled_cash:
            # 池模式同日资金预分配的缩量统计。这两个键只在池模式下出现：
            # 非池默认路径的结果键集合必须与改动前逐位一致（序列化 SHA 相等）。
            result['scaled_buy_orders'] = ctx.scaled_buy_orders
            result['avg_buy_scale'] = (
                ctx.buy_scale_sum / ctx.scaled_buy_orders
                if ctx.scaled_buy_orders else 1.0)
        if ctx.gate.shadow:
            # 影子模式：组合限额类违规只登记不拦截。独立成键，禁止并入
            # ``rejected_orders`` / ``risk_summary.total_rejected``，否则会污染
            # 既有告警与门禁；非影子模式不产出该键，结果键集合逐位不变。
            result['shadow_rejected_orders'] = ctx.gate.shadow_rejections
        if result_meta:
            result.update(result_meta)

        # 成本模型的日期回退必须可观测：转成既有 data_quality.warnings 结构
        # （stage/severity/impact/error），无回退时不产出该键，既有结果逐位不变。
        fallback_flag = ctx.cost_model.date_fallback_flag()
        if fallback_flag is not None:
            result['data_quality'] = {
                'degraded': fallback_flag['severity'] == 'degraded',
                'warnings': [fallback_flag],
            }
            if fallback_flag['severity'] == 'degraded':
                logger.warning('成本模型日期回退已达强提示阈值：{}',
                               fallback_flag['impact'])

        self._log_completion(ctx, total_return, risk_summary)
        return result

    @staticmethod
    def _partial_records(ctx: RunContext) -> List[Dict[str, Any]]:
        """已结束委托日志 + 回测结束时仍在续做的剩余委托（status='open'）。"""
        records = list(ctx.partial_order_log)
        records.extend(order.to_record(date=None) for order in ctx.partial_orders.values())
        return records

    def _build_risk_summary(self, ctx: RunContext) -> Dict[str, Any] | None:
        """汇总生效风控的规则集与逐笔拒单明细；风控未启用时返回 None。"""
        # 用闸门里实际生效的规则集（可能为 A1 兜底装配），而非构造参数
        effective_engine = ctx.gate.risk_engine
        if effective_engine is None:
            return None
        summary = {
            'rules': [r.name for r in effective_engine.rules],
            'total_rejected': len(ctx.rejected_orders),
            # 用 format(**r) 而不是逐字段下标：拒单记录字段名是输出 schema，
            # 与行情列名无关，不应在引擎内核留下取列式字面量
            'reject_detail': [
                '[{date}] {side} {ts_code} qty={qty} → {rule}: {reason}'.format(**r)
                for r in ctx.rejected_orders
            ],
        }
        if ctx.gate.shadow:
            # 影子拒单单独汇总：total_rejected 仍是真实拒单数，两者不可相加
            shadowed = ctx.gate.shadow_rejections
            summary['shadow_total'] = len(shadowed)
            summary['shadow_by_rule'] = dict(
                Counter(item.get('rule') for item in shadowed))
            summary['shadow_reject_detail'] = [
                '[{date}] {side} {ts_code} qty={qty} → {rule}: {reason}'.format(**r)
                for r in shadowed
            ]
        return summary

    def _build_risk_gate(self, ctx: RunContext) -> Dict[str, Any]:
        """组装 risk_gate 摘要：是否启用、缺失口径、是否兜底装配、放行笔数与规则名。"""
        engine = ctx.gate.risk_engine
        gate = {
            # P0-3：风控是否真正生效必须能从结果直接读出，不允许"放行但无痕"
            'enabled': engine is not None,
            'policy': ctx.gate.on_missing,
            # A1：True 表示规则集由内核兜底装配，不是调用方显式传入
            'assembled_by_default': ctx.gate.assembled_by_default,
            'bypassed_orders': ctx.gate.bypassed_orders,
            'rules': [r.name for r in engine.rules] if engine is not None else [],
        }
        # fail-closed 口径下因「缺风控数据」被拒的单必须可追溯：沿用
        # date_fallback_flag 的 stage/severity/impact/error 风格产出摘要，
        # 逐笔明细仍在 rejected_orders。无此类拒单时不产出该键，结果逐位不变。
        flag = self._missing_risk_flag(ctx)
        if flag is not None:
            gate['rejected_missing_risk'] = len(flag['_orders'])
            gate['risk_flags'] = [
                {k: flag[k] for k in ('stage', 'severity', 'impact', 'error')}]
        return gate

    @staticmethod
    def _missing_risk_flag(ctx: RunContext) -> Dict[str, Any] | None:
        """把「缺风控数据」类拒单折算成 risk flag（date_fallback_flag 风格）。

        缺少前收盘价/板块幅度/成交量/ADV 时规则 fail-closed，理由文本固定含
        「缺少」「无法评估」「无法确定」之一；涨跌停触板、停牌、超限等正常
        风控拒单不属于缺数据，不计入本 flag。
        """
        markers = ('缺少', '无法评估', '无法确定')
        missing = [
            item for item in ctx.rejected_orders
            if any(m in str(item.get('reason', '')) for m in markers)]
        if not missing:
            return None
        rules = sorted({str(item.get('rule', '')) for item in missing})
        by_side: Dict[str, int] = {}
        for item in missing:
            side = str(item.get('side', ''))
            by_side[side] = by_side.get(side, 0) + 1
        return {
            'stage': 'risk_data_missing',
            'severity': 'degraded',
            'impact': (
                f'{len(missing)} 笔订单因缺涨跌停/停牌/成交量等风控数据被拒'
                f'（不交易）；按方向 {by_side}，规则 {rules}'),
            'error': '逐笔明细见 rejected_orders（rule + reason）',
            '_orders': missing,
        }

    def _log_completion(self, ctx: RunContext, total_return: float,
                        risk_summary: Dict[str, Any] | None) -> None:
        """输出回测完成日志：总收益率与拒单/作废/过滤/未启用放行的计数。"""
        logger.info(
            f"回测完成: 总收益率 = {total_return:.2f}%"
            + (f" | 风控拒单 {len(ctx.rejected_orders)} 笔" if risk_summary else "")
            + (f" | 挂单作废 {len(ctx.expired_orders)} 笔" if ctx.expired_orders else "")
            + (f" | 信号被持仓过滤 {len(ctx.filtered_signals)} 条"
               if ctx.filtered_signals else "")
            + (f" | [警告] 风控未启用，放行 {ctx.gate.bypassed_orders} 笔"
               if ctx.gate.risk_engine is None and ctx.gate.bypassed_orders else "")
        )
