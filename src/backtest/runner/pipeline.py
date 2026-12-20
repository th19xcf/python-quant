"""规格驱动的回测执行：成分构造 → 两腿信号 → 既有引擎 → 指标汇总。

引擎、成本口径与撮合全部复用 ``src/backtest`` 既有实现；本模块只做
「规格 → 引擎入参」的接线，不复制撮合、成本或下单腿算法。
"""
from __future__ import annotations

import time
from collections import Counter
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Set, Tuple

import polars as pl
from loguru import logger

from src.backtest.costs.cost_model import CostModel
from src.backtest.engine.input_contract import BAR_CONTRACT
from src.backtest.engine.limit_table_rules import limit_table_enabled
from src.backtest.engine.portfolio_backtest_engine import PortfolioBacktestEngine
from src.backtest.strategies.base_strategy import BaseStrategy
from src.data.services.panel_inputs import load_local_dividends, load_st_status
from src.risk import (
    NoSuspendedTrade,
    PortfolioRiskLimits,
    PriceLimitTradable,
    Rule,
    load_portfolio_risk_limits,
)
from src.risk.tradability import latest_mean_amount
from src.utils.dates import as_date

from . import compute, extensions
from .errors import SpecError
from .industry_mode import IndustryCoverageError, IndustryMappingMode
from .registry import CONDITIONS


class SpecCostModel(CostModel):
    """规格成本适配器：只覆盖费率选择，成本计算仍走引擎 ``CostModel``。

    与引擎默认的两处显式差异（由规格决定，不改引擎默认值）：
    - 滑点固定为规格 bps（引擎默认按市值 15/20/30bp 分档）；
    - 印花税按 ``stamp_tax_basis`` 解析：``historical``（默认）按成交日取
      时间表（2023-08-28 起卖出 0.05%，之前 0.1%）；``fixed_0.0%`` 为零成本
      实验。旧值 ``fixed_0.1%`` 已废弃，传入时按 ``historical`` 处理。
    过户费不覆盖，沿用引擎默认。
    """

    def __init__(self, cost: Dict[str, Any]):
        params = {
            'commission_rate': cost['commission_rate'],
            'min_commission': cost['min_commission'],
            'slippage': cost['slippage_bps'] / 10000.0,
            'impact_coef': cost['impact_coef'],
        }
        basis = 'historical' if cost['stamp_tax_basis'] == 'fixed_0.1%' \
            else cost['stamp_tax_basis']
        if basis == 'fixed_0.0%':
            # 零成本实验：卖出印花税固定 0（spec 校验已强制 experimental=true）
            params['stamp_tax_rate'] = 0.0
        super().__init__(params)
        self.stamp_tax_basis = basis

    def slippage_rate(self, ts_code: str = '', adv20: float | None = None,
                      total_mv_yi: float | None = None,
                      category: str | None = None) -> float:
        return self.params['slippage']

    def _stamp_tax_rate(self, trade_date: Any, side: str, ts_code: str = '') -> float:
        if self.stamp_tax_basis == 'historical':
            return super()._stamp_tax_rate(trade_date, side, ts_code)
        if side != 'sell' or self._is_fund(ts_code):
            return 0.0
        return self.params['stamp_tax_rate']


class MonthlyTargetWeightStrategy(BaseStrategy):
    """「信号日 → (动作, 仓位口径)」调度表策略，无逐 bar 状态。

    调度值支持两种形态：``(action, target_weight)`` 二元组，或直接给出信号
    字典（``{'action': 'buy', 'fraction': 0.1}``），后者用于「按剩余现金比例
    买入」这类无法用目标权重表达的定投补仓。
    """

    def __init__(self, signals: Dict[date, Any], date_col: str = 'date'):
        super().__init__('spec_monthly_target')
        self.signals = signals
        self.date_col = date_col

    def __deepcopy__(self, memo: Dict[str, Any]) -> MonthlyTargetWeightStrategy:
        return self

    def generate_signal(self, row: Any, index: int) -> Any:
        return None

    def generate_signals_vectorized(self, df: pl.DataFrame) -> pl.Series:
        if self.date_col not in df.columns:
            return pl.Series('signal', [None] * df.height, dtype=pl.Object)
        out: List[Any] = []
        for value in df[self.date_col].to_list():
            item = self.signals.get(value)
            if item is None:
                out.append(None)
            elif isinstance(item, dict):
                out.append(item)
            else:
                out.append({'action': item[0], 'target_weight': item[1]})
        return pl.Series('signal', out, dtype=pl.Object)


# ---------------------------------------------------------------------------
# 成分构造
# ---------------------------------------------------------------------------

def build_path(ctx: compute.Context, spec: Dict[str, Any],  # noqa: C901 - 待拆分，见审查报告 7.4
               tradability: Any = None
               ) -> Tuple[Dict[date, List[str]], Dict[str, int]]:
    """按规格顺序执行剔除链 → 因子分位 → 可交易性过滤，返回成分与跳过计数。

    可交易性过滤位于「评分（因子分位）之后、建仓名单（path）确定之前」，
    关闭时 ``tradability`` 为 None，行为与未接入时逐值一致。
    """
    resolved = spec['_resolved']
    exclusions = resolved['exclusions']
    factor = resolved['factor']
    skip: Counter[str] = Counter()
    path: Dict[date, List[str]] = {}

    for day in ctx.days:
        base: Set[str] = set(ctx.quoted[day])
        if ctx.allowed is not None:
            base &= ctx.allowed
        if not base:
            skip['no_quote'] += 1
            continue

        keep = set(base)
        skipped_day = False
        for item in exclusions:
            fn = CONDITIONS.get(item['name']).func
            dropped = fn(ctx, item['params'], day, base)
            if dropped is None:
                skip[f"{item['name']}:cross_section_short"] += 1
                skipped_day = True
                break
            keep -= dropped
        if skipped_day:
            continue

        if factor is not None:
            panel = ctx.factor(factor['name'], factor['params'])
            values = panel.get(day) or {}
            q = factor['quantile']
            buckets = compute.bucket_slices(values, q['buckets'], q['min_names'],
                                            q['direction'])
            if not buckets:
                skip['factor:cross_section_short'] += 1
                continue
            picked = set(buckets[q['bucket'] - 1])
            if q['action'] == 'hold_bucket':
                keep = picked & keep
            else:
                keep -= picked

        if tradability is not None and keep:
            amounts = None
            if tradability.config.min_amount is not None:
                arrays = ctx.amount_arrays()
                window = tradability.config.amount_window
                amounts = {}
                for code in keep:
                    pair = arrays.get(code)
                    if pair is None:
                        continue
                    value = latest_mean_amount(pair[0], pair[1], day, window)
                    if value is not None:
                        amounts[code] = value
            result = tradability.filter_day(day, keep, amount=amounts)
            for item, count in result.summary().items():
                skip[f'tradability:{item}'] += count
            keep -= set(result.codes)

        if not keep:
            skip['empty_members'] += 1
            continue
        path[day] = sorted(keep)

    sizes = sorted(len(v) for v in path.values())
    if sizes:
        logger.info('成分路径：{} 个调仓日，成分数中位 {}，最少 {} / 最多 {}',
                    len(path), sizes[len(sizes) // 2], sizes[0], sizes[-1])
    if skip:
        logger.info('跳过统计：{}', dict(skip))
    return path, dict(skip)


def build_schedules(path: Dict[date, List[str]], prev_day: Dict[date, date],
                    cash_buffer: float,
                    weighting: str = 'equal') -> Dict[str, Dict[date, Tuple[str, float]]]:
    """把成分路径转成两腿信号表：前一日收盘卖、调仓日收盘买（引擎次日开盘撮合）。

    语义已定案（2026-11-30，不在运行期再分支）：

    - **调仓日买腿**：当日全部成分按 ``weight=(1-cash_buffer)/N`` 下
      ``target_weight`` 买单，把不足目标权重的部分补到目标；
    - **前一日卖腿**：同一批成分按同一 ``weight`` 下 ``target_weight`` 卖单，
      只把**超出**新目标权重的部分减到目标（缩量，不是全清）；新进成分当日
      无持仓，这笔卖单是空操作；
    - **被剔除成分**才在卖腿日给 ``target_weight=0`` 全清。

    卖腿比买腿早一个交易日，目的是让卖出现金在买入腿执行前入账；保留成分
    因此可能短暂低于目标权重，由次日买腿补回。需要「调仓日一次性换仓」
    的调用方应自行改信号，不在本函数加开关。
    """
    schedules: Dict[str, Dict[date, Tuple[str, float]]] = {}
    if weighting != 'equal':
        # 非等权尚未实现（spec 层已登记 not_executed 并在执行前拒绝），
        # 这里再挡一次，防止直接调用方产出与标注不符的权重。
        raise SpecError(f'weighting={weighting} 尚未实现（not_executed），只支持 equal')
    prev: Set[str] = set()
    for day in sorted(path):
        codes = path[day]
        if not codes:
            continue
        weight = (1.0 - cash_buffer) / len(codes)
        sell_day = prev_day.get(day)
        current = set(codes)
        for code in codes:
            sig = schedules.setdefault(code, {})
            if sell_day is not None:
                sig[sell_day] = ('sell', weight)
            sig[day] = ('buy', weight)
        for code in prev - current:
            if sell_day is not None:
                schedules.setdefault(code, {})[sell_day] = ('sell', 0.0)
        prev = current
    return schedules


# ---------------------------------------------------------------------------
# 引擎调用
# ---------------------------------------------------------------------------

def _assert_industry_rules_ready(risk_engine: Any, industry_map: Dict[str, str],
                                 codes: List[str]) -> None:
    """行业类风控已装配时，行业映射必须覆盖全部待撮合标的。

    规则在 ``order.industry`` 为空时会静默放行（视为无行业约束），这会让
    「装了行业风控但拿不到标签」变成空跑。这里改为显式报错，把接线缺口
    暴露在回测开始前，而不是产出看似正常的结果。
    """
    rules = list(getattr(risk_engine, 'rules', []) or [])
    needs = [getattr(rule, 'name', type(rule).__name__) for rule in rules
             if getattr(rule, 'requires_industry', False)]
    if not needs:
        return
    from src.core.market_rules import ExecutionRules

    # 场内基金（ETF / LOF / 分级）本身没有申万一级行业，行业集中度对它们
    # 无口径可评（``industry_pit_sw`` 只覆盖个股）。这类标的按「无行业约束」
    # 放行并记账；个股缺标签仍视为接线缺口，继续显式报错。
    funds = sorted(code for code in codes if ExecutionRules.is_fund(code))
    if funds:
        logger.info('行业类风控规则已装配，{} 只场内基金无申万行业，按无行业约束放行（{}{}）',
                    len(funds), funds[:5], '...' if len(funds) > 5 else '')
    missing = sorted(code for code in codes
                     if not ExecutionRules.is_fund(code)
                     and not industry_map.get(code))
    if missing:
        raise RuntimeError(
            f'行业类风控规则已装配（{needs}），但行业映射为空或未覆盖 {len(missing)} 只'
            f'（{missing[:10]}）；拒绝静默按空行业放行，请先补齐行业映射')


def resolve_industry_mapping(
    mode: IndustryMappingMode, codes: List[str], period_start: str,
    calendar: List[date], active_by_day: Dict[date, Set[str]],
) -> Tuple[Dict[str, str], Any, Dict[str, Any]]:
    """按模式装配行业映射：固定起始日快照或逐交易日 PIT。

    Returns:
        ``(init_map, provider, meta)``。``provider`` 仅逐日模式非空，签名为
        ``(trade_day, codes) -> {ts_code: industry}``；``meta`` 写入结果与日志，
        固定模式同样记录 ``as_of`` 与覆盖率，便于事后核对。
    """
    from src.core.market_rules import ExecutionRules

    if mode is IndustryMappingMode.FIXED_AT_START:
        mapping = compute.load_industry_map(codes, period_start)
        coverage = compute.industry_map_coverage(codes, mapping)
        return mapping, None, {
            'industry_mapping_mode': mode.value,
            'as_of': period_start,
            'coverage': coverage,
        }

    # 场内基金没有申万一级行业，与 ``_assert_industry_rules_ready`` 同口径跳过。
    lookup_codes = sorted(code for code in codes
                          if not ExecutionRules.is_fund(code))
    lookup = compute.IndustryPitLookup.load(lookup_codes)
    lookup_set = set(lookup_codes)
    active = {day: set(active_by_day.get(day, ())) & lookup_set
              for day in calendar}
    coverage = compute.industry_daily_coverage(lookup, calendar, active)
    meta = {
        'industry_mapping_mode': mode.value,
        'as_of': {'start': calendar[0].isoformat(),
                  'end': calendar[-1].isoformat()},
        'coverage': coverage,
    }
    if coverage['missing_days']:
        raise IndustryCoverageError(
            missing_days=coverage['missing_days'],
            first_missing_day=coverage['first_missing_day'],
            missing_code_days=coverage['missing_code_days'],
            sample=coverage['sample'],
        )
    init_map = lookup.at(calendar[0], lookup_codes)
    return init_map, lookup.at, meta


def run_engine(data: Dict[str, pl.DataFrame],
               schedules: Dict[str, Dict[date, Any]],
               spec: Dict[str, Any], dividends: Any, st_status: Any,
               industry_map: Dict[str, str] | None = None,
               constraints: str = 'full',
               risk_limits: PortfolioRiskLimits | None = None,
               industry_map_provider: Any = None,
               ) -> Tuple[Dict[str, Any], int, float]:
    """装配并运行组合引擎。

    ``risk_limits`` 为组合风险限额开关：``None`` 时读取
    ``config/portfolio_risk_limits.json``（默认关闭）；关闭时不追加任何规则，
    结果与接入前逐值一致。启用后单票/行业/总仓位/回撤/波动等约束在成交前
    逐笔审查，拒绝原因写入结果 ``rejected_orders``。``shadow=True`` 时组合
    限额类规则只记录到 ``shadow_rejected_orders``（不计入 ``rejected_orders``），
    订单照常成交；涨跌停/停牌/流动性等硬拦截不受影子影响。
    """
    used = {code: data[code] for code in schedules if code in data}
    strategies: Dict[str, BaseStrategy] = {
        code: MonthlyTargetWeightStrategy(sig)
        for code, sig in schedules.items() if code in used and sig}
    used = {code: df for code, df in used.items() if code in strategies}
    portfolio = spec['_resolved']['portfolio']
    limits = (load_portfolio_risk_limits()
              if risk_limits is None else risk_limits)
    limits.validate()
    from src.backtest.engine.dividend_tax import DividendTaxPolicy

    dividend_tax = DividendTaxPolicy.from_mapping(
        spec['_resolved'].get('dividend_tax'))
    engine = PortfolioBacktestEngine(used)
    engine.input_contract = BAR_CONTRACT
    engine.price_basis = 'auto'
    lot_size = portfolio['lot_size']
    if constraints == 'none':
        if limits.enabled:
            # 影子模式同样要求风控闸门在跑：constraints='none' 会把 risk_engine
            # 置空，影子规则不会被判定，等于静默空跑，因此这里不放开。
            raise ValueError(
                "constraints='none' 会关闭撮合拦截与风控闸门，不能同时启用组合风险"
                "限额（含 shadow 模式）；请改用 constraints='full' 或先关闭 risk_limits")
        # 执行阶梯 R0–R2：撮合约束尚未开启（相当于「理想成交」档）。
        # 这是对照实验专用口径，默认 'full' 与会话外调用行为完全不变。
        engine.execution_constraints = 'none'
        engine.limit_table = False
        engine.risk_engine = None
        engine.risk_gate_policy = 'off'
        lot_size = 1
    elif constraints == 'full':
        # 涨跌停/可成交性默认由撮合侧 LimitTableRules 取新表；风控闸门只保留
        # 停牌校验，避免 A 侧 PriceLimitTradable 再按旧口径否决新表放行的订单。
        # QUANT_LIMIT_INPUT=self 时恢复旧的 A 侧双规则。
        if limit_table_enabled():
            engine.limit_table = True
            base_rules: List[Rule] = [NoSuspendedTrade()]
        else:
            engine.limit_table = False
            base_rules = [PriceLimitTradable(), NoSuspendedTrade()]
        # 关闭组合风险限额时与接入前完全一致：只装配上面的基础规则。
        engine.risk_engine = limits.build_risk_engine(base_rules)
        engine.risk_gate_policy = 'adv_gate'
    else:
        raise ValueError(f"constraints 必须是 'full' / 'none'，实际 {constraints!r}")
    engine.set_strategies(strategies)
    engine.set_cost_model(SpecCostModel(spec['_resolved']['cost']))
    resolved_industry = dict(industry_map or {})
    # 逐日 PIT 模式的覆盖已由调用方按交易日校验过，不能再拿单一快照做
    # 「全标的都必须有标签」的静态断言（未上市标的首日无归属是合法的）。
    if industry_map_provider is None:
        _assert_industry_rules_ready(engine.risk_engine, resolved_industry, list(used))
    t0 = time.perf_counter()
    result = engine.run_backtest(
        initial_capital=portfolio['initial_capital'],
        lot_size=lot_size,
        industry_map=resolved_industry,
        industry_map_provider=industry_map_provider,
        st_status=st_status,
        dividends=dividends,
        dividend_tax=dividend_tax,
        pooled_cash=portfolio['pooled_cash'],
        cash_annual_rate=portfolio['cash_annual_rate'],
    )
    if limits.enabled:
        # 仅启用时落盘配置快照；关闭时不新增结果键，保证结果逐值不变。
        result.setdefault('portfolio_risk_limits', limits.describe())
    elapsed = time.perf_counter() - t0
    logger.info('回测完成：{} 只 / {:.1f}s', len(used), elapsed)
    return result, len(used), elapsed


# ---------------------------------------------------------------------------
# 指标
# ---------------------------------------------------------------------------

def to_date(value: Any) -> date | None:
    """委托统一真源 ``src.utils.dates.as_date``（额外覆盖 np.datetime64 / NaT / 非补零日期）。"""
    return as_date(value)


def performance_metrics(result: Dict[str, Any], spec: Dict[str, Any],
                        path_sizes: List[int]) -> Dict[str, Any]:
    """runner 口径指标——**对外报告与 run 记录的唯一口径**。

    区间裁剪到 ``period.start~end``，年化与最大回撤直接调用
    ``PerformanceAnalyzer`` 模块级唯一实现（365.25 日历天），单位小数；
    内核 ``result['performance']`` 是全样本内部诊断（百分数），不得对外引用。
    """
    from src.backtest.performance.performance_analyzer import (
        annualized_return,
        max_drawdown_curve,
    )

    period = spec['_resolved']['period']
    a = date.fromisoformat(period['start'])
    b = date.fromisoformat(period['end'])
    curve = [(d, float(e)) for d, e in
             ((to_date(r['date']), r['equity']) for r in result['equity_curve'])
             if d is not None and a <= d <= b]
    if len(curve) < 2:
        raise RuntimeError(f'净值曲线在 {a}~{b} 内不足两个点')
    start_day, start_eq = curve[0]
    end_day, end_eq = curve[-1]
    years = (end_day - start_day).days / 365.25
    annual = annualized_return(start_eq, end_eq, (end_day - start_day).days)

    max_dd, dd_day = max_drawdown_curve(curve)

    trades = [t for t in (result.get('trades') or [])
              if (d := to_date(t.get('date'))) is not None and a <= d <= b]
    buy = sum(t['price'] * t['shares'] for t in trades if t.get('signal') == 'buy')
    sell = sum(t['price'] * t['shares'] for t in trades if t.get('signal') == 'sell')
    cost = sum(float(t.get('cost') or 0.0) for t in trades)
    avg_eq = sum(eq for _, eq in curve) / len(curve)
    notional = buy + sell
    gross = end_eq - start_eq + cost
    commission_rate = spec['_resolved']['cost']['commission_rate']
    min_commission = spec['_resolved']['cost']['min_commission']
    commission_est = sum(max(t['price'] * t['shares'] * commission_rate, min_commission)
                         for t in trades)
    sizes = sorted(path_sizes)
    # 按规则分组的拦单分布：正式 run 事后可区分「被哪条约束拦下」，
    # 不再依赖临时脚本回捞 rejected_orders 明细。
    rejected = result.get('rejected_orders') or []
    by_rule: Dict[str, int] = {}
    for item in rejected:
        rule_name = str(item.get('rule') or 'unknown')
        by_rule[rule_name] = by_rule.get(rule_name, 0) + 1
    return {
        'start': start_day.isoformat(),
        'end': end_day.isoformat(),
        'years': round(years, 2),
        'final_equity': round(end_eq, 2),
        'annual': round(annual, 6),
        'max_drawdown': round(max_dd, 6),
        'max_dd_date': (dd_day or start_day).isoformat(),
        'trades': len(trades),
        'buy_notional': round(buy, 2),
        'sell_notional': round(sell, 2),
        'turnover_two_way': round(notional / avg_eq / years, 4) if years > 0 else 0.0,
        'turnover_one_way': round(buy / avg_eq / years, 4) if years > 0 else 0.0,
        'cost_total': round(cost, 2),
        'cost_bps': round(cost / notional * 1e4, 2) if notional else None,
        'cost_share_of_gross': round(cost / gross, 4) if gross > 0 else None,
        'commission_est': round(commission_est, 2),
        'commission_share_of_cost': round(commission_est / cost, 4) if cost else None,
        'gross_pnl': round(gross, 2),
        'avg_equity': round(avg_eq, 2),
        'rebalances': len(path_sizes),
        'members_median': sizes[len(sizes) // 2] if sizes else 0,
        'members_min': sizes[0] if sizes else 0,
        'members_max': sizes[-1] if sizes else 0,
        'expired_orders': len(result.get('expired_orders') or []),
        'rejected_orders': len(rejected),
        'rejected_by_rule': dict(sorted(by_rule.items())),
        'blocked_orders': len(result.get('blocked_orders') or []),
        'fill_confidence': result.get('fill_confidence'),
        'scaled_buy_orders': result.get('scaled_buy_orders', 0),
        'avg_buy_scale': result.get('avg_buy_scale'),
    }


# ---------------------------------------------------------------------------
# 编排
# ---------------------------------------------------------------------------

def execute(spec: Dict[str, Any], reporter: Any = None) -> Dict[str, Any]:
    """读规格 → 装数据 → 构造成分与信号 → 调引擎 → 指标与净值。"""
    t0 = time.perf_counter()
    resolved = spec['_resolved']
    ext = resolved['extensions']
    extensions.assert_executable(ext)
    period = resolved['period']
    data = compute.load_universe(period, resolved['universe'])
    data, violations = compute.drop_contract_violations(data)
    if not data:
        raise RuntimeError('行情为空：契约预筛后没有可用标的')

    calendar, month_ends, prev_day = compute.build_calendar(data)
    days = compute.rebalance_days(month_ends, resolved['rebalance']['frequency'],
                                  date.fromisoformat(resolved['rebalance']['first_date']),
                                  calendar=calendar)
    if not days:
        raise RuntimeError('调仓日为空：请检查 rebalance.first_date 与行情覆盖区间')
    mode = IndustryMappingMode(resolved['industry_mapping_mode'])
    if mode is IndustryMappingMode.DAILY_POINT_IN_TIME:
        # 逐日模式需要全部交易日 × 当日有行情标的的覆盖情况，一次算出后
        # 再取调仓日子集；固定模式仍只算调仓日，默认路径零额外开销。
        active_by_day = compute.quoted_sets(data, calendar)
        quoted = {day: active_by_day[day] for day in days}
    else:
        active_by_day = {}
        quoted = compute.quoted_sets(data, days)
    st_status = load_st_status(None, data, None, period['warmup_start'],
                                period['end'], None, None)
    allowed = None
    if resolved['universe']['mode'] == 'explicit':
        allowed = set(resolved['universe']['codes'])
    ctx = compute.Context(data=data, days=days, quoted=quoted,
                          st_status=st_status or {}, allowed=allowed)
    tradability = None
    trad_cfg = resolved.get('tradability') or {}
    if trad_cfg.get('enabled'):
        from src.risk.tradability import TradabilityConfig, TradabilityFilter

        tradability = TradabilityFilter(
            TradabilityConfig(**trad_cfg),
            store_root=compute.ROOT / 'data' / 'local_store')
    path, skipped = build_path(ctx, spec, tradability)
    if not path:
        raise RuntimeError(f'成分路径为空；跳过统计：{skipped}')

    schedules = build_schedules(path, prev_day,
                                resolved['portfolio']['cash_buffer'],
                                ext['weighting']['effective'])
    dividends = load_local_dividends(list(data), None, None)
    # 行业映射口径显式化（R-03）：固定起始日快照仍为默认；逐日 PIT 在任一
    # 交易日缺覆盖时抛 IndustryCoverageError，由入口返回 requires_data。
    industry_map, industry_map_provider, industry_meta = resolve_industry_mapping(
        mode, list(data), period['start'], calendar, active_by_day)
    logger.info('行业映射：mode={} as_of={} coverage={}',
                industry_meta['industry_mapping_mode'], industry_meta['as_of'],
                {key: industry_meta['coverage'].get(key)
                 for key in ('ratio', 'days', 'missing_days', 'first_missing_day')})
    if reporter is not None:
        from .progress import progress_scope
        with progress_scope(reporter):
            result, _used, engine_seconds = run_engine(
                data, schedules, spec, dividends, st_status, industry_map,
                industry_map_provider=industry_map_provider)
    else:
        result, _used, engine_seconds = run_engine(
            data, schedules, spec, dividends, st_status, industry_map,
            industry_map_provider=industry_map_provider)

    curve = [(d.isoformat(), float(e)) for d, e in
             ((to_date(r['date']), r['equity']) for r in result['equity_curve'])
             if d is not None]
    metrics = performance_metrics(result, spec, [len(v) for v in path.values()])
    timing = {
        'engine_seconds': round(engine_seconds, 1),
        'elapsed_seconds': round(time.perf_counter() - t0, 1),
    }
    return {
        'metrics': metrics,
        'timing': timing,
        'nav': curve,
        # 逐笔成交：供「引擎可复现」哈希与手算对账直接消费，不额外落盘
        'trades': result.get('trades') or [],
        # 记录层：成交日收盘持仓快照，供 records 落 positions.parquet
        'position_snapshots': result.get('position_snapshots') or [],
        'skipped': skipped,
        'contract_violations': violations,
        'factor': resolved['factor'],
        'exclusions': resolved['exclusions'],
        'industry_mapping': industry_meta,
        'extensions': ext,
    }
