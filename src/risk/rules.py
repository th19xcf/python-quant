#!/usr/bin/env python3

"""
风控规则与引擎模块

关键设计：
    1. Order 是"候选下单请求"（不是已执行的订单），Rule 要审查的就是它
    2. Portfolio 是轻量 wrapper，包装引擎已有的 self.positions / 现金 / 行业映射，
       不重造组合管理
    3. Rule.check() 只返回 (bool, str)，不做任何下单/调仓副作用
    4. RiskEngine.gate() 输入 Order 列表，输出 (approved, rejected)；
       rejected 里每条带 reason，回测引擎把 rejected 记进日志
    5. 回测引擎和实盘用同一个 RiskEngine，保证闸门一致
"""

from __future__ import annotations

import math
import numbers
from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass, field
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from typing import AbstractSet, Any, Dict, List, Mapping, Tuple

from src.core.market_rules import ExecutionRules as MarketRules

#: A 股一手 = 100 股。K 线数据契约中成交量列（vol）以“手”为单位，
#: 风控 Order.qty 以“股”为单位；两者比较前必须统一为手。
SHARES_PER_LOT = 100

#: 风控默认阈值唯一真源。
#:
#: 规则类的构造默认值、``default_risk_engine()`` 的装配取值、回测/推荐里
#: 读 ``limits[...]`` 的地方全部引用本表，禁止再写第二份字面量：
#: 改一处必须全链路同步，否则同一份持仓在「回测入口」与「推荐入口」会得到
#: 两个不同的判定结论。``src/risk/__init__.py`` 仅做重导出以保持既有导入路径。
DEFAULT_RISK_LIMITS: Dict[str, float] = {
    'max_position_weight': 0.10,
    'max_industry_weight': 0.30,
    'max_industry_hhi': 0.25,
    'max_drawdown': 0.15,
    'drawdown_window': 252,
    # 当前为 0.0：代表默认不启用「现金储备下限」这条约束——只要买入后剩余
    # 现金不为负就不会触发 MinCashReserve 规则（见下方 check()）。这不是
    # 占位遗漏，而是显式的"默认关闭"语义；如业务需要非零下限，请在此处
    # 改为实际阈值，而不是在调用方覆盖。
    'min_cash_reserve': 0.0,
    'max_order_volume_ratio': 0.10,
    'max_adv_participation': 0.10,
    'adv_window': 20,
}

# ---------------------------------------------------------------------------
# Order —— 待审查的候选下单请求
# ---------------------------------------------------------------------------

@dataclass
class Order:
    """
    风控层审查的候选下单请求（不是已执行的订单）。

    ts_code:   '000001.SZ'
    side:      'buy' | 'sell'
    qty:       股数（整数，A股按 100 股整手）
    price:     计划成交价（开盘价 / 当前价）
    sector:    板块标签（主板 / 创业板 / 科创板 / 北交所 / ST）。显式传入时
               作为覆盖值；留空则由 ``board`` + ``is_st`` 派生（再退化为按
               ``ts_code`` 派生），派生规则与 ``market_rules.resolve_limit_pct``
               同源。
    board:     交易所板块标签（沪市主板 / 深市主板 / 创业板 / 科创板 / 北交所），
               新表 ``meta/limit/daily.board`` 同口径；用于派生 sector。
    is_st:     ST 三态（True / False / None 未知），用于派生 sector。
    industry:  行业标签（申万一级行业，如"银行"）
    trade_date: 交易日期（回测时的 Bar 日期）
    prev_close: 前收盘价（涨跌停规则用；由调用方按原始价口径注入）
    bar_volume: 当日 Bar 成交量，单位“手”（1 手 = 100 股，与 vol 列口径一致）
    adv_volume: 20 日均成交量，单位“手”；容量规则 ``MaxAdvParticipation`` 用
    """
    ts_code: str
    side: str           # 'buy' | 'sell'
    qty: int
    price: float
    sector: str = ''
    board: str = ''
    is_st: bool | None = None
    industry: str = ''
    trade_date: date | None = None
    prev_close: float | None = None
    bar_volume: float | None = None
    adv_volume: float | None = None

    def __post_init__(self) -> None:
        """输入域校验：非法订单直接拒绝构造，避免绕过权重类规则。"""
        if not isinstance(self.ts_code, str) or not self.ts_code.strip():
            raise ValueError(f'Order.ts_code 必须为非空字符串，实际为 {self.ts_code!r}')
        if self.side not in ('buy', 'sell'):
            raise ValueError(f"Order.side 必须为 'buy' 或 'sell'，实际为 {self.side!r}")
        if (not isinstance(self.qty, numbers.Integral)
                or isinstance(self.qty, bool) or self.qty <= 0):
            raise ValueError(f'Order.qty 必须为正整数，实际为 {self.qty!r}')
        if not isinstance(self.price, numbers.Real) or isinstance(self.price, bool):
            raise TypeError(f'Order.price 必须为实数，实际为 {self.price!r}')
        price = float(self.price)
        if not math.isfinite(price) or price <= 0:
            raise ValueError(f'Order.price 必须为有限正数，实际为 {self.price!r}')

        self.qty = int(self.qty)
        self.price = price

        if self.prev_close is not None:
            if (not isinstance(self.prev_close, numbers.Real)
                    or isinstance(self.prev_close, bool)):
                raise TypeError(f'Order.prev_close 必须为实数，实际为 {self.prev_close!r}')
            prev_close = float(self.prev_close)
            if not math.isfinite(prev_close) or prev_close <= 0:
                raise ValueError(f'Order.prev_close 必须为有限正数，实际为 {self.prev_close!r}')
            self.prev_close = prev_close

        if self.bar_volume is not None:
            if (not isinstance(self.bar_volume, numbers.Real)
                    or isinstance(self.bar_volume, bool)):
                raise TypeError(f'Order.bar_volume 必须为实数，实际为 {self.bar_volume!r}')
            bar_volume = float(self.bar_volume)
            if not math.isfinite(bar_volume) or bar_volume < 0:
                raise ValueError(f'Order.bar_volume 必须为有限非负数，实际为 {self.bar_volume!r}')
            self.bar_volume = bar_volume

        if self.adv_volume is not None:
            if (not isinstance(self.adv_volume, numbers.Real)
                    or isinstance(self.adv_volume, bool)):
                raise TypeError(f'Order.adv_volume 必须为实数，实际为 {self.adv_volume!r}')
            adv_volume = float(self.adv_volume)
            if not math.isfinite(adv_volume) or adv_volume < 0:
                raise ValueError(f'Order.adv_volume 必须为有限非负数，实际为 {self.adv_volume!r}')
            self.adv_volume = adv_volume

    @property
    def notional(self) -> float:
        return self.qty * self.price


# ---------------------------------------------------------------------------
# 权益曲线数据错误
# ---------------------------------------------------------------------------

class EquityCurveInvalid(ValueError):
    """权益曲线出现不可解析的数值（缺失 / 非实数 / 非有限 / 非正）。

    与「合法无值」的唯一判据：曲线为空、``window<=0``、样本不足预热这三种情况
    返回 ``None``；只要某一根 bar 的 ``equity`` 字段存在却无法解析成有限正数，
    就抛本异常。否则回撤会被当成 0、波动率会被当成未知而静默放行，净值数字随之
    失真。调用方必须分别处理：``None`` → 缺输入（fail-closed 拒买），
    本异常 → 数据错误（须先修权益曲线）。
    """


# ---------------------------------------------------------------------------
# DrawdownTracker —— 增量回撤跟踪
# ---------------------------------------------------------------------------

class DrawdownTracker:
    """增量回撤跟踪器：按窗口维护单调递减队列，``current_drawdown`` 摊销 O(1)。

    回测主循环每日追加一次权益曲线，但风控每审一笔订单都会读取回撤。
    原 ``Portfolio.current_drawdown`` 每次都把整条曲线转字符串排序并逐项
    转 float，单票 5000 bar 下退化为 O(T²)（实测双规则回测 1545ms）。
    本类只增量消费新增 bar，并把"窗口内峰值"维护成单调队列：插入、删除
    窗口外元素均为摊销 O(1)，同一交易日内多次审查零成本。
    """

    def __init__(self) -> None:
        self._values: List[float] = []
        self._maxima: Dict[int, deque] = {}

    def sync(self, equity_curve: List[Dict[str, Any]]) -> None:
        """把 equity_curve 的新增尾部增量并入跟踪器（O(新增 bar)）。

        权益值不可解析时抛 :class:`EquityCurveInvalid`，不在同步阶段静默留空。
        """
        start = len(self._values)
        total = len(equity_curve)
        if total <= start:
            return
        for index in range(start, total):
            entry = equity_curve[index]
            raw = entry.get('equity') if isinstance(entry, dict) else None
            value = self._to_value(raw)
            self._values.append(value)
            for window in self._maxima:
                self._push(window, index, value)

    @staticmethod
    def _to_value(raw: Any) -> float:
        """把权益值归一为有限正浮点数；不可解析一律抛 ``EquityCurveInvalid``。

        缺字段 / ``None`` / 非实数 / 非有限 / 非正都属于数据错误，不返回 ``None``：
        返回 ``None`` 会把「这一根 bar 没法算」和「还没有值」混为一谈，最终把回撤
        静默算成缺失或 0。
        """
        if raw is None or isinstance(raw, bool):
            raise EquityCurveInvalid(f'权益值不可解析（缺失/布尔）: {raw!r}')
        try:
            value = float(raw)
        except (TypeError, ValueError) as exc:
            raise EquityCurveInvalid(f'权益值不可解析: {raw!r}') from exc
        if not math.isfinite(value) or value <= 0:
            raise EquityCurveInvalid(f'权益值非有限正数: {raw!r}')
        return value

    def _push(self, window: int, index: int, value: float) -> None:
        maxima = self._maxima[window]
        while maxima and maxima[-1][1] <= value:
            maxima.pop()
        maxima.append((index, value))
        # 窗口为 [index - window + 1, index]：更早的元素移出
        while maxima and maxima[0][0] <= index - window:
            maxima.popleft()

    def _register(self, window: int) -> None:
        """首次查询某窗口时，用已有权益构建窗口内单调队列。"""
        self._maxima[window] = deque()
        for index in range(max(0, len(self._values) - window), len(self._values)):
            self._push(window, index, self._values[index])

    def current_drawdown(self, window: int) -> float | None:
        """当前回撤 = (当前权益 - 窗口内峰值) / 窗口内峰值。

        返回 ``None`` 仅表示合法无值（``window<=0`` 或尚未同步任何权益）；
        权益值不可解析在 ``sync`` 阶段即抛 :class:`EquityCurveInvalid`。
        统一为负值表达（与 ``portfolio_risk_state.drawdown_from_peak`` 同号），
        避免同一组合在两个入口给出正负相反的回撤。
        """
        if window <= 0 or not self._values:
            return None
        if window not in self._maxima:
            self._register(window)
        current = self._values[-1]
        peak = self._maxima[window][0][1]
        if peak <= 0:
            return None
        return (current - peak) / peak


# ---------------------------------------------------------------------------
# Portfolio —— 轻量组合状态快照
# ---------------------------------------------------------------------------

@dataclass
class Portfolio:
    """
    轻量组合状态，风控规则用它算权重/集中度/回撤。
    由回测引擎 / 实盘引擎在 gate() 调用前构造。

    positions:    {ts_code: qty}
    last_prices:  {ts_code: last_close}   — 用于盯市估值
    cash:         可用现金
    industry_map: {ts_code: industry}     — 行业映射，算行业集中度时用
    equity_curve: [{date, equity}, ...]    — 算回撤用，取尾部 window
    suspended:    当日停牌标的集合       — 由实盘网关/数据源注入，默认空集
    drawdown_tracker: 增量回撤跟踪器     — 由回测账本注入；缺省时回退到曲线切片

    总资产一律由 positions + last_prices + cash 现场计算，不接受外部注入，
    避免过期快照把风控分母带偏。
    """
    # A10：回测账本注入的是实时只读视图（MappingProxyType / frozenset），
    # 类型按「只读」契约声明；外部直接构造 Portfolio 时 dict/set 同样合法。
    positions: Mapping[str, int] = field(default_factory=dict)
    last_prices: Mapping[str, float] = field(default_factory=dict)
    cash: float = 0.0
    industry_map: Mapping[str, str] = field(default_factory=dict)
    equity_curve: List[Dict[str, Any]] = field(default_factory=list)
    suspended: AbstractSet[str] = field(default_factory=set)
    drawdown_tracker: Any = None

    # ------------------------------------------------------------------
    # 便捷方法
    # ------------------------------------------------------------------

    def value_of(self, ts_code: str) -> float:
        """某持仓的盯市价值"""
        qty = self.positions.get(ts_code, 0)
        px = self.last_prices.get(ts_code, 0.0)
        return qty * px

    def current_total_value(self) -> float:
        """总资产 = 现金 + 全部持仓盯市价值（唯一口径，不接受外部注入）"""
        pos_value = sum(self.value_of(c) for c in self.positions)
        return self.cash + pos_value

    def industry_value(self, industry: str) -> float:
        """某行业的持仓盯市价值。

        遍历 positions 而非 industry_map：认不出的持仓价值不会被静默跳过，
        而是由 unmapped_value() 单独暴露，供规则 fail-closed。
        """
        industry_value = 0.0
        for code, qty in self.positions.items():
            if qty <= 0:
                continue
            if self.industry_map.get(code, '') == industry:
                industry_value += self.value_of(code)
        return industry_value

    def industry_weight(self, industry: str) -> float:
        """某行业的权重 = 该行业持仓市值 / 总资产（分母为全组合总资产）"""
        tv = self.current_total_value()
        if tv <= 0:
            return 0.0
        return self.industry_value(industry) / tv

    def unmapped_value(self) -> float:
        """未映射行业（industry_map 缺失或空标签）的持仓市值。"""
        unmapped = 0.0
        for code, qty in self.positions.items():
            if qty <= 0:
                continue
            if not self.industry_map.get(code, ''):
                unmapped += self.value_of(code)
        return unmapped

    @staticmethod
    def _date_sort_key(entry: Dict[str, Any]) -> str:
        """equity_curve 排序键；date 缺失时统一为空串，保持原有相对顺序。"""
        value = entry.get('date')
        return '' if value is None else str(value)

    def current_drawdown(self, window: int = 252) -> float | None:
        """
        当前回撤 = (当前权益 - window 内峰值) / window 内峰值，负值表达。

        equity_curve 乱序时先按日期排序再截尾，避免把早期峰值误当近期峰值。
        返回 ``None`` 仅表示合法无值（曲线为空、window 非法）；权益缺失/非
        有限/非正属数据错误，抛 :class:`EquityCurveInvalid`，不返回 ``None``
        让调用方误当「暂无值」放行。

        传入 drawdown_tracker（回测账本注入）时走增量 O(1) 路径；未注入时
        保留原曲线切片实现，供单元测试与外部直接构造 Portfolio 的调用方使用。
        """
        if self.drawdown_tracker is not None:
            return self.drawdown_tracker.current_drawdown(window)

        if window <= 0 or not self.equity_curve:
            return None

        curve = self.equity_curve
        keys = [self._date_sort_key(e) for e in curve]
        if any(keys[i] > keys[i + 1] for i in range(len(keys) - 1)):
            curve = [entry for _, entry in sorted(
                zip(keys, curve, strict=True), key=lambda pair: pair[0])]
        tail = curve[-window:]

        equities: List[float] = []
        for entry in tail:
            equity = entry.get('equity')
            if equity is None or isinstance(equity, bool):
                raise EquityCurveInvalid(f'权益值不可解析（缺失/布尔）: {equity!r}')
            try:
                equity = float(equity)
            except (TypeError, ValueError) as exc:
                raise EquityCurveInvalid(f'权益值不可解析: {equity!r}') from exc
            if not math.isfinite(equity) or equity <= 0:
                raise EquityCurveInvalid(f'权益值非有限正数: {equity!r}')
            equities.append(equity)

        peak = max(equities)
        current = equities[-1]
        return (current - peak) / peak


# ---------------------------------------------------------------------------
# Rule —— 风控规则基类
# ---------------------------------------------------------------------------

@dataclass
class RuleResult:
    """单条规则的审查结果"""
    passed: bool
    reason: str = ''


class Rule(ABC):
    """风控规则基类。子类实现 check(order, portfolio) -> RuleResult"""

    name: str = 'generic_rule'
    #: 是否依赖 ``order.industry`` 标签；装配层据此校验行业映射是否接线，
    #: 避免「装了行业规则但 industry_map 为空」时静默按空行业放行。
    requires_industry: bool = False
    #: 是否允许在影子模式下「只记账不拦截」。只有主观组合限额类规则为 True；
    #: 涨跌停/停牌/流动性等不可成交类规则必须保持 False，否则影子放行会生成
    #: 虚假成交或与撮合侧容量缩放重复放松。
    shadowable: bool = False

    @abstractmethod
    def check(self, order: Order, portfolio: Portfolio) -> RuleResult: ...


# ---------------------------------------------------------------------------
# Concrete Rules
# ---------------------------------------------------------------------------

class MaxPositionWeight(Rule):
    """单票权重上限（默认见 ``DEFAULT_RISK_LIMITS['max_position_weight']``）。buy 时审查；sell 永远放行。"""

    name = 'max_position_weight'
    shadowable = True

    def __init__(self, limit: float | None = None):
        self.limit = (DEFAULT_RISK_LIMITS['max_position_weight']
                      if limit is None else limit)

    def check(self, order: Order, portfolio: Portfolio) -> RuleResult:
        if order.side != 'buy':
            return RuleResult(True)

        tv = portfolio.current_total_value()
        if tv <= 0:
            return RuleResult(False, '组合总资产为 0，无法买入')

        # 买入后的新权重 = (当前持仓市值 + 本次买入金额) / 总资产
        cur_value = portfolio.value_of(order.ts_code)
        new_weight = (cur_value + order.notional) / tv

        if new_weight > self.limit:
            return RuleResult(
                False,
                f"单票 {order.ts_code} 买入后权重 {new_weight:.2%} > 上限 {self.limit:.2%}"
            )
        return RuleResult(True)


class MaxGrossExposure(Rule):
    """组合总仓位上限：buy 后持仓市值 / 总资产不得超过 limit。

    ``limit`` 默认 1.0（不加杠杆，与 ``MinCashReserve(0)`` 互补）；回测接入
    组合风险限额时可按配置收紧。sell 永远放行，便于主动降仓。
    """

    name = 'max_gross_exposure'
    shadowable = True

    def __init__(self, limit: float | None = None):
        self.limit = 1.0 if limit is None else limit

    def check(self, order: Order, portfolio: Portfolio) -> RuleResult:
        if order.side != 'buy':
            return RuleResult(True)

        tv = portfolio.current_total_value()
        if tv <= 0:
            return RuleResult(False, '组合总资产为 0，无法买入')

        invested = sum(portfolio.value_of(code)
                       for code, qty in portfolio.positions.items() if qty > 0)
        exposure = (invested + order.notional) / tv
        if exposure > self.limit:
            return RuleResult(
                False,
                f"买入 {order.ts_code} 后总仓位 {exposure:.2%} > 上限 {self.limit:.2%}"
            )
        return RuleResult(True)


class MaxIndustryWeight(Rule):
    """行业集中度上限（默认见 ``DEFAULT_RISK_LIMITS['max_industry_weight']``）。buy 时审查。"""

    name = 'max_industry_weight'
    shadowable = True
    requires_industry = True

    def __init__(self, limit: float | None = None):
        self.limit = (DEFAULT_RISK_LIMITS['max_industry_weight']
                      if limit is None else limit)

    def check(self, order: Order, portfolio: Portfolio) -> RuleResult:
        if order.side != 'buy':
            return RuleResult(True)
        if not order.industry:
            return RuleResult(
                False,
                f"单票 {order.ts_code} 缺少行业标签，无法评估行业集中度，拒绝开新仓"
            )

        tv = portfolio.current_total_value()
        if tv <= 0:
            return RuleResult(False, '组合总资产为 0，无法买入')

        # 未映射行业的持仓无法归入任何行业分子，若存在则集中度必然被低估
        unmapped = portfolio.unmapped_value()
        if unmapped > 0:
            return RuleResult(
                False,
                f"组合存在未映射行业的持仓（市值 {unmapped:.2f}），行业集中度无法评估，拒绝开新仓"
            )

        cur_ind_value = portfolio.industry_value(order.industry)
        new_weight = (cur_ind_value + order.notional) / tv

        if new_weight > self.limit:
            return RuleResult(
                False,
                f"行业 {order.industry} 买入后集中度 {new_weight:.2%} > 上限 {self.limit:.2%}"
            )
        return RuleResult(True)


class MaxDrawdownCircuit(Rule):
    """
    组合回撤熔断：当前回撤（负值）低于 -limit 时停止开新仓（buy 一律拒，sell 放行）。
    sell 放行是为了允许在熔断时主动减仓。
    默认值见 ``DEFAULT_RISK_LIMITS['max_drawdown']`` / ``['drawdown_window']``。
    """

    name = 'max_drawdown_circuit'
    shadowable = True

    def __init__(self, limit: float | None = None, window: int | None = None):
        self.limit = (DEFAULT_RISK_LIMITS['max_drawdown']
                      if limit is None else limit)
        self.window = (int(DEFAULT_RISK_LIMITS['drawdown_window'])
                       if window is None else window)

    def check(self, order: Order, portfolio: Portfolio) -> RuleResult:
        if order.side != 'buy':
            return RuleResult(True)

        try:
            dd = portfolio.current_drawdown(self.window)
        except EquityCurveInvalid as exc:
            return RuleResult(False, f'权益曲线数据错误（非「暂无值」），禁止开新仓: {exc}')
        if dd is None:
            return RuleResult(
                False,
                '权益曲线缺失（空表或样本不足），无法评估回撤，停止开新仓'
            )
        if dd < -self.limit:
            return RuleResult(
                False,
                f"组合回撤 {dd:.2%} 超过熔断上限 −{self.limit:.2%}，停止开新仓"
            )
        return RuleResult(True)


class MaxPortfolioVolatility(Rule):
    """组合年化已实现波动率上限：超过 limit 时停止开新仓，sell 放行。

    波动率按权益曲线最近 ``window`` 个交易日的对数收益样本标准差年化
    （×√252），与 ``portfolio_risk_state.realized_volatility`` 同口径。
    ``window + 1`` 个权益点之前视为预热期，不构成否决（与组合风险状态
    「样本不足本环节不调整」一致）；曲线为空或未配置本规则时不生效。
    """

    name = 'max_portfolio_volatility'
    shadowable = True

    def __init__(self, limit: float, window: int = 20):
        if limit <= 0:
            raise ValueError(f'波动率上限必须为正数，实际 {limit!r}')
        if isinstance(window, bool) or not isinstance(window, int) or window < 2:
            raise ValueError(f'波动率窗口必须是 ≥2 的整数，实际 {window!r}')
        self.limit = float(limit)
        self.window = int(window)

    @staticmethod
    def _annualized_vol(equity_curve: List[Dict[str, Any]],
                        window: int) -> float | None:
        """返回 ``None`` 仅表示样本不足（预热期）；权益值不可解析抛异常。"""
        curve = equity_curve
        keys = [str(entry.get('date') if isinstance(entry, dict) else '')
                for entry in curve]
        if any(keys[i] > keys[i + 1] for i in range(len(keys) - 1)):
            curve = [entry for _, entry in sorted(zip(keys, curve, strict=True),
                                                  key=lambda pair: pair[0])]
        values: List[float] = []
        for entry in curve[-(window + 1):]:
            raw = entry.get('equity') if isinstance(entry, dict) else None
            if raw is None or isinstance(raw, bool):
                raise EquityCurveInvalid(f'权益值不可解析（缺失/布尔）: {raw!r}')
            try:
                value = float(raw)
            except (TypeError, ValueError) as exc:
                raise EquityCurveInvalid(f'权益值不可解析: {raw!r}') from exc
            if not math.isfinite(value) or value <= 0:
                raise EquityCurveInvalid(f'权益值非有限正数: {raw!r}')
            values.append(value)
        if len(values) < window + 1:
            return None
        returns = [math.log(values[i] / values[i - 1])
                   for i in range(1, len(values))]
        if len(returns) < 2:
            return None
        mean = sum(returns) / len(returns)
        variance = sum((item - mean) ** 2 for item in returns) / (len(returns) - 1)
        return math.sqrt(variance) * math.sqrt(252)

    def check(self, order: Order, portfolio: Portfolio) -> RuleResult:
        if order.side != 'buy':
            return RuleResult(True)

        try:
            vol = self._annualized_vol(portfolio.equity_curve, self.window)
        except EquityCurveInvalid as exc:
            return RuleResult(
                False, f'权益曲线数据错误（非「暂无值」），无法评估波动率，停止开新仓: {exc}')
        if vol is None:
            # 预热期样本不足：本环节不调整，避免把「刚开始回测」当成零波动放行
            # 之外的错误信号（与 portfolio_risk_state 的缺输入处置同向）。
            return RuleResult(True)
        if vol > self.limit:
            return RuleResult(
                False,
                f"组合年化波动率 {vol:.2%} > 上限 {self.limit:.2%}，停止开新仓"
            )
        return RuleResult(True)


class MinCashReserve(Rule):
    """
    现金约束：buy 后剩余现金不得低于 reserve（默认见
    ``DEFAULT_RISK_LIMITS['min_cash_reserve']``，即不允许透支/杠杆）。
    注意：该默认值当前为 0.0，即默认不启用此下限（只要剩余现金不为负就
    不会触发）。若需要非零下限，请在 DEFAULT_RISK_LIMITS 中显式设置。
    sell 永远放行。
    """

    name = 'min_cash_reserve'
    shadowable = True

    def __init__(self, reserve: float | None = None):
        self.reserve = (DEFAULT_RISK_LIMITS['min_cash_reserve']
                        if reserve is None else reserve)

    def check(self, order: Order, portfolio: Portfolio) -> RuleResult:
        if order.side != 'buy':
            return RuleResult(True)

        remaining = portfolio.cash - order.notional
        if remaining < self.reserve:
            return RuleResult(
                False,
                f"买入 {order.ts_code} 金额 {order.notional:.2f} 后剩余现金 "
                f"{remaining:.2f} 低于最低保留 {self.reserve:.2f}，拒绝买入"
            )
        return RuleResult(True)


class MaxIndustryHHI(Rule):
    """
    行业集中度 HHI（赫芬达尔指数）上限：buy 后 Σ(行业权重²) 不得超过 limit
    （默认见 ``DEFAULT_RISK_LIMITS['max_industry_hhi']``）。sell 永远放行。

    与 MaxIndustryWeight 互补：前者管单一行业上限，本规则管整体离散度。
    现金不计入行业分子（行业权重分母与 MaxIndustryWeight 一致，为总资产）。
    缺行业标签 / 存在未映射持仓时 fail-closed 拒绝，口径与 MaxIndustryWeight 相同。
    """

    name = 'max_industry_hhi'
    shadowable = True
    requires_industry = True

    def __init__(self, limit: float | None = None):
        self.limit = (DEFAULT_RISK_LIMITS['max_industry_hhi']
                      if limit is None else limit)

    def check(self, order: Order, portfolio: Portfolio) -> RuleResult:
        if order.side != 'buy':
            return RuleResult(True)
        if not order.industry:
            return RuleResult(
                False,
                f"单票 {order.ts_code} 缺少行业标签，无法评估行业集中度，拒绝开新仓"
            )

        tv = portfolio.current_total_value()
        if tv <= 0:
            return RuleResult(False, '组合总资产为 0，无法买入')

        unmapped = portfolio.unmapped_value()
        if unmapped > 0:
            return RuleResult(
                False,
                f"组合存在未映射行业的持仓（市值 {unmapped:.2f}），行业集中度无法评估，拒绝开新仓"
            )

        industries = {
            portfolio.industry_map.get(code, '')
            for code, qty in portfolio.positions.items() if qty > 0
        }
        industries.discard('')
        industries.add(order.industry)

        hhi = 0.0
        for ind in industries:
            value = portfolio.industry_value(ind)
            if ind == order.industry:
                value += order.notional
            hhi += (value / tv) ** 2

        if hhi > self.limit:
            return RuleResult(
                False,
                f"买入后行业 HHI {hhi:.4f} > 上限 {self.limit:.4f}，拒绝买入"
            )
        return RuleResult(True)


class PriceLimitTradable(Rule):
    """
    涨跌停不可成交：buy 委托价触及涨停价、sell 委托价触及跌停价时拒绝。

    涨跌幅优先取 ``order.sector``（显式覆盖，含 ST 差异化档位）；sector 留空时
    由 ``order.board`` + ``order.is_st`` 派生，board 缺失再按 ``order.ts_code``
    派生。派生规则与 :mod:`src.core.market_rules` 的 ``resolve_limit_pct`` 同源：
        主板 10% / 创业板 20% / 科创板 20% / 北交所 30% / ST 5%
        （仅常规幅度 10% 的板块收窄，20%/30% 板块 ST 不收窄）
    涨跌停价按交易所规则四舍五入至 0.01（Decimal half-up，不用银行家舍入）。

    order.prev_close 缺失、显式 sector 无法匹配档位时 fail-closed 拒绝。
    注意：prev_close 必须是原始价口径（交易所规则定义在原始价上），
    hfq 复权价在除权日因子跳变会使比值失真。
    """

    name = 'price_limit_tradable'

    DEFAULT_LIMITS: Dict[str, float] = {
        MarketRules.SECTOR_MAIN: MarketRules.DEFAULT_LIMIT_PCT,
        MarketRules.SECTOR_CHINEXT: MarketRules.CHINEXT_LIMIT_PCT,
        MarketRules.SECTOR_STAR: MarketRules.STAR_LIMIT_PCT,
        MarketRules.SECTOR_BSE: MarketRules.BSE_LIMIT_PCT,
        MarketRules.SECTOR_ST: MarketRules.ST_LIMIT_PCT,
    }

    def __init__(self, limits: Dict[str, float] | None = None):
        self.limits = dict(limits or self.DEFAULT_LIMITS)

    @staticmethod
    def _round_to_tick(price: Decimal) -> float:
        """涨跌停价四舍五入至最小变动价位 0.01（交易所口径）。"""
        return float(price.quantize(Decimal('0.01'), rounding=ROUND_HALF_UP))

    @classmethod
    def _limits_for(cls, prev_close: float, pct: float) -> tuple[float, float]:
        """按幅度算涨跌停价，返回 ``(涨停价, 跌停价)``。"""
        prev = Decimal(str(prev_close))
        ratio = Decimal(str(pct))
        return (cls._round_to_tick(prev * (1 + ratio)),
                cls._round_to_tick(prev * (1 - ratio)))

    def price_limits(self, prev_close: float, sector: str) -> tuple[float, float] | None:
        """对外暴露本轮实际使用的涨跌停价，供测试锚定具体数值。

        ``sector`` 不在档位表中时返回 ``None``（与 :meth:`check` 的
        fail-closed 判定一致），避免调用方误把「无档位」当成 0 幅度。
        """
        pct = self.limits.get(sector)
        if pct is None:
            return None
        return self._limits_for(prev_close, pct)

    def resolve_tier(self, order: Order) -> tuple[float | None, str]:
        """解析该订单适用的涨跌停幅度与展示用板块标签。

        显式 ``order.sector`` 走档位表（覆盖派生结果）；留空时按
        ``board + is_st`` 派生，board 无法识别时回退 ``ts_code``。返回
        ``(None, label)`` 表示显式 sector 不在档位表中，调用方 fail-closed。
        """
        if order.sector:
            return self.limits.get(order.sector), order.sector

        pct = MarketRules.resolve_limit_pct_by_board(
            order.board, is_st=order.is_st, trade_date=order.trade_date)
        if pct is not None:
            label = (MarketRules.resolve_sector_by_board(
                order.board, is_st=order.is_st, trade_date=order.trade_date)
                or order.board)
            return pct, label

        pct = MarketRules.resolve_limit_pct(
            order.ts_code, is_st=order.is_st, trade_date=order.trade_date)
        label = MarketRules.resolve_sector(
            order.ts_code, is_st=order.is_st, trade_date=order.trade_date)
        return pct, label

    def check(self, order: Order, portfolio: Portfolio) -> RuleResult:
        if order.prev_close is None:
            return RuleResult(
                False,
                f"单票 {order.ts_code} 缺少前收盘价，无法评估涨跌停，拒绝"
            )
        limit, label = self.resolve_tier(order)
        if limit is None:
            return RuleResult(
                False,
                f"单票 {order.ts_code} 板块标签 {order.sector!r} 无法确定涨跌幅限制，拒绝"
            )

        limit_up, limit_down = self._limits_for(order.prev_close, limit)

        if order.side == 'buy' and order.price >= limit_up:
            return RuleResult(
                False,
                f"买入价 {order.price:.2f} 触及涨停价 {limit_up:.2f}"
                f"（{label} ±{limit:.0%}），无法成交"
            )
        if order.side == 'sell' and order.price <= limit_down:
            return RuleResult(
                False,
                f"卖出价 {order.price:.2f} 触及跌停价 {limit_down:.2f}"
                f"（{label} ±{limit:.0%}），无法成交"
            )
        return RuleResult(True)


class NoSuspendedTrade(Rule):
    """停牌不可交易：标的在 portfolio.suspended 集合中时，buy/sell 均拒绝。"""

    name = 'no_suspended_trade'

    def check(self, order: Order, portfolio: Portfolio) -> RuleResult:
        if order.ts_code in portfolio.suspended:
            return RuleResult(
                False,
                f"单票 {order.ts_code} 当日停牌，不可交易"
            )
        return RuleResult(True)


class MaxOrderVolumeRatio(Rule):
    """
    单笔委托量占当日成交量比上限（默认 10%），buy/sell 双向审查。

    防两类失真：回测里一笔吃掉全天成交量的幻觉成交；实盘里的冲击成本。
    order.bar_volume 缺失或为 0（无流动性）时 fail-closed 拒绝。

    单位：``order.qty`` 为股，``order.bar_volume`` 为手（1 手 = 100 股）。
    比较前先把 qty 折算成手，避免“股 vs 手”混比把占比放大 100 倍。
    """

    name = 'max_order_volume_ratio'

    def __init__(self, limit: float | None = None):
        self.limit = (DEFAULT_RISK_LIMITS['max_order_volume_ratio']
                      if limit is None else limit)

    def check(self, order: Order, portfolio: Portfolio) -> RuleResult:
        if order.bar_volume is None or order.bar_volume <= 0:
            return RuleResult(
                False,
                f"单票 {order.ts_code} 缺少当日成交量，无法评估委托量占比，拒绝"
            )
        # 量纲统一：qty（股）→ 手，再与 bar_volume（手）比较
        ratio = (order.qty / SHARES_PER_LOT) / order.bar_volume
        if ratio > self.limit:
            return RuleResult(
                False,
                f"单票 {order.ts_code} 委托量占比 {ratio:.2%} > 上限 {self.limit:.2%}"
            )
        return RuleResult(True)


class MaxAdvParticipation(Rule):
    """
    单笔委托量占 20 日均成交量（ADV）比上限（默认 10%），buy/sell 双向审查。

    与 ``MaxOrderVolumeRatio`` 的区别：后者约束「当日成交量」，只防单日幻觉
    成交；本规则约束「20 日均量」，防止在缩量日反复用同一笔流动性、也用于
    容量估算（单票最多能承接多少资金）。回测与推荐共用同一参与率上限。

    单位：``order.qty`` 为股，``order.adv_volume`` 为手（1 手 = 100 股）。
    ``adv_volume`` 缺失或为 0 时 fail-closed 拒绝。
    """

    name = 'max_adv_participation'

    def __init__(self, limit: float | None = None, window: int | None = None):
        self.limit = (DEFAULT_RISK_LIMITS['max_adv_participation']
                      if limit is None else limit)
        self.window = (int(DEFAULT_RISK_LIMITS['adv_window'])
                       if window is None else window)

    def check(self, order: Order, portfolio: Portfolio) -> RuleResult:
        if order.adv_volume is None or order.adv_volume <= 0:
            return RuleResult(
                False,
                f"单票 {order.ts_code} 缺少 {self.window} 日均成交量，"
                f"无法评估 ADV 参与率，拒绝"
            )
        ratio = (order.qty / SHARES_PER_LOT) / order.adv_volume
        if ratio > self.limit:
            return RuleResult(
                False,
                f"单票 {order.ts_code} ADV 参与率 {ratio:.2%} > 上限 {self.limit:.2%}"
            )
        return RuleResult(True)


# ---------------------------------------------------------------------------
# RiskEngine —— 规则组合 + 闸门 + rejected 日志
# ---------------------------------------------------------------------------

@dataclass
class GateResult:
    """RiskEngine.gate() 返回值"""
    approved: List[Tuple[Order, str]]          # (order, rule_name_that_approved)
    rejected: List[Tuple[Order, str, str]]     # (order, rule_name, reason)
    #: 影子模式下「规则判定未通过但订单照常放行」的记录，格式同 rejected。
    #: 必须与 ``rejected`` 分开消费：混入会污染真实拒单计数与门禁。
    shadow: List[Tuple[Order, str, str]] = field(default_factory=list)

    @property
    def approved_orders(self) -> List[Order]:
        return [o for o, _ in self.approved]

    @property
    def rejected_orders(self) -> List[Tuple[Order, str, str]]:
        return self.rejected

    @property
    def shadow_count(self) -> int:
        return len(self.shadow)

    @property
    def reject_count(self) -> int:
        return len(self.rejected)

    @property
    def reject_rate(self) -> float:
        total = len(self.approved) + len(self.rejected)
        return len(self.rejected) / total if total > 0 else 0.0


class RiskEngine:
    """
    规则组合引擎。按注册顺序依次审查，记录全部违规原因后拦截。

    Usage:
        engine = RiskEngine([
            MaxPositionWeight(0.10),
            MaxIndustryWeight(0.30),
            MaxDrawdownCircuit(0.15),
        ])

        result = engine.gate([order1, order2, ...], portfolio)
        for o, rule_name, reason in result.rejected:
            print(f"REJECTED [{rule_name}] {o.ts_code} {o.side}: {reason}")

    回测引擎集成：
        在 inline 下单前：
            order = Order(ts_code=..., side='buy', qty=shares, price=exec_price, ...)
            portfolio = Portfolio(..., equity_curve=equity_curve_so_far)
            gate_result = self.risk_engine.gate([order], portfolio)
            if gate_result.approved:
                # 原有下单逻辑
            else:
                self.rejected_orders.extend(gate_result.rejected)  # 记日志

    安全契约：未配置任何规则时 gate() 直接抛错（fail-closed），绝不放行。
    """

    def __init__(self, rules: List[Rule] | None = None, *,
                 shadow: bool = False):
        self.rules: List[Rule] = list(rules or [])
        #: 影子模式总开关：True 时 ``shadowable`` 规则的违规只记账不拦截；
        #: 非 ``shadowable`` 规则（涨跌停/停牌/流动性）照常硬拦截。
        self.shadow = bool(shadow)

    # ------------------------------------------------------------------
    # 规则管理
    # ------------------------------------------------------------------

    def add_rule(self, rule: Rule) -> None:
        self.rules.append(rule)

    def clear_rules(self) -> None:
        self.rules.clear()

    # ------------------------------------------------------------------
    # 闸门
    # ------------------------------------------------------------------

    def gate(self, orders: List[Order], portfolio: Portfolio,
             shadow: bool | None = None) -> GateResult:
        """
        对一批候选订单逐个审查，返回 (approved, rejected, shadow)。

        每条 order 按 self.rules 顺序过筛，记录全部违规规则的 name + reason
        （rejected 元组第二项为第一条失败规则名，第三项聚合所有失败原因）。
        无规则时抛 RuntimeError（fail-closed），不允许"无风控即全放行"。

        ``shadow=True``（缺省取 ``self.shadow``）时，``shadowable`` 规则的违规
        不再拦截订单，而是单独返回在 ``shadow`` 列表里；只要存在非
        ``shadowable`` 规则违规，订单仍进 ``rejected``（硬拦截语义不变）。
        """
        if not self.rules:
            raise RuntimeError(
                'RiskEngine 未配置任何规则，拒绝在无风控规则时放行订单（fail-closed）'
            )

        effective_shadow = self.shadow if shadow is None else bool(shadow)
        approved: List[Tuple[Order, str]] = []
        rejected: List[Tuple[Order, str, str]] = []
        shadowed: List[Tuple[Order, str, str]] = []

        for o in orders:
            hard: List[Tuple[str, str]] = []
            soft: List[Tuple[str, str]] = []

            for rule in self.rules:
                result = rule.check(o, portfolio)
                if not result.passed:
                    (soft if effective_shadow
                     and getattr(rule, 'shadowable', False)
                     else hard).append((rule.name, result.reason))

            if hard:
                reason = '；'.join(f'[{name}] {msg}' for name, msg in hard)
                rejected.append((o, hard[0][0], reason))
            elif soft:
                reason = '；'.join(f'[{name}] {msg}' for name, msg in soft)
                shadowed.append((o, soft[0][0], reason))
                approved.append((o, self.rules[-1].name))
            else:
                approved.append((o, self.rules[-1].name))

        return GateResult(approved=approved, rejected=rejected, shadow=shadowed)
