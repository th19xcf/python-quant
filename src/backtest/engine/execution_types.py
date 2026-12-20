"""execution 内核共享模型与风控闸门（拆分自 execution_core，行为逐位不变）。

这里只放被主引擎与各协作模块共享的数据结构、账本与风控闸门，
不再引入 ``execution_core``，避免类型层循环依赖。
"""

from __future__ import annotations

import math
from collections import deque
from collections.abc import Iterator, MutableMapping
from dataclasses import dataclass, field
from datetime import date, datetime
from types import MappingProxyType
from typing import Any, Dict, List, NamedTuple, Set, Tuple, TypedDict

from loguru import logger

from src.backtest.costs.cost_model import CostModel
from src.backtest.engine.corporate_actions import (
    RIGHTS_POLICIES,
    CorporateActionSchedule,
)
from src.backtest.engine.dividend_tax import DividendTaxPolicy
from src.backtest.engine.execution_constants import CASH_EPS, DEFAULT_POOLED_CASH
from src.backtest.engine.fills import (
    DEFAULT_FILL_MODEL,
    DEFAULT_MAX_DAYS,
    DEFAULT_MAX_PARTICIPATION,
)
from src.backtest.engine.input_contract import (
    OUT_DATE,
    OUT_SIDE,
    OUT_TS_CODE,
)
from src.risk import (
    DEFAULT_RISK_LIMITS,
    MaxAdvParticipation,
    MaxOrderVolumeRatio,
    NoSuspendedTrade,
    PriceLimitTradable,
    RiskEngine,
)
from src.risk import Order as RiskOrder
from src.risk import Portfolio as RiskPortfolio
from src.risk.execution_rules import ExecutionRules, finite_float
from src.risk.rules import DrawdownTracker


def adv_capacity_risk_engine() -> RiskEngine:
    """A1 兜底规则集：调用方未装配风控时由内核自动装配。

    只含「单日成交量占比」与「20 日 ADV 参与率」两条流动性规则：它们决定
    单笔订单是否吃掉超过市场 1% / ADV 10% 的容量，是滑点被低估的直接来源；
    不引入仓位/行业/回撤约束，避免顺手改变既有成交语义（审查要求 3b 只让
    ADV 拒单/分档生效，不动成交价撮合与涨跌停判定）。

    数据缺 volume / adv_volume 时由规则 fail-closed 拒单并写入
    rejected_orders，不会静默放行。
    """
    limits = DEFAULT_RISK_LIMITS
    return RiskEngine([
        MaxOrderVolumeRatio(limits['max_order_volume_ratio']),
        MaxAdvParticipation(
            limits['max_adv_participation'], int(limits['adv_window'])),
    ])


def tradability_risk_engine() -> RiskEngine:
    """fail-closed 默认规则集：涨跌停/停牌 + 当日量比 + 20 日 ADV 参与率。

    与 ``adv_gate`` 的差别：``adv_gate`` 只装容量规则，涨跌停/停牌等可交易性
    数据缺失时会被静默放行；本集合把可交易性规则一并装上，任何一笔订单缺
    ``prev_close`` / 板块幅度 / 停牌状态 / 成交量时，都由对应规则逐笔
    fail-closed 拒单并写入 ``rejected_orders``，不再「缺数据即放行」。只装
    交易可行性规则，不引入仓位/行业/回撤等组合约束，避免改变既有成交语义。
    """
    limits = DEFAULT_RISK_LIMITS
    return RiskEngine([
        PriceLimitTradable(),
        NoSuspendedTrade(),
        MaxOrderVolumeRatio(limits['max_order_volume_ratio']),
        MaxAdvParticipation(
            limits['max_adv_participation'], int(limits['adv_window'])),
    ])


#: ST 状态条目：
#:   - bool / None：静态三态（None=未知）
#:   - List[dict]：时间区间列表，每项含 start_date / end_date / is_st，
#:     end_date=None 表示当前仍有效；区间外按未知（None）处理。
StStatusEntry = bool | None | List[Dict[str, Any]]
StStatus = Dict[str, StStatusEntry]

#: 风控快照的「当日无停牌」常量空集，避免每笔订单 set() 一次
_EMPTY_SUSPENDED: frozenset[str] = frozenset()


class RiskDisabledWarning(UserWarning):
    """风控闸门被显式关闭时发出的告警（仅供对照实验使用）。

    默认不再"未装配即放行"：``on_missing_risk`` 缺省为 ``'fail_closed'``，
    内核自动装配「涨跌停/停牌 + 当日量比 + ADV 参与率」可交易性规则集，
    缺风控数据的订单逐笔拒单。``'adv_gate'`` 退回只装容量规则的旧行为，
    只有调用方显式传 ``on_missing_risk='off'`` 才会完全跳过风控，此时
    结果 ``risk_gate.policy='off'`` 与 ``bypassed_orders`` 会如实记录放行笔数。
    """


@dataclass(frozen=True, slots=True)
class SignalIntent:
    """一条归一化后的委托意图。

    - 字符串 'buy'/'sell' 归一为 ``explicit=False`` 的状态型信号，仍按持仓
      状态过滤（持仓期间持续 buy、空仓期间持续 sell 不构成新委托）；
    - 映射信号归一为 ``explicit=True`` 的显式意图，允许在持仓上加仓、
      在持仓上部分减仓。
    """

    action: str
    fraction: float = 1.0
    target_weight: float | None = None
    explicit: bool = False


class Bar(NamedTuple):
    """单标单单日的撮合上下文（避免 19 个关键字参数层层透传）。"""

    open_price: float | None
    high: float | None
    low: float | None
    close: float | None
    volume: float | None
    raw_open: float | None
    raw_close: float | None
    prev_close: float | None
    prev_close_raw: float | None
    is_st: bool | None
    suspended: Set[str] | None
    #: 20 日均成交量（手），供 MaxAdvParticipation 容量规则使用
    adv_volume: float | None = None
    #: 20 日均成交额（**元**，滞后一日），供 ETF/LOF 分档滑点使用。
    #: 与 adv_volume 量纲不同：风控规则按成交量（手），成本模型按成交额（元）。
    adv20: float | None = None
    #: 总市值（**亿元**，滞后一日），供个股分档滑点使用。
    total_mv_yi: float | None = None
    #: 品种细分标签（如 ETF 的 'sector' / 'industry' / 'theme'），影响 ETF 档位
    category: str | None = None
    #: 交易所前收盘（已按除权除息调整的参考价），仅用于涨跌停判定；
    #: 缺失时由 _select_check_prices 回退到上一根 bar 的原始收盘
    pre_close: float | None = None


class SlippageInputs(TypedDict):
    """分档滑点输入：贯穿可负担股数估算 / 逐手回退 / 实际扣费三处。

    用 TypedDict 而非普通 dict，既避免三处调用点重复 3 个关键字参数，
    也让 mypy 能正确推断 ``**slip_inputs`` 的每个键类型。
    """

    adv20: float | None
    total_mv_yi: float | None
    category: str | None


class PooledCash(MutableMapping[str, float]):
    """池模式现金视图：任意标的的读取/写入都落在同一个现金池上。

    只在 ``AccountBook(pooled_cash=True)`` 下使用，目的是让既有的
    ``book.cash[code]`` / ``book.cash.get(code)`` 读取契约保持不变（可负担
    股数估算、成交记录、风控快照都不必区分模式），同时把「卖出回款、分红、
    配股只能回到本票桶」改成组合级共享资金。

    语义：``get`` / ``__getitem__`` 返回池余额，``__setitem__`` 把池余额
    覆盖为该值（账本内的 ``cash[code] += x`` 等价于池余额加 x）。
    """

    __slots__ = ('_balance',)

    def __init__(self, balance: float = 0.0) -> None:
        self._balance = float(balance)

    def __getitem__(self, key: str) -> float:
        return self._balance

    def __setitem__(self, key: str, value: float) -> None:
        self._balance = float(value)

    def __delitem__(self, key: str) -> None:
        self._balance = 0.0

    def __iter__(self) -> Iterator[str]:
        return iter(())

    def __len__(self) -> int:
        return 0

    def get(self, key: str, default: Any = None) -> Any:  # type: ignore[override]
        """与 ``Mapping.get`` 的重载签名不同：池模式下任何键都返回池余额，不走 default。"""
        return self._balance


class AccountBook:
    """
    账户账本：持仓、最新价与权益估值统一在此维护。

    默认按标的拆分现金桶（组合等权分配）；``pooled_cash=True`` 时全部资金
    合成单一现金池（见 ``PooledCash``），用于表达单账户跨标的调仓。
    单票回测只有一个现金桶，等价于原来的全局 current_capital。

    权益为增量维护：每次 buy/sell/mark 只更新变化量，total_equity() 为 O(1)
    （原实现每日对所有标的全量求和）。
    """

    def __init__(self, initial_capital: float, codes: List[str],
                 industry_map: Dict[str, str] | None = None,
                 pooled_cash: bool = DEFAULT_POOLED_CASH,
                 track_lots: bool = False):
        """
        Args:
            pooled_cash: False（默认）按标的等额切分独立现金桶，行为与此前
                完全一致；True 时初始资金一次性入池，``cash.get(code)`` 读池，
                卖出回款 / 分红 / 配股写池，可表达「全市场单账户等权、
                月度再平衡」这类需要跨标的划转资金的组合策略。
            track_lots: 是否按 FIFO 记录每笔买入的日期与股数，用于按持股期限
                分档计提红利税。False（默认）时与旧行为逐位一致，不增加内存。
        """
        self.codes = list(codes)
        self.industry_map = dict(industry_map or {})
        self.pooled_cash = bool(pooled_cash)
        self.track_lots = bool(track_lots)
        self.lots: Dict[str, deque] = {code: deque() for code in self.codes}
        if self.pooled_cash:
            self.cash: MutableMapping[str, float] = PooledCash(initial_capital)
            equity = float(initial_capital)
        else:
            per_code = initial_capital / len(self.codes) if self.codes else 0.0
            self.cash = dict.fromkeys(self.codes, per_code)
            equity = float(sum(self.cash.values()))
        self.positions: Dict[str, int] = dict.fromkeys(self.codes, 0)
        self.last_prices: Dict[str, float] = {}
        #: G12/B7：当日买入股数登记（code → (trade_date, shares)），供 T+1 卖出守卫
        #: 使用。送转/配股经 ``apply_corporate_action`` 直接增持，不登记在此，
        #: 因此除权日新增股份仍可当日卖出（见 G13 的口径说明）。
        self._same_day_buys: Dict[str, Tuple[Any, int]] = {}
        self._equity: float = equity
        # 回撤增量跟踪：snapshot 时只消费新增 bar，避免每笔订单重扫整条曲线
        self._drawdown = DrawdownTracker()

        # A10：风控快照改为「一次构造 + 实时只读视图」。
        # 原实现每笔候选订单都复制 positions / last_prices / industry_map /
        # suspended 四个容器并新建 Portfolio 对象（cProfile 中 RiskGate.check
        # 累计 0.047s / 0.175s ≈ 27%）。这些字典在账本内都是原地更新、从不
        # 整体重新绑定，因此用 MappingProxyType 暴露只读实时视图是等价且安全的：
        # gate() 同步执行、用完即弃，快照对象本身也可复用。
        self._cash_total: float = equity
        self._risk_positions: Dict[str, int] = {}
        self._snapshot = RiskPortfolio(
            positions=MappingProxyType(self._risk_positions),
            last_prices=MappingProxyType(self.last_prices),
            cash=self._cash_total,
            industry_map=MappingProxyType(self.industry_map),
            equity_curve=[],
            suspended=_EMPTY_SUSPENDED,
            drawdown_tracker=self._drawdown,
        )

    def _sync_risk_position(self, code: str) -> None:
        """增量维护「仅含 qty>0」的风控持仓视图（与旧 snapshot 过滤口径一致）。"""
        qty = self.positions.get(code, 0)
        if qty > 0:
            self._risk_positions[code] = qty
        else:
            self._risk_positions.pop(code, None)

    @property
    def total_cash(self) -> float:
        """O(1)：现金总额随 buy/sell/除权记账增量维护。"""
        return self._cash_total

    def accrue_cash(self, daily_rate: float) -> float:
        """按日对现金余额计息并计入权益，返回本次利息。

        池模式直接作用于共享现金池；分桶模式按各桶余额等比例计提。
        计息口径由调用方决定（本内核只接收「每日收益率」）。
        """
        if daily_rate <= 0.0 or self._cash_total <= 0.0:
            return 0.0
        accrued = 0.0
        if self.pooled_cash:
            accrued = self._cash_total * daily_rate
            self.cash['*'] = self._cash_total + accrued
        else:
            for code, balance in self.cash.items():
                if balance > 0.0:
                    gain = balance * daily_rate
                    self.cash[code] = balance + gain
                    accrued += gain
        if accrued:
            self._cash_total += accrued
            self._equity += accrued
        return accrued

    def position(self, code: str) -> int:
        """读取某标的当前持仓（0 表示空仓），替代直接访问原始 positions 字典。"""
        return self.positions.get(code, 0)

    def update_industry_map(self, mapping: Dict[str, str]) -> None:
        """逐日 PIT 部分更新行业归属（原地改，快照只读视图同步生效）。"""
        self.industry_map.update(mapping)

    def mark(self, code: str, price: float | None) -> None:
        """更新盯市价（收盘后调用），同时维护增量权益。"""
        number = finite_float(price)
        if number is None or number <= 0:
            return
        old = self.last_prices.get(code)
        baseline = number if old is None else old
        self._equity += self.position(code) * (number - baseline)
        self.last_prices[code] = number

    def buy(self, code: str, price: float, shares: int, cost: float,
            trade_date: Any = None) -> None:
        """买入：现金扣除成交额与买方成本，持仓增加。

        A25：账本自身校验资金充足性与股数合法性，不再只依赖调用方保证。
        """
        if shares <= 0:
            raise ValueError(f"{code} 买入股数必须为正，实际 {shares}")
        required = shares * price + cost
        if required > self.cash.get(code, 0.0) + CASH_EPS:
            raise ValueError(
                f"{code} 买入资金不足：需要 {required:.6f}，"
                f"可用 {self.cash.get(code, 0.0):.6f}"
            )
        baseline = self.last_prices.get(code)
        if baseline is None:
            baseline = price
            self.last_prices[code] = price
        self.cash[code] -= required
        self._cash_total -= required
        # 成交价与盯市价之差（滑点/折价）即时体现，成本按笔扣除
        self._equity += shares * (baseline - price) - cost
        self.positions[code] = self.position(code) + shares
        if trade_date is not None:
            # G12/B7：登记当日买入股数，供 sell() 的 T+1 守卫拒绝当日回转交易
            previous = self._same_day_buys.get(code)
            if previous is not None and previous[0] == trade_date:
                self._same_day_buys[code] = (trade_date, previous[1] + int(shares))
            else:
                self._same_day_buys[code] = (trade_date, int(shares))
        if self.track_lots:
            self.lots.setdefault(code, deque()).append([trade_date, int(shares)])
        self._sync_risk_position(code)

    def sell(self, code: str, price: float, shares: int, cost: float,
             trade_date: Any = None) -> None:
        """卖出：所得净额叠加回该标的现金桶（不能覆盖买入后剩余现金）。

        A25 同时支持部分卖出（A12）：按股数递减持仓，而不是一律清零。
        启用批次跟踪时按**先进先出**消耗买入批次，与红利税持股期限口径一致。
        传入 ``trade_date`` 时执行 T+1 守卫：当日买入的股数不可当日卖出
        （G12/B7，把原先只靠「信号 T 收盘 → T+1 开盘」结构保证的不变量显式化）。
        """
        position = self.position(code)
        if shares <= 0:
            raise ValueError(f"{code} 卖出股数必须为正，实际 {shares}")
        if shares > position:
            raise ValueError(
                f"{code} 卖出股数 {shares} 超过当前持仓 {position}"
            )
        if trade_date is not None:
            bought_today = self._same_day_buys.get(code)
            if bought_today is not None and bought_today[0] == trade_date:
                sellable = position - bought_today[1]
                if shares > sellable:
                    raise ValueError(
                        f"{code} 违反 T+1：{trade_date} 买入 {bought_today[1]} 股"
                        f"当日不可卖出，可卖 {max(0, sellable)} 股，实际卖出 {shares}"
                    )
        baseline = self.last_prices.get(code)
        if baseline is None:
            baseline = price
            self.last_prices[code] = price
        self.cash[code] += shares * price - cost
        self._cash_total += shares * price - cost
        self._equity += shares * (price - baseline) - cost
        self.positions[code] = position - shares
        if self.track_lots:
            self._consume_lots(code, shares)
        self._sync_risk_position(code)

    def _consume_lots(self, code: str, shares: int) -> None:
        """按 FIFO 消耗买入批次；批次与持仓不一致时只告警、不中断回测。"""
        remaining = int(shares)
        lots = self.lots.setdefault(code, deque())
        while remaining > 0 and lots:
            lot = lots[0]
            take = min(int(lot[1]), remaining)
            lot[1] = int(lot[1]) - take
            remaining -= take
            if lot[1] <= 0:
                lots.popleft()
        if remaining > 0:
            logger.warning(
                f'{code} 卖出 {shares} 股但批次账本只剩不足股数（缺 {remaining}）；'
                '持股期限分档可能不完整，请检查账本一致性')

    def _dividend_tax_detail(
        self, code: str, *, cash_per_share: float, position: int,
        tax_policy: DividendTaxPolicy | None, tax_rate: float,
        ex_date: Any, is_fund: bool,
    ) -> tuple[float, float, Dict[str, int], str]:
        """计算现金分红税前总额、税额、分档股数与口径标签。

        个股按 FIFO 批次逐批判定持股期限；基金/平税模式整笔按单一税率。
        批次账本不足时，缺口按最短档（20%）保守计提，不静默免税。
        """
        gross = cash_per_share * position
        if gross <= 0:
            return 0.0, 0.0, {}, 'none'
        if tax_policy is None:
            # 旧版单一税率入口：基金分配仍按免税口径，不随个股税率被误征
            rate = 0.0 if is_fund else tax_rate
            return gross, gross * rate, {'fund' if is_fund else 'flat': int(position)}, (
                'fund' if is_fund else 'flat')
        if tax_policy.mode == 'flat' or is_fund:
            rate, basis = tax_policy.rate_for(ex_date=ex_date, is_fund=is_fund)
            return gross, gross * rate, {basis: int(position)}, basis
        # 个股按持股期限分档：只按批次走，不再回退到单一税率
        tax = 0.0
        tiers: Dict[str, int] = {}
        remaining = int(position)
        lots = self.lots.get(code, ()) if self.track_lots else ()
        for lot in lots:
            if remaining <= 0:
                break
            shares = min(int(lot[1]), remaining)
            if shares <= 0:
                continue
            rate, basis = tax_policy.rate_for(buy_date=lot[0], ex_date=ex_date)
            tax += cash_per_share * shares * rate
            tiers[basis] = tiers.get(basis, 0) + shares
            remaining -= shares
        if remaining > 0:
            rate, basis = tax_policy.rate_for(buy_date=None, ex_date=ex_date)
            tax += cash_per_share * remaining * rate
            tiers[basis] = tiers.get(basis, 0) + remaining
        return gross, min(tax, gross), tiers, 'tiered'

    def apply_corporate_action(
        self, code: str, *, cash_per_share: float, share_ratio: float,
        rights_ratio: float = 0.0, rights_price: float = 0.0,
        tax_rate: float = 0.0, rights_policy: str = 'partial',
        tax_policy: DividendTaxPolicy | None = None,
        ex_date: Any = None, is_fund: bool = False,
    ) -> Dict[str, Any]:
        """按除权除息事件调整现金与股数（成本总额不变）。

        记账口径（与权益估值保持同源）：
            - 现金分红：``现金 += 每股派息 × 持仓股数 × (1 - 税率)``；
            - 送转：``股数 += floor(每股送转股数 × 持仓股数)``，成本总额不变；
            - 配股：按配股比例认购、按配股价扣现金；现金不足按
              ``rights_policy`` 部分认购或放弃，未认购部分记录在案。

        权益为增量维护：除权日开盘前持仓仍按「上一交易日收盘价」（含权价）
        计价，因此增加股数必须同时按该含权价补足权益，等收盘按除权价盯市后
        自然回到中性；现金分红同理（现金增加、收盘价下跌相互抵消）。

        Returns:
            Dict[str, Any]: 本次事件的记账明细（写入回测结果的
            ``corporate_actions`` 日志，供逐笔对账）。
        """
        if rights_policy not in RIGHTS_POLICIES:
            raise ValueError(
                f"rights_policy 必须是 {RIGHTS_POLICIES} 之一，实际 {rights_policy!r}")
        if not 0.0 <= tax_rate <= 1.0:
            raise ValueError(f"dividend_tax_rate 必须在 [0, 1]，实际 {tax_rate}")
        if tax_policy is not None:
            tax_policy.validate()

        position = self.position(code)
        baseline = self.last_prices.get(code)
        record: Dict[str, Any] = {
            OUT_TS_CODE: code,
            'shares_before': position,
            'cash_per_share': cash_per_share,
            'share_ratio': share_ratio,
            'rights_ratio': rights_ratio,
            'rights_price': rights_price,
            'cash_dividend': 0.0,
            'cash_dividend_gross': 0.0,
            'dividend_tax': 0.0,
            'dividend_tax_rate_effective': 0.0,
            'dividend_tax_tiers': {},
            'tax_basis': 'none',
            'is_fund': bool(is_fund),
            'bonus_shares': 0,
            'rights_shares': 0,
            'rights_cost': 0.0,
            'rights_abandoned_shares': 0,
            'shares_after': position,
        }
        if position <= 0:
            return record

        # 1) 现金分红（按除权日计提应收；个股按持股期限分档，基金免税）
        gross_dividend, dividend_tax, tiers, basis = self._dividend_tax_detail(
            code, cash_per_share=cash_per_share, position=position,
            tax_policy=tax_policy, tax_rate=tax_rate, ex_date=ex_date,
            is_fund=is_fund)
        cash_dividend = max(0.0, gross_dividend - dividend_tax)
        if cash_dividend > 0:
            self.cash[code] = self.cash.get(code, 0.0) + cash_dividend
            self._cash_total += cash_dividend
            self._equity += cash_dividend
        record['cash_dividend'] = cash_dividend
        record['cash_dividend_gross'] = gross_dividend
        record['dividend_tax'] = dividend_tax
        record['dividend_tax_rate_effective'] = (
            dividend_tax / gross_dividend if gross_dividend > 0 else 0.0)
        record['dividend_tax_tiers'] = tiers
        record['tax_basis'] = basis

        # 2) 送转：股数增加、成本总额不变
        bonus_shares = int(math.floor(share_ratio * position + CASH_EPS))
        bonus_shares = max(0, bonus_shares)
        added_value = bonus_shares * baseline if baseline is not None else 0.0
        self._equity += added_value
        record['bonus_shares'] = bonus_shares

        # 3) 配股：认购股数受现金约束，现金不足时显式部分认购/放弃
        rights_entitled = int(math.floor(rights_ratio * position + CASH_EPS))
        rights_entitled = max(0, rights_entitled)
        rights_shares = 0
        rights_cost = 0.0
        if rights_entitled > 0:
            available_cash = max(0.0, self.cash.get(code, 0.0))
            affordable = (
                int(math.floor(available_cash / rights_price + CASH_EPS))
                if rights_price > 0 else rights_entitled
            )
            if rights_policy == 'abandon':
                rights_shares = 0
            else:  # 'partial'
                rights_shares = min(rights_entitled, max(0, affordable))
            rights_cost = rights_shares * rights_price
            self.cash[code] = self.cash.get(code, 0.0) - rights_cost
            self._cash_total -= rights_cost
            if baseline is not None:
                self._equity += rights_shares * baseline - rights_cost
            else:
                self._equity -= rights_cost
        record['rights_shares'] = rights_shares
        record['rights_cost'] = rights_cost
        record['rights_abandoned_shares'] = rights_entitled - rights_shares

        if self.track_lots:
            # 送转/配股新增股份按除权日作为新批次（不继承原股份持股期限）
            if bonus_shares > 0:
                self.lots.setdefault(code, deque()).append([ex_date, int(bonus_shares)])
            if rights_shares > 0:
                self.lots.setdefault(code, deque()).append([ex_date, int(rights_shares)])
        self.positions[code] = position + bonus_shares + rights_shares
        self._sync_risk_position(code)
        record['shares_after'] = self.positions[code]
        return record

    def total_equity(self) -> float:
        """权益 = 各桶现金之和 + 各持仓按最新价盯市（增量维护，O(1)）。"""
        return self._equity

    def snapshot(self, equity_curve: List[Dict[str, Any]],
                 suspended: Set[str] | None = None) -> RiskPortfolio:
        """构造风控用的组合快照。

        A10：返回账本内**复用的同一快照对象**，其 positions / last_prices /
        industry_map 是指向账本实时字典的只读视图（MappingProxyType）。
        原实现每笔候选订单复制 3 个全量 dict + 1 个 set 并新建 Portfolio，
        在 cProfile 中占累计耗时约 27%；现在只剩增量回撤同步 + 3 次属性赋值。

        equity_curve 共享调用方的列表引用、不做复制：风控规则只切片读取尾部
        window（如 MaxDrawdown）。suspended 为当日停牌集合，由撮合循环按
        成交量口径注入，只读共享、不复制。

        契约：快照对象由 gate() **同步消费、用完即弃**，不得跨 bar 保存后
        再读取（否则会看到后续状态）。所有规则只读取、不修改快照字段。
        """
        # 增量同步权益曲线（通常每日 1 条），回撤规则读取时为 O(1)
        self._drawdown.sync(equity_curve)
        snap = self._snapshot
        snap.cash = self._cash_total
        snap.equity_curve = equity_curve
        snap.suspended = _EMPTY_SUSPENDED if suspended is None else suspended
        return snap


class RiskAssemblyError(RuntimeError):
    """风控无法成立时抛错（A1）：未装配规则且数据不足以执行 ADV 闸门。"""


class RiskGate:
    """风控闸门：唯一的 RiskOrder 构造与 gate() 调用入口。"""

    #: ``risk_engine is None`` 时的处置策略：
    #:   'fail_closed' 默认——自动装配可交易性规则集，缺数据逐笔拒单、不交易
    #:   'adv_gate'    退回旧行为——只自动装配 ADV/当日量比两条容量规则
    #:   'off'         完全跳过风控（仅供显式声明的对照实验）
    MISSING_POLICIES = ('fail_closed', 'adv_gate', 'off')

    def __init__(self, risk_engine: RiskEngine | None,
                 industry_map: Dict[str, str] | None = None,
                 on_missing: str = 'fail_closed'):
        if on_missing not in self.MISSING_POLICIES:
            raise ValueError(
                f"on_missing 必须是 {self.MISSING_POLICIES} 之一，实际 {on_missing!r}")
        self.assembled_by_default = False
        if risk_engine is None and on_missing == 'fail_closed':
            # 默认改为 fail-closed：未装配规则时不再"只按成交额/流动性放行"，
            # 而是装上一套可交易性规则，缺涨跌停/停牌/成交量数据即逐笔拒单。
            risk_engine = tradability_risk_engine()
            self.assembled_by_default = True
        elif risk_engine is None and on_missing == 'adv_gate':
            # 旧默认（显式选择）：只装容量规则，不校验涨跌停/停牌/ST。
            risk_engine = adv_capacity_risk_engine()
            self.assembled_by_default = True
        self.risk_engine = risk_engine
        self.industry_map = dict(industry_map or {})
        self.on_missing = on_missing
        #: 影子模式跟随风控引擎上的开关：组合限额类规则违规只记账不拦截，
        #: 涨跌停/停牌/流动性等不可成交类规则仍按原逻辑硬拦截。
        self.shadow = bool(getattr(risk_engine, 'shadow', False))
        #: 影子拒单独立存放，禁止并入 ``ctx.rejected_orders``（会污染告警与门禁）
        self.shadow_rejections: List[Dict[str, Any]] = []
        #: 本次回测在「无风控」状态下放行的候选订单数（写入结果供审计）
        self.bypassed_orders = 0

    def update_industry_map(self, mapping: Dict[str, str]) -> None:
        """逐日 PIT 部分更新订单行业标签；未给出的标的保留最近一次归属。"""
        self.industry_map.update(mapping)

    def _handle_missing_risk(self, ts_code: str) -> None:
        """无风控引擎时按策略处置一笔候选订单，返回 None 表示放行。

        只有 ``'off'``（调用方显式声明的对照实验开关）才会走到这里；每笔
        放行仍计入 ``bypassed_orders`` 并写入结果，事后可核对。``fail_closed``
        与 ``adv_gate`` 在构造时已自动装配规则集，不会进入本分支。
        """
        self.bypassed_orders += 1
        return None

    def check(self, *, ts_code: str, side: str, qty: int, price: float,
              trade_date: Any, book: AccountBook,
              equity_curve: List[Dict[str, Any]],
              bar_volume: float | None = None,
              adv_volume: float | None = None,
              prev_close: float | None = None,
              sector: str = '',
              board: str = '',
              is_st: bool | None = None,
              suspended: Set[str] | None = None) -> Dict[str, Any] | None:
        """
        审查一笔候选订单。

        bar_volume 为当日 Bar 成交量，供 MaxOrderVolumeRatio 等流动性规则使用；
        prev_close 为原始价口径前收盘价（PriceLimitTradable 用）；sector 为
        显式板块标签（覆盖值），留空时 PriceLimitTradable 会按 board + is_st
        派生（board 再缺失则按 ts_code 派生），派生规则与撮合侧同源。
        suspended 为当日停牌集合，供 NoSuspendedTrade 使用。

        Returns:
            None 表示放行；否则返回可直接写入 rejected_orders 的拒单记录。
        """
        if self.risk_engine is None:
            self._handle_missing_risk(ts_code)
            return None

        # 回测行情日期常为 pandas 的 datetime，而板块规则以 date 比较；
        # 在构造 RiskOrder 前归一为 date，避免「datetime >= date」抛 TypeError。
        if isinstance(trade_date, datetime):
            trade_date = trade_date.date()
        order = RiskOrder(
            ts_code=ts_code,
            side=side,
            qty=qty,
            price=price,
            sector=sector,
            board=board,
            is_st=is_st,
            industry=self.industry_map.get(ts_code, ''),
            trade_date=trade_date,
            prev_close=prev_close,
            bar_volume=bar_volume,
            adv_volume=adv_volume,
        )
        gate = self.risk_engine.gate([order], book.snapshot(equity_curve, suspended))
        if not gate.rejected:
            if gate.shadow:
                # 影子模式：组合限额类违规只登记，订单照常成交。
                _, shadow_rule, shadow_reason = gate.shadow[0]
                self.shadow_rejections.append({
                    OUT_DATE: trade_date,
                    OUT_SIDE: side,
                    OUT_TS_CODE: ts_code,
                    'qty': qty,
                    'price': price,
                    'rule': shadow_rule,
                    'reason': shadow_reason,
                    'shadow': True,
                })
            return None

        _, rule_name, reason = gate.rejected[0]
        return {
            OUT_DATE: trade_date,
            OUT_SIDE: side,
            OUT_TS_CODE: ts_code,
            'qty': qty,
            'price': price,
            'rule': rule_name,
            'reason': reason,
        }


@dataclass(slots=True)
class RunContext:
    """一次回测的可变状态容器：账本、规则、风控与全部日志/曲线列表。

    A23：把原先 14~19 个同构关键字参数在多层函数间反复透传改为单一上下文，
    新增字段（overwritten_orders / filtered_signals / pending_age 等）无需
    再修改每一层签名。
    """

    book: AccountBook
    gate: RiskGate
    rules: ExecutionRules
    cost_model: CostModel
    lot_size: int
    equity_curve: List[Dict[str, Any]]
    trades: List[Dict[str, Any]]
    rejected_orders: List[Dict[str, Any]]
    expired_orders: List[Dict[str, Any]]
    overwritten_orders: List[Dict[str, Any]]
    filtered_signals: List[Dict[str, Any]]
    #: 挂单槽位：None 表示该标的当前无待执行信号（成交/作废后即清空）
    pending: Dict[str, SignalIntent | None]
    pending_age: Dict[str, int]
    prev_close: Dict[str, float | None]
    prev_raw_close: Dict[str, float | None]
    pending_ttl_days: int
    st_unknown_bars: List[Tuple[str, Any]]
    #: 除权除息事件表（None 表示本次回测不记账分红/送转/配股）
    corporate_actions: CorporateActionSchedule | None
    dividend_tax_rate: float
    #: 按持股期限分档的分红税策略；None 表示沿用单一 ``dividend_tax_rate``
    dividend_tax_policy: DividendTaxPolicy | None
    rights_policy: str
    #: 各标的已处理到的除权事件下标（旧游标，保留供兼容；A11 起由堆驱动）
    corporate_action_cursor: Dict[str, int]
    #: 逐笔除权记账日志（写入结果，供逐笔对账）
    corporate_action_log: List[Dict[str, Any]]
    # ---- A11：按到期日索引的堆，替代每日 O(D×N) 全量遍历 ----
    #: 挂单到期最小堆 (expire_day_index, code)，旧条目惰性失效
    pending_heap: List[Tuple[int, str]]
    #: 当前有效挂单登记的过期日，用于校验堆条目是否仍然有效
    pending_scheduled_expiry: Dict[str, int]
    #: 各标的的行情 day_index 升序列表，供 bisect 定位「下一次行情日」。
    #: None = 所有标的每天都有行情（全域覆盖），挂单不可能因数据空洞过期，
    #: 此时连索引都不必构建，主循环零额外开销。
    code_days: Dict[str, List[int]] | None
    #: 除权事件最小堆 (ex_date, seq, code, event)
    corporate_action_heap: List[Tuple[Any, int, str, Any]]
    # ---- 3b：跌停/停牌卖不出的卖单保留（intent 重试）----
    #: 逐次受阻记录（date / ts_code / blocked_by / blocked_days）
    blocked_orders: List[Dict[str, Any]]
    #: 每个标的被保留卖单已连续受阻天数
    blocked_days: Dict[str, int]
    #: 每个标的当前受阻原因（'limit_down' / 'suspended'）
    blocked_by: Dict[str, str]
    # ---- 池模式：同开盘跨标的资金预分配（只作用于 target_weight 买单）----
    #: 因组合现金不足而被同一比例缩量、且实际成交的买单笔数
    scaled_buy_orders: int
    #: 上述买单缩放比例之和（avg_buy_scale = 本值 / scaled_buy_orders）
    buy_scale_sum: float
    #: 记录层钩子：成交日的收盘持仓快照（供归因落 positions.parquet，
    #: 不参与任何撮合/成本计算）。每项含 date / equity / positions / prices。
    position_snapshots: List[Dict[str, Any]]
    #: 现金年化收益率（0 = 不计息，与既有行为逐位一致）
    cash_annual_rate: float = 0.0
    #: 最小变动价位覆盖（None = 按标的类型自动推断，见 price_tick）
    tick_size_override: float | None = None
    #: 标的 → 最小变动价位缓存（每次回测一份，按 code 惰性解析）
    tick_cache: Dict[str, float] = field(default_factory=dict)
    # ---- fill_model='partial'：部分成交剩余委托与统计 ----
    #: 撮合模式：'all_or_none'（默认）/ 'partial'
    fill_model: str = DEFAULT_FILL_MODEL
    #: 部分成交的参与率上限（占当日可成交额比例）
    max_participation: float = DEFAULT_MAX_PARTICIPATION
    #: 部分成交委托的最大存活交易日数，超过即撤单并计入 unfilled
    max_days: int = DEFAULT_MAX_DAYS
    #: 当前仍在续做的部分成交委托（code → PartialOrder）
    partial_orders: Dict[str, Any] = field(default_factory=dict)
    #: 已结束（全部成交 / 撤单）的部分成交委托记录，供汇总统计
    partial_order_log: List[Dict[str, Any]] = field(default_factory=list)
    #: 撤单记录（剩余未成交部分），等价于 expired_orders 的 partial 版本
    unfilled_orders: List[Dict[str, Any]] = field(default_factory=list)


class BarPrices(NamedTuple):
    """单 bar 归一化后的价格与分档输入（bar_columns 一行的标量视图）。"""

    close_price: float | None
    open_price: float | None
    high: float | None
    low: float | None
    volume: float | None
    adv_volume: float | None
    raw_open: float | None
    raw_close: float | None
    adv20: float | None
    total_mv_yi: float | None
    category: str | None
    pre_close: float | None
