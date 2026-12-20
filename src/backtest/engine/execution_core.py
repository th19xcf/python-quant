#!/usr/bin/env python3

"""
回测执行内核 —— 撮合、T+1、整手、风控、成本、权益估值的唯一实现。

单票回测（BacktestEngine）与组合回测（PortfolioBacktestEngine）都只是
同一内核的参数化封装：

    单票 = 一个标的 + 全部初始资金
    组合 = 多标的 + 等权分配

A 股交易语义只允许在本模块修改，禁止在具体引擎里再写一份
（涨跌停幅度与可交易性判定已下沉到 ``src.risk.execution_rules``，
本模块只调用，不再自带一份实现）：

    1. t 日收盘后生成的信号，延迟到 t+1 日以开盘价成交（避免未来函数）
    2. 买入股数按 lot_size（默认 100 股）整数倍向下取整
    3. 买入成本在下单当时扣除，卖出所得叠加回剩余现金（不能覆盖）
    4. 开盘价触及涨停不可买、触及跌停不可卖、停牌（成交量为 0）不可交易
    5. 涨跌停幅度按证券代码与交易日自适应（主板 10%、创业板/科创板 20%、
       北交所 30%、ST 5%；创业板注册制改革日 2020-08-24 前为 10%）
    6. 有 raw_open / raw_close（hfq 出口保留的原始价）时，成交与盯市一律
       使用原始价，股数取整与最低佣金的经济口径与交易所名义价一致；
       没有 raw_* 列时退化为使用主列价
    7. 信号既可以是 'buy'/'sell'/'hold' 字符串（全仓进/全仓出），也可以是
       {'action': 'buy'|'sell', 'fraction': 0~1, 'target_weight': 0~1}
       映射（分批建仓 / 金字塔加仓 / 部分减仓）；买卖两侧都接受
       target_weight：买入加到目标权重，卖出把超配部分减到目标权重
    8. 除权除息（分红 / 送转 / 配股）只在原始价口径下记账：每个交易日撮合前
       按 ex_date 把现金分红计入现金、送转计入股数、配股扣减现金，权益始终为
       现金 + Σ(股数 × 原始收盘价)。信号/指标用的后复权价已含分红，禁止再
       叠加本事件表（双重计入）；未传事件表时行为完全不变

横截面（组合级）策略可通过 ``portfolio_strategy`` 入口接入：它一次性看到
全部标的，返回 {ts_code: 信号序列}，由内核与单标的信号合并后统一撮合。

共享数据结构（``Bar``/``RunContext``/``SignalIntent``/``AccountBook`` 等）与
风控闸门已下沉到 ``execution_types``，常量在 ``execution_constants``；本模块只
保留 ``EventBacktestRunner`` 与必要的导入。

兼容层：``_prepare_universe`` / ``_resolve_st_status`` / ``_resolve_st_for_date`` /
``_prepare_st_intervals`` / ``_resolve_st_intervals`` / ``_append_expired`` /
``_select_check_prices`` 七个入口只做转发，保留原因是测试与既有调用方按类名
直接引用；新代码请改用对应协作模块。``_schedule_pending_expiry`` 因无引用已删除。
"""

from __future__ import annotations

import bisect
import heapq
import math
from collections.abc import Mapping
from datetime import date
from typing import Any, Dict, List, Set, Tuple

import polars as pl
from loguru import logger

from src.backtest.costs.cost_model import CostModel
from src.backtest.engine.corporate_actions import (
    RIGHTS_POLICIES,
    CorporateActionSchedule,
)
from src.backtest.engine.dividend_tax import DividendTaxPolicy
from src.backtest.engine.execution_constants import (
    CASH_EPS,
    DEFAULT_BLOCKED_SELL_TTL_DAYS,
    DEFAULT_PENDING_TTL_DAYS,
    DEFAULT_POOLED_CASH,
)
from src.backtest.engine.execution_cost_calculator import ExecutionCostCalculator
from src.backtest.engine.execution_dates import build_date_index, to_trade_date
from src.backtest.engine.execution_types import (
    AccountBook,
    Bar,
    BarPrices,
    RiskAssemblyError,
    RiskDisabledWarning,  # noqa: F401  兼容层：测试与外部调用方从本模块导入
    RiskGate,
    RunContext,
    SignalIntent,
    StStatus,
    StStatusEntry,
)
from src.backtest.engine.fills import (
    DEFAULT_FILL_MODEL,
    DEFAULT_MAX_DAYS,
    DEFAULT_MAX_PARTICIPATION,
    FILL_MODEL_ALL_OR_NONE,
    FILL_MODEL_PARTIAL,
    FILL_MODELS,
    PartialOrder,
    daily_capacity_shares,
    daily_turnover_amount,
    participation_used,
    plan_fill,
)
from src.backtest.engine.input_contract import (
    BAR_CONTRACT,
    OUT_DATE,
    OUT_SIDE,
    OUT_TS_CODE,
    ROLE_ADV20,
    ROLE_ADV_VOLUME,
    ROLE_AMOUNT,
    ROLE_CATEGORY,
    ROLE_CLOSE,
    ROLE_DATE,
    ROLE_HIGH,
    ROLE_LOW,
    ROLE_OPEN,
    ROLE_PRE_CLOSE,
    ROLE_RAW_CLOSE,
    ROLE_RAW_OPEN,
    ROLE_TOTAL_MV,
    ROLE_TOTAL_MV_YI,
    ROLE_VOLUME,
    BacktestInputContractError,
    FrameContract,
    describe_contracts,
    validate_universe,
)
from src.backtest.engine.limit_table_rules import LimitTableRules
from src.backtest.engine.order_rejection_policy import OrderRejectionPolicy
from src.backtest.engine.pending_order_book import (
    PendingOrderBook,
    append_expired_record,
)
from src.backtest.engine.pooled_allocator import PooledAllocator
from src.backtest.engine.price_tick import resolve_price_tick, round_to_tick
from src.backtest.engine.result_builder import ResultBuilder
from src.backtest.engine.signal_assembler import SignalAssembler
from src.backtest.engine.st_status_resolver import StStatusResolver
from src.backtest.engine.universe_preprocessor import UniversePreprocessor
from src.backtest.performance.performance_analyzer import PerformanceAnalyzer
from src.core.market_rules import (
    ST_UNKNOWN_POLICY_DROP,
    ST_UNKNOWN_POLICY_KEEP,
    NoConstraintExecutionRules,
)
from src.risk import RiskEngine
from src.risk.execution_rules import ExecutionRules, finite_float


class EventBacktestRunner:
    """
    通用事件循环：多标的日频回测的唯一撮合实现。

    输入 universe 必须已完成指标预计算（策略按列名读取 ma_* / macd / rsi 等）。
    ``portfolio_strategy`` 可选，用于表达横截面/组合级策略（A11）。
    """

    def __init__(self, cost_model: CostModel, performance_analyzer: PerformanceAnalyzer,
                 risk_engine: RiskEngine | None = None,
                 on_missing_risk: str = 'fail_closed',
                 input_contract: FrameContract = BAR_CONTRACT,
                 price_basis: str = 'auto',
                 blocked_sell_ttl_days: int = DEFAULT_BLOCKED_SELL_TTL_DAYS,
                 limit_table: bool = False, constraints: str = 'full',
                 fill_model: str = DEFAULT_FILL_MODEL,
                 max_participation: float = DEFAULT_MAX_PARTICIPATION,
                 max_days: int = DEFAULT_MAX_DAYS):
        """
        Args:
            risk_engine: 风控规则集。None 时按 ``on_missing_risk`` 处置：
                'fail_closed'（默认）自动装配可交易性规则集，缺风控数据的
                订单逐笔拒单、不交易。
            on_missing_risk: 'fail_closed'（默认）/ 'adv_gate'（只装容量规则、
                缺涨跌停/停牌数据时放行）/ 'off'（完全跳过）。
            input_contract: 行情列契约，缺必需列即抛
                ``BacktestInputContractError``；换数据源只改契约列映射。
            price_basis: 'auto' / 'adjusted' / 'raw'，见 ``input_contract``。
            blocked_sell_ttl_days: 跌停/停牌卖不出时保留卖单 intent 的最大
                重试天数（3b），0 退回「当日作废」旧语义。
            limit_table: 是否改读 ``meta/limit/daily`` 新表（生产 pipeline
                由引擎层传入；默认 False 保持裸引擎 A 侧自算、不读盘）。
            constraints: 'full'（默认，涨跌停/停牌拦截开启）或 'none'
                （仅执行阶梯 R0–R2 对照用：关闭拦截，见
                ``NoConstraintExecutionRules``）。
            fill_model: 撮合模式。'all_or_none'（默认，整笔成交或整笔不成交，
                与改动前逐位一致）/ 'partial'（按当日可成交额 × 参与率上限
                切片，未成交部分转次日续做）。
            max_participation: 'partial' 模式下单日成交量占当日可成交额上限。
            max_days: 'partial' 模式下剩余委托最大存活交易日数，超过即撤单
                并计入结果的 ``unfilled``。
        """
        if blocked_sell_ttl_days < 0:
            raise ValueError(
                f'blocked_sell_ttl_days 必须 ≥ 0，实际 {blocked_sell_ttl_days}')
        if constraints not in ('full', 'none'):
            raise ValueError(f"constraints 必须是 'full' / 'none'，实际 {constraints!r}")
        if fill_model not in FILL_MODELS:
            raise ValueError(
                f"fill_model 必须是 {FILL_MODELS} 之一，实际 {fill_model!r}")
        if not 0 < max_participation <= 1:
            raise ValueError(
                f'max_participation 必须在 (0, 1]，实际 {max_participation}')
        if max_days < 1:
            raise ValueError(f'max_days 必须 ≥ 1，实际 {max_days}')
        self.fill_model = fill_model
        self.max_participation = float(max_participation)
        self.max_days = int(max_days)
        self.constraints = constraints
        self.cost_model = cost_model
        self.costs = ExecutionCostCalculator(cost_model)
        self.performance_analyzer = performance_analyzer
        self.results = ResultBuilder(performance_analyzer)
        self.risk_engine = risk_engine
        self.on_missing_risk = on_missing_risk
        # 裸引擎默认 A 侧自算（合成数据/单测不读盘）；生产 pipeline 显式
        # 打开后由 LimitTableRules 取 meta/limit/daily，并保留缺失行回退。
        self.limit_table = bool(limit_table)
        self.input_contract = input_contract
        self.price_basis = price_basis
        self.preprocess = UniversePreprocessor(input_contract, price_basis)
        self.signals = SignalAssembler(input_contract)
        self.blocked_sell_ttl_days = blocked_sell_ttl_days
        self.rejection = OrderRejectionPolicy(
            blocked_sell_ttl_days=blocked_sell_ttl_days)
        self.orders = PendingOrderBook(
            blocked_sell_ttl_days=blocked_sell_ttl_days,
            rejection=self.rejection,
            append_expired=self._append_expired)

    def run(self, universe: Dict[str, pl.DataFrame], strategies: Dict[str, Any],
            initial_capital: float = 1_000_000.0, lot_size: int = 100,
            industry_map: Dict[str, str] | None = None,
            industry_map_provider: Any = None,
            result_meta: Dict[str, Any] | None = None,
            st_status: StStatus | None = None,
            portfolio_strategy: Any | None = None,
            pending_ttl_days: int = DEFAULT_PENDING_TTL_DAYS,
            corporate_actions: CorporateActionSchedule | None = None,
            dividend_tax_rate: float | None = None,
            dividend_tax: DividendTaxPolicy | None = None,
            rights_policy: str = 'partial',
            pooled_cash: bool = DEFAULT_POOLED_CASH,
            cash_annual_rate: float = 0.0,
            tick_size: float | None = None) -> Dict[str, Any]:
        """
        执行回测并返回结果字典。

        结果固定包含：initial_capital / final_equity / total_return / trades /
        equity_curve / performance / risk_summary / rejected_orders /
        expired_orders / overwritten_orders / filtered_signals / positions /
        slow_path_strategies / st_unknown / st_unknown_bars。

        result_meta 里的键会合并进结果（如 strategy_name / strategy_names）。

        Args:
            portfolio_strategy: 横截面（组合级）策略对象，一次性看到全部标的。
                - 覆写 ``generate_signals_vectorized(universe)`` 时返回
                  {ts_code: 信号序列}，序列长度必须与该标的行数一致；
                - 只提供 ``generate_signal(universe_rows, index)`` 时按日兜底调用，
                  返回 {ts_code: 信号}，并计入 slow_path_strategies。
                它产出的信号优先于同标的的单标的策略信号。
            pending_ttl_days: 挂单在标的连续无行情行时的最大存活天数（默认 1），
                超过即作废（reason='pending_ttl'），避免复牌后按数月前信号成交。
            pooled_cash: 是否使用组合级共享现金池（默认 False，逐票等额分桶）。
                True 时初始资金一次性入池，卖出回款/分红/配股回到池中，
                目标权重相对组合总权益计算，用于「全市场单账户等权、
                月度再平衡」这类需要跨标的划转资金的组合策略。
            cash_annual_rate: 现金年化收益率（默认 0，不改变既有结果）。
                每个交易日按 ``cash_annual_rate/365`` 对现金余额计息。
            tick_size: 最小变动价位（元）覆盖。默认 None 表示按标的类型自动
                推断（股票 0.01、场内基金与债券 0.001，见 ``price_tick``），
                撮合价四舍五入到该价位后再进入成本与预算计算；行情价本身
                已是合法价位时取整为恒等变换，结果逐位不变。

        st_status 为 (标的名 → ST 三态) 映射：True=ST、False=明确非 ST、
        未出现在映射中=状态未知。未知标的涨跌停按板块默认幅度判定（与
        False 相同），只把结果的 st_unknown 置 True、fill_confidence 降为
        low，并逐条记入 st_unknown_bars——即回测侧策略为
        ``st_unknown_policy='keep'``（结果同名键可查）。选股/推荐侧默认
        ``'drop'``（fail-closed），两条路径口径不同源，引用结论须区分。
        场内基金（ETF / LOF / 分级）没有
        ST 概念，不受此影响：显式按非 ST 处理，不置 st_unknown、不降级
        fill_confidence，涨跌停按基金自身规则（10% / 科创板·创业板 ETF 20%）。

        universe 价格口径（双价格列契约）：
            - open/high/low/close 为指标与收益计算用价（DataFetcher hfq 出口
              即为后复权价）；
            - 若携带 raw_open / raw_close（hfq 出口自动保留的原始价），
              涨跌停判定与成交/盯市一律使用原始价——交易所规则定义在原始价上，
              且整手取整与最低佣金必须落在名义价上（A16）；两列必须成对出现；
            - 无 raw_* 列时视为原始价输入（如 TDX 本地数据），直接用主列判定。

        除权除息（``corporate_actions``）：
            只在**原始价**口径下启用（成交/盯市本来就是原始价）。传入事件表后，
            每个交易日在撮合前按 ``ex_date ≤ 当日`` 的顺序记账：现金分红入现金、
            送转加股数、配股扣现金。**禁止**在 hfq 价格序列上再叠加本事件表，
            否则分红会被计入两次。未传事件表时行为与此前完全一致。
        """
        if pending_ttl_days < 0:
            raise ValueError(f"pending_ttl_days 必须 ≥ 0，实际 {pending_ttl_days}")
        if dividend_tax_rate is not None and not 0.0 <= dividend_tax_rate <= 1.0:
            raise ValueError(f"dividend_tax_rate 必须在 [0, 1]，实际 {dividend_tax_rate}")
        if dividend_tax is not None and not isinstance(dividend_tax, DividendTaxPolicy):
            dividend_tax = DividendTaxPolicy.from_mapping(dividend_tax)
        if dividend_tax is not None:
            dividend_tax.validate()
        elif dividend_tax_rate is None:
            # 未显式给税率也没给策略：默认按政策原文分档（个股 20/10/0，基金免税）
            dividend_tax = DividendTaxPolicy()
        if rights_policy not in RIGHTS_POLICIES:
            raise ValueError(f"rights_policy 必须是 {RIGHTS_POLICIES} 之一，实际 {rights_policy!r}")

        prepared_data = self._prepare_universe(universe, strategies, portfolio_strategy)
        # 空 universe / 无标的配置策略时 _prepare_universe 返回 None，提前返回
        if prepared_data is None:
            return {}
        prepared, column_data, resolved_by_code = prepared_data
        codes = list(column_data.keys())

        # ST 三态：True=ST、False=明确非 ST、未提供/区间外=未知（按板块默认判定）
        st_status, st_unknown = self._resolve_st_status(codes, st_status)

        # 信号批量预生成：每个标的只调用一次向量化策略接口，主循环退化为
        # 数组下标取值，消除 N_days × N_symbols 次逐行策略调用与行 dict 组装。
        # 降级路径必须留痕（slow_path_strategies + 聚合 warning）
        signal_columns, slow_path_strategies = self.signals.build(
            codes, strategies, prepared, column_data, portfolio_strategy)

        # 一次性建立按日期对齐的 (活跃标的, 行号) 平行数组，主循环按下标直取
        day_codes, day_positions, sorted_dates = build_date_index(
            column_data, self.input_contract.column(ROLE_DATE))
        # A11：只在存在数据空洞时构建行情日索引。全域覆盖（每个标的每天都
        # 有行情）时挂单必然在下一交易日撮合，不可能因 TTL 过期，索引、堆、
        # bisect 全部跳过，避免给最常见的完整面板增加 O(总 bar) 准备开销。
        n_codes = len(column_data)
        full_coverage = bool(day_codes) and all(
            len(codes_on_day) == n_codes for codes_on_day in day_codes)
        code_days: Dict[str, List[int]] | None = None
        if not full_coverage:
            sparse_days: Dict[str, List[int]] = {}
            for day_index, codes_on_day in enumerate(day_codes):
                for code in codes_on_day:
                    sparse_days.setdefault(code, []).append(day_index)
            code_days = sparse_days
        # A11：ST 区间只解析一次日期并预排序；重叠区间退回原线性路径
        st_intervals, st_starts = StStatusResolver.prepare_intervals(st_status)

        # 各标的的列引用预先解析成元组，主循环内不再重复做 dict.get。
        # 列名一律来自 input_contract（换源只改契约，内核不含列名字面量）。
        bar_columns = {
            code: self._resolve_bar_series(column_data[code], resolved_by_code[code])
            for code in codes
        }

        # P0-1：把「本次回测是否真的用了分档滑点」写进结果，杜绝静默兜底。
        # 缺输入时个股一律落 30bp 保守档、ETF 落 2bp 兜底档，净值仍可算出但
        # 与成本模型口径不一致；调用方必须能从结果里看到这一点。
        cost_inputs = self._describe_slippage_inputs(column_data)
        meta = dict(result_meta or {})
        meta.setdefault('cost_inputs', cost_inputs)
        if not cost_inputs['tiered_symbols']:
            # 结果里的 cost_inputs.tiered_symbols / fallback_note 是机器可读的
            # 显式降级标记（比日志更可靠）；日志降为 debug，避免每轮回测刷屏
            # 给高频批量回测/基准测试带来可观的 I/O 开销。
            logger.debug(
                "本次回测无标的提供分档滑点输入，已按保守兜底档计费；"
                "详见结果 cost_inputs"
            )

        rules, book, gate = self._create_execution_context(
            codes, strategies, initial_capital, industry_map, lot_size,
            portfolio_strategy, pooled_cash=pooled_cash,
            track_lots=bool(dividend_tax is not None
                            and dividend_tax.mode == 'holding_period'),
        )
        # A1：兜底装配了 ADV 容量规则时，必须确认 ADV 真的可用；否则闸门形同
        # 虚设（每笔都因缺数拒单），与其让回测空跑，不如明确报错。
        self._require_adv_inputs(gate, column_data)
        ctx = self._init_run_context(codes, rules, book, gate, lot_size,
                                     pending_ttl_days, corporate_actions,
                                     float(dividend_tax_rate or 0.0), rights_policy,
                                     cash_annual_rate=cash_annual_rate,
                                     code_days=code_days,
                                     dividend_tax_policy=dividend_tax,
                                     tick_size=tick_size)

        loop = self._run_trading_loop(
            ctx=ctx, sorted_dates=sorted_dates, day_codes=day_codes,
            day_positions=day_positions, column_data=column_data,
            bar_columns=bar_columns, st_status=st_status,
            signal_columns=signal_columns,
            st_intervals=st_intervals, st_starts=st_starts,
            industry_map_provider=industry_map_provider,
        )
        # 区间模式下，区间外日期仍为未知；loop 内逐 bar 判定并回传该标记
        loop_st_unknown, st_unknown_bars = loop
        st_unknown = loop_st_unknown or st_unknown

        return self.results.build(
            initial_capital=initial_capital, ctx=ctx,
            slow_path_strategies=slow_path_strategies,
            st_unknown=st_unknown,
            st_unknown_bars=st_unknown_bars,
            result_meta=meta,
        )

    def _resolve_bar_series(
        self, cols: Dict[str, list], resolved: Dict[str, str],
    ) -> tuple:
        """按契约解析出的列名取 bar 序列，顺序由调用方（_run_trading_loop）约定。"""
        def get(role: str) -> list | None:
            column = resolved.get(role)
            return cols.get(column) if column else None

        return (cols[resolved[ROLE_CLOSE]], get(ROLE_OPEN), get(ROLE_HIGH),
                get(ROLE_LOW), get(ROLE_VOLUME), get(ROLE_RAW_OPEN),
                get(ROLE_RAW_CLOSE),
                # 前四项是派生列，键名固定为语义角色（不是源列名）；
                # 末项 pre_close 是可选输入列（交易所前收盘）
                cols.get(ROLE_ADV_VOLUME), cols.get(ROLE_ADV20),
                cols.get(ROLE_TOTAL_MV_YI), cols.get(ROLE_CATEGORY),
                get(ROLE_PRE_CLOSE))

    def _require_adv_inputs(self, gate: RiskGate,
                            column_data: Dict[str, Dict[str, list]]) -> None:
        """A1：ADV 闸门生效但全市场没有可用 ADV 时，拒绝继续而不是空跑。"""
        if not gate.assembled_by_default:
            return
        usable = any(
            any(value is not None and value > 0
                for value in (cols.get(ROLE_ADV_VOLUME) or ()))
            for cols in column_data.values()
        )
        if usable:
            return
        raise RiskAssemblyError(
            '风控未装配规则，内核已默认启用可交易性/容量闸门，但本次行情没有任何'
            '标的提供可用 ADV（adv_volume 全为空/0）：无法执行 20 日 ADV 参与率'
            '与单日成交量占比限制，拒绝在容量约束缺失下继续回测。'
            '请提供 volume 列，或显式传 risk_engine，'
            "或确认对照实验后设 on_missing_risk='off'"
        )

    @staticmethod
    def _describe_slippage_inputs(
        column_data: Dict[str, Dict[str, list]],
    ) -> Dict[str, Any]:
        """汇总本次回测的分档滑点输入覆盖情况（供结果审计）。

        ETF/LOF 看 ``adv20``（成交额，元），个股看 ``total_mv_yi``（市值，亿元）。
        两者都缺的标的会走 cost_model 的兜底档，必须显式列出而不是静默通过。
        另单独列出冲击成本的 ADV 覆盖情况（V-36）：``adv20`` 同时是
        ``impact_coef`` 的参与率分母，缺列的标的冲击项恒为 0，不能靠日志发现。
        """
        tiered: List[str] = []
        fallback: List[str] = []
        impact_covered: List[str] = []
        impact_missing: List[str] = []
        for code, cols in column_data.items():
            adv20 = cols.get(ROLE_ADV20) or []
            mv = cols.get(ROLE_TOTAL_MV_YI) or []
            is_fund = CostModel._is_fund(code)
            usable = any(v is not None and v > 0 for v in (adv20 if is_fund else mv))
            (tiered if usable else fallback).append(code)
            has_adv = any(v is not None and v > 0 for v in adv20)
            (impact_covered if has_adv else impact_missing).append(code)
        return {
            'tiered_symbols': tiered,
            'fallback_symbols': fallback,
            'tiered_count': len(tiered),
            'fallback_count': len(fallback),
            'impact_adv20_symbols': impact_covered,
            'impact_missing_symbols': impact_missing,
            'impact_note': ('冲击成本参与率分母 = adv20（20 日均成交额，元，lag1）；'
                            '默认 impact_coef=0（冲击已含在滑点内，2026-11-23 核对结论），'
                            '仅显式传入 >0 时才追加该项；2026-11-12 的 0.015 默认值已作废'),
            'impact_missing_note': (
                '这些标的缺 adv20（面板无 amount 列或整段为空）：冲击项恒为 0，'
                '按 CostModel.impact_rate 的既定选择不抛错' if impact_missing else None),
            'input_columns': ['adv20 (amount, 元, shift 1)',
                              'total_mv_yi (总市值, 亿元, shift 1)',
                              'category (品种标签)'],
            'lag_bars': 1,
            'note': ('分档输入按 t-1 收盘可得信息构造；t 日开盘成交不使用'
                     '当日 amount / 收盘市值，避免前视偏差'),
            'fallback_note': (
                '缺输入：个股按小盘 30bp、ETF 按 params.slippage 兜底档计费，'
                '与 cost_model 的流动性分档口径不一致，回测净值不可直接用于决策'
                if fallback else None),
        }

    # ------------------------------------------------------------------
    # run() 编排子步骤
    # ------------------------------------------------------------------

    def _create_execution_context(self, codes: List[str], strategies: Dict[str, Any],
                                  initial_capital: float, industry_map: Any,
                                  lot_size: int,
                                  portfolio_strategy: Any | None,
                                  pooled_cash: bool = DEFAULT_POOLED_CASH,
                                  track_lots: bool = False) -> tuple[ExecutionRules, AccountBook, RiskGate]:
        """创建撮合规则、账户账本与风控闸门。"""
        # 生产 pipeline 打开 limit_table 后默认读 meta/limit/daily；表缺失行
        # 由 LimitTableRules 回退 A 侧自算。裸引擎保持 A 侧，避免单测读盘。
        rules: ExecutionRules
        if self.constraints == 'none':
            # 执行阶梯 R0–R2：涨跌停/停牌拦截尚未开启（对照实验专用）
            rules = NoConstraintExecutionRules(lot_size=lot_size)
        elif getattr(self, 'limit_table', False):
            rules = LimitTableRules(lot_size=lot_size)
        else:
            rules = ExecutionRules(lot_size=lot_size)
        # 现金桶只分配给会产生活跃信号的标的：universe 里加载了但没配策略的
        # "哑标的"若参与 initial_capital / len(codes) 的等额切分，其份额全程
        # 闲置，冻结比例恰等于无策略标的占比（20 只里只有 5 只配策略 → 75%
        # 本金不动），净值曲线被压成近水平线、最大回撤被压低。
        # 组合级策略覆盖全部标的，因此其现金桶分配给 universe 全量。
        if portfolio_strategy is not None:
            active_codes = list(codes)
        else:
            active_codes = [c for c in codes if c in strategies]
        book = AccountBook(initial_capital, active_codes, industry_map,
                           pooled_cash=pooled_cash, track_lots=track_lots)
        gate = RiskGate(self.risk_engine, industry_map, self.on_missing_risk)
        return rules, book, gate

    def _init_run_context(self, codes: List[str], rules: ExecutionRules,
                          book: AccountBook, gate: RiskGate, lot_size: int,
                          pending_ttl_days: int,
                          corporate_actions: CorporateActionSchedule | None = None,
                          dividend_tax_rate: float = 0.0,
                          rights_policy: str = 'partial',
                          cash_annual_rate: float = 0.0,
                          code_days: Dict[str, List[int]] | None = None,
                          dividend_tax_policy: DividendTaxPolicy | None = None,
                          tick_size: float | None = None) -> RunContext:
        """初始化挂单、前收盘、成交与权益曲线等可变状态。

        A11：同时把除权事件一次性装入按 ex_date 排序的最小堆，主循环每日
        只弹出到期事件，不再 ``for code in schedule.codes()`` 全量扫描。
        """
        ctx = RunContext(
            book=book, gate=gate, rules=rules, cost_model=self.cost_model,
            lot_size=lot_size,
            equity_curve=[],
            trades=[],
            rejected_orders=[],
            expired_orders=[],
            overwritten_orders=[],
            filtered_signals=[],
            pending=dict.fromkeys(codes),
            pending_age=dict.fromkeys(codes, 0),
            prev_close=dict.fromkeys(codes),
            prev_raw_close=dict.fromkeys(codes),
            pending_ttl_days=pending_ttl_days,
            st_unknown_bars=[],
            corporate_actions=corporate_actions if not corporate_actions or not corporate_actions.is_empty() else None,
            dividend_tax_rate=dividend_tax_rate,
            dividend_tax_policy=dividend_tax_policy,
            rights_policy=rights_policy,
            corporate_action_cursor={},
            corporate_action_log=[],
            pending_heap=[],
            pending_scheduled_expiry={},
            code_days=code_days,
            corporate_action_heap=[],
            blocked_orders=[],
            blocked_days={},
            blocked_by={},
            scaled_buy_orders=0,
            buy_scale_sum=0.0,
            position_snapshots=[],
            cash_annual_rate=cash_annual_rate,
            tick_size_override=(float(tick_size) if tick_size is not None else None),
            fill_model=self.fill_model,
            max_participation=self.max_participation,
            max_days=self.max_days,
        )
        if ctx.corporate_actions is not None:
            events_by_code = (
                (ev_code, event)
                for ev_code in ctx.corporate_actions.codes()
                for event in ctx.corporate_actions.events_for(ev_code)
            )
            for seq, (code, event) in enumerate(events_by_code):
                heapq.heappush(
                    ctx.corporate_action_heap,
                    (event.ex_date, seq, code, event),
                )
        return ctx

    def _prepare_universe(
        self, universe: Dict[str, pl.DataFrame], strategies: Dict[str, Any],
        portfolio_strategy: Any | None = None,
    ) -> tuple[Dict[str, pl.DataFrame], Dict[str, Dict[str, list]],
               Dict[str, Dict[str, str]]] | None:
        """委托 ``UniversePreprocessor.prepare_universe``（保留同名入口）。"""
        return self.preprocess.prepare_universe(
            universe, strategies, portfolio_strategy)

    @staticmethod
    def _resolve_st_status(
        codes: List[str], st_status: StStatus | None,
    ) -> tuple[StStatus, bool]:
        """委托 ``StStatusResolver.resolve_status``（保留同名入口）。"""
        return StStatusResolver.resolve_status(codes, st_status)

    @staticmethod
    def _resolve_st_for_date(value: StStatusEntry, trade_date: Any) -> bool | None:
        """委托 ``StStatusResolver.resolve_for_date``（测试直接引用的兼容入口）。"""
        return StStatusResolver.resolve_for_date(value, trade_date)

    @staticmethod
    def _prepare_st_intervals(
        st_status: StStatus,
    ) -> tuple[Dict[str, List[Tuple[date, date | None, bool]]], Dict[str, List[date]]]:
        """委托 ``StStatusResolver.prepare_intervals``（测试直接引用的兼容入口）。"""
        return StStatusResolver.prepare_intervals(st_status)

    @staticmethod
    def _resolve_st_intervals(starts: List[date],
                              intervals: List[Tuple[date, date | None, bool]],
                              day: date | None) -> bool | None:
        """委托 ``StStatusResolver.resolve_intervals``（测试直接引用的兼容入口）。"""
        return StStatusResolver.resolve_intervals(starts, intervals, day)

    @staticmethod
    def _daily_suspended_codes(codes: List[str],
                               positions: List[int],
                               column_data: Dict[str, Dict[str, list]],
                               volume_column: str) -> Set[str]:
        """当日停牌集合：成交量为 None / NaN / inf / 非数值 / ≤0 的标的。

        positions 与 codes 按下标对齐，由 _build_date_index 预先生成；
        判定与撮合侧同源（ExecutionRules._is_suspended）。

        G14：判定依赖 volume 字段质量，策略是 fail-closed（宁可当日不成交，
        也不凭空成交）。volume 整列为空或补 0 时会把正常交易日误判为停牌，
        该风险由上游数据质量层（K 线校验/停牌行保留）负责，本内核不做二次
        推断；需要精确停牌日时以 ``meta/limit/daily`` 的 ``suspended`` 列为准。
        """
        suspended: Set[str] = set()
        for code, pos in zip(codes, positions, strict=True):
            volume_col = column_data[code].get(volume_column)
            volume = volume_col[pos] if volume_col is not None else None
            if ExecutionRules._is_suspended(volume):
                suspended.add(code)
        return suspended

    @staticmethod
    def _normalize_signal(signal: Any) -> SignalIntent | None:
        """把策略输出归一为 SignalIntent；'hold'/None/无法识别返回 None。

        字符串 'buy'/'sell' 为状态型信号（explicit=False）；映射
        {'action': 'buy'|'sell', 'fraction': 0~1, 'target_weight': 0~1}
        为显式意图（explicit=True），允许加仓、部分减仓与减到目标权重（A12）。
        """
        if isinstance(signal, SignalIntent):
            return signal
        if isinstance(signal, str):
            if signal == 'buy':
                return SignalIntent('buy')
            if signal == 'sell':
                return SignalIntent('sell')
            return None
        if not isinstance(signal, Mapping):
            return None

        action = signal.get('action')
        if action not in ('buy', 'sell'):
            return None

        fraction = finite_float(signal.get('fraction', 1.0))
        if fraction is None or not 0 < fraction <= 1:
            raise ValueError(f"信号 fraction 必须在 (0, 1]，实际 {signal.get('fraction')!r}")

        target = signal.get('target_weight')
        if target is not None:
            target = finite_float(target)
            if target is None or not 0 <= target <= 1:
                raise ValueError(
                    f"信号 target_weight 必须在 [0, 1]，实际 {signal.get('target_weight')!r}"
                )

        return SignalIntent(action, fraction, target, explicit=True)

    @staticmethod
    def _record_signal(
        ctx: RunContext, *, code: str, date: Any, pos: int,
        signal_columns: Dict[str, list], day_index: int = -1,
    ) -> None:
        """把当日信号写入挂单；被持仓状态过滤的信号记入 filtered_signals。

        - 状态型字符串信号（explicit=False）按持仓预过滤：持仓期间持续 buy、
          空仓期间持续 sell 不构成新委托，避免逐 bar 派单产生数千条无效日志；
        - 显式映射信号（explicit=True）允许持仓上加仓、持仓上部分减仓；
        - 被过滤的信号不再静默丢弃，逐条记入 filtered_signals（A13），
          可据此区分"策略未发信号"与"信号被持仓过滤"；
        - 挂单被新意图覆盖时记入 overwritten_orders（A20：不再混入
          expired_orders 污染作废统计）。
        """
        signals = signal_columns.get(code)
        if signals is None:
            return
        if pos < 0 or pos >= len(signals):
            # A6：信号列与行情行序本应等长，越界说明上游 build 出错，
            # 记录后跳过该 bar，避免 IndexError 中断整次回测
            logger.warning(
                "{} 在 {} 的信号下标 {} 越界（信号长度 {}），已跳过该 bar",
                code, date, pos, len(signals),
            )
            return

        intent = EventBacktestRunner._normalize_signal(signals[pos])
        if intent is None:
            return

        position = ctx.book.position(code)
        if intent.action == 'buy' and position > 0 and not intent.explicit:
            ctx.filtered_signals.append({
                OUT_DATE: date, OUT_TS_CODE: code, OUT_SIDE: 'buy',
                'reason': 'already_holding', 'qty': 0,
            })
            return
        if intent.action == 'sell' and position == 0:
            ctx.filtered_signals.append({
                OUT_DATE: date, OUT_TS_CODE: code, OUT_SIDE: 'sell',
                'reason': 'no_position', 'qty': 0,
            })
            return

        old = ctx.pending.get(code)
        if old is not None and old != intent:
            ctx.overwritten_orders.append({
                OUT_DATE: date, OUT_SIDE: old.action, OUT_TS_CODE: code,
                'reason': 'overwritten', 'qty': 0,
                'replaced_by': intent.action,
            })
        ctx.pending[code] = intent
        ctx.pending_age[code] = 0
        # G11：状态型 sell 信号每天都会重复出现，若每根 bar 都清空受阻计数，
        # ``blocked_sell_ttl_days`` 永远不会触发。只有「新意图与受阻挂单不同」
        # 时才重置计数；同一笔卖单被次日信号原样重复确认时保留重试天数。
        same_blocked_sell = (
            intent.action == 'sell'
            and code in ctx.blocked_days
            and old is not None and old == intent
        )
        if not same_blocked_sell:
            PendingOrderBook.clear_block_tracking(ctx, code)
        PendingOrderBook.schedule_expiry(ctx, code, day_index)

    def _apply_corporate_actions(self, ctx: RunContext, trade_day: Any) -> None:
        """在当日撮合前记账所有已到除权日的事件。

        - 以 ``ex_date ≤ 当日`` 为到期条件：除权日落在非交易日或标的当日完全
          无行情行（数据空洞）时，顺延到下一个回测交易日记账，不会漏记；
        - 权益归属按「记账时点的持仓」判定：除权日当天新买入（撮合在记账之后）
          不享有本次分红/送转，记录日持有者才享有；
        - 持仓为 0 的标的只推进游标，不产生日志，避免后续买入被旧事件误伤。
        """
        if ctx.corporate_actions is None:
            return
        day = to_trade_date(trade_day)
        if day is None:
            return
        # A11：只弹出 ex_date ≤ 当日的事件；除权日落在非交易日或标的当日无
        # 行情行时自然顺延到下一个回测交易日，语义与旧游标实现一致。
        heap = ctx.corporate_action_heap
        while heap and heap[0][0] <= day:
            _ex_date, _seq, code, event = heapq.heappop(heap)
            if ctx.book.position(code) <= 0:
                continue
            record = ctx.book.apply_corporate_action(
                code,
                cash_per_share=event.cash_per_share,
                share_ratio=event.share_ratio,
                rights_ratio=event.rights_ratio,
                rights_price=event.rights_price,
                tax_rate=ctx.dividend_tax_rate,
                tax_policy=ctx.dividend_tax_policy,
                ex_date=event.ex_date,
                is_fund=event.is_fund,
                rights_policy=ctx.rights_policy,
            )
            record.update({OUT_DATE: trade_day, 'ex_date': event.ex_date})
            ctx.corporate_action_log.append(record)

    def _run_trading_loop(
        self, *, ctx: RunContext, sorted_dates: List[Any],
        day_codes: List[List[str]], day_positions: List[List[int]],
        column_data: Dict[str, Dict[str, list]],
        bar_columns: Dict[str, tuple],
        st_status: StStatus, signal_columns: Dict[str, list],
        st_intervals: Dict[str, List[Tuple[date, date | None, bool]]] | None = None,
        st_starts: Dict[str, List[date]] | None = None,
        industry_map_provider: Any = None,
    ) -> tuple[bool, List[Tuple[str, Any]]]:
        """逐日推进主循环：执行挂单、记账信号、更新 prev_close/盯市价、追加权益。

        Returns:
            (是否出现按日期无法判定 ST 状态的 bar, 逐条 (标的, 日期) 审计记录)
        """
        st_unknown_seen = False
        st_intervals = st_intervals or {}
        st_starts = st_starts or {}
        has_st_intervals = bool(st_intervals)
        prev_interest_day: date | None = None
        for day_index, trade_day in enumerate(sorted_dates):
            codes_today = day_codes[day_index]
            positions_today = day_positions[day_index]
            # 逐日 PIT：当日归属只覆盖当日有行情的标的（部分更新），未活跃的
            # 持仓保留最近一次已知归属；provider=None 时整段跳过、行为不变。
            if industry_map_provider is not None:
                day_map = industry_map_provider(trade_day, codes_today)
                ctx.book.update_industry_map(day_map)
                ctx.gate.update_industry_map(day_map)
            # 记录层钩子：仅统计当日是否有成交，用于收盘持仓快照
            trades_before_day = len(ctx.trades)
            # 现金计息：按上一交易日收盘现金余额、按**自然日间隔**计提（年化/365 × 天数）。
            # 2026-11-24 修正：原实现每个交易日只计 1/365，周末与节假日不计息，
            # 1.5% 年化实得约 1.04%（252/365）。首日无上一交易日，不计息。
            prev_interest_day = self._accrue_cash_interest(
                ctx, trade_day, prev_interest_day)
            # A11：日期解析从每 bar 一次降到每日一次；无区间表时完全跳过
            st_day = to_trade_date(trade_day) if has_st_intervals else None
            # 除权除息必须在当日撮合之前记账：除权日开盘价已扣权，且送转新增
            # 的股数在当日卖出时必须已经计入持仓（记录日持有者才享有权益）
            self._apply_corporate_actions(ctx, trade_day)
            # 当日停牌集合只在启用风控时构造：NoSuspendedTrade 规则需要它，
            # 未启用风控时该集合无消费方，避免给默认路径增加 O(N_symbols/日) 开销
            suspended_today = (
                self._daily_suspended_codes(
                    codes_today, positions_today, column_data,
                    self.input_contract.column(ROLE_VOLUME))
                if ctx.gate.risk_engine is not None else None
            )

            # A8/A11：标的当日无行情行时挂单顺延，超过 TTL 作废。
            # 旧实现每天遍历 ctx.pending 的全部槽位（O(D×N) 且多数为空），
            # 现在只弹出当日到期的堆条目，空槽完全不参与。
            self.orders.expire_due(ctx, day_index, trade_day)

            # 池模式：同日跨标的资金预分配。只在 combo 现金池下对 target_weight
            # 买单生成缺口预算，买入腿推迟到全部卖出腿执行完之后按统一比例缩量，
            # 避免前序买单按代码序先吃光现金、后序买单整笔作废（等权被破坏）。
            # 非池模式返回 None，主循环与信号记账顺序保持改动前的单趟路径。
            pooled_desired = PooledAllocator.prescan_target_buys(
                ctx, codes_today, positions_today, bar_columns)
            deferred_buys: List[Tuple[str, int, Bar]] = []

            for code, pos in zip(codes_today, positions_today, strict=True):
                if self._process_code_bar(
                        ctx, code=code, pos=pos, trade_day=trade_day,
                        day_index=day_index,
                        has_st_intervals=has_st_intervals,
                        st_intervals=st_intervals, st_starts=st_starts,
                        st_status=st_status, st_day=st_day,
                        bar_columns=bar_columns,
                        pooled_desired=pooled_desired,
                        suspended_today=suspended_today,
                        signal_columns=signal_columns,
                        deferred_buys=deferred_buys):
                    st_unknown_seen = True

            # 全部卖出腿执行完之后再下 deferred 买单：按池余额 / 总缺口统一缩量
            if deferred_buys:
                self._execute_deferred_pooled_buys(
                    ctx, deferred=deferred_buys, desired=pooled_desired or {},
                    date=trade_day, day_index=day_index,
                    signal_columns=signal_columns)

            # A10：total_equity 改为增量维护，O(1)；盘后追加权益与持仓快照
            self._settle_day(ctx, trade_day, trades_before_day)

        return st_unknown_seen, ctx.st_unknown_bars

    def _process_code_bar(
        self, ctx: RunContext, *, code: str, pos: int, trade_day: Any,
        day_index: int, has_st_intervals: bool,
        st_intervals: Dict[str, List[Tuple[date, date | None, bool]]],
        st_starts: Dict[str, List[date]], st_status: StStatus,
        st_day: date | None, bar_columns: Dict[str, tuple],
        pooled_desired: Dict[str, float] | None,
        suspended_today: Set[str] | None,
        signal_columns: Dict[str, list],
        deferred_buys: List[Tuple[str, int, Bar]],
    ) -> bool:
        """处理单标的当日 bar：ST 解析、挂单执行、信号记账与前收/盯市。

        返回该 bar 的 ST 状态是否未知（调用方据此置 st_unknown_seen）。
        """
        st_unknown_bar = False
        # 行情列已在 run() 中按标的一次性解析为 bar_columns[code] 元组；
        # 统一归一为有限 float，再按需构建 Bar（无挂单时不构造）
        prices = self._extract_bar_prices(bar_columns[code], pos)
        close_price = prices.close_price
        raw_close = prices.raw_close

        # 区间模式走预排序 + 二分（A11）；静态三态与重叠区间走原线性路径。
        # 无区间表时热路径只多一次 bool 判断，不增加 dict 查找。
        intervals = st_intervals.get(code) if has_st_intervals else None
        if intervals is not None:
            is_st = StStatusResolver.resolve_intervals(
                st_starts[code], intervals, st_day)
        else:
            is_st = StStatusResolver.resolve_for_date(
                st_status.get(code), trade_day)
        if is_st is None:
            st_unknown_bar = True
            # A14：保留 (标的, 日期)，可审计哪些 bar 的涨跌停判定不可信
            ctx.st_unknown_bars.append((code, trade_day))

        pending_intent = ctx.pending.get(code)
        # partial 模式：即使当日没有新挂单，只要还有未成交的剩余委托，
        # 也要在该标的的下一根 bar 上继续撮合
        has_partial = (ctx.fill_model == FILL_MODEL_PARTIAL
                       and ctx.partial_orders.get(code) is not None)
        # 池模式 target_weight 买单：本笔推迟到全部卖出腿执行后统一缩量。
        # 信号记账也随之推迟（_execute_pending 会清空挂单槽位，若先记
        # 次日信号再执行今日买单，会把新挂单误清成 None）。
        # partial 模式不走同日池预分配，剩余委托按自身的续做节奏撮合。
        defer_buy = (ctx.fill_model == FILL_MODEL_ALL_OR_NONE
                     and pending_intent is not None
                     and pooled_desired is not None
                     and code in pooled_desired)
        if pending_intent is not None or has_partial:
            bar = self._build_bar(
                ctx, code, prices, is_st, suspended_today)
            if defer_buy:
                deferred_buys.append((code, pos, bar))
            else:
                self._execute_pending(
                    ctx, code=code, date=trade_day, bar=bar,
                    day_index=day_index,
                )

        # 策略基于当日数据生成信号，延迟到该标的下一个交易日执行；
        # 信号已在主循环前按行序批量生成，此处仅按下标查表
        if not defer_buy:
            self._record_signal(
                ctx, code=code, date=trade_day, pos=pos,
                signal_columns=signal_columns, day_index=day_index,
            )

        # close 缺失 / NaN / inf / ≤0 时，挂单已在 _execute_pending 里过期；
        # 此处不更新 prev_close / book.mark，保留上一个有效值
        if close_price is None or close_price <= 0:
            return st_unknown_bar
        ctx.prev_close[code] = close_price
        ctx.prev_raw_close[code] = (
            raw_close if raw_close is not None else close_price)
        # A16：有原始价时按原始价盯市，与原始价成交的现金记账保持同一口径
        ctx.book.mark(code, raw_close if raw_close is not None else close_price)
        return st_unknown_bar

    @staticmethod
    def _extract_bar_prices(bar_row: tuple, pos: int) -> BarPrices:
        """A24：把单 bar 的行情值统一归一到有限 float，供构建 Bar 与盯市使用。

        字符串/Decimal/NaN/inf 不再在后续比较或费用计算中抛 TypeError；
        open 是契约必需列，值缺失（如除权日）保留 None，由 price_missing
        显式作废，不回填 close。
        """
        (close_col, open_col, high_col, low_col, volume_col, raw_open_col,
         raw_close_col, adv_col, adv20_col, mv_yi_col, category_col,
         pre_close_col) = bar_row
        return BarPrices(
            close_price=finite_float(close_col[pos]),
            open_price=finite_float(open_col[pos]),
            high=finite_float(high_col[pos]) if high_col is not None else None,
            low=finite_float(low_col[pos]) if low_col is not None else None,
            volume=finite_float(volume_col[pos]) if volume_col is not None else None,
            adv_volume=finite_float(adv_col[pos]) if adv_col is not None else None,
            raw_open=(finite_float(raw_open_col[pos])
                      if raw_open_col is not None else None),
            raw_close=(finite_float(raw_close_col[pos])
                       if raw_close_col is not None else None),
            # 分档输入只在真正要撮合的 bar 上求值；列不存在时为 None，
            # 热路径与热路径成本模型均跳过
            adv20=(finite_float(adv20_col[pos])
                   if adv20_col is not None else None),
            total_mv_yi=(finite_float(mv_yi_col[pos])
                         if mv_yi_col is not None else None),
            category=(category_col[pos]
                      if category_col is not None else None),
            # 交易所前收盘（除权调整后）优先用于涨跌停判定，
            # 避免除权日把跳空误判成跌停；缺失时判定层回退上一收盘
            pre_close=(finite_float(pre_close_col[pos])
                       if pre_close_col is not None else None),
        )

    @staticmethod
    def _build_bar(ctx: RunContext, code: str, prices: BarPrices,
                   is_st: bool | None, suspended: Set[str] | None) -> Bar:
        """用已归一的价格与账户前收构建当日 Bar（无副作用）。"""
        return Bar(
            open_price=prices.open_price, high=prices.high, low=prices.low,
            close=prices.close_price, volume=prices.volume,
            raw_open=prices.raw_open, raw_close=prices.raw_close,
            prev_close=ctx.prev_close.get(code),
            prev_close_raw=ctx.prev_raw_close.get(code),
            is_st=is_st, suspended=suspended,
            adv_volume=prices.adv_volume, adv20=prices.adv20,
            total_mv_yi=prices.total_mv_yi, category=prices.category,
            pre_close=prices.pre_close,
        )

    @staticmethod
    def _accrue_cash_interest(ctx: RunContext, trade_day: Any,
                              prev_interest_day: date | None) -> date | None:
        """现金计息：按上一交易日收盘现金、按自然日间隔计提（年化/365×天数）。

        首日无上一交易日不计息；返回更新后的计息基准日。
        """
        if not ctx.cash_annual_rate:
            return prev_interest_day
        interest_day = to_trade_date(trade_day)
        if prev_interest_day is not None and interest_day is not None:
            gap = (interest_day - prev_interest_day).days
            if gap > 0:
                ctx.book.accrue_cash(ctx.cash_annual_rate / 365.0 * gap)
        return interest_day if interest_day is not None else prev_interest_day

    @staticmethod
    def _settle_day(ctx: RunContext, trade_day: Any,
                    trades_before_day: int) -> None:
        """盘后结算：追加当日权益，并在有成交时冻结收盘持仓快照。

        快照只读取账本状态，不参与撮合、成本与净值计算。
        """
        equity = ctx.book.total_equity()
        ctx.equity_curve.append({OUT_DATE: trade_day, 'equity': equity})
        if len(ctx.trades) != trades_before_day:
            ctx.position_snapshots.append({
                'date': trade_day,
                'equity': equity,
                'positions': {
                    code: qty for code, qty in ctx.book.positions.items() if qty > 0
                },
                'prices': {
                    code: ctx.book.last_prices[code]
                    for code, qty in ctx.book.positions.items()
                    if qty > 0 and code in ctx.book.last_prices
                },
            })

    def _execute_deferred_pooled_buys(
        self, ctx: RunContext, *, deferred: List[Tuple[str, int, Bar]],
        desired: Dict[str, float], date: Any, day_index: int,
        signal_columns: Dict[str, list],
    ) -> None:
        """卖出腿执行完后，按统一缩放比例逐笔下池模式 target_weight 买单。

        ``scale = min(1, 池现金 / 总缺口)``：同一开盘内全部标的共用同一比例，
        只缩量、不整笔丢弃；每笔预算 = ``desired_i * scale``。缩量且实际成交
        的订单计入 ``scaled_buy_orders`` / ``buy_scale_sum``（结果 avg_buy_scale）。
        每笔执行后立即记账当日信号，保持「先执行今日挂单、再登记次日信号」。
        """
        scale = PooledAllocator.scale_ratio(ctx, deferred, desired)
        for code, pos, bar in deferred:
            trades_before = len(ctx.trades)
            self._execute_pending(
                ctx, code=code, date=date, bar=bar, day_index=day_index,
                budget_override=desired.get(code, 0.0) * scale,
            )
            self._record_signal(
                ctx, code=code, date=date, pos=pos,
                signal_columns=signal_columns, day_index=day_index,
            )
            if scale < 1.0 and len(ctx.trades) > trades_before:
                ctx.scaled_buy_orders += 1
                ctx.buy_scale_sum += scale

    # ------------------------------------------------------------------
    # 撮合
    # ------------------------------------------------------------------

    def _execute_pending(self, ctx: RunContext, *, code: str, date: Any,
                         bar: Bar, day_index: int = -1,
                         budget_override: float | None = None) -> None:
        """执行该标的的挂单。

        订单生命周期语义（显式状态机，杜绝静默丢单）：
            - 标的当日无行情行时挂单顺延，但超过 pending_ttl_days 即作废；
            - 进入本函数即消费挂单，当日有效：成交进 trades、被风控拦截进
              rejected_orders、其余不可成交情形一律作废并记入 expired_orders
              （already_holding / no_position / not_tradable / price_missing /
              insufficient_cash / zero_order），不会残留到下一交易日；
            - 例外（3b）：卖单因跌停/停牌卖不出时不立即作废，而是保留 intent
              逐日重试，最多 ``blocked_sell_ttl_days`` 天；期间每次受阻写入
              ``blocked_orders``，超限作废时 ``expired_orders`` 带
              ``reason='limit_locked_ttl'`` 与 ``blocked_by='limit_down'``，
              使「因跌停卖不出」可被统计。

        is_st 为 None 表示 ST 状态未知：涨跌停按板块默认幅度判定（与明确
        非 ST 相同），该笔订单 fill_confidence 标记为 low，作为数据质量提示。

        A16：成交价优先用原始价（raw_open），使整手取整与最低佣金落在名义价上；
        无 raw 列时退回复权开盘价。
        """
        intent = self.orders.consume(ctx, code)
        if ctx.fill_model == FILL_MODEL_PARTIAL:
            self._execute_pending_partial(
                ctx, intent=intent, code=code, date=date, bar=bar,
                day_index=day_index, budget_override=budget_override)
            return
        if intent is None:
            return
        position = ctx.book.position(code)
        # is_st 为 None 表示 ST 状态未知：该笔订单 fill_confidence 标记为 low
        order_confidence = 'low' if bar.is_st is None else 'high'
        trade_day = to_trade_date(date)

        exec_price = self._exec_price(ctx, code, bar)
        reason = self.rejection.executable_reason(
            code=code, intent=intent, position=position, rules=ctx.rules, bar=bar,
            exec_price=exec_price, trade_date=trade_day,
        )
        if reason is not None:
            if reason == 'not_tradable' and self.orders.retain_blocked_sell(
                    ctx, intent=intent, code=code, date=date, bar=bar,
                    trade_day=trade_day, day_index=day_index,
                    order_confidence=order_confidence):
                return
            PendingOrderBook.clear_block_tracking(ctx, code)
            self._append_expired(
                ctx.expired_orders, date=date, side=intent.action, code=code,
                reason=reason, fill_confidence=order_confidence,
            )
            return

        # executable_reason 已在末尾校验过成交价，故 None 即代表 exec_price 有效
        assert exec_price is not None
        PendingOrderBook.clear_block_tracking(ctx, code)
        self._dispatch_order(
            ctx, intent=intent, code=code, date=date, bar=bar,
            exec_price=exec_price, order_confidence=order_confidence,
            trade_day=trade_day, budget_override=budget_override,
        )

    def _dispatch_order(
        self, ctx: RunContext, *, intent: SignalIntent, code: str, date: Any,
        bar: Bar, exec_price: float, order_confidence: str,
        trade_day: date | None, budget_override: float | None = None,
    ) -> None:
        """按买/卖方向派发已通过可成交校验的订单。"""
        # 风控闸门所需上下文：原始价口径前收盘（交易所涨跌停定义在原始价上）
        # 与板块来源。板块不再要求调用方先算好 sector：这里只注入交易所 board
        # （由代码推导，新表同名口径）与 ST 三态，由 PriceLimitTradable 按
        # board + is_st 派生幅度与档位；显式 sector 仍可覆盖。
        risk_prev_close = (
            bar.pre_close if bar.pre_close is not None and bar.pre_close > 0
            else (bar.prev_close_raw if bar.prev_close_raw is not None
                  else bar.prev_close))
        board = (ctx.rules.resolve_board_label(code)
                 if ctx.gate.risk_engine is not None else '')

        if intent.action == 'buy':
            self._execute_buy(
                ctx, code=code, date=date, bar=bar, exec_price=exec_price,
                intent=intent, order_confidence=order_confidence,
                prev_close=risk_prev_close, board=board,
                budget_override=budget_override,
            )
            return

        # action == 'sell'（持仓前置条件已在 _check_order_executable 校验）
        self._execute_sell(
            ctx, code=code, date=date, bar=bar, exec_price=exec_price,
            intent=intent, order_confidence=order_confidence,
            prev_close=risk_prev_close, board=board,
        )

    # 作废记录唯一实现已移至 PendingOrderBook；保留同名静态入口，供既有
    # 调用点与边界基线测试对 _append_expired 的 monkeypatch 继续生效
    _append_expired = staticmethod(append_expired_record)

    @staticmethod
    def _select_check_prices(
        open_price: float | None, prev_close: float | None, close: float | None,
        open_raw: float | None, prev_close_raw: float | None,
        close_raw: float | None, pre_close: float | None = None,
    ) -> tuple[float | None, float | None, float | None]:
        """委托 ``OrderRejectionPolicy.select_check_prices``（保留同名入口）。"""
        return OrderRejectionPolicy.select_check_prices(
            open_price, prev_close, close, open_raw, prev_close_raw, close_raw,
            pre_close)

    def _exec_price(self, ctx: RunContext, code: str, bar: Bar) -> float | None:
        """成交价：原始价优先（A16），再按最小变动价位归位（``price_tick``）。

        取整只在此一处发生：成交价既用于撮合（涨跌停/可交易性判定、整手与
        预算），也用于成交额与成本计算，天然覆盖「撮合价与成本」两侧。
        标的的最小变动价位按类型推断并缓存在 ``ctx.tick_cache``；spec 覆盖
        通过 ``ctx.tick_size_override`` 生效。

        只在**原始价**口径下取整：最小变动价位是交易所对名义报价的约束，
        复权价/合成价（无 raw_* 列且未显式覆盖）不具备该语义，取整反而会
        破坏价格精度，故此类输入原样返回。行情价本身已是合法价位时取整为
        恒等变换，既有结果逐位不变。
        """
        raw_open = (bar.raw_open
                    if self.rejection.is_valid_price(bar.raw_open) else None)
        price = raw_open if raw_open is not None else bar.open_price
        if price is None:
            return None
        if raw_open is None and ctx.tick_size_override is None:
            return price
        tick = ctx.tick_cache.get(code)
        if tick is None:
            tick = resolve_price_tick(code, ctx.tick_size_override)
            ctx.tick_cache[code] = tick
        return round_to_tick(price, tick)

    def _execute_buy(
        self, ctx: RunContext, *, code: str, date: Any, bar: Bar,
        exec_price: float, intent: SignalIntent, order_confidence: str,
        prev_close: float | None, board: str,
        budget_override: float | None = None,
        shares_override: int | None = None,
        suppress_expired: bool = False,
    ) -> int:
        """买入执行：按目标仓位/资金比例估算整手、逐手回退成本、风控、记账。

        A12：``fraction`` 控制本次使用该桶可用现金的比例（默认 1.0 全仓），
        ``target_weight`` 控制买入后该标的市值占权益的目标比例，
        因而可在持仓上继续加仓（金字塔建仓）。

        池模式下 ``cash.get(code)`` 直接读共享现金池（见 ``PooledCash``），
        ``target_weight`` 的权益基数同步换成组合总权益，才能表达
        「全市场单账户等权、月度再平衡」；逐票桶模式保持桶内权益不变。

        ``budget_override``：池模式同日预分配给出的预算（已含统一缩放比例），
        非 None 时直接作为买入预算，不再按本笔执行时点的组合权益重算，
        保证同一开盘内各标的预算口径一致；其余路径保持原计算。

        ``shares_override``：partial 模式按剩余委托给出的当日可成交股数，
        非 None 时跳过预算估算，只做资金逐手回退；``suppress_expired``
        为 True 时账本拒绝不写作废记录（由 partial 状态机自行归因）。

        Returns:
            实际成交股数；0 表示本笔未成交。
        """
        book = ctx.book
        available = book.cash.get(code, 0.0)
        # P0-1：分档滑点输入必须贯穿「可负担股数估算 → 逐手回退 → 实际扣费」
        # 三处，任何一处漏传都会让前后口径不一致（估算按 30bp、扣费按 15bp）。
        slip_inputs = self.costs.slippage_inputs(bar)
        # V-36：冲击成本的参与率分母 = 20 日均成交额（元，t-1），即 bar.adv20。
        # 此前该列只喂给分档滑点、从未作为 adv_amount 进成本模型，于是
        # CostModel._participation 永远拿到 None、impact_rate 恒为 0，
        # ``impact_coef`` 取任何非零值都不改变回测结果（参数形同死码）。
        # 量纲：adv20 是成交额（元），与成交价 × 股数同量纲；adv_volume 是
        # 成交量（手），只给风控容量规则用，不能拿来当 adv_amount。
        # adv20 缺失/为 0 时 CostModel._participation 返回 None → 冲击项为
        # 精确 0（不抛错，见 CostModel.impact_rate 注释）。
        # 注意：费率估算面前还算不出成交额，因而 get_buy_cost_rate 不含冲击项；
        # 下方「逐手回退」用的是 calculate_buy_cost 的实际成本，会兜住这部分差额。
        cost_rate = self.costs.buy_cost_rate(
            trade_date=date, ts_code=code, slip_inputs=slip_inputs)

        if shares_override is not None:
            # partial 模式：目标股数由剩余委托状态给出；仍按真实可用现金
            # 逐手回退，避免跨日价格/费用变化导致账本越界
            shares = self.costs.fit_to_cash(
                shares=max(int(shares_override), 0), price=exec_price,
                available=available, trade_date=date, ts_code=code, bar=bar,
                slip_inputs=slip_inputs, lot_size=ctx.lot_size)
        else:
            if budget_override is not None:
                # 池模式同日预分配：预算 = desired_i × 当日统一缩放比例
                budget = budget_override
            elif intent.target_weight is not None:
                held = book.position(code)
                bucket_equity = (
                    book.total_equity() if book.pooled_cash
                    else available + held * exec_price)
                target_value = bucket_equity * intent.target_weight
                budget = target_value - held * exec_price
            else:
                budget = available * intent.fraction
            budget = min(budget, available)

            # 目标权重已满足（budget ≤ 0）时应成为零单而不是负股数：池模式月度
            # 再平衡会持续对已达权重的标的重发 target_weight 买单。
            shares = self.costs.affordable_shares(
                budget=budget, price=exec_price, cost_rate=cost_rate,
                lot_size=ctx.lot_size)
            # 费率估算不含 min_commission 下限，小单实际成本可能超估算：
            # 按实际成本逐手回退，而不是整笔静默作废
            shares = self.costs.fit_to_cash(
                shares=shares, price=exec_price, available=available,
                trade_date=date, ts_code=code, bar=bar,
                slip_inputs=slip_inputs, lot_size=ctx.lot_size)
            if shares == 0:
                self._append_expired(
                    ctx.expired_orders, date=date, side='buy', code=code,
                    reason=self.rejection.unaffordable_buy_reason(budget),
                    fill_confidence=order_confidence,
                )
                return 0
        if shares == 0:
            return 0

        buy_cost = self.costs.buy_cost(
            shares=shares, price=exec_price, trade_date=date, ts_code=code,
            bar=bar, slip_inputs=slip_inputs)
        rejection = ctx.gate.check(
            ts_code=code, side='buy', qty=shares, price=exec_price,
            trade_date=date, book=book, equity_curve=ctx.equity_curve,
            bar_volume=bar.volume, adv_volume=bar.adv_volume,
            prev_close=prev_close, sector='', board=board,
            is_st=bar.is_st, suspended=bar.suspended,
        )
        if rejection is not None:
            ctx.rejected_orders.append(rejection)
            return 0
        try:
            book.buy(code, exec_price, shares, buy_cost, trade_date=date)
        except ValueError as exc:
            # 账本层资金/股数校验失败不应中断整次回测：作废该单并留痕，
            # 否则一次浮点越界会让数千 bar 的结果整体丢失。
            logger.warning(f"{code} 买入记账被账本拒绝: {exc}")
            if not suppress_expired:
                self._append_expired(
                    ctx.expired_orders, date=date, side='buy', code=code,
                    reason='ledger_rejected', qty=shares,
                    fill_confidence=order_confidence,
                )
            return 0
        ctx.trades.append({
            OUT_DATE: date,
            'stock_code': code,
            'signal': 'buy',
            'price': exec_price,
            'shares': shares,
            'capital': book.cash[code],
            'position': book.position(code),
            'cost': buy_cost,
            # P0-1：逐笔记录实际生效的滑点档位，可与 cost_model 直接对账
            'slippage_rate': self.costs.slippage_rate(code, slip_inputs),
            'fill_confidence': order_confidence,
        })
        return shares

    def _execute_sell(
        self, ctx: RunContext, *, code: str, date: Any, bar: Bar,
        exec_price: float, intent: SignalIntent, order_confidence: str,
        prev_close: float | None, board: str,
        shares_override: int | None = None,
        suppress_expired: bool = False,
    ) -> int:
        """卖出执行：按 fraction / target_weight 计算卖出股数，风控通过后记账。

        A12：``fraction`` 控制本次卖出占当前持仓的比例；部分卖出按整手向下取整，
        fraction=1.0 全数卖出（含零股），与原有全仓卖出语义一致。

        ``target_weight`` 为「减仓到目标权重」：按当前市值超出
        ``权益基数 × target_weight`` 的部分卖出，target_weight=0 等价清仓。
        权益基数与 ``_execute_buy`` 同源——池模式取组合总权益，逐票桶模式取
        该票桶权益（现金 + 持仓市值）。

        ``shares_override``：partial 模式给出的当日可成交股数，非 None 时跳过
        目标计算；``suppress_expired`` 同 ``_execute_buy``。

        Returns:
            实际成交股数；0 表示本笔未成交。
        """
        book = ctx.book
        position = book.position(code)
        if shares_override is not None:
            shares = max(min(int(shares_override), position), 0)
        elif intent.target_weight is not None:
            equity_basis = (
                book.total_equity() if book.pooled_cash
                else book.cash.get(code, 0.0) + position * exec_price)
            target_value = equity_basis * intent.target_weight
            if target_value <= 0:
                # 目标归零：含零股全数卖出，与 fraction=1.0 同口径
                shares = position
            else:
                excess_value = position * exec_price - target_value
                shares = (
                    int(math.floor(excess_value / exec_price / ctx.lot_size
                                   + CASH_EPS)) * ctx.lot_size
                    if excess_value > 0 else 0)
                shares = min(shares, position)
        elif intent.fraction >= 1.0:
            shares = position
        else:
            shares = int((position * intent.fraction) // ctx.lot_size) * ctx.lot_size
        if shares <= 0:
            if shares_override is None:
                self._append_expired(
                    ctx.expired_orders, date=date, side='sell', code=code,
                    reason='zero_order', fill_confidence=order_confidence,
                )
            return 0

        # P0-1：与 _execute_buy 同源，三处成本口径必须一致
        slip_inputs = self.costs.slippage_inputs(bar)
        # V-36：与买入侧同源，bar.adv20（20 日均成交额，元）即冲击成本的
        # 参与率分母；缺失/为 0 时冲击项精确为 0（见 CostModel.impact_rate）。
        sell_cost = self.costs.sell_cost(
            shares=shares, price=exec_price, trade_date=date, ts_code=code,
            bar=bar, slip_inputs=slip_inputs)
        rejection = ctx.gate.check(
            ts_code=code, side='sell', qty=shares, price=exec_price,
            trade_date=date, book=book, equity_curve=ctx.equity_curve,
            bar_volume=bar.volume, adv_volume=bar.adv_volume,
            prev_close=prev_close, sector='', board=board,
            is_st=bar.is_st, suspended=bar.suspended,
        )
        if rejection is not None:
            ctx.rejected_orders.append(rejection)
            return 0
        try:
            book.sell(code, exec_price, shares, sell_cost, trade_date=date)
        except ValueError as exc:
            logger.warning(f"{code} 卖出记账被账本拒绝: {exc}")
            if not suppress_expired:
                self._append_expired(
                    ctx.expired_orders, date=date, side='sell', code=code,
                    reason='ledger_rejected', qty=shares,
                    fill_confidence=order_confidence,
                )
            return 0
        ctx.trades.append({
            OUT_DATE: date,
            'stock_code': code,
            'signal': 'sell',
            'price': exec_price,
            'shares': shares,
            'capital': book.cash[code],
            'position': book.position(code),
            'cost': sell_cost,
            'slippage_rate': self.costs.slippage_rate(code, slip_inputs),
            'fill_confidence': order_confidence,
        })
        return shares

    # ------------------------------------------------------------------
    # fill_model='partial'：部分成交状态机
    # ------------------------------------------------------------------

    def _execute_pending_partial(
        self, ctx: RunContext, *, intent: SignalIntent | None, code: str,
        date: Any, bar: Bar, day_index: int = -1,
        budget_override: float | None = None,
    ) -> None:
        """partial 模式下的挂单撮合：按当日可成交额切片，剩余转次日续做。"""
        position = ctx.book.position(code)
        order = ctx.partial_orders.get(code)
        if intent is not None:
            order = self._apply_partial_intent(
                ctx, intent=intent, order=order, code=code, date=date,
                bar=bar, budget_override=budget_override, position=position)
            if order is None:
                return
            ctx.partial_orders[code] = order
        if order is None:
            return

        order_confidence = 'low' if bar.is_st is None else 'high'
        trade_day = to_trade_date(date)
        exec_price = self._exec_price(ctx, code, bar)
        reason = self.rejection.executable_reason(
            code=code, intent=SignalIntent(order.action, explicit=True),
            position=position, rules=ctx.rules, bar=bar,
            exec_price=exec_price, trade_date=trade_day,
        )
        if reason == 'not_tradable':
            # 涨跌停/停牌当日不可成交：保留剩余委托，计入存活天数
            self._touch_partial_order(
                ctx, code=code, date=date, order=order, filled=0,
                reason='not_tradable')
            return
        if reason is not None:
            self._close_partial_order(
                ctx, code=code, date=date, order=order,
                status='cancelled', reason=reason)
            return

        assert exec_price is not None
        turnover = daily_turnover_amount(bar, exec_price)
        capacity = daily_capacity_shares(
            turnover=turnover, exec_price=exec_price,
            max_participation=ctx.max_participation, lot_size=ctx.lot_size)
        fill_shares = plan_fill(
            remaining=order.remaining, capacity=capacity, lot_size=ctx.lot_size,
            allow_odd_close=(order.action == 'sell'),
        )
        filled = 0
        if fill_shares > 0:
            filled = self._dispatch_partial_fill(
                ctx, order=order, code=code, date=date, bar=bar,
                exec_price=exec_price, order_confidence=order_confidence,
                shares=fill_shares)
        if filled > 0:
            order.filled_shares += filled
            order.last_price = exec_price
            trade = ctx.trades[-1]
            trade['filled_qty'] = filled
            trade['remaining_qty'] = order.remaining
            trade['fill_days'] = order.days + 1
            trade['participation_used'] = participation_used(
                shares=filled, exec_price=exec_price, turnover=turnover)
        self._touch_partial_order(
            ctx, code=code, date=date, order=order, filled=filled,
            reason='capacity_below_lot' if filled <= 0 else None)

    def _apply_partial_intent(
        self, ctx: RunContext, *, intent: SignalIntent,
        order: PartialOrder | None, code: str, date: Any, bar: Bar,
        budget_override: float | None, position: int,
    ) -> PartialOrder | None:
        """把新意图并入剩余委托：同向续做，反向则先撤旧单再建新单。"""
        if order is not None and order.action != intent.action:
            self._close_partial_order(
                ctx, code=code, date=date, order=order,
                status='cancelled', reason='superseded')
            order = None
        if order is not None:
            return order

        order_confidence = 'low' if bar.is_st is None else 'high'
        if intent.action == 'buy' and position > 0 and not intent.explicit:
            self._append_expired(
                ctx.expired_orders, date=date, side='buy', code=code,
                reason='already_holding', fill_confidence=order_confidence)
            return None
        if intent.action == 'sell' and position == 0:
            self._append_expired(
                ctx.expired_orders, date=date, side='sell', code=code,
                reason='no_position', fill_confidence=order_confidence)
            return None

        exec_price = self._exec_price(ctx, code, bar)
        if intent.action == 'buy':
            target, reason = self._partial_buy_target(
                ctx, code=code, date=date, bar=bar, exec_price=exec_price,
                intent=intent, budget_override=budget_override)
        else:
            target, reason = self._partial_sell_target(
                ctx, code=code, intent=intent, position=position,
                exec_price=exec_price)
        if target <= 0:
            reason = reason or 'zero_order'
            self._append_expired(
                ctx.expired_orders, date=date, side=intent.action, code=code,
                reason=reason, fill_confidence=order_confidence)
            empty = PartialOrder(
                code=code, action=intent.action, target_shares=0,
                start_date=date)
            self._close_partial_order(
                ctx, code=code, date=date, order=empty,
                status='cancelled', reason=reason)
            return None
        return PartialOrder(
            code=code, action=intent.action, target_shares=target,
            start_date=date)

    def _partial_buy_target(
        self, ctx: RunContext, *, code: str, date: Any, bar: Bar,
        exec_price: float | None, intent: SignalIntent,
        budget_override: float | None,
    ) -> tuple[int, str | None]:
        """partial 模式的买入目标股数（与 all_or_none 同一预算/整手口径）。

        预算换算后不足一手时单独标记 ``odd_lot``，避免与「资金不足」混淆。
        """
        if exec_price is None or exec_price <= 0:
            return 0, 'price_missing'
        book = ctx.book
        available = book.cash.get(code, 0.0)
        slip_inputs = self.costs.slippage_inputs(bar)
        cost_rate = self.costs.buy_cost_rate(
            trade_date=date, ts_code=code, slip_inputs=slip_inputs)
        if budget_override is not None:
            budget = budget_override
        elif intent.target_weight is not None:
            held = book.position(code)
            bucket_equity = (
                book.total_equity() if book.pooled_cash
                else available + held * exec_price)
            budget = bucket_equity * intent.target_weight - held * exec_price
        else:
            budget = available * intent.fraction
        budget = min(budget, available)
        raw_shares = (
            budget / (exec_price * (1 + cost_rate)) if budget > 0 else 0.0)
        shares = self.costs.affordable_shares(
            budget=budget, price=exec_price, cost_rate=cost_rate,
            lot_size=ctx.lot_size)
        shares = self.costs.fit_to_cash(
            shares=shares, price=exec_price, available=available,
            trade_date=date, ts_code=code, bar=bar,
            slip_inputs=slip_inputs, lot_size=ctx.lot_size)
        if shares > 0:
            return shares, None
        if budget > 0 and 0 < raw_shares < ctx.lot_size:
            return 0, 'odd_lot'
        return 0, self.rejection.unaffordable_buy_reason(budget)

    def _partial_sell_target(
        self, ctx: RunContext, *, code: str, intent: SignalIntent,
        position: int, exec_price: float | None,
    ) -> tuple[int, str | None]:
        """partial 模式的卖出目标股数（与 all_or_none 同一目标权重口径）。"""
        if exec_price is None or exec_price <= 0:
            return 0, 'price_missing'
        book = ctx.book
        if intent.target_weight is not None:
            equity_basis = (
                book.total_equity() if book.pooled_cash
                else book.cash.get(code, 0.0) + position * exec_price)
            target_value = equity_basis * intent.target_weight
            if target_value <= 0:
                return position, None
            excess_value = position * exec_price - target_value
            shares = (
                int(math.floor(excess_value / exec_price / ctx.lot_size
                               + CASH_EPS)) * ctx.lot_size
                if excess_value > 0 else 0)
            return min(shares, position), None
        if intent.fraction >= 1.0:
            return position, None
        return int((position * intent.fraction) // ctx.lot_size) * ctx.lot_size, None

    def _dispatch_partial_fill(
        self, ctx: RunContext, *, order: PartialOrder, code: str, date: Any,
        bar: Bar, exec_price: float, order_confidence: str, shares: int,
    ) -> int:
        """把当日可成交股数派发给买/卖执行；成本只按实际成交股数计。"""
        risk_prev_close = (
            bar.pre_close if bar.pre_close is not None and bar.pre_close > 0
            else (bar.prev_close_raw if bar.prev_close_raw is not None
                  else bar.prev_close))
        board = (ctx.rules.resolve_board_label(code)
                 if ctx.gate.risk_engine is not None else '')
        if order.action == 'buy':
            return self._execute_buy(
                ctx, code=code, date=date, bar=bar, exec_price=exec_price,
                intent=SignalIntent('buy', explicit=True),
                order_confidence=order_confidence, prev_close=risk_prev_close,
                board=board, shares_override=shares, suppress_expired=True)
        return self._execute_sell(
            ctx, code=code, date=date, bar=bar, exec_price=exec_price,
            intent=SignalIntent('sell', explicit=True),
            order_confidence=order_confidence, prev_close=risk_prev_close,
            board=board, shares_override=shares, suppress_expired=True)

    def _touch_partial_order(
        self, ctx: RunContext, *, code: str, date: Any, order: PartialOrder,
        filled: int, reason: str | None,
    ) -> None:
        """推进一个交易日：累计天数、判定完成或超过 max_days 撤单。"""
        order.days += 1
        order.last_date = date
        if order.remaining <= 0:
            self._close_partial_order(
                ctx, code=code, date=date, order=order,
                status='filled', reason=None)
        elif order.days >= ctx.max_days:
            self._close_partial_order(
                ctx, code=code, date=date, order=order,
                status='cancelled',
                reason='max_days' if filled > 0 or reason is None
                else reason)

    def _close_partial_order(
        self, ctx: RunContext, *, code: str, date: Any, order: PartialOrder,
        status: str, reason: str | None,
    ) -> None:
        """结束一笔部分成交委托：写订单日志，撤单时写 unfilled 记录。"""
        order.status = status
        order.cancel_reason = reason
        ctx.partial_order_log.append(order.to_record(date=date))
        if status == 'cancelled':
            ctx.unfilled_orders.append({
                OUT_DATE: date, OUT_SIDE: order.action, OUT_TS_CODE: code,
                'reason': reason or 'max_days',
                'target_shares': order.target_shares,
                'filled_shares': order.filled_shares,
                'remaining_qty': order.remaining,
                'fill_days': order.days,
            })
        ctx.partial_orders.pop(code, None)
