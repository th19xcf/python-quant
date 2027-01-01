#!/usr/bin/env python3

"""推荐清单参数：档位预设、换手控制、成本与仓位约束。

参数分三层：
1. ``TierConfig``：短线/中线/长线各自的持有期、确认日、信号衰减与风险阈值；
2. ``TurnoverConfig``：最小持有期覆盖、单次换手上限、成本门槛；
3. ``PortfolioConstraints``：单票/行业仓位上限与现金缓冲。

所有默认值都显式暴露为 dataclass 字段，方便 CLI 与测试逐项覆盖，
不做隐式全局常量。

三档因子权重不写在代码里：``(column, label, weight, direction)`` 由版本化文件
``config/advice_score_weights.json``（带 ``version``/``as_of``/``created_at``/
``sha256``/``columns``）加载，见 ``load_score_weights``；文件缺失或校验失败
一律抛 ``SpecError``，不静默回退代码常量。
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass, field, replace
from pathlib import Path

from src.backtest.costs.cost_model import (
    COST_DEFAULTS,
    RESEARCH_COMMISSION_BPS,
    RESEARCH_SLIPPAGE_BPS,
    STAMP_TAX_BPS,
    TRANSFER_FEE_BPS,
)
from src.backtest.runner.errors import SpecError
from src.core.market_rules import ST_UNKNOWN_POLICY_DROP, ST_UNKNOWN_POLICY_KEEP
from src.quant.learning.config import MIN_HISTORY_ROWS
from src.risk.tradability import TradabilityConfig


@dataclass(frozen=True)
class FactorSpec:
    """单个因子在综合打分中的权重与方向。

    ``direction=-1`` 表示该因子数值越大越差（如波动率、ATR、下行风险），
    在标准化后取负号参与加权。
    """

    column: str
    label: str
    weight: float
    direction: float = 1.0


@dataclass(frozen=True)
class TradingCosts:
    """交易成本：双边佣金 + 卖出印花税 + 双边过户费 + 双边滑点（含冲击）。

    分项唯一来源是 ``src.backtest.costs.cost_model`` 的统一口径常量：
    ETF 往返 16.5bp、A 股往返 21.7bp。推荐池为 A 股，故 ``round_trip_rate``
    默认返回 A 股口径；ETF 工具用 ``etf_round_trip_rate``。
    ``impact_rate`` 沿用回测侧 ``slippage`` 语义（双边，已含冲击）。
    """

    commission_rate: float = RESEARCH_COMMISSION_BPS / 1e4
    stamp_duty_rate: float = STAMP_TAX_BPS / 1e4
    impact_rate: float = RESEARCH_SLIPPAGE_BPS / 1e4
    transfer_fee_rate: float = TRANSFER_FEE_BPS / 1e4
    min_commission: float = COST_DEFAULTS['min_commission']

    @property
    def etf_round_trip_rate(self) -> float:
        """ETF 一次买入+卖出的综合费率（免印花税与过户费，16.5bp）。"""
        return 2 * self.commission_rate + 2 * self.impact_rate

    @property
    def round_trip_rate(self) -> float:
        """A 股一次买入+卖出的综合费率（含印花税与过户费，21.7bp）。"""
        return (self.etf_round_trip_rate + self.stamp_duty_rate
                + 2 * self.transfer_fee_rate)

    def one_side_rate(self, side: str) -> float:
        """单边费率：买入含佣金+过户费+滑点，卖出再叠加印花税。"""
        rate = self.commission_rate + self.impact_rate + self.transfer_fee_rate
        if side == 'sell':
            rate += self.stamp_duty_rate
        return rate

    def commission(self, notional: float) -> float:
        """按成交额计算佣金，遵守最低佣金。"""
        return max(self.min_commission, abs(notional) * self.commission_rate)


@dataclass(frozen=True)
class TurnoverConfig:
    """换手控制参数（日频输出 ≠ 日频调仓）。"""

    #: 全局最小持有期覆盖；None 表示使用档位自身的 min_hold_days
    min_hold_days_override: int | None = None
    #: 单次调仓的单边换手上限（占组合权益比例）
    max_turnover_per_rebalance: float = 0.20
    #: 成本门槛：预期收益改善低于一次进出成本时不调仓
    cost_threshold_multiple: float = 1.0
    #: 买入候选的预期收益至少为一次进出成本的多少倍
    min_entry_edge_multiple: float = 1.0


@dataclass(frozen=True)
class PortfolioConstraints:
    """仓位约束。

    ``max_single_weight`` 与 ``max_industry_weight`` 都是「占总资金」的比例，
    不是占可投资金；``cash_buffer`` 同理。

    ``uncapped_industry_buckets`` 是不受行业上限约束的桶。默认放行
    ``unknown``：未知行业是「缺数据」而不是一个真实行业，若给它 25% 上限，
    等于用缺失数据把整个组合压到 25%（基金/指数无行业口径时尤其明显）。
    """

    max_single_weight: float = 0.08
    max_industry_weight: float = 0.25
    cash_buffer: float = 0.10
    lot_size: int = 100
    #: 单票 ADV（20 日均成交额）参与率上限，默认 10%；与回测容量规则同口径
    adv_pct: float = 0.10
    #: 行业上限迭代归一的最大轮数
    normalize_iterations: int = 12
    #: 不参与行业上限的桶（unknown 永远单独成桶，但不默认设上限）
    uncapped_industry_buckets: tuple[str, ...] = ('unknown',)


@dataclass(frozen=True)
class RiskFilterConfig:
    """ST / 行业 / 公告事件三类风险过滤开关。

    默认值理由：

    - ``st_enabled=True``：当日推荐必须剔除 ST 风险警示标的；
    - ``st_unknown_policy='drop'``：ST 状态未知时 **fail-closed**，一律不进
      买入候选并单列 ``st_unknown_rejected``；只有明确 ``non_st`` 才放行。
      历史回放若遇到区间表/快照都覆盖不到的早期日期，会被如实记为 unknown
      并拒绝，不用「放行」掩盖数据缺口；
    - ``industry_enabled=True``：用通达信行业二级（约 56 组）替代代码前缀近似；
    - ``event_enabled=True``：只做三类风险冷却过滤；
    - ``event_unknown_policy='keep'``：事件表覆盖不到的日期返回 unknown，
      默认放行但显式登记，绝不当成「没有事件」。
    """

    st_enabled: bool = True
    st_unknown_policy: str = ST_UNKNOWN_POLICY_DROP  # 默认 fail-closed
    industry_enabled: bool = True
    event_enabled: bool = True
    event_unknown_policy: str = 'keep'  # 'keep' | 'drop'
    #: 事件类型 → 冷却交易日数 N，区间 [T+1, T+N]
    event_cooldown: tuple[tuple[str, int], ...] = (
        ('并购重组', 20),
        ('重大合同/中标', 5),
        ('监管处罚', 5),
    )

    def cooldowns(self) -> dict[str, int]:
        return dict(self.event_cooldown)

    def validate(self) -> None:
        for name, value in (('st_unknown_policy', self.st_unknown_policy),
                            ('event_unknown_policy', self.event_unknown_policy)):
            if value not in (ST_UNKNOWN_POLICY_KEEP, ST_UNKNOWN_POLICY_DROP):
                raise ValueError(f"{name} 只能是 'keep' 或 'drop'，实际 {value!r}")
        for event_type, days in self.event_cooldown:
            if days < 0:
                raise ValueError(f'事件 {event_type} 的冷却天数不能为负: {days}')


@dataclass(frozen=True)
class SoftFilterConfig:
    """扩展因子集的软筛选门槛（只在 extended 模式、只作用于新开仓）。

    阈值全部用当日截面分位数，不用绝对值拍数：
    - 均线多头：``ma20_gap > 0`` 且 ``ma60_gap > 0``；
    - 量能放大：``volume_momentum_20`` 不低于截面 ``volume_quantile``；
    - 波动区间：``atr_pct`` 不高于截面 ``atr_quantile``；
    - RSI 极值：剔除截面最低 ``rsi_low`` 与最高 ``rsi_high``。
    任一输入缺失时该票软筛选不通过（缺数据不放行），并记录原因。
    """

    enabled: bool = True
    ma_trend_required: bool = True
    #: 均线多头口径：``None`` = 现行「ma20_gap>0 且 ma60_gap>0」；
    #: 给数值（如 0.0 / -0.01 / -0.02）则改为「ma60_gap>0 或 ma20_gap>=该值」，
    #: 即方案 D 的「MA60 多头 或 MA20 偏离不小于 −ε」。默认 None 保持原行为。
    ma20_floor: float | None = None
    volume_quantile: float = 0.60
    atr_quantile: float = 0.80
    rsi_low: float = 0.10
    rsi_high: float = 0.90


@dataclass(frozen=True)
class TradabilityFilterConfig(TradabilityConfig):
    """实盘建议层的可交易性过滤：默认开启。

    与研究回测层分开配置：``backtest/runner`` 的 spec 缺省
    ``TradabilityConfig.research_default()``（关闭，保持历史结果可比）；
    实盘给出买入建议前先把「当天根本买不到」的票筛掉，因此这里默认开启。
    """

    enabled: bool = True


@dataclass(frozen=True)
class MarginFilterConfig:
    """融资余额 5 日增速分位剔除（选股侧可选闸门，默认关闭）。

    仅作用于新建仓候选：剔除当日横截面「融资余额 N 日增速」排名最高的
    ``exclude_top_pct`` 部分。依据 ``docs/evidence/个股两融买点_2026-11-22/结论.md``
    ——该高增速档在 5/20 日均显著跑输且跨市值稳健，是本轮唯一的反向效应。

    ``enabled=False`` 时完全不读两融数据，选股行为与未接入本过滤器逐位一致。
    两融数据缺失或当日被 ``completeness.parquet`` 标记不完整时整体跳过过滤
    并记日志，不把「无数据」当成「未触发」去误剔除。
    """

    enabled: bool = False
    #: 增速回看交易日数（5 日增速 = 与第 5 个更早交易日比较）
    lookback_days: int = 5
    #: 剔除横截面最高比例（0.10 = 最高 10%）
    exclude_top_pct: float = 0.10
    #: 有效两融截面少于该只数时不计算分位（数据不完整），直接跳过
    min_universe: int = 100

    def validate(self) -> None:
        if self.lookback_days <= 0:
            raise ValueError(f'lookback_days 必须为正，实际 {self.lookback_days}')
        if not 0.0 < self.exclude_top_pct < 1.0:
            raise ValueError(
                f'exclude_top_pct 必须在 (0, 1) 内，实际 {self.exclude_top_pct}')
        if self.min_universe < 1:
            raise ValueError(f'min_universe 必须为正，实际 {self.min_universe}')


@dataclass(frozen=True)
class Rev5ExcludeConfig:
    """近 N 日复权收益最高分位剔除（排除层规则一，默认关闭）。

    口径沿用 ``docs/evidence/REV5与异常换手_2026-11-22/factor_definition.md``：
    ``REV5[t] = -(close_hfq[t]/close_hfq[t-window] - 1)``，Q1（最低 REV5，
    即近 5 日涨幅最大）为被剔除组；等价地按近 5 日复权收益排名剔除最高
    ``exclude_top_pct``。只用当日及以前数据，停牌导致的窗口缺口置空。
    """

    enabled: bool = False
    #: 收益回看交易日数（位置差 = window）
    window: int = 5
    #: 剔除横截面最高比例（0.20 = 最高 20%）
    exclude_top_pct: float = 0.20
    #: 有效截面少于该只数时整体跳过（数据不完整）
    min_universe: int = 100

    def validate(self) -> None:
        if self.window <= 0:
            raise ValueError(f'REV5 window 必须为正，实际 {self.window}')
        if not 0.0 < self.exclude_top_pct < 1.0:
            raise ValueError(
                f'REV5 exclude_top_pct 必须在 (0, 1) 内，实际 {self.exclude_top_pct}')
        if self.min_universe < 1:
            raise ValueError(f'REV5 min_universe 必须为正，实际 {self.min_universe}')


@dataclass(frozen=True)
class AtoExcludeConfig:
    """异常换手最高分位剔除（排除层规则二，默认关闭）。

    口径沿用同一份研究：``ATO[t] = turn[t] / mean(turn[t-20..t-1])``，
    分母不含当日且要求过去 20 个该股交易日内至少 15 个非空观测；
    缺失不插值。剔除当日 ATO 最高的 ``exclude_top_pct``。
    """

    enabled: bool = False
    #: 均换手回看交易日数（不含当日）
    lookback_days: int = 20
    #: 分母窗口最少非空观测数
    min_obs: int = 15
    exclude_top_pct: float = 0.20
    min_universe: int = 100

    def validate(self) -> None:
        if self.lookback_days <= 0:
            raise ValueError(
                f'ATO lookback_days 必须为正，实际 {self.lookback_days}')
        if not 1 <= self.min_obs <= self.lookback_days:
            raise ValueError(
                f'ATO min_obs 必须在 [1, {self.lookback_days}] 内，'
                f'实际 {self.min_obs}')
        if not 0.0 < self.exclude_top_pct < 1.0:
            raise ValueError(
                f'ATO exclude_top_pct 必须在 (0, 1) 内，实际 {self.exclude_top_pct}')
        if self.min_universe < 1:
            raise ValueError(f'ATO min_universe 必须为正，实际 {self.min_universe}')


@dataclass(frozen=True)
class ExclusionLayerConfig:
    """统一排除层：三条独立开关的「新建仓拦截」规则。

    默认全部关闭；全部关闭时排除层不读取任何额外数据，输出与未接入时
    逐位一致。融资余额增速继续复用既有 ``MarginMomentumFilter`` 实现。
    """

    rev5: Rev5ExcludeConfig = field(default_factory=Rev5ExcludeConfig)
    ato: AtoExcludeConfig = field(default_factory=AtoExcludeConfig)
    margin: MarginFilterConfig = field(default_factory=MarginFilterConfig)

    def any_enabled(self) -> bool:
        return bool(self.rev5.enabled or self.ato.enabled or self.margin.enabled)

    def validate(self) -> None:
        self.rev5.validate()
        self.ato.validate()
        self.margin.validate()


@dataclass(frozen=True)
class TierConfig:
    """单个持有期档位的完整参数。"""

    key: str
    label: str
    lookback_days: int
    min_hold_days: int
    confirm_days: int
    validity_days: int
    buy_percentile: float
    sell_percentile: float
    max_positions: int
    edge_scale: float
    signal_decay: float
    max_volatility: float
    max_atr_pct: float
    min_amount: float
    factors: tuple[FactorSpec, ...] = field(default_factory=tuple)
    #: 档位级风险提示（会写入 TierAdvice.notes 与 BUY 行 risk_notes）
    note: str = ''

    def with_overrides(self, **kwargs) -> TierConfig:
        """返回覆盖部分字段的新档位（不修改原对象）。"""
        return replace(self, **kwargs)


# ----------------------------------------------------------------------
# 三档预设
# 短线：5-20 交易日，动量+量能为主导，信号衰减快；已降级为「仅观察」——
#   实测扣成本年化 -10.14%（加回撤熔断 -2.60%），未通过样本外，不在默认档位中；
# 中线：1-3 月，动量+趋势+夏普，保留更多历史信号；
# 长线：6-12 月，长周期动量+回撤修复，信号最平滑。
# ----------------------------------------------------------------------
#: 仅观察档位：不进入默认产出；显式请求时只输出观察态标记（不报错）
#: ``factor_lib5`` 是 F3 第一批接入档位（factor_lib technical 5 条量价因子，
#: 等权、未做样本外标定），只允许点名产出，默认三档输出不受影响。
OBSERVE_ONLY_TIERS: frozenset[str] = frozenset({'short', 'factor_lib5'})

#: 档位标识：前三档为默认产出档；``factor_lib5`` 见 ``OBSERVE_ONLY_TIERS``
TIER_KEYS: tuple[str, ...] = ('short', 'mid', 'long', 'factor_lib5')

#: 生产打分权重文件：随仓库版本管理，三档权重只从这里加载
SCORE_WEIGHTS_PATH = (Path(__file__).resolve().parents[2]
                      / 'config' / 'advice_score_weights.json')

#: 权重文件必备字段（缺一即 ``SpecError`` 并点名字段）
SCORE_WEIGHTS_REQUIRED_FIELDS: tuple[str, ...] = (
    'version', 'as_of', 'created_at', 'sha256', 'columns', 'tiers')


def score_weights_sha256(document: dict) -> str:
    """权重文件自校验哈希：对除 ``sha256`` 外的全部字段做规范化 JSON 后取 SHA256。"""
    payload = {key: value for key, value in document.items() if key != 'sha256'}
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False,
                           separators=(',', ':')).encode('utf-8')
    return hashlib.sha256(canonical).hexdigest()


def _read_weights_document(resolved: Path) -> dict:
    """读取并解析权重文件，保证顶层是 JSON 对象。"""
    try:
        raw = resolved.read_text(encoding='utf-8')
    except OSError as exc:
        raise SpecError(f'打分权重文件不可读或不存在: {resolved}（{exc}）') from exc
    try:
        document = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise SpecError(f'打分权重文件不是合法 JSON: {resolved}（{exc}）') from exc
    if not isinstance(document, dict):
        raise SpecError(f'打分权重文件顶层必须是 JSON 对象: {resolved}')
    return document


def _validate_weights_header(document: dict, resolved: Path) -> set[str]:
    """校验必备字段、字符串字段、columns 清单与 sha256，返回列名集合。"""
    for name in SCORE_WEIGHTS_REQUIRED_FIELDS:
        if name not in document:
            raise SpecError(f'打分权重文件缺少字段: {name}（{resolved}）')
    for name in ('version', 'as_of', 'created_at'):
        value = document[name]
        if not isinstance(value, str) or not value.strip():
            raise SpecError(f'打分权重文件字段 {name} 必须是非空字符串（{resolved}）')
    declared = document['columns']
    if (not isinstance(declared, list) or not declared
            or not all(isinstance(item, str) and item for item in declared)):
        raise SpecError(f'打分权重文件字段 columns 必须是非空字符串数组（{resolved}）')
    if len(set(declared)) != len(declared):
        raise SpecError(f'打分权重文件字段 columns 存在重复列名（{resolved}）')
    expected_sha = score_weights_sha256(document)
    if document['sha256'] != expected_sha:
        raise SpecError(
            f'打分权重文件字段 sha256 校验失败: 记录 {document["sha256"]!r}，'
            f'实算 {expected_sha!r}（{resolved}）')
    return set(declared)


def _validate_tiers_shell(document: dict, resolved: Path) -> dict:
    """校验 tiers 顶层结构：必须是 JSON 对象且档位键都在 ``TIER_KEYS`` 内。"""
    tiers = document['tiers']
    if not isinstance(tiers, dict):
        raise SpecError(f'打分权重文件字段 tiers 必须是 JSON 对象（{resolved}）')
    unknown = sorted(set(tiers) - set(TIER_KEYS))
    if unknown:
        raise SpecError(
            f'打分权重文件 tiers 含未知档位: {unknown}（可用 {list(TIER_KEYS)}）')
    return tiers


def _parse_tier(key: str, entries: object, declared_set: set[str],
                resolved: Path) -> tuple[FactorSpec, ...]:
    """校验并解析单档权重条目；档内绝对权重和必须为 1.0（±1e-9）。"""
    if not isinstance(entries, list) or not entries:
        raise SpecError(
            f'打分权重文件字段 tiers.{key} 缺失或不是非空数组（{resolved}）')
    specs: list[FactorSpec] = []
    seen: set[str] = set()
    for index, entry in enumerate(entries):
        prefix = f'tiers.{key}[{index}]'
        if not isinstance(entry, dict):
            raise SpecError(f'打分权重文件 {prefix} 必须是 JSON 对象（{resolved}）')
        for name in ('column', 'label', 'weight', 'direction'):
            if name not in entry:
                raise SpecError(
                    f'打分权重文件 {prefix} 缺少字段: {name}（{resolved}）')
        column = entry['column']
        if column not in declared_set:
            raise SpecError(
                f'打分权重文件列名不匹配: {prefix}.column={column!r} '
                f'不在 columns 清单内（{resolved}）')
        if column in seen:
            raise SpecError(
                f'打分权重文件 {prefix} 列名重复: {column!r}（{resolved}）')
        label = entry['label']
        if not isinstance(label, str) or not label.strip():
            raise SpecError(
                f'打分权重文件 {prefix}.label 必须是非空字符串（{resolved}）')
        weight = entry['weight']
        if (isinstance(weight, bool) or not isinstance(weight, (int, float))
                or not math.isfinite(weight) or weight <= 0.0):
            raise SpecError(
                f'打分权重文件权重值异常: {prefix}.weight={weight!r}，'
                f'须为有限正数（{resolved}）')
        direction = entry['direction']
        if direction not in (1, -1):
            raise SpecError(
                f'打分权重文件取值越界: {prefix}.direction={direction!r}，'
                f'只能是 1 或 -1（{resolved}）')
        seen.add(column)
        specs.append(FactorSpec(column=column, label=label,
                                weight=float(weight),
                                direction=float(direction)))
    total = sum(abs(spec.weight) for spec in specs)
    if not math.isclose(total, 1.0, rel_tol=0.0, abs_tol=1e-9):
        raise SpecError(
            f'打分权重和异常: tiers.{key} 绝对权重和={total:.12f}，'
            f'须为 1.0（±1e-9）（{resolved}）')
    return tuple(specs)


def load_score_weights(path: str | Path | None = None
                       ) -> dict[str, tuple[FactorSpec, ...]]:
    """从版本化权重文件加载三档 ``(column, label, weight, direction)``。

    严格模式：文件缺失、JSON 非法、字段缺失、哈希不符、列名不在清单或未被使用、
    权重非有限正数、档内绝对权重和偏离 1.0，一律抛 ``SpecError`` 并点名字段，
    不静默回退任何代码内常量。
    """
    resolved = Path(path) if path is not None else SCORE_WEIGHTS_PATH
    document = _read_weights_document(resolved)
    declared_set = _validate_weights_header(document, resolved)
    tiers = _validate_tiers_shell(document, resolved)
    used: set[str] = set()
    weights: dict[str, tuple[FactorSpec, ...]] = {}
    for key in TIER_KEYS:
        specs = _parse_tier(key, tiers.get(key), declared_set, resolved)
        used.update(spec.column for spec in specs)
        weights[key] = specs
    unused = sorted(declared_set - used)
    if unused:
        raise SpecError(
            f'打分权重文件列名不匹配: columns 清单中未被任何档位使用的列 '
            f'{unused}（{resolved}）')
    return weights


def build_tier_presets(weights: dict[str, tuple[FactorSpec, ...]],
                       params: dict[str, TierConfig] | None = None
                       ) -> dict[str, TierConfig]:
    """用权重文件加载结果装配三档 ``TierConfig``（非权重参数取 ``TIER_PARAMS``）。"""
    base = TIER_PARAMS if params is None else params
    missing = [key for key in TIER_KEYS if key not in weights]
    if missing:
        raise SpecError(f'打分权重缺少档位: {missing}')
    return {key: replace(base[key], factors=tuple(weights[key]))
            for key in TIER_KEYS}


TIER_PARAMS: dict[str, TierConfig] = {
    'short': TierConfig(
        key='short',
        label='短线',
        lookback_days=120,
        min_hold_days=5,
        confirm_days=2,
        validity_days=20,
        buy_percentile=0.92,
        sell_percentile=0.35,
        max_positions=12,
        edge_scale=0.04,
        signal_decay=0.20,
        max_volatility=0.80,
        max_atr_pct=0.070,
        min_amount=2.0e7,
        note=('短线档位未通过样本外验证：实测年化单边换手约 11.2x，'
              '未达 ≤4x 标定筛选门槛、未通过样本外，仅作观察，不建议据此实盘下单'),
    ),
    'mid': TierConfig(
        key='mid',
        label='中线',
        lookback_days=250,
        min_hold_days=20,
        confirm_days=3,
        validity_days=60,
        buy_percentile=0.90,
        sell_percentile=0.30,
        max_positions=15,
        edge_scale=0.08,
        signal_decay=0.50,
        max_volatility=0.60,
        max_atr_pct=0.050,
        min_amount=3.0e7,
    ),
    'long': TierConfig(
        key='long',
        label='长线',
        lookback_days=500,
        min_hold_days=60,
        confirm_days=5,
        validity_days=240,
        buy_percentile=0.88,
        sell_percentile=0.25,
        max_positions=15,
        edge_scale=0.15,
        signal_decay=0.80,
        max_volatility=0.50,
        max_atr_pct=0.040,
        min_amount=5.0e7,
    ),
    # F3 第一批：factor_lib technical 5 条量价因子接入档位。除因子集外其余参数
    # 沿用中线档（持有期/换手上限/成本门槛同口径），等权权重见权重文件。
    'factor_lib5': TierConfig(
        key='factor_lib5',
        label='量价因子库(5条)',
        lookback_days=250,
        min_hold_days=20,
        confirm_days=3,
        validity_days=60,
        buy_percentile=0.90,
        sell_percentile=0.30,
        max_positions=15,
        edge_scale=0.08,
        signal_decay=0.50,
        max_volatility=0.60,
        max_atr_pct=0.050,
        min_amount=3.0e7,
        note=('F3 第一批：factor_lib 量价因子等权接入，未做样本外标定，'
              '仅点名时产出，不进入默认三档'),
    ),
}


#: 生产档位（因子权重来自 config/advice_score_weights.json，不再硬编码）
TIER_PRESETS: dict[str, TierConfig] = build_tier_presets(load_score_weights())


@dataclass(frozen=True)
class RiskEngineMergeConfig:
    """推荐链风控合并开关：把推荐侧分散的组合级风控过滤收口成一次
    ``RiskEngine`` 调用。

    默认关闭即旧行为——不构造引擎、不读任何额外数据、推荐结果逐位一致。
    启用后引擎以 ``shadow=True`` 运行：命中项只写进 shadow 列表与日志，
    不改变 BUY/HOLD/SELL 结论，也不影响任何既有输出字段取值。
    """

    enabled: bool = False
    #: 影子开关；合并初期只允许 True（只记账不拦截）。
    shadow: bool = True

    def validate(self) -> None:
        if not self.shadow:
            raise ValueError(
                'RiskEngineMergeConfig.shadow 只支持 True：合并初期只记账不拦截')


@dataclass(frozen=True)
class AdviceConfig:
    """一次推荐生成所需的全部参数。"""

    tiers: dict[str, TierConfig] = field(default_factory=lambda: dict(TIER_PRESETS))
    constraints: PortfolioConstraints = field(default_factory=PortfolioConstraints)
    costs: TradingCosts = field(default_factory=TradingCosts)
    turnover: TurnoverConfig = field(default_factory=TurnoverConfig)
    risk: RiskFilterConfig = field(default_factory=RiskFilterConfig)
    #: 单票最少历史行数（不足则 AVOID）
    min_history_rows: int = MIN_HISTORY_ROWS
    #: 有效因子权重占档位总权重的最低比例，不足则不打分（2026-11-23 起 0.5）。
    #: 新股/复牌票只剩少数短窗口因子时，重新归一会把它们放大成 100% 权重。
    min_factor_coverage: float = 0.5
    #: 单票最低参考价（过滤仙股）
    min_price: float = 1.0
    #: 每个档位最多输出多少条 AVOID 观察项
    max_avoid_rows: int = 10
    #: 因子集开关：legacy=原 12 因子；extended=legacy + 6 类扩展因子
    factor_set: str = 'legacy'
    #: 软筛选（仅 extended 生效）
    soft_filter: SoftFilterConfig = field(default_factory=SoftFilterConfig)
    #: 统一排除层（三条规则各自开关，默认全部关闭）
    exclusion: ExclusionLayerConfig = field(
        default_factory=ExclusionLayerConfig)
    #: 可交易性过滤（实盘建议层默认开启，研究回测层由 runner spec 默认关闭）
    tradability: TradabilityFilterConfig = field(
        default_factory=TradabilityFilterConfig)
    #: 归一化方式：'zscore'（默认）或 'percentile'
    normalization: str = 'zscore'
    #: 推荐链风控合并（shadow，默认关闭即旧行为）
    engine_merge: RiskEngineMergeConfig = field(
        default_factory=RiskEngineMergeConfig)

    def tier(self, key: str) -> TierConfig:
        if key not in self.tiers:
            available = ', '.join(sorted(self.tiers))
            raise KeyError(f"未知档位 '{key}'，可用: {available}")
        return self.tiers[key]

    def effective_min_hold(self, tier: TierConfig) -> int:
        """换手控制的全局最小持有期覆盖。"""
        if self.turnover.min_hold_days_override is not None:
            return max(0, self.turnover.min_hold_days_override)
        return max(0, tier.min_hold_days)


def default_output_tiers(
        tiers: dict[str, TierConfig] | None = None) -> list[str]:
    """默认产出的档位集合：排除 ``OBSERVE_ONLY_TIERS``。

    ``TIER_PRESETS`` 仍保留 short 配置，供历史回放与显式复核使用，
    但任何「未指定档位」的调用（CLI / 引擎 / UI）都不再默认产出 short。
    """
    source = TIER_PRESETS if tiers is None else tiers
    return [key for key in source if key not in OBSERVE_ONLY_TIERS]


def default_config(factor_set: str = 'extended',
                   soft_filter_enabled: bool = True,
                   margin_filter: MarginFilterConfig | None = None,
                   exclusion: ExclusionLayerConfig | None = None
                   ) -> AdviceConfig:
    """返回一套默认参数（默认启用扩展因子集，排除层三条规则默认全关）。

    ``factor_set='legacy'`` 时完全回到原 12 因子与无软筛选行为，
    用于 A/B 对照。``margin_filter`` 是旧入口，等价于只覆盖排除层的
    融资余额规则；``exclusion`` 给出完整排除层配置。两者同时给出时
    ``margin_filter`` 优先覆盖 ``exclusion.margin``。
    """
    if factor_set not in ('legacy', 'extended'):
        raise ValueError(f"factor_set 只能是 legacy/extended，实际 {factor_set!r}")
    layer = exclusion or ExclusionLayerConfig()
    if margin_filter is not None:
        layer = replace(layer, margin=margin_filter)
    layer.validate()
    tiers = dict(TIER_PRESETS)
    if factor_set == 'extended':
        from src.advice.factor_sets import build_extended_tiers

        tiers = build_extended_tiers(TIER_PRESETS)
    return AdviceConfig(
        tiers=tiers,
        factor_set=factor_set,
        soft_filter=SoftFilterConfig(enabled=soft_filter_enabled),
        exclusion=layer,
    )
