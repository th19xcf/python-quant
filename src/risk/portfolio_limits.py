"""组合风险限额配置：把 ``src.risk`` 的规则集接入回测主链路。

现状（2026-12-18 起）：随包配置文件 ``config/portfolio_risk_limits.json`` 为
``enabled=true, shadow=false``，实际只开两条——``max_gross_exposure=0.98`` 与
``max_position_weight=0.10``；``include_industry`` / ``include_liquidity`` 均置
``false``，行业集中度、流动性容量规则不装配，``max_portfolio_volatility`` 仍为
``null``（不启用）。依据 ``docs/evidence/20261218/组合限额_gross_exposure_A_B_2026-12-18.md``。

口径（必须按此引用，不得改写）
------------------------------
``max_gross_exposure=0.98`` 的性质是**仓位缓冲 / 保留约 2% 现金**，**不是**风险
熔断、不是回撤保护、也不得表述为收益增强。该 A/B 单窗口 6 个月的差异为噪声级
（年化 +0.1358pp、最大回撤浅 0.3619pp、Sharpe −0.0081、独立窗口数 1），只能说明
「开限未损害该窗口收益与回撤结构」。``max_position_weight=0.10`` 在等权 5,000 只
下零触发，仅作兜底。

设计约束
--------
- **关闭态等价**：``PortfolioRiskLimits.enabled=False`` 时不向引擎追加任何规则，
  回测结果与接入前逐值一致；配置缺失同样视为关闭（``research_default()``）。
- **显式开关与配置**：开关与阈值统一放在 ``config/portfolio_risk_limits.json``，
  也可由调用方直接传 ``PortfolioRiskLimits``（测试与实验用）。
- **拒绝原因**：限制由 ``RiskEngine`` 在成交前逐笔审查，被拒订单连同规则名
  与原因写入结果 ``rejected_orders``，与既有风控拒绝同一条链路。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, fields
from pathlib import Path
from typing import Any, Dict, List, Mapping

from src.risk.rules import (
    DEFAULT_RISK_LIMITS,
    MaxAdvParticipation,
    MaxDrawdownCircuit,
    MaxGrossExposure,
    MaxIndustryHHI,
    MaxIndustryWeight,
    MaxOrderVolumeRatio,
    MaxPortfolioVolatility,
    MaxPositionWeight,
    MinCashReserve,
    RiskEngine,
    Rule,
)

#: 默认配置文件；缺失即视为关闭（不报错，避免裸引擎/单测依赖配置目录）
DEFAULT_CONFIG_PATH = (Path(__file__).resolve().parents[2]
                       / 'config' / 'portfolio_risk_limits.json')

#: 新增阈值（不属于 ``DEFAULT_RISK_LIMITS`` 的既有九项，故单独声明）
DEFAULT_MAX_GROSS_EXPOSURE = 1.0
DEFAULT_VOLATILITY_WINDOW = 20


@dataclass(frozen=True)
class PortfolioRiskLimits:
    """组合风险限额配置。

    既有阈值默认取 ``DEFAULT_RISK_LIMITS``（唯一真源），新增的总仓位与
    波动率上限在本模块单独声明。``enabled=False`` 时 :meth:`build_rules`
    不追加任何规则，行为与未接入时一致。
    """

    enabled: bool = False
    #: 影子模式：组合限额规则照常判定并记录被拒原因，但订单不剔除；硬拦截
    #: （涨跌停/停牌/流动性）不受影响。需与 ``enabled=True`` 同开才生效。
    shadow: bool = False
    max_position_weight: float = DEFAULT_RISK_LIMITS['max_position_weight']
    max_industry_weight: float = DEFAULT_RISK_LIMITS['max_industry_weight']
    max_industry_hhi: float = DEFAULT_RISK_LIMITS['max_industry_hhi']
    max_drawdown: float = DEFAULT_RISK_LIMITS['max_drawdown']
    drawdown_window: int = int(DEFAULT_RISK_LIMITS['drawdown_window'])
    min_cash_reserve: float = DEFAULT_RISK_LIMITS['min_cash_reserve']
    max_gross_exposure: float = DEFAULT_MAX_GROSS_EXPOSURE
    max_order_volume_ratio: float = DEFAULT_RISK_LIMITS['max_order_volume_ratio']
    max_adv_participation: float = DEFAULT_RISK_LIMITS['max_adv_participation']
    adv_window: int = int(DEFAULT_RISK_LIMITS['adv_window'])
    #: 年化已实现波动率上限；None 表示不启用该条（默认）
    max_portfolio_volatility: float | None = None
    volatility_window: int = DEFAULT_VOLATILITY_WINDOW
    #: 行业类规则开关：无行业映射的组合可关闭，避免开仓即被拒
    include_industry: bool = True
    #: 流动性类规则开关：缺少 ADV 输入的合成数据可关闭
    include_liquidity: bool = True

    def validate(self) -> None:
        """取值范围校验；非法配置直接抛 ``ValueError``，不做静默兜底。"""
        if not isinstance(self.enabled, bool):
            raise TypeError(f'enabled 必须是布尔值，实际 {self.enabled!r}')
        if not isinstance(self.shadow, bool):
            raise TypeError(f'shadow 必须是布尔值，实际 {self.shadow!r}')
        for name in ('max_position_weight', 'max_industry_weight',
                     'max_industry_hhi', 'max_drawdown', 'max_gross_exposure',
                     'max_order_volume_ratio', 'max_adv_participation'):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise TypeError(f'{name} 必须是数字，实际 {value!r}')
            if not (0 < float(value) <= 1.0):
                raise ValueError(f'{name} 必须在 (0, 1] 内，实际 {value!r}')
        if isinstance(self.min_cash_reserve, bool) or not isinstance(
                self.min_cash_reserve, (int, float)) or self.min_cash_reserve < 0:
            raise ValueError(
                f'min_cash_reserve 必须是非负数，实际 {self.min_cash_reserve!r}')
        for name in ('drawdown_window', 'adv_window', 'volatility_window'):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f'{name} 必须是正整数，实际 {value!r}')
        if self.max_portfolio_volatility is not None:
            value = self.max_portfolio_volatility
            if isinstance(value, bool) or not isinstance(value, (int, float)) \
                    or value <= 0:
                raise ValueError(
                    f'max_portfolio_volatility 必须是正数或 None，实际 {value!r}')

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, Any], *,
                     source: str = '') -> PortfolioRiskLimits:
        """从配置字典构造；未知字段直接报错，避免拼写错误被静默忽略。"""
        allowed = {item.name for item in fields(cls)}
        unknown = sorted(set(mapping) - allowed)
        if unknown:
            raise ValueError(
                f'{source or "组合风险限额配置"} 出现未知字段 {unknown}；'
                f'允许字段：{", ".join(sorted(allowed))}')
        limits = cls(**dict(mapping))
        limits.validate()
        return limits

    @classmethod
    def research_default(cls) -> PortfolioRiskLimits:
        """研究回测默认值：关闭，所有约束不生效。"""
        return cls(enabled=False)

    def describe(self) -> Dict[str, Any]:
        """可写入回测结果的配置快照（仅启用时由 pipeline 落盘）。"""
        return {
            'enabled': self.enabled,
            'max_position_weight': self.max_position_weight,
            'max_industry_weight': self.max_industry_weight,
            'max_industry_hhi': self.max_industry_hhi,
            'max_drawdown': self.max_drawdown,
            'drawdown_window': self.drawdown_window,
            'min_cash_reserve': self.min_cash_reserve,
            'max_gross_exposure': self.max_gross_exposure,
            'max_order_volume_ratio': self.max_order_volume_ratio,
            'max_adv_participation': self.max_adv_participation,
            'adv_window': self.adv_window,
            'max_portfolio_volatility': self.max_portfolio_volatility,
            'volatility_window': self.volatility_window,
            'include_industry': self.include_industry,
            'include_liquidity': self.include_liquidity,
            'shadow': self.shadow,
        }

    def build_rules(self, base_rules: List[Rule] | None = None) -> List[Rule]:
        """在既有可交易性规则之后追加组合约束；关闭时原样返回。"""
        rules: List[Rule] = list(base_rules or [])
        if not self.enabled:
            return rules
        rules.append(MaxPositionWeight(self.max_position_weight))
        if self.include_industry:
            rules.append(MaxIndustryWeight(self.max_industry_weight))
            rules.append(MaxIndustryHHI(self.max_industry_hhi))
        rules.append(MaxGrossExposure(self.max_gross_exposure))
        rules.append(MaxDrawdownCircuit(self.max_drawdown,
                                        int(self.drawdown_window)))
        rules.append(MinCashReserve(self.min_cash_reserve))
        if self.include_liquidity:
            rules.append(MaxOrderVolumeRatio(self.max_order_volume_ratio))
            rules.append(MaxAdvParticipation(self.max_adv_participation,
                                             int(self.adv_window)))
        if self.max_portfolio_volatility is not None:
            rules.append(MaxPortfolioVolatility(
                self.max_portfolio_volatility, int(self.volatility_window)))
        return rules

    def build_risk_engine(self, base_rules: List[Rule] | None = None) -> RiskEngine:
        """构造带组合约束的 ``RiskEngine``（关闭时只含调用方给出的基础规则）。

        ``shadow=True`` 且 ``enabled=True`` 时引擎进入影子模式：组合限额类规则
        违规只记录、不拦截订单。
        """
        self.validate()
        return RiskEngine(self.build_rules(base_rules),
                          shadow=self.enabled and self.shadow)


def load_portfolio_risk_limits(
        path: str | Path | None = None) -> PortfolioRiskLimits:
    """读取限额配置；文件缺失返回关闭默认值，JSON/取值非法直接报错。"""
    config_path = Path(path) if path is not None else DEFAULT_CONFIG_PATH
    if not config_path.is_file():
        return PortfolioRiskLimits.research_default()
    try:
        payload = json.loads(config_path.read_text(encoding='utf-8'))
    except json.JSONDecodeError as exc:
        raise ValueError(f'组合风险限额配置不是合法 JSON：{config_path}（{exc}）') from exc
    if not isinstance(payload, dict):
        raise TypeError(f'组合风险限额配置顶层必须是对象：{config_path}')
    return PortfolioRiskLimits.from_mapping(payload, source=str(config_path))


__all__ = [
    'DEFAULT_CONFIG_PATH',
    'DEFAULT_MAX_GROSS_EXPOSURE',
    'DEFAULT_VOLATILITY_WINDOW',
    'PortfolioRiskLimits',
    'load_portfolio_risk_limits',
]
