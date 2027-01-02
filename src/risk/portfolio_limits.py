"""组合风险限额配置：把 ``src.risk`` 的规则集接入回测主链路。

现状（2026-12-18 起）：随包配置文件 ``config/portfolio_risk_limits.json`` 为
``enabled=true, shadow=true``——组合限额规则照常判定并记录，但**只记账不拦截**
（影子期）；``include_industry`` / ``include_liquidity`` 置 ``true``，
装配总仓位、单票、行业集中度（权重 + HHI）、流动性（单日量比 + ADV 参与率）、
现金保留与回撤熔断；``max_portfolio_volatility`` 仍为 ``null``（不启用）。
回撤熔断带恢复出口：触发后须经过 ``drawdown_cooldown_days`` 个交易日冷却（触发日
次日为第 1 天）并回升到 ``-max_drawdown*(1-drawdown_recovery_ratio)`` 才恢复买入，
不再是无出口的「只卖不买」。涨跌停 / 停牌等不可成交类硬拦截（``shadowable=False``）不受影子
开关影响。

行业与流动性两组的装配口径（2026-12-18 第二轮）
------------------------------------------------
- 行业两组（``max_industry_weight`` / ``max_industry_hhi``）本身
  ``shadowable=True``，影子期只记账；行业映射取自 ``meta/industry_pit``
  的 PIT 区间表（``as_of`` 取回测起始日），缺标签持仓按规则原逻辑记为违规。
- 流动性两组（``max_order_volume_ratio`` / ``max_adv_participation``）默认为
  **硬拦截**（不可成交类）；仅在 ``shadow=True`` 时改装配
  :class:`_ShadowableOrderVolumeRatio` / :class:`_ShadowableAdvParticipation`，
  使影子期只记账。非影子（真开限额）仍装配原类，保持硬拦语义不变。
依据 ``docs/evidence/20261218/组合限额_gross_exposure_A_B_2026-12-18.md`` 与
``work/影子启用_20261218/结论_2026-12-18.md``，以及 2026-12-18 风险隐患审计（H3：
回撤熔断缺恢复出口）。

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
    EquityCurveInvalid,
    MaxAdvParticipation,
    MaxDrawdownCircuit,
    MaxGrossExposure,
    MaxIndustryHHI,
    MaxIndustryWeight,
    MaxOrderVolumeRatio,
    MaxPortfolioVolatility,
    MaxPositionWeight,
    MinCashReserve,
    Order,
    Portfolio,
    RiskEngine,
    Rule,
    RuleResult,
)

#: 默认配置文件；缺失即视为关闭（不报错，避免裸引擎/单测依赖配置目录）
DEFAULT_CONFIG_PATH = (Path(__file__).resolve().parents[2]
                       / 'config' / 'portfolio_risk_limits.json')

#: 新增阈值（不属于 ``DEFAULT_RISK_LIMITS`` 的既有九项，故单独声明）
DEFAULT_MAX_GROSS_EXPOSURE = 1.0
DEFAULT_VOLATILITY_WINDOW = 20


class _ShadowableOrderVolumeRatio(MaxOrderVolumeRatio):
    """影子期专用的当日量占比规则：违规只记账、不拦截。

    原类 ``shadowable=False``（不可成交类上限，真开限额时必须硬拦）；影子期
    要回答「按当前真实轨迹会有多少单被这条拦掉」，故仅在 ``shadow=True``
    装配时改用本子类，``name`` 与阈值语义完全继承原类。撮合侧的容量缩放
    与影子放行叠加只影响观察口径，不影响真实限额路径。
    """

    shadowable = True


class _ShadowableAdvParticipation(MaxAdvParticipation):
    """影子期专用的 ADV 参与率规则：违规只记账、不拦截（理由同上）。"""

    shadowable = True


class DrawdownCircuitWithRecovery(MaxDrawdownCircuit):
    """回撤熔断 + 冷却期 + 恢复阈值：触发后给出明确的恢复出口。

    旧 ``MaxDrawdownCircuit`` 只在 ``dd < -limit`` 时拒买、回升过 ``-limit`` 即恢复；
    若净值长期横盘，策略会长期「只卖不买」且没有可见出口。本类增加两个条件：

    - ``cooldown_days``：触发后须再经过 N 个交易日才允许恢复，触发日次日为第 1 天。
      触发落在第 T 个交易日时，冷却覆盖 T+1…T+N，最早 T+N+1 可恢复；``cooldown_days=1``
      表示次日仍禁买、第 2 个交易日起可恢复，**不等于关闭**（旧实现 ``0`` 与 ``1``
      行为完全相同）。冷却按权益曲线的交易日序推进，与「当天有没有买单被检查到」
      无关；冷却期内再次触发（回撤继续扩大）从最近一次触发重算。
    - ``recovery_ratio``：回撤须回升到 ``-limit*(1-recovery_ratio)`` 之上。

    两个参数都为 0 时逐值等价于旧规则（回升过 ``-limit`` 即恢复），保证默认关闭态
    与既有单测/回测结果不变。``sell`` 一律放行，允许熔断期主动减仓。
    """

    name = 'max_drawdown_circuit'
    shadowable = True

    def __init__(self, limit: float | None = None, window: int | None = None, *,
                 cooldown_days: int = 0, recovery_ratio: float = 0.0):
        super().__init__(limit, window)
        if isinstance(cooldown_days, bool) or not isinstance(cooldown_days, int) \
                or cooldown_days < 0:
            raise ValueError(f'回撤冷却期必须是 >=0 的整数，实际 {cooldown_days!r}')
        if isinstance(recovery_ratio, bool) or not isinstance(
                recovery_ratio, (int, float)) or not (0.0 <= float(recovery_ratio) < 1.0):
            raise ValueError(f'回撤恢复比例必须在 [0, 1) 内，实际 {recovery_ratio!r}')
        self.cooldown_days = int(cooldown_days)
        self.recovery_ratio = float(recovery_ratio)
        self._blocked = False
        #: 最近一次触发所在交易日在权益曲线中的序号；冷却从它起算。
        self._trigger_index: int | None = None

    @staticmethod
    def _day_index(portfolio: Portfolio) -> int | None:
        """当前交易日在权益曲线中的序号；曲线为空返回 ``None``。

        引擎逐日 ``append`` 一条权益点，因此序号差就是经过的交易日数。旧实现用
        「被检查过的日期集合」计数，当天没有买单就不会推进冷却（连冷却期都不会结束）。
        """
        curve = portfolio.equity_curve
        return None if not curve else len(curve) - 1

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
        today = self._day_index(portfolio)
        if dd < -self.limit:
            self._blocked = True
            self._trigger_index = today
            extra = (f'；冷却 {self.cooldown_days} 个交易日' if self.cooldown_days
                     else '')
            return RuleResult(
                False,
                f"组合回撤 {dd:.2%} 超过熔断上限 −{self.limit:.2%}，停止开新仓{extra}"
            )
        if not self._blocked:
            return RuleResult(True)

        elapsed = (0 if today is None or self._trigger_index is None
                   else max(today - self._trigger_index, 0))
        recovery_line = -self.limit * (1.0 - self.recovery_ratio)
        recovered = dd >= recovery_line
        cooled = elapsed > self.cooldown_days
        if recovered and cooled:
            self._blocked = False
            self._trigger_index = None
            return RuleResult(True)

        reasons = []
        if not recovered:
            reasons.append(f"回撤 {dd:.2%} 未回升至 −{abs(recovery_line):.2%}")
        if not cooled:
            reasons.append(
                f"冷却期未满（已过 {elapsed} / {self.cooldown_days} 个交易日）")
        return RuleResult(False, '回撤熔断恢复条件未满足：' + '；'.join(reasons))


# ---------------------------------------------------------------------------
# 风格暴露上限 / 协方差口径组合波动上限（默认 null 关闭）
# ---------------------------------------------------------------------------

def load_style_exposure_panel(path: Any) -> tuple[
        Dict[Any, Dict[str, Dict[str, float]]], tuple[str, ...]]:
    """读取风格暴露面板：``date/trade_date, ts_code, local_style_*``。

    面板缺失、不可读、缺 ``ts_code``/日期列、``local_style_*`` 整列全为 null
    或无任何有效行时一律抛 ``SpecError``，不静默跳过（开关既已打开，缺输入
    必须显式失败）。

    Returns:
        ``(exposures, styles)``：``exposures[day][ts_code][column] = 暴露值``，
        ``styles`` 为实际有值的 ``local_style_*`` 列名。
    """
    import polars as pl

    from src.risk.style_exposure import STYLE_PREFIX
    from src.utils.dates import as_date
    from src.utils.exceptions import SpecError

    if path is None:
        raise SpecError(
            '风格暴露上限已启用（max_style_exposure 非 null），但未提供风格暴露'
            '面板路径；需先用 src.risk.style_exposure.load_local_style_features '
            '+ build_style_exposure 生成面板，再作为 style_exposure_path 传入')
    panel_path = Path(path)
    if not panel_path.is_file():
        raise SpecError(
            f'风格暴露上限已启用，但风格暴露面板不可用：{panel_path}；该上限需要'
            '该面板（列 date/trade_date, ts_code, local_style_*）')
    try:
        frame = pl.read_parquet(str(panel_path))
    except Exception as exc:  # noqa: BLE001 - 文件边界统一转 SpecError
        raise SpecError(
            f'风格暴露面板不可读：{panel_path}（{type(exc).__name__}: {exc}）') from exc
    date_col = 'trade_date' if 'trade_date' in frame.columns else 'date'
    styles = tuple(c for c in frame.columns if c.startswith(STYLE_PREFIX))
    if 'ts_code' not in frame.columns or date_col not in frame.columns or not styles:
        raise SpecError(
            f'风格暴露面板缺列：需要 {date_col} / ts_code / local_style_*，'
            f'实际列 {frame.columns}')
    usable = tuple(c for c in styles if bool(frame[c].is_not_null().any()))
    if not usable:
        raise SpecError(
            f'风格暴露面板的 local_style_* 整列不可用（全部 null）：{panel_path}；'
            '不得静默跳过风格暴露上限')
    exposures: Dict[Any, Dict[str, Dict[str, float]]] = {}
    for row in frame.select([date_col, 'ts_code', *usable]).iter_rows(named=True):
        day = as_date(row[date_col])
        if day is None:
            continue
        values = {column: float(row[column]) for column in usable
                  if row[column] is not None}
        if values:
            exposures.setdefault(day, {})[str(row['ts_code'])] = values
    if not exposures:
        raise SpecError(f'风格暴露面板无任何有效行：{panel_path}')
    return exposures, usable


class MaxStyleExposure(Rule):
    """风格暴露上限：组合按持仓市值加权的风格暴露绝对值超限即停止开新仓。

    暴露取 ``src.risk.style_exposure.build_style_exposure`` 产出的
    ``local_style_<name>`` 面板（已做行业 + lnMV 中性化与逐日 z-score），按
    「买入后权重」预估；``sell`` 放行。面板当日无覆盖、或持仓/候选票缺该风格
    取值时 fail-closed 拒绝，不静默跳过。
    """

    name = 'max_style_exposure'
    shadowable = True

    def __init__(self, limit: float,
                 exposures: Mapping[Any, Mapping[str, Mapping[str, float]]],
                 styles: Any):
        if isinstance(limit, bool) or not isinstance(limit, (int, float)) \
                or float(limit) <= 0:
            raise ValueError(f'风格暴露上限必须为正数，实际 {limit!r}')
        if not exposures:
            raise ValueError('风格暴露上限需要非空的风格暴露面板')
        if not styles:
            raise ValueError('风格暴露上限需要至少一个可用的 local_style_* 列')
        self.limit = float(limit)
        self.exposures = exposures
        self.styles = tuple(styles)

    def check(self, order: Order, portfolio: Portfolio) -> RuleResult:
        if order.side != 'buy':
            return RuleResult(True)

        tv = portfolio.current_total_value()
        if tv <= 0:
            return RuleResult(False, '组合总资产为 0，无法买入')

        weights: Dict[str, float] = {}
        for code, qty in portfolio.positions.items():
            if qty <= 0:
                continue
            weights[str(code)] = portfolio.value_of(code) / tv
        weights[order.ts_code] = (weights.get(order.ts_code, 0.0)
                                  + order.notional / tv)

        day_map = self.exposures.get(order.trade_date)
        if not day_map:
            return RuleResult(
                False,
                f'风格暴露面板缺 {order.trade_date} 当日覆盖，无法评估风格暴露，'
                '拒绝开新仓')
        totals = dict.fromkeys(self.styles, 0.0)
        for code, weight in weights.items():
            values = day_map.get(code)
            if not values:
                return RuleResult(
                    False,
                    f'{code} 在 {order.trade_date} 缺风格暴露，无法评估风格暴露，'
                    '拒绝开新仓')
            for style in self.styles:
                value = values.get(style)
                if value is None:
                    return RuleResult(
                        False,
                        f'{code} 的 {style} 无有效暴露值，无法评估风格暴露，'
                        '拒绝开新仓')
                totals[style] += weight * float(value)

        breached = [(style, total) for style, total in totals.items()
                    if abs(total) > self.limit]
        if breached:
            detail = '、'.join(f'{style}={total:+.3f}' for style, total in breached)
            return RuleResult(
                False,
                f'组合风格暴露超上限 {self.limit:.3f}：{detail}，停止开新仓')
        return RuleResult(True)


class MaxCovarianceVolatility(Rule):
    """组合年化波动上限（事前协方差口径）：``sqrt(w'Σw)`` 超限即停止开新仓。

    与 ``MaxPortfolioVolatility``（权益曲线已实现波动）互补：本规则用
    ``src.portfolio.covariance`` 对资产收益矩阵估协方差（默认 Ledoit-Wolf
    收缩 + 特征值截断），按「买入后权重」预判组合波动，属事前口径。
    协方差不覆盖候选票或其他持仓时 fail-closed 拒绝；``sell`` 放行。
    """

    name = 'max_covariance_volatility'
    shadowable = True

    def __init__(self, limit: float, covariance: Any, codes: Any, *,
                 method: str = 'ledoit_wolf'):
        import numpy as np

        if isinstance(limit, bool) or not isinstance(limit, (int, float)) \
                or float(limit) <= 0:
            raise ValueError(f'组合波动上限必须为正数，实际 {limit!r}')
        self.limit = float(limit)
        self.codes = tuple(str(code) for code in codes)
        if not self.codes:
            raise ValueError('组合波动上限需要非空的资产代码顺序')
        matrix = np.asarray(covariance, dtype=float)
        expected = (len(self.codes), len(self.codes))
        if matrix.shape != expected:
            raise ValueError(
                f'协方差矩阵形状 {matrix.shape} 与资产数 {expected} 不一致')
        self.covariance = matrix
        self.method = str(method)
        self._index = {code: i for i, code in enumerate(self.codes)}

    @classmethod
    def from_returns(cls, limit: float, returns: Any, codes: Any, *,
                     method: str = 'ledoit_wolf') -> MaxCovarianceVolatility:
        """由资产收益矩阵（``(T, N)``，列序同 ``codes``）估协方差后构造。"""
        from src.portfolio.covariance import estimate_covariance, stabilize_covariance

        estimate = estimate_covariance(returns, method=method)
        covariance, _ = stabilize_covariance(estimate.covariance)
        return cls(limit, covariance, codes, method=method)

    def check(self, order: Order, portfolio: Portfolio) -> RuleResult:
        import numpy as np

        if order.side != 'buy':
            return RuleResult(True)

        tv = portfolio.current_total_value()
        if tv <= 0:
            return RuleResult(False, '组合总资产为 0，无法买入')

        weights = np.zeros(len(self.codes), dtype=float)
        for code, qty in portfolio.positions.items():
            if qty <= 0:
                continue
            index = self._index.get(str(code))
            if index is None:
                return RuleResult(
                    False,
                    f'{code} 无协方差估计，无法评估组合波动，拒绝开新仓')
            weights[index] += portfolio.value_of(code) / tv
        index = self._index.get(order.ts_code)
        if index is None:
            return RuleResult(
                False,
                f'{order.ts_code} 无协方差估计，无法评估组合波动，拒绝开新仓')
        weights[index] += order.notional / tv

        variance = float(weights @ self.covariance @ weights)
        vol = float(np.sqrt(max(variance, 0.0)))
        if vol > self.limit:
            return RuleResult(
                False,
                f'组合事前年化波动 {vol:.2%} > 上限 {self.limit:.2%}，停止开新仓')
        return RuleResult(True)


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
    #: 回撤熔断恢复阈值比例：触发后须回升到 ``-max_drawdown*(1-ratio)``；
    #: 0 表示沿用旧行为（回升过 ``-max_drawdown`` 即恢复）。
    drawdown_recovery_ratio: float = 0.0
    #: 回撤熔断冷却交易日数：触发后须再经过这么多交易日（触发日次日为第 1 天，
    #: 即冷却覆盖 T+1…T+N、最早 T+N+1 可恢复）才允许恢复；0 表示无冷却。
    drawdown_cooldown_days: int = 0
    min_cash_reserve: float = DEFAULT_RISK_LIMITS['min_cash_reserve']
    max_gross_exposure: float = DEFAULT_MAX_GROSS_EXPOSURE
    max_order_volume_ratio: float = DEFAULT_RISK_LIMITS['max_order_volume_ratio']
    max_adv_participation: float = DEFAULT_RISK_LIMITS['max_adv_participation']
    adv_window: int = int(DEFAULT_RISK_LIMITS['adv_window'])
    #: 年化已实现波动率上限；None 表示不启用该条（默认）
    max_portfolio_volatility: float | None = None
    volatility_window: int = DEFAULT_VOLATILITY_WINDOW
    #: 风格暴露绝对上限（``local_style_*`` z-score 口径）；None 表示不启用（默认）
    max_style_exposure: float | None = None
    #: 组合事前年化波动上限（协方差口径）；None 表示不启用（默认）
    max_covariance_volatility: float | None = None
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
        if isinstance(self.drawdown_recovery_ratio, bool) or not isinstance(
                self.drawdown_recovery_ratio, (int, float)) \
                or not (0.0 <= float(self.drawdown_recovery_ratio) < 1.0):
            raise ValueError(
                f'drawdown_recovery_ratio 必须在 [0, 1) 内，'
                f'实际 {self.drawdown_recovery_ratio!r}')
        if isinstance(self.drawdown_cooldown_days, bool) \
                or not isinstance(self.drawdown_cooldown_days, int) \
                or self.drawdown_cooldown_days < 0:
            raise ValueError(
                f'drawdown_cooldown_days 必须是 >=0 的整数，'
                f'实际 {self.drawdown_cooldown_days!r}')
        for name in ('max_portfolio_volatility', 'max_style_exposure',
                     'max_covariance_volatility'):
            value = getattr(self, name)
            if value is None:
                continue
            if isinstance(value, bool) or not isinstance(value, (int, float)) \
                    or float(value) <= 0:
                raise ValueError(
                    f'{name} 必须是正数或 None，实际 {value!r}')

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

    def rule_plan(self) -> tuple[list[str], list[dict[str, str]]]:
        """本次实际装配 / 未装配的组合规则（含未装配原因），供结果与报告披露。"""
        if not self.enabled:
            return [], []
        active = ['max_position_weight', 'max_gross_exposure',
                  'max_drawdown_circuit']
        disabled: list[dict[str, str]] = []
        if self.include_industry:
            active += ['max_industry_weight', 'max_industry_hhi']
        else:
            disabled.append({
                'rule': 'max_industry_weight / max_industry_hhi',
                'reason': 'include_industry=false（无行业映射或按配置关闭）'})
        if self.min_cash_reserve > 0:
            active.append('min_cash_reserve')
        else:
            disabled.append({
                'rule': 'min_cash_reserve',
                'reason': 'min_cash_reserve=0 恒不触发，不装配以免制造虚假约束'})
        if self.include_liquidity:
            active += ['max_order_volume_ratio', 'max_adv_participation']
        else:
            disabled.append({
                'rule': 'max_order_volume_ratio / max_adv_participation',
                'reason': 'include_liquidity=false（缺 ADV 输入或按配置关闭）'})
        for name in ('max_portfolio_volatility', 'max_style_exposure',
                     'max_covariance_volatility'):
            if getattr(self, name) is not None:
                active.append(name)
            else:
                disabled.append({
                    'rule': name,
                    'reason': f'{name}=null（未启用）'})
        return active, disabled

    def describe(self) -> Dict[str, Any]:
        """可写入回测结果的配置快照（仅启用时由 pipeline 落盘）。"""
        active, disabled = self.rule_plan()
        return {
            'enabled': self.enabled,
            'max_position_weight': self.max_position_weight,
            'max_industry_weight': self.max_industry_weight,
            'max_industry_hhi': self.max_industry_hhi,
            'max_drawdown': self.max_drawdown,
            'drawdown_window': self.drawdown_window,
            'drawdown_recovery_ratio': self.drawdown_recovery_ratio,
            'drawdown_cooldown_days': self.drawdown_cooldown_days,
            'min_cash_reserve': self.min_cash_reserve,
            'max_gross_exposure': self.max_gross_exposure,
            'max_order_volume_ratio': self.max_order_volume_ratio,
            'max_adv_participation': self.max_adv_participation,
            'adv_window': self.adv_window,
            'max_portfolio_volatility': self.max_portfolio_volatility,
            'volatility_window': self.volatility_window,
            'max_style_exposure': self.max_style_exposure,
            'max_covariance_volatility': self.max_covariance_volatility,
            'include_industry': self.include_industry,
            'include_liquidity': self.include_liquidity,
            'shadow': self.shadow,
            'active_rules': active,
            'disabled_rules': disabled,
        }

    def build_rules(self, base_rules: List[Rule] | None = None, *,
                    style_exposure_path: str | Path | None = None,
                    asset_returns: Any = None,
                    asset_codes: Any = None) -> List[Rule]:
        """在既有可交易性规则之后追加组合约束；关闭时原样返回。

        ``max_style_exposure`` / ``max_covariance_volatility`` 为 null 时不追加
        任何规则（默认关闭，行为与接入前一致）；非 null 时必须给出对应输入
        （``style_exposure_path`` / ``asset_returns`` + ``asset_codes``），
        缺失即抛 ``SpecError``，不静默跳过。
        """
        rules: List[Rule] = list(base_rules or [])
        if not self.enabled:
            return rules
        rules.append(MaxPositionWeight(self.max_position_weight))
        if self.include_industry:
            rules.append(MaxIndustryWeight(self.max_industry_weight))
            rules.append(MaxIndustryHHI(self.max_industry_hhi))
        rules.append(MaxGrossExposure(self.max_gross_exposure))
        rules.append(DrawdownCircuitWithRecovery(
            self.max_drawdown, int(self.drawdown_window),
            cooldown_days=int(self.drawdown_cooldown_days),
            recovery_ratio=float(self.drawdown_recovery_ratio)))
        if self.min_cash_reserve > 0:
            # 0 保留金「装配了但恒不触发」，只会制造约束存在的错觉，故不追加。
            rules.append(MinCashReserve(self.min_cash_reserve))
        if self.include_liquidity:
            if self.shadow:
                # 影子期：流动性两组只记账（原类 shadowable=False 会硬拦）
                rules.append(_ShadowableOrderVolumeRatio(
                    self.max_order_volume_ratio))
                rules.append(_ShadowableAdvParticipation(
                    self.max_adv_participation, int(self.adv_window)))
            else:
                rules.append(MaxOrderVolumeRatio(self.max_order_volume_ratio))
                rules.append(MaxAdvParticipation(self.max_adv_participation,
                                                 int(self.adv_window)))
        if self.max_portfolio_volatility is not None:
            rules.append(MaxPortfolioVolatility(
                self.max_portfolio_volatility, int(self.volatility_window)))
        if self.max_style_exposure is not None:
            exposures, styles = load_style_exposure_panel(style_exposure_path)
            rules.append(MaxStyleExposure(
                self.max_style_exposure, exposures, styles))
        if self.max_covariance_volatility is not None:
            from src.utils.exceptions import SpecError

            if asset_returns is None or not asset_codes:
                raise SpecError(
                    '组合波动上限已启用（max_covariance_volatility 非 null），但'
                    '未提供资产收益矩阵 asset_returns 与资产代码顺序 asset_codes；'
                    '需先准备收益矩阵（(T, N)，列序同 asset_codes）再装配')
            rules.append(MaxCovarianceVolatility.from_returns(
                self.max_covariance_volatility, asset_returns, asset_codes))
        return rules

    def build_risk_engine(self, base_rules: List[Rule] | None = None,
                          **inputs: Any) -> RiskEngine:
        """构造带组合约束的 ``RiskEngine``（关闭时只含调用方给出的基础规则）。

        ``shadow=True`` 且 ``enabled=True`` 时引擎进入影子模式：组合限额类规则
        违规只记录、不拦截订单。``inputs`` 透传给 :meth:`build_rules`，用于
        注入风格暴露面板路径与资产收益矩阵。
        """
        self.validate()
        return RiskEngine(self.build_rules(base_rules, **inputs),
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
    'DrawdownCircuitWithRecovery',
    'PortfolioRiskLimits',
    'load_portfolio_risk_limits',
]
