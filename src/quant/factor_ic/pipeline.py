"""因子分层与 IC 链的编排入口。

一次调用完成：面板归一化 → 前瞻收益 → 逐日 IC/RankIC → 分层组合 → 汇总。
缺数据统一抛 :class:`RequiresDataError`，由 CLI 转成 ``requires_data`` 与退出码 3。

**本链非判决口径**：判决口径唯一来源为 ``src/alpha/evaluation/``（同期同池等权
基准 8.4781%、195 期、21 日网格、hfq 开盘→开盘）。本链只做研究评估与日频 IC
探索，输出的年化收益 / Sharpe / 超额不得直接当判决值；年化按每期实际交易日数
折算（``period_days``），21 日网格须显式传 ``period_days=21``。
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass
from typing import Any, cast

import pandas as pd

from .ic import daily_ic, summarize_ic
from .layers import (
    LONG_SHORT_COL,
    UNIVERSE_COL,
    build_layer_portfolios,
    summarize_layers,
)
from .panels import (
    FACTOR_COL,
    RET_COL,
    RETURN_MODES,
    RequiresDataError,
    forward_return_wide,
    to_wide_panel,
)

MAX_QUANTILES = 20
CALIBER_NOTE = ('本链非判决口径；判决口径见 src/alpha/evaluation/，'
                '基准 8.4781%/195 期')


@dataclass(frozen=True)
class FactorICConfig:
    """评估口径；默认与判决链路对齐（5 分层、min_obs=5、因子非空全域排序）。

    ``period_days`` 为每期实际交易日数：日频传 1（年化 252 倍），21 日网格传
    21（年化 252/21=12 倍）。``legacy=True`` 复现改动前的旧行为：min_obs=3、
    「因子∩收益非空」排序域、每期当 1 个交易日年化。
    """

    quantiles: int = 5
    min_obs: int = 5
    min_names_per_layer: int = 2
    annualization: int = 252
    return_mode: str = 'next'
    period_days: int = 1
    legacy: bool = False

    def validate(self) -> None:
        if not 2 <= self.quantiles <= MAX_QUANTILES:
            raise ValueError(f'quantiles 必须落在 [2, {MAX_QUANTILES}]')
        if self.min_obs < 2:
            raise ValueError('min_obs 至少为 2')
        if self.min_names_per_layer < 1:
            raise ValueError('min_names_per_layer 至少为 1')
        if self.annualization <= 0:
            raise ValueError('annualization 必须为正')
        if self.period_days < 1:
            raise ValueError('period_days 至少为 1')
        if self.return_mode not in RETURN_MODES:
            raise ValueError(f'return_mode 必须是 {RETURN_MODES} 之一')


@dataclass
class FactorICResult:
    """评估结果；``to_dict`` 只出标量，明细留在 ``ic_daily`` / ``layer_daily``。"""

    config: FactorICConfig
    ic_daily: pd.DataFrame
    ic_summary: dict[str, float]
    layer_daily: pd.DataFrame
    layer_summary: pd.DataFrame
    long_short: dict[str, float]
    monotonicity: float
    n_codes: int

    @property
    def n_days(self) -> int:
        return int(len(self.ic_daily))

    def to_dict(self) -> dict[str, Any]:
        layers = {
            str(label): _clean(row.to_dict())
            for label, row in self.layer_summary.iterrows()
        }
        payload: dict[str, Any] = {
            'status': 'ok',
            'caliber': CALIBER_NOTE,
            'config': asdict(self.config),
            'n_codes': self.n_codes,
            'n_ic_days': self.n_days,
            'n_layer_days': int(len(self.layer_daily)),
            'ic': _clean(self.ic_summary),
            'layers': layers,
            'long_short': _clean(self.long_short),
            'monotonicity': _round(self.monotonicity),
        }
        return payload

    def to_markdown(self) -> str:
        cfg = self.config
        ic = self.ic_summary
        periods_per_year = cfg.annualization / (1 if cfg.legacy else cfg.period_days)
        lines = [
            '# 因子分层与 IC 链结果',
            '',
            f'> 口径提示：{CALIBER_NOTE}。',
            '',
            '## 口径',
            '',
            f'- 分层：{cfg.quantiles} 分位，层内等权，`layer_1` 为因子最小层；'
            + ('排序域 = 因子∩收益非空子集（legacy）。' if cfg.legacy
               else '排序域 = 因子非空全域。'),
            f'- 收益：`{cfg.return_mode}` '
            + ('（t 日因子对 t+1 日已实现收益，无前视）' if cfg.return_mode == 'next'
               else '（调用方已给前瞻收益，仅用于对拍）'),
            f'- 有效样本：每日 ≥ {3 if cfg.legacy else cfg.min_obs} 只、'
            f'每层 ≥ {cfg.min_names_per_layer} 只；'
            f'年化按每期 {1 if cfg.legacy else cfg.period_days} 个交易日折算'
            f'（约 {periods_per_year:.4g} 倍/年）；未扣交易成本。',
            f'- 覆盖：{self.n_codes} 只代码，IC 有效 {self.n_days} 个交易日，'
            f'分层有效 {len(self.layer_daily)} 个交易日。',
            '',
            '## IC / RankIC',
            '',
            '| 指标 | IC | RankIC |',
            '|---|---:|---:|',
            f'| 均值 | {_fmt(ic.get("ic_mean"))} | {_fmt(ic.get("rank_ic_mean"))} |',
            f'| 标准差 | {_fmt(ic.get("ic_std"))} | {_fmt(ic.get("rank_ic_std"))} |',
            f'| ICIR | {_fmt(ic.get("icir"))} | {_fmt(ic.get("rank_icir"))} |',
            f'| t 值 | {_fmt(ic.get("ic_t"))} | {_fmt(ic.get("rank_ic_t"))} |',
            f'| 正比例 | {_fmt(ic.get("ic_positive_ratio"))} | '
            f'{_fmt(ic.get("rank_ic_positive_ratio"))} |',
            '',
            '## 分层组合（毛收益）',
            '',
            '| 层 | 日均收益 | 年化收益 | 年化超额 | 年化波动 | Sharpe | '
            '日均换手 | 年化换手 | 胜率 |',
            '|---|---:|---:|---:|---:|---:|---:|---:|---:|',
        ]
        for label, row in self.layer_summary.iterrows():
            lines.append(
                f'| {label} | {_fmt(row.get("mean_daily"))} | '
                f'{_pct(row.get("ann_return"))} | {_pct(row.get("excess_ann"))} | '
                f'{_pct(row.get("ann_vol"))} | {_fmt(row.get("sharpe"))} | '
                f'{_pct(row.get("turnover_daily"))} | '
                f'{_pct(row.get("turnover_annual"))} | '
                f'{_pct(row.get("win_rate"))} |')
        ls = self.long_short
        lines += [
            '',
            '## 多空（最高层 − 最低层）',
            '',
            '> 以下绝对值按本链口径折算，非判决口径（判决见 `src/alpha/evaluation/`，'
            '基准 8.4781%/195 期）。',
            f'- 年化收益：{_pct(ls.get("ann_return"))}；'
            f'年化波动：{_pct(ls.get("ann_vol"))}；'
            f'Sharpe：{_fmt(ls.get("sharpe"))}',
            f'- 最大回撤：{_pct(ls.get("max_drawdown"))}；'
            f'胜率：{_pct(ls.get("win_rate"))}；'
            f'期末净值：{_fmt(ls.get("final_nav"))}',
            f'- 分层单调性（层序号 vs 日均收益 Spearman）：{_fmt(self.monotonicity)}',
            '',
            '## 已知边界',
            '',
            '- 未扣交易成本、未做涨跌停/停牌撮合，只回答「信号方向与强弱」，'
            '不能直接当可交易收益。',
            '- 收益面板须是完整交易日序列；缺交易日时 `shift(-1)` 会跨过缺口，'
            '把多日收益当一日。',
            '- IC 采用横截面相关，极端值未做去极值/中性化，行业与市值暴露需另行处理。',
            '',
        ]
        return '\n'.join(lines)


def _number(value: object) -> float | None:
    if value is None:
        return None
    try:
        number = float(cast(float, value))
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _round(value: object) -> float | None:
    number = _number(value)
    return None if number is None else round(number, 6)


def _clean(values: dict[str, Any]) -> dict[str, Any]:
    return {str(key): _round(value) for key, value in values.items()}


def _fmt(value: object) -> str:
    number = _number(value)
    return '—' if number is None else f'{number:.4f}'


def _pct(value: object) -> str:
    number = _number(value)
    return '—' if number is None else f'{number * 100:.2f}%'


def analyze_factor_ic(
    factor_panel: pd.DataFrame,
    return_panel: pd.DataFrame,
    *,
    config: FactorICConfig | None = None,
    factor_col: str | None = None,
    ret_col: str | None = None,
) -> FactorICResult:
    """因子面板 + 收益面板 → IC 与分层结果。

    ``factor_panel`` / ``return_panel`` 支持宽表或长表；长表可用
    ``factor_col`` / ``ret_col`` 指定数值列。任一环节缺数据抛
    :class:`RequiresDataError`，不返回部分结果或占位数值。
    """
    cfg = config or FactorICConfig()
    cfg.validate()

    # 宽表输入直接消费，免去 melt→pivot 往返（真实全市场面板约省 1.1 s / 113 MB）
    factor_wide = to_wide_panel(
        factor_panel, value_col=factor_col, kind=FACTOR_COL)
    forward_wide = forward_return_wide(
        return_panel, ret_col=ret_col, mode=cfg.return_mode)
    effective_min_obs = 3 if cfg.legacy else cfg.min_obs
    effective_period_days = 1 if cfg.legacy else cfg.period_days
    rank_domain = 'valid' if cfg.legacy else 'factor'

    common_codes = factor_wide.columns.intersection(forward_wide.columns)
    need = cfg.quantiles * cfg.min_names_per_layer
    if len(common_codes) < need:
        raise RequiresDataError(
            f'因子与收益的共同代码只有 {len(common_codes)} 只，'
            f'低于分层所需 {need} 只')

    factor_wide = factor_wide.loc[:, common_codes]
    forward_wide = forward_wide.loc[:, common_codes]

    ic_daily = daily_ic(factor_wide, forward_wide, min_obs=effective_min_obs)
    ic_summary = summarize_ic(ic_daily)
    portfolios = build_layer_portfolios(
        factor_wide, forward_wide,
        quantiles=cfg.quantiles,
        min_names_per_layer=cfg.min_names_per_layer,
        rank_domain=rank_domain)
    layer_summary, long_short, monotonicity = summarize_layers(
        portfolios, quantiles=cfg.quantiles, annualization=cfg.annualization,
        period_days=effective_period_days)

    return FactorICResult(
        config=cfg,
        ic_daily=ic_daily,
        ic_summary=ic_summary,
        layer_daily=portfolios.daily,
        layer_summary=layer_summary,
        long_short=long_short,
        monotonicity=monotonicity,
        n_codes=int(len(common_codes)),
    )


__all__ = [
    'FactorICConfig',
    'FactorICResult',
    'LONG_SHORT_COL',
    'RET_COL',
    'RequiresDataError',
    'UNIVERSE_COL',
    'analyze_factor_ic',
]
