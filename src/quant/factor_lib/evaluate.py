#!/usr/bin/env python3

"""
因子评估 —— 同一时段、同一股票池、同一成本假设下的 5 分组分层回测。

统一口径（所有因子共用，不允许单因子特调）：
    - 信号在 t 日收盘产生，t+1 日开盘成交，持有 H 个交易日后在开盘卖出；
    - 前视偏差防护：t 日因子只用 t 日及之前数据，收益从 ``open.shift(-1)``
      开始，两者不重叠；
    - 调仓日取「非重叠」窗口（每 H 个交易日一次），避免重叠样本把
      IC 的 t 值放大；
    - 分层用横截面分位排名（1 分组最低、5 分组最高），因子先按登记方向
      统一取向（'-' 取反），因此 Q5 恒为「因子看多端」；
    - 成本用项目 ``CostModel``：买入侧佣金+过户费+滑点，卖出侧再加印花税；
      换手按「上期持仓中本期不再持有的比例」计，单边换手 100% 对应一次
      完整买卖。

输出指标：
    mean_ic / ic_std / icir / t_stat / ic_positive_rate
    q1_mean..q5_mean（各分组每期平均收益）
    q5_minus_q1（多空价差）
    monotonicity（分组序号与分组收益的 Spearman）
    turnover（单边换手率均值）
    ls_gross_cum / ls_net_cum / ls_net_sharpe（多空组合毛/净累计与夏普）
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Final, Literal, cast

import numpy as np
import polars as pl
from loguru import logger

from src.alpha.cross_section.preprocess import neutralize_industry_mv
from src.backtest.costs.cost_model import (
    ASHARE_ROUND_TRIP_BPS,
    ETF_ROUND_TRIP_BPS,
    CostModel,
)
from src.quant.factor_lib.registry import FactorSpec, all_specs
from src.risk.style_exposure import STYLE_COLUMNS

#: 成本估算的名义成交金额（10 万元，避免最低佣金 5 元扭曲费率）
NOMINAL_AMOUNT = 100_000.0

#: 中性化模式（``none`` 保持原始值口径，逐位不变）
NeutralizeMode = Literal['none', 'industry', 'industry_mv', 'industry_mv_style']
NEUTRALIZE_MODES: Final[tuple[str, ...]] = (
    'none', 'industry', 'industry_mv', 'industry_mv_style')
#: 十类风格控制变量：唯一来源是 ``src.risk.style_exposure.STYLE_COLUMNS``
NEUTRALIZE_STYLE_COLUMNS: Final[tuple[str, ...]] = tuple(STYLE_COLUMNS.values())
#: 逐日截面 OLS 的设计矩阵常量列阈值：列标准差低于此值即视为常量列，
#: 当日剔除并计入 manifest 的 ``dropped_columns``
DESIGN_CONST_EPS: Final[float] = 1e-12
#: 只做行业中性化时借用 ``neutralize_industry_mv`` 的常数控制列
#: （常数对行业哑变量回归的残差即「行业内去均值」）
_UNIT_MV: Final[str] = '__unit_mv'


@dataclass(frozen=True, slots=True)
class EvalConfig:
    """评估参数。"""

    horizon: int = 20
    n_groups: int = 5
    min_names: int = 15
    min_periods: int = 6


def orientation(spec: FactorSpec) -> float:
    """登记方向 → 取向系数：'+' 取 1，'-' 取 -1，'?' 默认 1。"""
    return -1.0 if spec.direction == '-' else 1.0


def forward_returns(panel: pl.DataFrame, horizon: int) -> pl.DataFrame:
    """T+1 开盘买入、持有 H 日后开盘卖出的远期收益（复权价空间）。"""
    frame = panel.select(['date', 'ts_code', 'open'])
    return frame.with_columns(
        (
            pl.col('open').shift(-(horizon + 1)) / pl.col('open').shift(-1) - 1.0
        ).over('ts_code').alias('fwd')
    ).select(['date', 'ts_code', 'fwd'])


def rebalance_dates(panel: pl.DataFrame, horizon: int) -> list:
    """非重叠调仓日：按交易日历等间隔取，最后一期留足未来收益。"""
    dates = panel['date'].unique().sort().to_list()
    if len(dates) <= horizon + 1:
        return []
    usable = dates[: -(horizon + 1)]
    return usable[::horizon]


def cost_rates() -> tuple[float, float]:
    """买入/卖出侧成本费率（10 万元名义成交额，避免最低佣金失真）。"""
    model = CostModel()
    price = 10.0
    shares = NOMINAL_AMOUNT / price
    buy = model.calculate_buy_cost(shares, price) / NOMINAL_AMOUNT
    sell = model.calculate_sell_cost(shares, price) / NOMINAL_AMOUNT
    return float(buy), float(sell)


def _ranked_scores(
    values: pl.DataFrame, factor: str, dates: list, config: EvalConfig, sign: float
) -> pl.DataFrame:
    """取调仓日样本，按登记方向取向后再做横截面排名并切分为 N 组。

    取向必须在分组之前：否则 '-' 方向的因子 Q5 会是「原始值最高」即看空端，
    分层单调性与 Q5-Q1 的符号会整体翻转，和登记方向对不上。
    """
    frame = values.filter(pl.col('date').is_in(dates)).select(
        ['date', 'ts_code', factor, 'next_tradable']
    ).drop_nulls(factor)
    # 剔除 T+1 开盘停牌/涨跌停不可成交的标的（口径见 data._with_derived）
    frame = frame.filter(pl.col('next_tradable').fill_null(False))
    frame = frame.with_columns(
        (pl.col(factor) * sign).alias('_oriented'),
    ).with_columns(
        pl.col('_oriented').rank().over('date').alias('_rank'),
        pl.len().over('date').alias('_count'),
    ).filter(pl.col('_count') >= config.min_names)
    return frame.with_columns(
        (
            ((pl.col('_rank') - 1) * config.n_groups / pl.col('_count'))
            .floor().cast(pl.Int8) + 1
        ).clip(1, config.n_groups).alias('_group')
    )


def _compound(returns: list[float]) -> float:
    """把逐期简单收益复合为累计收益（非有限值按 0 处理）。"""
    if not returns:
        return 0.0
    arr = np.asarray(returns, dtype=float)
    arr = np.where(np.isfinite(arr), arr, 0.0)
    return float(np.prod(1.0 + arr) - 1.0)


def _monotonicity(group_means: dict[int, float]) -> float:
    """分组序号与分组平均收益的 Spearman 相关系数。"""
    from scipy.stats import spearmanr

    groups = sorted(group_means)
    values = [group_means[g] for g in groups]
    if any(not np.isfinite(v) for v in values):
        return 0.0
    if len(set(values)) == 1:
        return 0.0
    corr, _p = spearmanr(groups, values)
    return float(corr) if np.isfinite(corr) else 0.0


def evaluate_factor(
    values: pl.DataFrame,
    fwd: pl.DataFrame,
    spec: FactorSpec,
    config: EvalConfig,
    dates: list,
    rates: tuple[float, float],
    n_trials: int = 1,
) -> dict[str, object]:
    """单因子分层评估。"""
    sign = orientation(spec)
    scores = _ranked_scores(values, spec.name, dates, config, sign)
    if scores.is_empty():
        return {'factor': spec.name, 'error': '调仓日样本不足'}

    merged = scores.join(fwd, on=['date', 'ts_code'], how='inner').drop_nulls('fwd')

    scored = merged.with_columns(
        pl.col('_oriented').rank().over('date').alias('_fr'),
        pl.col('fwd').rank().over('date').alias('_rr'),
    )
    # corr 在常数截面上会返回 NaN（不是 null），两者都要剔除，
    # 否则 nanmean/nanstd 会在空切片上报警并污染 ICIR。
    ic_frame = scored.group_by('date').agg(
        pl.corr('_fr', '_rr').alias('ic'),
    ).filter(pl.col('ic').is_not_null() & pl.col('ic').is_not_nan())
    if ic_frame.height < config.min_periods:
        return {'factor': spec.name, 'error': 'IC 有效样本不足'}

    ic = ic_frame['ic'].to_numpy()
    mean_ic = float(np.nanmean(ic))
    ic_std = float(np.nanstd(ic, ddof=1))
    icir = mean_ic / ic_std if ic_std > 0 else 0.0

    group_stats = scored.group_by(['date', '_group']).agg(
        pl.col('fwd').mean().alias('grp_ret'),
        pl.col('ts_code').alias('members'),
    ).sort(['date', '_group'])

    period_returns: dict[int, list[float]] = {g: [] for g in range(1, config.n_groups + 1)}
    period_members: dict[int, list[set[str]]] = {
        g: [] for g in range(1, config.n_groups + 1)
    }
    for row in group_stats.iter_rows(named=True):
        group = int(row['_group'])
        period_returns[group].append(float(row['grp_ret']))
        period_members[group].append(set(row['members']))

    buy_rate, sell_rate = rates
    round_trip = buy_rate + sell_rate

    group_means: dict[int, float] = {}
    group_cum: dict[int, float] = {}
    group_turnover: dict[int, float] = {}
    group_net_cum: dict[int, float] = {}
    for group, returns in period_returns.items():
        held = period_members[group]
        changes = [
            len(prev - cur) / max(len(prev), 1)
            for prev, cur in zip(held[:-1], held[1:], strict=False)
        ]
        turnover = float(np.mean(changes)) if changes else 0.0
        group_turnover[group] = turnover
        group_means[group] = float(np.mean(returns)) if returns else 0.0
        group_cum[group] = _compound(returns)
        group_net_cum[group] = _compound(
            [r - round_trip * turnover for r in returns if np.isfinite(r)]
        )

    top, bottom = config.n_groups, 1
    ls_returns = [
        (1.0 + high) / (1.0 + low) - 1.0
        for high, low in zip(period_returns[top], period_returns[bottom], strict=False)
        if np.isfinite(high) and np.isfinite(low)
    ]
    ls_turnover = (group_turnover[top] + group_turnover[bottom]) / 2.0
    ls_net_returns = [r - round_trip * ls_turnover for r in ls_returns]
    ls_std = float(np.std(ls_net_returns, ddof=1)) if len(ls_net_returns) > 1 else 0.0
    periods_per_year = 252.0 / config.horizon
    from src.backtest.performance.benchmark_eval import deflated_sharpe_ratio
    excess_dsr = deflated_sharpe_ratio(
        ls_net_returns, n_trials=max(int(n_trials), 1),
        periods_per_year=int(periods_per_year))

    return {
        'factor': spec.name,
        'category': spec.category,
        'direction': spec.direction,
        'status': spec.status,
        'n_periods': ic_frame.height,
        'mean_ic': mean_ic,
        'ic_std': ic_std,
        'icir': icir,
        'icir_annual': icir * float(np.sqrt(periods_per_year)),
        't_stat': icir * float(np.sqrt(len(ic))),
        'ic_positive_rate': float(np.mean(ic > 0)),
        'q1_mean': group_means[1],
        'q5_mean': group_means[top],
        'q5_minus_q1': float(np.mean(ls_returns)) if ls_returns else 0.0,
        'monotonicity': _monotonicity(group_means),
        'turnover': float(np.mean(list(group_turnover.values()))),
        'ls_gross_cum': _compound(ls_returns),
        'ls_net_cum': _compound(ls_net_returns),
        'ls_net_sharpe': float(np.mean(ls_net_returns) / ls_std * np.sqrt(periods_per_year))
        if ls_std > 0 else 0.0,
        'excess_dsr': excess_dsr,
        'q5_net_cum': group_net_cum[top],
        'q1_cum': group_cum[1],
        'q5_cum': group_cum[top],
    }


# ----------------------------------------------------------------------
# 打分方案对照（F7 第一半）：只做入口与校验，不登记 l3_families、不出 verdict
# ----------------------------------------------------------------------
#: 固定两条对照线：TopN 组合与 top decile 组合（时序口径相同，只是选股广度不同）
SCORE_SCHEME_LINES: Final[tuple[str, str]] = ('top_n', 'top_decile')
#: 分数面板必需列（``score`` 为多因子加权分数，越高越看多）
SCORE_PANEL_COLUMNS: Final[tuple[str, str, str]] = ('date', 'ts_code', 'score')
#: 行情面板必需列（与 ``forward_returns`` 同口径：t+1 开盘买、t+h+1 开盘卖）
PRICE_PANEL_COLUMNS: Final[tuple[str, str, str]] = ('date', 'ts_code', 'open')
#: 预注册权重元信息的必需键（缺任一项即拒绝，避免结果没有版本可追溯）
WEIGHTS_META_KEYS: Final[tuple[str, str]] = ('version', 'sha256')
#: top decile 的截面比例（向上取整前先 floor，至少 1 只）
SCORE_DECILE_RATIO: Final[float] = 0.1
#: 分层单调性的分组数（与 ``EvalConfig.n_groups`` 默认值一致）
SCORE_MONOTONICITY_GROUPS: Final[int] = 5
#: 年化交易日数（与 ``evaluate_factor`` 的 ``periods_per_year`` 同源）
TRADING_DAYS_PER_YEAR: Final[float] = 252.0


def _require_frame_columns(
    frame: object, required: Sequence[str], label: str
) -> pl.DataFrame:
    """校验面板类型与非空，缺列时点名缺失字段。"""
    if not isinstance(frame, pl.DataFrame):
        raise TypeError(f'{label} 必须是 polars.DataFrame，收到 {type(frame).__name__}')
    missing = [c for c in required if c not in frame.columns]
    if missing:
        raise ValueError(f'{label} 缺少列 {missing}（必需 {list(required)}）')
    if frame.height == 0:
        raise ValueError(f'{label} 为 0 行，无法评估打分方案')
    return frame


def _scheme_dates(frame: pl.DataFrame) -> pl.DataFrame:
    """把 ``date`` 统一成 ISO 日期字符串，避免 Date/Datetime/str 混用时 join 空匹配。"""
    return frame.with_columns(
        pl.col('date').cast(pl.String).str.slice(0, 10).alias('date'))


def _require_weights_meta(weights_meta: object) -> tuple[str, str]:
    """权重元信息必须含非空 ``version`` 与 ``sha256``，否则点名缺失字段。"""
    if not isinstance(weights_meta, Mapping):
        raise TypeError(
            f'weights_meta 必须是映射（含 {list(WEIGHTS_META_KEYS)}），'
            f'收到 {type(weights_meta).__name__}')
    missing = [k for k in WEIGHTS_META_KEYS
               if not str(weights_meta.get(k) or '').strip()]
    if missing:
        raise ValueError(
            f'weights_meta 缺少必需字段 {missing}（需 version 与 sha256），'
            f'已有键 {sorted(weights_meta)}')
    return str(weights_meta['version']), str(weights_meta['sha256'])


def _scheme_panels(
    scores: object, prices: object
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """校验并对齐分数面板与行情面板（列、重复行、日期与代码覆盖）。"""
    score_frame = _require_frame_columns(scores, SCORE_PANEL_COLUMNS, '分数面板 scores')
    price_frame = _require_frame_columns(prices, PRICE_PANEL_COLUMNS, '行情面板 prices')
    score_frame = _scheme_dates(
        score_frame.select(list(SCORE_PANEL_COLUMNS))).with_columns(
        pl.col('ts_code').cast(pl.String), pl.col('score').cast(pl.Float64))
    price_frame = _scheme_dates(
        price_frame.select(list(PRICE_PANEL_COLUMNS))).with_columns(
        pl.col('ts_code').cast(pl.String), pl.col('open').cast(pl.Float64))
    duplicated = score_frame.filter(
        score_frame.select(['date', 'ts_code']).is_duplicated()).height
    if duplicated:
        raise ValueError(
            f'分数面板有 {duplicated} 行重复的 (date, ts_code)：'
            '同一标的同一交易日只能有一个分数')
    missing_days = sorted(set(score_frame['date'].to_list())
                          - set(price_frame['date'].to_list()))
    if missing_days:
        raise ValueError(
            f'分数面板有 {len(missing_days)} 个交易日不在行情日历内'
            f'（例如 {missing_days[:3]}）：日期与行情不齐')
    missing_codes = sorted(set(score_frame['ts_code'].to_list())
                           - set(price_frame['ts_code'].to_list()))
    if missing_codes:
        raise ValueError(
            f'分数面板有 {len(missing_codes)} 个 ts_code 不在行情面板内'
            f'（例如 {missing_codes[:3]}）：日期与行情不齐')
    return score_frame, price_frame


def _period_turnover(holdings: list[list[str]]) -> list[float]:
    """逐期单边换手：首期按 100% 建仓，其后为「上期持仓中本期已卖出」的比例。"""
    if not holdings:
        return []
    changes = [1.0]
    changes.extend(
        len(set(prev) - set(cur)) / max(len(prev), 1)
        for prev, cur in zip(holdings[:-1], holdings[1:], strict=False))
    return changes


def _annualize(cum_return: float, n_periods: int, horizon: int) -> float:
    """把持有 ``horizon`` 日的 n 期累计收益年化（252 个交易日）。"""
    years = n_periods * horizon / TRADING_DAYS_PER_YEAR
    if years <= 0 or not np.isfinite(cum_return) or cum_return <= -1.0:
        return -1.0
    return float((1.0 + cum_return) ** (1.0 / years) - 1.0)


def _max_drawdown(returns: Sequence[float]) -> float:
    """逐期收益构造净值曲线的最大回撤（正数表示回撤幅度）。"""
    arr = np.asarray([r for r in returns if np.isfinite(r)], dtype=float)
    if arr.size == 0:
        return 0.0
    equity = np.concatenate(([1.0], np.cumprod(1.0 + arr)))
    drawdown = equity / np.maximum.accumulate(equity) - 1.0
    return float(-drawdown.min())


def _scheme_sharpe(returns: Sequence[float], horizon: int) -> float:
    """逐期收益的年化 Sharpe（无风险利率按 0）。"""
    arr = np.asarray(returns, dtype=float)
    arr = arr[np.isfinite(arr)]
    if arr.size < 2:
        return 0.0
    std = float(np.std(arr, ddof=1))
    if std <= 0:
        return 0.0
    return float(np.mean(arr) / std * np.sqrt(TRADING_DAYS_PER_YEAR / horizon))


def _scheme_metrics(
    gross_returns: Sequence[float],
    turnover_series: Sequence[float],
    benchmark_returns: Sequence[float],
    *,
    cost_rate: float,
    horizon: int,
    n_trials: int,
) -> dict[str, object]:
    """一档成本下的组合指标：净收益 = 毛收益 - 往返费率 × 单边换手。"""
    from src.backtest.performance.benchmark_eval import deflated_sharpe_ratio

    net = [g - cost_rate * t
           for g, t in zip(gross_returns, turnover_series, strict=True)]
    excess = [n - b for n, b in zip(net, benchmark_returns, strict=True)]
    net_cum = _compound(list(net))
    bench_cum = _compound(list(benchmark_returns))
    annual = _annualize(net_cum, len(net), horizon)
    return {
        'cost_bps': float(cost_rate * 1e4),
        'annual_return': annual,
        'max_drawdown': _max_drawdown(net),
        'sharpe': _scheme_sharpe(net, horizon),
        'turnover': float(np.mean(turnover_series)) if turnover_series else 0.0,
        'excess_annual': float(annual - _annualize(bench_cum, len(net), horizon)),
        'excess_dsr': deflated_sharpe_ratio(excess, n_trials=max(int(n_trials), 1)),
        'net_cum': net_cum,
        'net_returns': net,
        'excess_returns': excess,
    }


def _scheme_period_stats(
    per_day: dict[str, tuple[list[str], np.ndarray]],
    days: Sequence[str],
    top_n: int,
) -> tuple[dict[str, list[list[str]]], dict[str, list[float]],
           list[float], dict[int, list[float]]]:
    """逐调仓日取 TopN / top decile 持仓，并汇总毛收益、基准与分层组收益。"""
    holdings: dict[str, list[list[str]]] = {line: [] for line in SCORE_SCHEME_LINES}
    gross: dict[str, list[float]] = {line: [] for line in SCORE_SCHEME_LINES}
    benchmark: list[float] = []
    group_returns: dict[int, list[float]] = {
        g: [] for g in range(1, SCORE_MONOTONICITY_GROUPS + 1)}
    for day in days:
        codes, returns = per_day[day]
        n = len(codes)
        picks = {
            'top_n': codes[:top_n],
            'top_decile': codes[:max(1, int(n * SCORE_DECILE_RATIO))],
        }
        ret_map = dict(zip(codes, returns.tolist(), strict=True))
        for line, members in picks.items():
            holdings[line].append(members)
            gross[line].append(float(np.mean([ret_map[c] for c in members])))
        benchmark.append(float(np.mean(returns)))
        # 分层与 evaluate_factor 同规则：分数降序后按名次等分 N 组，Q5 = 分数最高端
        positions = np.minimum(
            (np.arange(n) * SCORE_MONOTONICITY_GROUPS) // n,
            SCORE_MONOTONICITY_GROUPS - 1)
        for group in range(1, SCORE_MONOTONICITY_GROUPS + 1):
            mask = positions == (SCORE_MONOTONICITY_GROUPS - group)
            if mask.any():
                group_returns[group].append(float(np.mean(returns[mask])))
    return holdings, gross, benchmark, group_returns


def evaluate_score_scheme(
    scores: pl.DataFrame,
    prices: pl.DataFrame,
    *,
    top_n: int = 15,
    horizon: int = 20,
    cost_bps: Sequence[float] = (16.5, 25.0),
    as_of: object = None,
    weights_meta: Mapping[str, object] | None = None,
    n_trials: int = 1,
) -> dict[str, object]:
    """打分方案对照入口（F7 第一半）：只做入口与校验，不登记 l3_families。

    输入是多因子加权分数面板（date × ts_code，``score`` 越高越看多）与行情
    面板，按 ``evaluate_factor`` 同一时序口径产出两条线：TopN 组合与 top
    decile 组合（``max(1, int(n * 0.1))`` 只）。成本按 ``cost_bps`` 每档各出
    一档结果：``net = gross - cost_bps/1e4 * 单边换手``（首期按 100% 建仓）；
    基准是当期全样本等权毛收益（无成本、无换手）。

    Returns:
        字典。顶层含 ``as_of`` / ``horizon`` / ``top_n`` / ``n_trials`` /
        ``weights_version`` / ``weights_sha256`` / ``cost_model``，
        ``lines[line]['costs'][i]`` 含 ``annual_return``、``max_drawdown``、
        ``sharpe``、``turnover``、``excess_annual``、``excess_dsr``、
        ``net_cum``、``net_returns``；``lines[line]['monotonicity']`` 为分层
        单调性（Q5 = 分数最高端）。

    Raises:
        ValueError: 分数面板缺列、日期与行情不齐、当期可选标的数少于
            ``top_n``、``weights_meta`` 缺 version 或 sha256。
    """
    if not isinstance(top_n, int) or isinstance(top_n, bool) or top_n < 1:
        raise ValueError(f'top_n 必须是正整数，收到 {top_n!r}')
    if not isinstance(horizon, int) or isinstance(horizon, bool) or horizon < 1:
        raise ValueError(f'horizon 必须是正整数，收到 {horizon!r}')
    if not isinstance(n_trials, int) or isinstance(n_trials, bool) or n_trials < 1:
        raise ValueError(f'n_trials 必须是正整数，收到 {n_trials!r}')
    tiers = [float(b) for b in cost_bps]
    if not tiers or any(not np.isfinite(b) or b <= 0 for b in tiers):
        raise ValueError(f'cost_bps 必须是正的往返 bp 序列，收到 {cost_bps!r}')

    score_frame, price_frame = _scheme_panels(scores, prices)
    version, sha256 = _require_weights_meta(weights_meta)
    score_days = set(score_frame['date'].to_list())
    as_of_iso = max(score_days) if as_of is None else _iso(as_of)
    if as_of_iso not in score_days:
        raise ValueError(f'as_of={as_of_iso!r} 不在分数面板日期内')
    days = rebalance_dates(price_frame, horizon)
    if not days:
        raise ValueError(
            f'行情面板不足以构造调仓日：交易日 {price_frame["date"].n_unique()} 个，'
            f'horizon={horizon}')
    covered = [d for d in days if d in score_days]
    if not covered:
        raise ValueError('分数面板日期与行情调仓日无交集：请检查两端日期口径')

    fwd = forward_returns(price_frame, horizon)
    usable = (
        score_frame.filter(pl.col('date').is_in(covered))
        .filter(pl.col('score').is_not_null() & pl.col('score').is_not_nan())
        .join(fwd, on=['date', 'ts_code'], how='left')
        .filter(pl.col('fwd').is_not_null() & pl.col('fwd').is_not_nan())
        .sort(['date', 'score', 'ts_code'], descending=[False, True, False])
    )
    per_day: dict[str, tuple[list[str], np.ndarray]] = {}
    for sub in usable.partition_by('date', maintain_order=True):
        per_day[str(sub['date'][0])] = (
            sub['ts_code'].to_list(), sub['fwd'].to_numpy().astype(float))
    for day in covered:
        n_avail = len(per_day.get(day, ((), ()))[0])
        if n_avail < top_n:
            raise ValueError(
                f'调仓日 {day} 可选标的数 {n_avail} 少于 top_n={top_n}'
                f'（已剔除无未来收益的标的，horizon={horizon}）')

    holdings, gross, benchmark, group_returns = _scheme_period_stats(
        per_day, covered, top_n)
    monotonicity = _monotonicity(
        {g: float(np.mean(v)) for g, v in group_returns.items() if v})

    lines: dict[str, object] = {}
    for line in SCORE_SCHEME_LINES:
        turnover_series = _period_turnover(holdings[line])
        lines[line] = {
            'line': line,
            'n_periods': len(holdings[line]),
            'avg_holdings': float(np.mean([len(h) for h in holdings[line]])),
            'turnover': float(np.mean(turnover_series)) if turnover_series else 0.0,
            'turnover_series': turnover_series,
            'gross_annual_return': _annualize(
                _compound(gross[line]), len(gross[line]), horizon),
            'monotonicity': monotonicity,
            'benchmark_gross_annual_return': _annualize(
                _compound(benchmark), len(benchmark), horizon),
            'benchmark_returns': benchmark,
            'costs': [
                _scheme_metrics(
                    gross[line], turnover_series, benchmark,
                    cost_rate=bps / 1e4, horizon=horizon, n_trials=n_trials)
                for bps in tiers
            ],
        }
    return {
        'as_of': as_of_iso,
        'horizon': horizon,
        'top_n': top_n,
        'n_trials': n_trials,
        'n_periods': len(covered),
        'rebalance_dates': [str(d) for d in covered],
        'weights_version': version,
        'weights_sha256': sha256,
        'weights_meta': dict(cast('Mapping[str, object]', weights_meta)),
        'cost_model': {
            'source': 'src/backtest/costs/cost_model.py',
            'etf_round_trip_bps': ETF_ROUND_TRIP_BPS,
            'ashare_round_trip_bps': ASHARE_ROUND_TRIP_BPS,
            'tiers_bps': tiers,
            'formula': 'net = gross - cost_bps/1e4 * 单边换手（首期按 100% 建仓）',
        },
        'lines': lines,
    }


def _iso(day: object) -> str | None:
    """日期转 ISO 字符串（面板列可能是 Date / Datetime / 字符串）。"""
    if day is None:
        return None
    text = str(day)
    return text[:10]


def _universe(frame: pl.DataFrame, days: list) -> dict[str, object]:
    """参与的股票池与日期范围（写进中性化 manifest，便于复现）。"""
    return {
        'n_codes': int(frame['ts_code'].n_unique()),
        'n_rows': int(frame.height),
        'start': _iso(days[0]) if days else None,
        'end': _iso(days[-1]) if days else None,
    }


def _join_exposures(values: pl.DataFrame, exposures: pl.DataFrame) -> pl.DataFrame:
    """把暴露面板左连到因子宽表（只补列，不改行序与行数）。"""
    frame = exposures
    if 'date' not in frame.columns and 'trade_date' in frame.columns:
        frame = frame.rename({'trade_date': 'date'})
    missing = [c for c in ('date', 'ts_code') if c not in frame.columns]
    if missing:
        raise ValueError(f'暴露面板缺少键列 {missing}，需要 (date|trade_date, ts_code)')
    keys = ['date', 'ts_code']
    extra = [c for c in frame.columns if c not in keys and c not in values.columns]
    if not extra:
        return values
    frame = frame.select([*keys, *extra]).unique(subset=keys, keep='first')
    return values.join(frame, on=keys, how='left')


def _require_control(frame: pl.DataFrame, column: str, *, mode: str) -> None:
    """控制变量缺列或全空时显式失败，绝不静默退回 ``none``。"""
    if column not in frame.columns:
        raise ValueError(
            f"中性化模式 {mode} 需要控制变量列 {column!r}，但宽表里没有；"
            '请通过 exposures 传入（或补齐该列）后重跑，不要退回 neutralize=none')
    if frame[column].is_not_null().sum() == 0:
        raise ValueError(
            f'中性化模式 {mode} 的控制变量 {column!r} 全为空：'
            f'共 {frame.height} 行无有效值；请补齐该列后重跑，不要退回 '
            'neutralize=none')


def _factor_columns(values: pl.DataFrame, columns: Sequence[str] | None,
                    controls: set[str]) -> list[str]:
    """待中性化的因子列：显式名单优先，否则取除控制变量外的全部数值列。"""
    if columns is not None:
        missing = [c for c in columns if c not in values.columns]
        if missing:
            raise ValueError(f'待中性化因子列不存在: {missing}')
        return list(dict.fromkeys(columns))
    skip = {'date', 'ts_code', *controls}
    return [c for c, dtype in values.schema.items()
            if c not in skip and dtype.is_numeric()]


def _day_rows(frame: pl.DataFrame) -> list[tuple[object, np.ndarray]]:
    """按 ``date`` 分组的行下标（保持原表行序，残差按位回填）。"""
    grouped = frame.select('date').with_row_index('__row').group_by(
        'date', maintain_order=True).agg(pl.col('__row').alias('__rows'))
    return [(row['date'], np.asarray(row['__rows'], dtype=np.int64))
            for row in grouped.iter_rows(named=True)]


def _require_full_day_column(frame: pl.DataFrame, column: str) -> None:
    """整日缺列即失败：任一交易日该控制列全空都不许静默跳过。"""
    counts = frame.group_by('date').agg(
        pl.col(column).is_not_null().sum().alias('__n'))
    blank = counts.filter(pl.col('__n') == 0)
    if blank.height:
        raise ValueError(
            f"中性化模式 industry_mv_style 的控制列 {column!r} 在 "
            f'{blank.height} 个交易日整日为空（首个 {_iso(blank["date"][0])}）：'
            '逐日截面 OLS 要求当日该列可用，请补齐后重跑，不要退回 neutralize=none')


def _style_cross_section_ols(
    frame: pl.DataFrame,
    factors: Sequence[str],
    *,
    industry_col: str,
    mv_col: str,
    styles: Sequence[str],
    min_obs: int,
) -> tuple[pl.DataFrame, dict[str, object]]:
    """逐日截面一次性 OLS：行业哑变量（去基准组）+ 截距 + lnMV + 十风格。

    每个 ``date`` 内用当日全部股票求解一次
    ``y = α + Σ_j γ_j·1[行业=j] + β·lnMV + Σ_k δ_k·style_k + ε``，
    取 ε 作为中性化后的因子值；行业哑变量去掉基准组、由截距吸收该组均值，
    避免与截距完全共线。求解统一走 ``numpy.linalg.lstsq(rcond=None)``（SVD 伪逆），
    因此风格列近乎完全相关时仍能出解，不抛错。

    当日有效样本（行业 + lnMV + 十风格均非空）不足 ``min_obs`` 时，**该日全部
    股票保留原始因子值**，行数计入 ``skipped_rows``；控制列常量（列标准差
    < :data:`DESIGN_CONST_EPS`）当日剔除，受影响行数计入 ``dropped_columns``。
    回归日内因子值缺失的行不参与求解，残差置 null（不做任何 0 填充）。
    """
    for column in (mv_col, *styles):
        _require_full_day_column(frame, column)

    # 行业标签一次性转成整数码：循环外做一遍 cast/unique，避免逐日对每个样本
    # 再做 Python 级 ``str()``（原实现 4,000 日 × 5,000 只 ≈ 2×10⁷ 次调用）。
    # ``cast(pl.String)`` 与原 ``str(value)`` 同口径；``np.unique`` 升序即原
    # ``sorted(set(codes))`` 的顺序，基准组仍是「当日最小标签」。
    industry_labels = frame[industry_col].cast(pl.String).to_list()
    industry_ok = np.array(
        [value is not None and value.strip() != '' for value in industry_labels])
    industry_levels, industry_code = np.unique(
        np.asarray([value or '' for value in industry_labels], dtype=object),
        return_inverse=True)
    industry_code = industry_code.astype(np.int64)
    mv = frame[mv_col].cast(pl.Float64).to_numpy()
    style_mat = frame.select([pl.col(c).cast(pl.Float64) for c in styles]).to_numpy()
    factor_mat = frame.select(
        [pl.col(c).cast(pl.Float64) for c in factors]).to_numpy()
    base_ok = (industry_ok & np.isfinite(mv)
               & np.isfinite(style_mat).all(axis=1))

    residual = np.full(factor_mat.shape, np.nan, dtype=float)
    keep_original = np.zeros(frame.height, dtype=bool)
    dropped: dict[str, int] = {}
    skipped_rows = 0
    for _day, rows in _day_rows(frame):
        usable_rows = base_ok[rows]
        if int(usable_rows.sum()) < min_obs:
            keep_original[rows] = True
            skipped_rows += int(rows.size)
            continue
        selected = rows[usable_rows]
        codes = industry_code[selected]
        parts: list[np.ndarray] = [np.ones(selected.size)]
        for level_code in np.unique(codes)[1:]:
            level = str(industry_levels[level_code])
            dummy = (codes == level_code).astype(float)
            if dummy.std() < DESIGN_CONST_EPS:
                dropped[f'{industry_col}={level}'] = (
                    dropped.get(f'{industry_col}={level}', 0) + selected.size)
                continue
            parts.append(dummy)
        for label, column in [(mv_col, mv[selected])] + [
                (name, style_mat[selected, position])
                for position, name in enumerate(styles)]:
            if column.std() < DESIGN_CONST_EPS:
                dropped[label] = dropped.get(label, 0) + selected.size
            else:
                parts.append(column)
        design = np.column_stack(parts)
        for position in range(len(factors)):
            target = factor_mat[selected, position]
            present = np.isfinite(target)
            if int(present.sum()) <= design.shape[1]:
                continue
            matrix = design[present]
            coef, *_ = np.linalg.lstsq(matrix, target[present], rcond=None)
            values = np.full(selected.size, np.nan)
            values[present] = target[present] - matrix @ coef
            residual[selected, position] = values

    out = frame
    for position, column in enumerate(factors):
        values = residual[:, position].copy()
        values[keep_original] = factor_mat[keep_original, position]
        out = out.with_columns(
            pl.Series(column, values, nan_to_null=True, dtype=pl.Float64))
    return out, {
        'style_method': 'cross_section_ols',
        'design_columns': ['intercept', f'{industry_col}#dummies(excl. baseline)',
                           mv_col, *styles],
        'dropped_columns': dropped,
        'skipped_rows': skipped_rows,
        'min_obs': int(min_obs),
    }


def apply_neutralization(
    values: pl.DataFrame,
    *,
    neutralize: NeutralizeMode = 'none',
    exposures: pl.DataFrame | None = None,
    columns: Sequence[str] | None = None,
    industry_col: str = 'ind_code',
    mv_col: str = 'ln_mv',
    style_columns: Sequence[str] | None = None,
    min_obs: int = 30,
    min_group_size: int = 5,
) -> tuple[pl.DataFrame, dict[str, object]]:
    """按模式对因子宽表做截面中性化，返回（新宽表, manifest）。

    ``industry`` / ``industry_mv`` 复用 ``preprocess.neutralize_industry_mv``
    的 FWL 实现（行业饱和哑变量 + 单个连续控制的联合 OLS 残差）：

    - ``industry``：控制列取常数 1.0，残差即「行业内去均值」；
    - ``industry_mv``：控制列取 ``mv_col``（默认 ``ln_mv``）；
    - ``industry_mv_style``：逐 ``date`` 截面一次性 OLS
      （行业哑变量去基准组 + 截距 + ``ln_mv`` + 十列 ``local_style_*``），
      ``numpy.linalg.lstsq(rcond=None)`` 求残差，见
      :func:`_style_cross_section_ols`；不再做多轮序贯 FWL。

    Args:
        values: 因子宽表，须含 ``date``/``ts_code``；控制变量可在表内，
            也可经 ``exposures`` 左连补充。
        columns: 待中性化因子列；``None`` 时取除控制变量外的全部数值列。
        exposures: 可选暴露面板（``date|trade_date, ts_code`` + 控制变量列）。
        min_obs: 逐日有效样本下限；风格模式当日样本不足则整日保留原值。
        min_group_size: 行业内样本下限（仅 ``industry`` / ``industry_mv`` 使用）。

    Returns:
        (新宽表, manifest)。manifest 记录模式、控制变量清单、控制列名、
        参数、参与的股票池与日期范围、因子数与算法出处，供复现对账。

    Raises:
        ValueError: 模式非法；控制列缺失、整列全空、或风格模式下任一交易日
            该控制列整日为空（显式失败，不静默退回 none）。
    """
    if neutralize not in NEUTRALIZE_MODES:
        raise ValueError(
            f'未知中性化模式: {neutralize!r}，可选 {list(NEUTRALIZE_MODES)}')
    styles = tuple(NEUTRALIZE_STYLE_COLUMNS if style_columns is None
                   else style_columns)
    frame = values if neutralize == 'none' or exposures is None else \
        _join_exposures(values, exposures)
    days = frame['date'].unique().sort().to_list()
    controls: list[str] = []
    if neutralize != 'none':
        controls.append(industry_col)
        if neutralize in ('industry_mv', 'industry_mv_style'):
            controls.append(mv_col)
        if neutralize == 'industry_mv_style':
            controls.extend(styles)
    factors = _factor_columns(frame, columns, set(controls))
    is_style = neutralize == 'industry_mv_style'
    manifest: dict[str, object] = {
        'mode': neutralize,
        'controls': controls,
        'engine': ('numpy.linalg.lstsq(rcond=None) per-date cross-section OLS'
                   if is_style else
                   'src.alpha.cross_section.preprocess.neutralize_industry_mv(FWL)'),
        'industry_col': industry_col if neutralize != 'none' else None,
        'mv_col': mv_col if neutralize in ('industry_mv', 'industry_mv_style') else None,
        'style_columns': list(styles) if is_style else [],
        'style_source': 'src.risk.style_exposure.local_style_*',
        'style_method': 'cross_section_ols' if is_style else None,
        'design_columns': [],
        'dropped_columns': {},
        'skipped_rows': 0,
        'min_obs': int(min_obs),
        'min_group_size': int(min_group_size),
        'exposures_source': ('joined' if exposures is not None and neutralize != 'none'
                             else 'values'),
        'factors': len(factors),
        'universe': _universe(frame, days),
    }
    if neutralize == 'none':
        return frame, manifest

    for column in controls:
        _require_control(frame, column, mode=neutralize)
    if neutralize == 'industry':
        work = frame.with_columns(pl.lit(1.0).alias(_UNIT_MV))
        work, _ = neutralize_industry_mv(
            work, factors, industry_col=industry_col, mv_col=_UNIT_MV,
            min_obs=min_obs, min_group_size=min_group_size, suffix='',
            collect_diagnostics=False)
        return work.drop(_UNIT_MV), manifest
    if is_style:
        out, stats = _style_cross_section_ols(
            frame, factors, industry_col=industry_col, mv_col=mv_col,
            styles=styles, min_obs=min_obs)
        manifest |= stats
        return out, manifest

    out, _ = neutralize_industry_mv(
        frame, factors, industry_col=industry_col, mv_col=mv_col,
        min_obs=min_obs, min_group_size=min_group_size, suffix='',
        collect_diagnostics=False)
    return out, manifest


def evaluate_all(
    values: pl.DataFrame,
    panel: pl.DataFrame,
    config: EvalConfig | None = None,
    specs: list[FactorSpec] | None = None,
    *,
    neutralize: NeutralizeMode = 'none',
    exposures: pl.DataFrame | None = None,
    industry_col: str = 'ind_code',
    mv_col: str = 'ln_mv',
    style_columns: Sequence[str] | None = None,
    min_obs: int = 30,
    min_group_size: int = 5,
    return_manifest: bool = False,
) -> pl.DataFrame | tuple[pl.DataFrame, dict[str, object]]:
    """批量评估：返回每个因子一行的指标表。

    ``neutralize`` 默认 ``'none'``，即对原始因子列直接分组，口径与既有报告
    逐位一致；改为 ``industry`` / ``industry_mv`` / ``industry_mv_style`` 时
    先用 :func:`apply_neutralization` 把因子列换成残差列再走同一套评估，
    其余口径（T+1 开盘收益、非重叠调仓日、成本、分层）完全不变。

    ``return_manifest=True`` 时额外返回中性化 manifest（模式、控制变量清单、
    股票池与日期范围），调用方写进 ``run_meta.json`` 便于复现。
    """
    config = config or EvalConfig()
    specs = specs or all_specs()
    specs = [s for s in specs if s.computable and s.name in values.columns]
    values, manifest = apply_neutralization(
        values, neutralize=neutralize, exposures=exposures,
        columns=[s.name for s in specs], industry_col=industry_col,
        mv_col=mv_col, style_columns=style_columns, min_obs=min_obs,
        min_group_size=min_group_size)
    universe = cast('Mapping[str, object]', manifest['universe'])
    logger.info(
        f"中性化：{manifest['mode']}，控制变量 {manifest['controls'] or '无'}，"
        f"股票池 {universe['n_codes']} 只 / "
        f"{universe['start']}~{universe['end']}")
    fwd = forward_returns(panel, config.horizon)
    dates = rebalance_dates(panel, config.horizon)
    if not dates:
        raise RuntimeError('可用调仓日不足，无法评估')

    rates = cost_rates()
    rows: list[dict[str, object]] = []
    for spec in specs:
        try:
            rows.append(evaluate_factor(values, fwd, spec, config, dates, rates,
                                      n_trials=len(specs)))
        except (pl.exceptions.PolarsError, ValueError, TypeError, ArithmeticError) as exc:
            logger.warning(f'因子评估失败 {spec.name}: {exc}')
            rows.append({'factor': spec.name, 'error': f'{type(exc).__name__}: {exc}'})

    frame = pl.DataFrame(rows, infer_schema_length=None)
    manifest['factors_evaluated'] = frame.height
    logger.info(
        f'因子评估完成：{frame.height} 个因子，调仓日 {len(dates)} 个，'
        f'成本 买 {rates[0]:.5f} / 卖 {rates[1]:.5f}，持有 {config.horizon} 日'
    )
    if return_manifest:
        return frame, manifest
    return frame


__all__ = [
    'NEUTRALIZE_MODES',
    'NEUTRALIZE_STYLE_COLUMNS',
    'EvalConfig',
    'NeutralizeMode',
    'SCORE_SCHEME_LINES',
    'apply_neutralization',
    'cost_rates',
    'evaluate_all',
    'evaluate_factor',
    'evaluate_score_scheme',
    'forward_returns',
    'orientation',
    'rebalance_dates',
]
