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

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final, Literal

import numpy as np
import polars as pl
from loguru import logger

from src.alpha.cross_section.preprocess import neutralize_industry_mv
from src.backtest.costs.cost_model import CostModel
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
    logger.info(
        f"中性化：{manifest['mode']}，控制变量 {manifest['controls'] or '无'}，"
        f"股票池 {manifest['universe']['n_codes']} 只 / "
        f"{manifest['universe']['start']}~{manifest['universe']['end']}")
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
    'apply_neutralization',
    'cost_rates',
    'evaluate_all',
    'evaluate_factor',
    'forward_returns',
    'orientation',
    'rebalance_dates',
]
