"""类 Barra 自建风格模型的收益归因（本地近似，只读）。

本模块只做「暴露面板 → 因子收益 → 组合收益分解」，不采集、不写 ``data/``，
风格暴露全部来自 :mod:`src.risk.style_exposure`。口径（引用时必须带上）：

1. **名称**：一律称「类 Barra 自建风格模型」，**不得称 Barra**。行业体系为
   申万 L1，与 Barra 的 GICS 行业、因子定义均**不可横向对比**。
2. **因子收益**：逐日 √流通市值（缺失退化为 √总市值）加权 WLS，因变量为个股
   当日收益，解释变量为申万 L1 行业哑变量（全哑变量、无截距）+ ``local_style_*``
   暴露。行业因子收益即该行业纯多头组合的加权收益。
3. **组合归因**：``日收益 = Σ 行业贡献 + Σ 风格贡献 + 特质收益``；行业与风格
   暴露按**当日持仓权重**加权（权重取当日之前最近一期快照），贡献 = 暴露 × 当日
   因子收益，特质收益为倒推项，因此逐日闭合误差应在 ``1e-8`` 内。
4. **已知限制**：``growth`` 用历史财务 yoy（不是一致预期）；``residual_vol`` 用
   等权市场单因子残差近似；财务 PIT 延迟不可证（G-072）。
5. **``unavailable`` 风格**：既不进回归设计矩阵，也不进贡献合计，由
   :attr:`FactorReturnResult.excluded_styles` 显式给出——**不填 0、不写占位值**。

示例：
    >>> panel = prepare_universe(load_local_style_features('2024-01-01', '2024-06-30'))[0]
    >>> expo = build_style_exposure(panel)
    >>> res = estimate_factor_returns(panel, expo)
    >>> res.excluded_styles  # 本地可用的风格不会出现在这里
    ()
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Any, Final, Mapping, Sequence, cast

import numpy as np
import polars as pl

from src.risk.style_exposure import STYLE_COLUMNS, StyleExposureResult

#: 单日回归最少样本数（不足即跳过该日并记账）
MIN_NAMES: Final = 30
#: 上市满多少个交易日才进入股票池（与回测 ``exclude_new_listing`` 默认同口径）
MIN_LIST_TRADING_DAYS: Final = 60
#: 年化换算
PERIODS_PER_YEAR: Final = 252.0
#: 因子名前缀：行业用 ``industry:``，风格用 ``style:``
INDUSTRY_FACTOR_PREFIX: Final = 'industry:'
STYLE_FACTOR_PREFIX: Final = 'style:'
#: 可信标准差下限（沿用预处理模块口径，避免 1e-12 量级噪声被当成有效波动）
MIN_STD: Final = 1e-12
#: 市值列优先级：流通市值优先，缺失退化为总市值
MV_COLUMNS: Final[tuple[str, str]] = ('circ_mv', 'total_mv')
#: 归因必带的口径声明（报告原样引用）
CAVEATS: Final[tuple[str, ...]] = (
    '本结果为「类 Barra 自建风格模型」，不是 Barra；行业体系为申万 L1，'
    '与 Barra 的 GICS 行业、因子定义不可横向对比。',
    'growth 使用历史财务 yoy（不是分析师一致预期）；residual_vol 用等权市场'
    '单因子残差近似，未控制行业与风格暴露。',
    '财务类输入按 ann_date 做 asof，公告延迟不可证（G-072），属乐观口径。',
)


@dataclass(frozen=True)
class FactorReturnResult:
    """日度因子收益估计结果。

    Attributes:
        daily: ``date, factor, kind, return, t_stat, n_obs`` 长表（逐日逐因子）。
        summary: ``factor, kind, mean_daily, std_daily, t_mean, annualized,
            cumulative, n_days``，按日度序列聚合。
        used_styles: 进入回归的风格列（``local_style_*``）。
        excluded_styles: 未进入回归的风格列（``unavailable`` 或无有效样本）。
        skipped_days: 样本不足而被跳过的交易日（升序）。
        n_universe: 参与估计的股票池行数（逐日求和前的唯一股票-日对）。
    """

    daily: pl.DataFrame
    summary: pl.DataFrame
    used_styles: tuple[str, ...]
    excluded_styles: tuple[str, ...]
    degraded_styles: tuple[str, ...] = field(default_factory=tuple)
    skipped_days: tuple[date, ...] = field(default_factory=tuple)
    n_universe: int = 0

    def daily_map(self) -> dict[date, dict[str, float]]:
        """``date -> {因子名: 收益}``，供组合归因按日取用。"""
        out: dict[date, dict[str, float]] = {}
        for row in self.daily.iter_rows(named=True):
            out.setdefault(row['date'], {})[row['factor']] = float(row['return'])
        return out


@dataclass(frozen=True)
class StyleAttributionResult:
    """组合收益的行业 + 风格 + 特质分解结果。

    Attributes:
        daily: ``date, portfolio_return, industry_contrib, style_contrib,
            specific, predicted, n_positions, n_factors``。
        industry: 行业因子贡献汇总（``factor, cumulative, mean_daily, t_mean,
            n_days``）。
        styles: 风格因子贡献汇总（同上）。
        cumulative: ``date, cum_portfolio_return, cum_industry, cum_style,
            cum_specific, cum_attributed, compounding_gap``。
        closure_error: 逐日闭合误差绝对值的最大值（应为 0 或 ≤1e-12）。
        excluded_styles: 未参与贡献合计的风格列（``unavailable``，不填 0）。
        notes: 口径与数据说明，报告原样引用。
    """

    daily: pl.DataFrame
    industry: pl.DataFrame
    styles: pl.DataFrame
    cumulative: pl.DataFrame
    closure_error: float
    excluded_styles: tuple[str, ...] = field(default_factory=tuple)
    notes: tuple[str, ...] = field(default_factory=tuple)


# ---------------------------------------------------------------------------
# 股票池
# ---------------------------------------------------------------------------

def _is_st(entry: Any, day: date) -> bool:
    """ST 区间判定：区间内 ``is_st`` 为真，区间外/无记录按非 ST（同回测口径）。"""
    if not entry:
        return False
    if isinstance(entry, bool):
        return entry
    stamp = day.isoformat()
    for segment in entry:
        start = str(segment['start_date'])[:10]
        end = str(segment['end_date'])[:10] if segment.get('end_date') else '9999-12-31'
        if start <= stamp <= end:
            return bool(segment.get('is_st'))
    return False


def _mv_column(frame: pl.DataFrame) -> str:
    for column in MV_COLUMNS:
        if column in frame.columns and bool(frame[column].is_not_null().any()):
            return column
    raise ValueError(
        f'股票池需要流通市值或总市值列之一（{list(MV_COLUMNS)}），'
        f'当前列：{frame.columns}')


def prepare_universe(
    panel: pl.DataFrame,
    *,
    min_list_trading_days: int = MIN_LIST_TRADING_DAYS,
    st_intervals: Mapping[str, Any] | None = None,
) -> tuple[pl.DataFrame, dict[str, int]]:
    """按回测同口径给面板打股票池标记。

    筛选规则（逐条判定，全部满足才 ``in_universe=True``）：

    1. 当日有有效日收益（``ret`` 非空、有限且 > -1），等价于当日有行情且非停牌；
    2. 当日市值 > 0（``circ_mv`` 优先，缺失列时退化为 ``total_mv``）；
    3. 当日有申万 L1 行业归属（``industry_l1`` 非空，PIT 区间式）；
    4. 上市已满 ``min_list_trading_days`` 个交易日（按面板内该代码首行起算）；
    5. 当日不处于 ST 区间（传入 ``st_intervals`` 时生效；未传按非 ST）。

    Returns:
        ``(frame, stats)``。``frame`` 额外带 ``mv / sqrt_mv / in_universe``；
        ``stats`` 为逐条规则的剔除计数，报告原样引用。
    """
    required = ('date', 'ts_code', 'ret', 'industry_l1')
    missing = [c for c in required if c not in panel.columns]
    if missing:
        raise ValueError(f'股票池输入缺少列: {missing}，可用列: {panel.columns}')
    mv_column = _mv_column(panel)
    frame = (panel.with_columns(pl.col('date').cast(pl.Date))
             .sort(['ts_code', 'date'])
             .with_columns(
                 pl.col(mv_column).cast(pl.Float64).alias('mv'),
                 pl.col('date').rank('ordinal').over('ts_code')
                 .alias('__list_rank')))
    valid_ret = (pl.col('ret').cast(pl.Float64).is_not_null()
                 & pl.col('ret').cast(pl.Float64).is_finite()
                 & (pl.col('ret').cast(pl.Float64) > -1.0))
    valid_mv = pl.col('mv') > 0
    valid_industry = pl.col('industry_l1').is_not_null()
    listed_enough = pl.col('__list_rank') > int(min_list_trading_days)
    keep = valid_ret & valid_mv & valid_industry & listed_enough
    counts = frame.select(
        (~valid_ret).sum().alias('no_ret'),
        (~valid_mv).sum().alias('no_mv'),
        (~valid_industry).sum().alias('no_industry'),
        (valid_ret & valid_mv & valid_industry & ~listed_enough)
        .sum().alias('new_listing'),
    ).row(0)
    stats = {
        'rows': frame.height,
        'no_ret': int(counts[0]),
        'no_mv': int(counts[1]),
        'no_industry': int(counts[2]),
        'new_listing': int(counts[3]),
        'st': 0,
    }
    if st_intervals:
        codes = frame['ts_code'].to_list()
        days = frame['date'].to_list()
        is_st = [_is_st(st_intervals.get(code), day)
                 for code, day in zip(codes, days, strict=False)]
        frame = frame.with_columns(pl.Series('__is_st', is_st, dtype=pl.Boolean))
        stats['st'] = int(frame.filter(keep).filter(pl.col('__is_st')).height)
        keep = keep & ~pl.col('__is_st')
    frame = frame.with_columns(
        keep.alias('in_universe'),
        pl.when(pl.col('mv') > 0).then(pl.col('mv').sqrt()).otherwise(None)
        .alias('sqrt_mv'),
        pl.lit(mv_column).alias('mv_source'))
    stats['in_universe'] = int(frame['in_universe'].sum())
    return frame, stats


# ---------------------------------------------------------------------------
# 因子收益估计：逐日 √市值加权 WLS
# ---------------------------------------------------------------------------

def _as_style_frame(exposures: StyleExposureResult | pl.DataFrame
                    ) -> tuple[pl.DataFrame, dict[str, str]]:
    if isinstance(exposures, StyleExposureResult):
        return exposures.frame, dict(exposures.status)
    frame = exposures
    missing = [c for c in ('date', 'ts_code') if c not in frame.columns]
    if missing:
        raise ValueError(f'暴露面板缺少列: {missing}')
    status = {
        column: ('ok' if column in frame.columns
                 and bool(frame[column].is_not_null().any()) else 'unavailable')
        for column in STYLE_COLUMNS.values()
    }
    return frame, status


def _wls(y: np.ndarray, x: np.ndarray,
         w: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """加权最小二乘：权重按最大值归一，``lstsq`` 失败时退回 ``pinv``。

    真实全窗口下市值平方和可达 1e13 量级，未归一化的 ``X'WX`` 会让 LAPACK 的
    SVD 不收敛（``LinAlgError``）；这里先把 √权重归一到 ≤1，再求最小二乘，
    仍失败才退回 Gram 矩阵伪逆，保证 2010 起的长窗口可跑。
    """
    scale = float(w.max()) if w.size else 0.0
    if not np.isfinite(scale) or scale <= 0.0:
        raise ValueError('WLS 权重无效：全为非正或非有限值')
    root = np.sqrt(w / scale)
    xw = x * root[:, None]
    yw = y * root
    gram = xw.T @ xw
    try:
        beta, _, rank, _ = np.linalg.lstsq(xw, yw, rcond=None)
        if not np.all(np.isfinite(beta)):
            raise np.linalg.LinAlgError('lstsq 解非有限')
        xtx_inv = np.linalg.pinv(gram)
    except np.linalg.LinAlgError:
        beta = np.linalg.pinv(gram) @ (xw.T @ yw)
        rank = int(np.linalg.matrix_rank(gram))
        xtx_inv = np.linalg.pinv(gram)
    resid = yw - xw @ beta
    dof = max(int(x.shape[0]) - int(rank), 1)
    sigma2 = float(resid @ resid) / dof
    se = np.sqrt(np.maximum(np.diag(xtx_inv) * sigma2, 0.0))
    with np.errstate(divide='ignore', invalid='ignore'):
        t_stat = np.where(se > 0, beta / se, np.nan)
    return beta, t_stat


def _independent_columns(design: np.ndarray,
                         tol: float = 1e-10) -> list[int]:
    """剔除全常量与强共线列：按 QR 的 ``|R_ii|`` 相对阈值判定。

    行业哑变量排在前面，因此被剔除的一定是后加的风格列（常量或与行业/其它
    风格完全共线）。
    """
    if design.size == 0:
        return []
    _q, r = np.linalg.qr(design)
    diag = np.abs(np.diag(r))
    if diag.size == 0:
        return []
    threshold = float(diag.max()) * tol
    return [int(index) for index, value in enumerate(diag) if value > threshold]


def _summarize(daily: pl.DataFrame) -> pl.DataFrame:
    schema = {'factor': pl.Utf8, 'kind': pl.Utf8, 'mean_daily': pl.Float64,
              'std_daily': pl.Float64, 't_mean': pl.Float64,
              'annualized': pl.Float64, 'cumulative': pl.Float64,
              'n_days': pl.Int64}
    if daily.is_empty():
        return pl.DataFrame(schema=schema)
    summary = (daily.group_by(['factor', 'kind'])
               .agg(pl.col('return').mean().alias('mean_daily'),
                    pl.col('return').std(ddof=1).alias('std_daily'),
                    pl.col('return').sum().alias('cumulative'),
                    pl.len().alias('n_days'))
               .with_columns(
                   pl.when((pl.col('std_daily') > MIN_STD)
                           & (pl.col('n_days') > 1))
                   .then(pl.col('mean_daily')
                         / (pl.col('std_daily') / pl.col('n_days').sqrt()))
                   .otherwise(None).alias('t_mean'),
                   (pl.col('mean_daily') * PERIODS_PER_YEAR).alias('annualized'))
               .select(list(schema)))
    return summary.sort(['kind', 'cumulative'], descending=[False, True])


def estimate_factor_returns(
    panel: pl.DataFrame,
    exposures: StyleExposureResult | pl.DataFrame,
    *,
    min_names: int = MIN_NAMES,
) -> FactorReturnResult:
    """逐日估计行业与风格因子收益（√流通市值加权 WLS）。

    Args:
        panel: 必须已带 ``in_universe / sqrt_mv``（由 :func:`prepare_universe`
            产出）；未打标记时显式报错，避免用全市场替代回测股票池。
        exposures: 风格暴露面板（:class:`StyleExposureResult` 或其 ``frame``）。
        min_names: 单日最少样本数，不足即跳过该日并记入 ``skipped_days``。

    Returns:
        :class:`FactorReturnResult`；``unavailable`` 风格不进入设计矩阵。
    """
    if 'in_universe' not in panel.columns:
        raise ValueError('panel 缺少 in_universe 列：请先调用 prepare_universe')
    if 'sqrt_mv' not in panel.columns:
        raise ValueError('panel 缺少 sqrt_mv 列：请先调用 prepare_universe')
    frame, status = _as_style_frame(exposures)
    universe = panel.filter(pl.col('in_universe'))
    if universe.is_empty():
        raise ValueError('股票池为空：in_universe 全为 False，无法估计因子收益')
    style_columns = list(STYLE_COLUMNS.values())
    joined = universe.select('date', 'ts_code', 'ret', 'industry_l1',
                             'sqrt_mv').join(
        frame.select('date', 'ts_code', *style_columns),
        on=['date', 'ts_code'], how='inner')
    used = tuple(column for column in style_columns
                 if status.get(column, 'ok') == 'ok'
                 and column in joined.columns
                 and bool(joined[column].is_not_null().any()))
    excluded = tuple(column for column in style_columns if column not in used)
    work = joined.drop_nulls(['ret', 'industry_l1', 'sqrt_mv'])

    rows: list[dict[str, Any]] = []
    skipped: list[date] = []
    degraded: set[str] = set()
    for key, day_frame in work.partition_by('date', as_dict=True).items():
        day = key[0] if isinstance(key, tuple) else key
        if day_frame.height < min_names:
            skipped.append(day)
            continue
        industries = sorted(day_frame['industry_l1'].unique().to_list())
        if len(industries) < 2:
            skipped.append(day)
            continue
        index = {name: position for position, name in enumerate(industries)}
        n = day_frame.height
        design = np.zeros((n, len(industries)), dtype=float)
        for row, name in enumerate(day_frame['industry_l1'].to_list()):
            design[row, index[name]] = 1.0
        names = [f'{INDUSTRY_FACTOR_PREFIX}{name}' for name in industries]
        kinds = ['industry'] * len(industries)
        style_blocks: list[np.ndarray] = []
        for column in used:
            values = day_frame[column]
            if values.null_count() > 0:
                degraded.add(column)  # 当日有缺失：整列当日剔除，不填 0
                continue
            array = values.to_numpy().astype(float)
            if not np.all(np.isfinite(array)) or float(np.ptp(array)) <= 0.0:
                degraded.add(column)  # 当日为常量：与行业哑变量共线，剔除
                continue
            style_blocks.append(array)
            names.append(f'{STYLE_FACTOR_PREFIX}{column}')
            kinds.append('style')
        if style_blocks:
            design = np.hstack([design, np.column_stack(style_blocks)])
        keep = _independent_columns(design)
        if len(keep) < 2:
            skipped.append(day)
            continue
        design = design[:, keep]
        names = [names[position] for position in keep]
        kinds = [kinds[position] for position in keep]
        kept_styles = {name for name, kind in zip(names, kinds, strict=False)
                       if kind == 'style'}
        degraded.update(column for column in used
                        if f'{STYLE_FACTOR_PREFIX}{column}' not in kept_styles)
        if kinds.count('industry') < 2:
            skipped.append(day)
            continue
        beta, t_stat = _wls(
            day_frame['ret'].to_numpy().astype(float), design,
            day_frame['sqrt_mv'].to_numpy().astype(float))
        for position, (name, kind) in enumerate(zip(names, kinds, strict=False)):
            rows.append({
                'date': day, 'factor': name, 'kind': kind,
                'return': float(beta[position]),
                't_stat': float(t_stat[position]) if np.isfinite(
                    t_stat[position]) else None,
                'n_obs': n,
            })
    daily = pl.DataFrame(rows, schema={
        'date': pl.Date, 'factor': pl.Utf8, 'kind': pl.Utf8,
        'return': pl.Float64, 't_stat': pl.Float64, 'n_obs': pl.Int64,
    }) if rows else pl.DataFrame(schema={
        'date': pl.Date, 'factor': pl.Utf8, 'kind': pl.Utf8,
        'return': pl.Float64, 't_stat': pl.Float64, 'n_obs': pl.Int64,
    })
    return FactorReturnResult(
        daily=daily, summary=_summarize(daily), used_styles=used,
        excluded_styles=excluded, degraded_styles=tuple(sorted(degraded)),
        skipped_days=tuple(sorted(skipped)), n_universe=work.height)


# ---------------------------------------------------------------------------
# 组合归因
# ---------------------------------------------------------------------------

def _carry_forward_weights(weights: pl.DataFrame) -> dict[date, dict[str, float]]:
    """按快照日整理持仓权重：``date -> {ts_code: weight}``（原始权重，不归一）。"""
    frame = weights.rename({'code': 'ts_code'}) if 'code' in weights.columns \
        else weights
    missing = [c for c in ('date', 'ts_code', 'weight') if c not in frame.columns]
    if missing:
        raise ValueError(f'持仓权重缺少列: {missing}')
    # 输入侧类型归一：positions.parquet 的 date 常为字符串，直接与面板日期比较
    # 会抛 ``TypeError: '<=' not supported between str and datetime.date``。
    if frame.schema['date'] != pl.Date:
        if frame.schema['date'] == pl.Utf8:
            frame = frame.with_columns(pl.col('date').str.to_date(strict=False))
        else:
            frame = frame.with_columns(pl.col('date').cast(pl.Date))
    frame = frame.drop_nulls(['date', 'weight'])
    out: dict[date, dict[str, float]] = {}
    for key, group in frame.partition_by('date', as_dict=True).items():
        day = key[0] if isinstance(key, tuple) else key
        out[day] = {str(code): float(weight) for code, weight
                    in zip(group['ts_code'].to_list(),
                           group['weight'].to_list(), strict=False)
                    if weight is not None and float(weight) > 0}
    return out


def _exposure_weights(
    held: Sequence[tuple[str, float]],
    index: Mapping[str, int],
    industry_values: Sequence[str],
    style_values: Mapping[str, np.ndarray],
    total_weight: float,
) -> tuple[dict[str, float], dict[str, float]]:
    """把持仓权重聚成行业暴露与风格暴露（缺暴露的股票不计入该风格）。"""
    industry_weight: dict[str, float] = {}
    style_weight: dict[str, float] = {}
    for code, weight in held:
        position = index[code]
        share = weight / total_weight
        industry = industry_values[position]
        industry_weight[industry] = industry_weight.get(industry, 0.0) + share
        for column, values in style_values.items():
            value = values[position]
            if np.isfinite(value):
                style_weight[column] = style_weight.get(column, 0.0) \
                    + share * float(value)
    return industry_weight, style_weight


def _factor_contributions(
    day: date,
    day_factors: Mapping[str, float] | None,
    industry_weight: Mapping[str, float],
    style_weight: Mapping[str, float],
) -> tuple[float, float, list[dict[str, Any]]]:
    """暴露 × 当日因子收益 = 贡献；当日无因子（样本不足被跳过）时全计特质。"""
    industry_contrib = 0.0
    style_contrib = 0.0
    rows: list[dict[str, Any]] = []
    if not day_factors:
        return industry_contrib, style_contrib, rows
    blocks = (('industry', industry_weight, INDUSTRY_FACTOR_PREFIX),
              ('style', style_weight, STYLE_FACTOR_PREFIX))
    for kind, weights, prefix in blocks:
        for name, value in weights.items():
            factor_return = day_factors.get(f'{prefix}{name}')
            if factor_return is None:
                continue
            contribution = value * factor_return
            rows.append({'date': day, 'factor': f'{prefix}{name}',
                         'kind': kind, 'contribution': contribution})
            if kind == 'industry':
                industry_contrib += contribution
            else:
                style_contrib += contribution
    return industry_contrib, style_contrib, rows


def attribute_portfolio(
    weights: pl.DataFrame,
    panel: pl.DataFrame,
    exposures: StyleExposureResult | pl.DataFrame,
    factors: FactorReturnResult,
) -> StyleAttributionResult:
    """把组合日收益分解为行业贡献 + 风格贡献 + 特质收益。

    Args:
        weights: 持仓快照长表（``date, ts_code/code, weight``），按日向后沿用。
        panel: 带 ``in_universe / sqrt_mv`` 的面板（:func:`prepare_universe`）。
        exposures: 风格暴露面板。
        factors: :func:`estimate_factor_returns` 的结果。

    Returns:
        :class:`StyleAttributionResult`。``closure_error`` 为逐日
        ``|行业+风格+特质-组合收益|`` 的最大值；累计口径因复利与算术求和不一致，
        差额写入 ``cumulative.compounding_gap``（不隐去）。
    """
    if 'in_universe' not in panel.columns:
        raise ValueError('panel 缺少 in_universe 列：请先调用 prepare_universe')
    frame, _status = _as_style_frame(exposures)
    style_columns = list(STYLE_COLUMNS.values())
    data = (panel.filter(pl.col('in_universe'))
            .select('date', 'ts_code', 'ret', 'industry_l1')
            .join(frame.select('date', 'ts_code', *style_columns),
                  on=['date', 'ts_code'], how='left'))
    factor_map = factors.daily_map()
    snapshots = _carry_forward_weights(weights)
    snapshot_days = sorted(snapshots)
    if not snapshot_days:
        raise ValueError('持仓权重为空，无法归因')
    current: dict[str, float] = {}
    cursor = 0
    rows: list[dict[str, Any]] = []
    contribution_rows: list[dict[str, Any]] = []
    for key, day_frame in data.partition_by('date', as_dict=True).items():
        day = key[0] if isinstance(key, tuple) else key
        while cursor < len(snapshot_days) and snapshot_days[cursor] <= day:
            current = snapshots[snapshot_days[cursor]]
            cursor += 1
        if not current:
            continue
        day_factors = factor_map.get(day)
        codes = day_frame['ts_code'].to_list()
        held = [(code, current[code]) for code in codes if code in current]
        total_weight = sum(weight for _, weight in held)
        if total_weight <= 0:
            continue
        index = {code: position for position, code in enumerate(codes)}
        returns = day_frame['ret'].to_numpy().astype(float)
        portfolio_return = sum(weight * returns[index[code]]
                               for code, weight in held) / total_weight
        style_values = {column: day_frame[column].to_numpy().astype(float)
                        for column in style_columns}
        industry_weight, style_weight = _exposure_weights(
            held, index, day_frame['industry_l1'].to_list(), style_values,
            total_weight)
        industry_contrib, style_contrib, day_rows = _factor_contributions(
            day, day_factors, industry_weight, style_weight)
        contribution_rows.extend(day_rows)
        specific = portfolio_return - industry_contrib - style_contrib
        rows.append({
            'date': day, 'portfolio_return': portfolio_return,
            'industry_contrib': industry_contrib,
            'style_contrib': style_contrib,
            'specific': specific,
            'predicted': industry_contrib + style_contrib,
            'n_positions': len(held),
            'n_factors': len(day_factors) if day_factors else 0,
        })
    daily = pl.DataFrame(rows, schema={
        'date': pl.Date, 'portfolio_return': pl.Float64,
        'industry_contrib': pl.Float64, 'style_contrib': pl.Float64,
        'specific': pl.Float64, 'predicted': pl.Float64,
        'n_positions': pl.Int64, 'n_factors': pl.Int64,
    }) if rows else pl.DataFrame(schema={
        'date': pl.Date, 'portfolio_return': pl.Float64,
        'industry_contrib': pl.Float64, 'style_contrib': pl.Float64,
        'specific': pl.Float64, 'predicted': pl.Float64,
        'n_positions': pl.Int64, 'n_factors': pl.Int64,
    })
    if daily.is_empty():
        raise ValueError('没有可归因的交易日：持仓与面板日期不重叠')
    contributions = pl.DataFrame(contribution_rows, schema={
        'date': pl.Date, 'factor': pl.Utf8, 'kind': pl.Utf8,
        'contribution': pl.Float64,
    }) if contribution_rows else pl.DataFrame(schema={
        'date': pl.Date, 'factor': pl.Utf8, 'kind': pl.Utf8,
        'contribution': pl.Float64,
    })
    industry_summary = _summarize(contributions.filter(pl.col('kind') == 'industry')
                                  .rename({'contribution': 'return'}))
    style_summary = _summarize(contributions.filter(pl.col('kind') == 'style')
                               .rename({'contribution': 'return'}))
    closure = (daily['industry_contrib'] + daily['style_contrib']
               + daily['specific'] - daily['portfolio_return']).abs()
    cumulative = daily.select(
        'date', 'portfolio_return', 'industry_contrib', 'style_contrib',
        'specific', 'predicted').with_columns(
            ((pl.col('portfolio_return') + 1.0).cum_prod() - 1.0)
            .alias('cum_portfolio_return'),
            pl.col('industry_contrib').cum_sum().alias('cum_industry'),
            pl.col('style_contrib').cum_sum().alias('cum_style'),
            pl.col('specific').cum_sum().alias('cum_specific'),
            pl.col('predicted').cum_sum().alias('cum_attributed')) \
        .with_columns(
            (pl.col('cum_attributed') + pl.col('cum_specific')
             - pl.col('cum_portfolio_return')).alias('compounding_gap')) \
        .select('date', 'cum_portfolio_return', 'cum_industry', 'cum_style',
                'cum_specific', 'cum_attributed', 'compounding_gap')
    unavailable = tuple(factors.excluded_styles)
    notes = list(CAVEATS)
    notes.append('股票池：当日有有效收益、市值>0、申万 L1 行业非空、上市满 '
                 f'{MIN_LIST_TRADING_DAYS} 个交易日、非 ST（与回测同口径）。')
    notes.append(
        '未参与回归与贡献合计的风格（不填 0）：'
        + ('、'.join(unavailable) if unavailable else '无') + '。')
    notes.append(
        f'因子收益估计跳过 {len(factors.skipped_days)} 个交易日'
        f'（样本 < {MIN_NAMES} 或行业 < 2）；风格窗口不足的早期日期以 '
        'coverage.n_obs 判定。')
    if factors.degraded_styles:
        notes.append(
            '部分日期因风格缺失 / 当日常量 / 强共线被临时剔除（不填 0），'
            '当日对应贡献计入特质收益：'
            + '、'.join(factors.degraded_styles) + '。')
    return StyleAttributionResult(
        daily=daily, industry=industry_summary, styles=style_summary,
        cumulative=cumulative, closure_error=float(cast(float, closure.max() or 0.0)),
        excluded_styles=unavailable, notes=tuple(notes))


__all__ = [
    'CAVEATS', 'FactorReturnResult', 'INDUSTRY_FACTOR_PREFIX',
    'MIN_LIST_TRADING_DAYS', 'MIN_NAMES', 'STYLE_FACTOR_PREFIX',
    'StyleAttributionResult', 'attribute_portfolio', 'estimate_factor_returns',
    'prepare_universe',
]
