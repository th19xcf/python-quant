"""本地风格暴露面板：按日按股票的十大风格暴露（``local_style_<name>``）。

本模块是后续近似 Barra 归因的地基，只做「本地数据 → 风格暴露」的截面加工，
不做收益归因、不做权重优化。口径与 ``docs/本地风格暴露面板_2026-12-21.md``
同源：

1. **风格集合**（10 个）：size / value / momentum / volatility / liquidity /
   leverage / profitability / dividend / growth / residual_vol；列名一律
   ``local_style_<name>``。
2. **原始暴露**全部来自本地正式数据：估值 ``valuation_daily``、因子面板
   ``factor_panel``、换手 ``stock_turnover``、财务三表、后复权行情。本地没有
   对应输入的风格输出 ``unavailable``（整列 null），**不填 0、不写占位值**，
   状态与样本数写进 :attr:`StyleExposureResult.status` / ``coverage``。
3. **加工顺序**：截面内先做行业（申万 L1）+ lnMV 的联合 OLS 中性化
   （复用 :func:`src.alpha.cross_section.preprocess.neutralize_industry_mv`
   的 FWL 实现），再按日做 **z-score** 标准化（不是分位）。唯一例外是
   ``size``：它本身是 lnMV，对 lnMV 中性化会恒为 0，因此只做行业哑变量中性化。
4. 财务类输入按 ``ann_date`` 做 asof 对齐（PIT），但公告延迟不可证
   （G-072）；``growth`` 用历史财务 yoy，不是一致预期。

示例：
    >>> features = load_local_style_features('2024-01-01', '2024-03-31')
    >>> res = build_style_exposure(features)
    >>> res.frame.columns[:3]
    ['date', 'ts_code', 'local_style_size']
    >>> res.status['local_style_dividend']
    'ok'
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any, Final, Mapping, Sequence

import polars as pl
from loguru import logger

from src.alpha.cross_section.preprocess import (
    MIN_STD,
    neutralize_industry_mv,
    standardize,
)
from src.data.local_store.paths import scan_quotes, store_root
from src.utils.dates import as_date
from src.utils.parquet_io import read_parquet_with_retry

STYLE_PREFIX: Final = 'local_style_'
STYLES: Final[tuple[str, ...]] = (
    'size', 'value', 'momentum', 'volatility', 'liquidity',
    'leverage', 'profitability', 'dividend', 'growth', 'residual_vol',
)
STYLE_COLUMNS: Final[dict[str, str]] = {
    name: f'{STYLE_PREFIX}{name}' for name in STYLES}
# 由多个同向分量聚合的风格：分量各自按日 z-score 后取「有效分量」均值，
# 逐分量缺失口径见 :func:`_mean_cross_z`。单分量风格不在此表内。
STYLE_COMPONENTS: Final[dict[str, tuple[str, ...]]] = {
    'value': ('ep', 'bp'),
    'growth': ('revenue_yoy', 'net_profit_yoy'),
}
NEUTRALIZE_CONTROLS: Final[tuple[str, str]] = ('industry_l1', 'ln_mv')
STANDARDIZE_METHOD: Final = 'zscore'

RETURN_STYLES: Final[tuple[str, ...]] = ('momentum', 'volatility', 'residual_vol')

PERIODS_PER_YEAR: Final = 252.0
DEFAULT_MOMENTUM_WINDOW: Final = 252
DEFAULT_MOMENTUM_SKIP: Final = 21
DEFAULT_VOL_WINDOW: Final = 60
DEFAULT_RESIDUAL_WINDOW: Final = 60
DEFAULT_LIQUIDITY_WINDOW: Final = 20
DEFAULT_MIN_OBS: Final = 30
DEFAULT_MIN_GROUP_SIZE: Final = 5

VALUATION_PATH: Final = 'meta/financials/valuation_daily.parquet'
FACTOR_PANEL_PATH: Final = 'factors/factor_panel.parquet'
TURNOVER_PATH: Final = 'factors/stock_turnover.parquet'
INCOME_PATH: Final = 'meta/financials/income.parquet'
BALANCE_PATH: Final = 'meta/financials/balance.parquet'

REQUIRED_FEATURE_COLUMNS: Final[tuple[str, ...]] = (
    'date', 'ts_code', 'industry_l1', 'total_mv')


@dataclass(frozen=True)
class StyleExposureResult:
    """风格暴露面板结果（宽表 + 逐风格状态 + 覆盖度）。

    Attributes:
        frame: ``date, ts_code, local_style_*`` 宽表；unavailable 风格整列 null。
        status: ``local_style_<name> -> 'ok' | 'unavailable'``。
        coverage: 逐风格样本统计（``n_obs / n_dates / n_codes / first_date /
            last_date / status / standardize``），用于判断窗口是否足够。
        neutralize: 中性化控制变量，固定 ``industry_l1`` + ``ln_mv``
            （``size`` 只做行业哑变量）。
        standardize: 标准化方式，固定 z-score。
        diagnostics: 多分量风格（``value`` / ``growth``，见
            :data:`STYLE_COMPONENTS`）的逐分量诊断：``components / used /
            missing_column / all_null_column / n_partial / n_no_component``。
            用于区分「合法退化（个别行缺分量 → 按有效分量取均值；该行无任何
            有效分量 → 暴露留空）」与「计算失败（分量列全缺或整列无非空值 →
            风格 unavailable）」，二者都不再静默填 0。
    """

    frame: pl.DataFrame
    status: dict[str, str]
    coverage: pl.DataFrame
    neutralize: tuple[str, ...] = NEUTRALIZE_CONTROLS
    standardize: str = STANDARDIZE_METHOD
    diagnostics: dict[str, dict[str, Any]] = field(default_factory=dict)

    def unavailable(self) -> tuple[str, ...]:
        return tuple(name for name, state in self.status.items()
                     if state == 'unavailable')

    def daily_exposures(self, day: Any) -> dict[str, dict[str, float]]:
        """取某日的 ``ts_code -> {风格列: 暴露}``，缺失风格跳过（不补 0）。"""
        target = as_date(day)
        window = self.frame.filter(pl.col('date') == target)
        out: dict[str, dict[str, float]] = {}
        for row in window.iter_rows(named=True):
            values = {name: float(row[name]) for name in STYLE_COLUMNS.values()
                      if row[name] is not None}
            out[str(row['ts_code'])] = values
        return out


def _has_values(frame: pl.DataFrame, columns: Sequence[str]) -> bool:
    for column in columns:
        if column in frame.columns and bool(frame[column].is_not_null().any()):
            return True
    return False


def _normalize(features: pl.DataFrame, date_col: str, code_col: str,
               industry_col: str) -> pl.DataFrame:
    rename = {date_col: 'date', code_col: 'ts_code', industry_col: 'industry_l1'}
    rename = {k: v for k, v in rename.items() if k != v}
    frame = features.rename(rename) if rename else features
    missing = [c for c in REQUIRED_FEATURE_COLUMNS
               if c not in frame.columns or not _has_values(frame, (c,))]
    if missing:
        raise ValueError(f'风格暴露输入缺少有效列: {missing}，可用列: {frame.columns}')
    return frame.sort(['ts_code', 'date'])


def _mean_cross_z(frame: pl.DataFrame, columns: Sequence[str],
                  by: str = 'date') -> pl.Expr | None:
    """多个同向原始指标先按日 z-score，再取有效项均值（不填 0）。

    两态判据（都不写 0 占位，只在 :func:`build_style_exposure` 的
    ``diagnostics`` 里逐项计数）：

    1. **合法退化**：分量列整体有非空值，但某行该分量为空 —— 该行按剩余有效
       分量取均值（分母只计非空分量个数）；某行所有分量都为空 —— 该行暴露留
       空（该期该股无该风格），不是 0。
    2. **计算失败 / 字段缺失**：参与该风格的分量列全部缺失或整列无非空值 ——
       本函数返回 ``None``，由调用方标 ``unavailable``（整列 null）并告警。
    """
    present = [c for c in columns if _has_values(frame, (c,))]
    if not present:
        return None
    parts = []
    for column in present:
        x = pl.col(column).cast(pl.Float64)
        mean = x.mean().over(by)
        std = x.std(ddof=1).over(by)
        parts.append(pl.when(std > MIN_STD).then((x - mean) / std).otherwise(None))
    # 求和侧的 fill_null(0.0) 只是加法单位元（缺分量不参与分子），分母用的是
    # 「非空分量个数」，因此缺失分量不会被当成 0 值拉低均值；分子分母同源，
    # 该分量全缺时该行结果为 null（合法留空），整列全缺时函数在上文返回 None。
    total = pl.sum_horizontal([part.fill_null(0.0) for part in parts])
    count = pl.sum_horizontal([part.is_not_null().cast(pl.Float64) for part in parts])
    return pl.when(count > 0).then(total / count).otherwise(None)


def _component_diagnostics(frame: pl.DataFrame, components: Sequence[str],
                           ) -> dict[str, Any]:
    """多分量风格的逐分量诊断（只统计，不改任何暴露数值）。"""
    used = [c for c in components if _has_values(frame, (c,))]
    entry: dict[str, Any] = {
        'components': list(components),
        'used': used,
        'missing_column': [c for c in components if c not in frame.columns],
        'all_null_column': [c for c in components
                            if c in frame.columns and c not in used],
        'n_partial': 0,
        'n_no_component': frame.height,
    }
    if used:
        counts = pl.sum_horizontal(
            [pl.col(c).is_not_null().cast(pl.Int32) for c in used])
        series = frame.select(counts.alias('__n_component')).get_column(
            '__n_component')
        entry['n_partial'] = int(((series > 0) & (series < len(used))).sum())
        entry['n_no_component'] = int((series == 0).sum())
    return entry



def _liquidity_expr(frame: pl.DataFrame, window: int) -> pl.Expr | None:
    min_samples = max(2, window // 2)
    if _has_values(frame, ('turn',)):
        return (pl.col('turn').cast(pl.Float64)
                .rolling_mean(window, min_samples=min_samples).over('ts_code'))
    if _has_values(frame, ('amount',)):
        return (pl.col('amount').cast(pl.Float64).log1p()
                .rolling_mean(window, min_samples=min_samples).over('ts_code'))
    return None


def _residual_vol_expr(ret: pl.Expr, window: int) -> pl.Expr:
    """单因子（等权市场）残差波动：剔除市场 beta 后的日收益标准差，年化。

    Polars 2.x 无 ``rolling_cov``，用滚动矩 ``E[xy]-E[x]E[y]`` 自算（ddof=0；
    beta 与残差方差同口径，缩放因子在比值中约掉）。
    """
    market = pl.col('__market')
    min_samples = max(2, window // 2)
    mean_ret = ret.rolling_mean(window, min_samples=min_samples).over('ts_code')
    mean_mkt = market.rolling_mean(window, min_samples=min_samples).over('ts_code')
    var_ret = ((ret * ret).rolling_mean(window, min_samples=min_samples)
               .over('ts_code') - mean_ret * mean_ret)
    var_mkt = ((market * market).rolling_mean(window, min_samples=min_samples)
               .over('ts_code') - mean_mkt * mean_mkt)
    cov = ((ret * market).rolling_mean(window, min_samples=min_samples)
           .over('ts_code') - mean_ret * mean_mkt)
    beta = pl.when(var_mkt > MIN_STD).then(cov / var_mkt).otherwise(None)
    residual_var = var_ret - beta * beta * var_mkt
    return pl.when(residual_var > 0).then(
        residual_var.sqrt() * math.sqrt(PERIODS_PER_YEAR)).otherwise(None)


def _raw_exprs(frame: pl.DataFrame, *, momentum_window: int, momentum_skip: int,
               vol_window: int, residual_window: int,
               liquidity_window: int) -> dict[str, pl.Expr | None]:
    """构造 10 个原始风格暴露表达式；输入缺失的风格返回 None。"""
    raws: dict[str, pl.Expr | None] = {}
    total_mv = pl.col('total_mv').cast(pl.Float64)
    raws['size'] = pl.when(total_mv > 0).then(total_mv.log()).otherwise(None)
    raws['value'] = _mean_cross_z(frame, ('ep', 'bp'))
    raws['liquidity'] = _liquidity_expr(frame, liquidity_window)
    raws['leverage'] = pl.col('debt_ratio').cast(pl.Float64) \
        if _has_values(frame, ('debt_ratio',)) else None
    raws['profitability'] = pl.col('roe_ttm').cast(pl.Float64) \
        if _has_values(frame, ('roe_ttm',)) else None
    if _has_values(frame, ('dy',)):
        raws['dividend'] = pl.col('dy').cast(pl.Float64)
    elif _has_values(frame, ('dv_ratio',)):
        raws['dividend'] = pl.col('dv_ratio').cast(pl.Float64)
    else:
        raws['dividend'] = None
    raws['growth'] = _mean_cross_z(frame, ('revenue_yoy', 'net_profit_yoy'))

    has_returns = _has_values(frame, ('ret', 'close'))
    if not has_returns:
        for name in RETURN_STYLES:
            raws[name] = None
        return raws
    ret = pl.col('ret').cast(pl.Float64)
    log_ret = pl.when(ret > -1.0).then((1.0 + ret).log()).otherwise(None)
    cumulative = log_ret.cum_sum().over('ts_code')
    raws['momentum'] = (
        (cumulative.shift(momentum_skip)
         - cumulative.shift(momentum_skip + momentum_window)).exp() - 1.0)
    raws['volatility'] = (
        ret.rolling_std(vol_window, min_samples=max(2, vol_window // 2))
        .over('ts_code') * math.sqrt(PERIODS_PER_YEAR))
    raws['residual_vol'] = _residual_vol_expr(ret, residual_window)
    return raws


def _coverage(out: pl.DataFrame, status: Mapping[str, str]) -> pl.DataFrame:
    rows: list[dict[str, Any]] = []
    for name, column in STYLE_COLUMNS.items():
        series = out[column]
        valid = out.filter(series.is_not_null())
        rows.append({
            'style': column,
            'n_obs': int(series.is_not_null().sum()),
            'n_dates': int(valid['date'].n_unique()),
            'n_codes': int(valid['ts_code'].n_unique()),
            'first_date': valid['date'].min(),
            'last_date': valid['date'].max(),
            'status': status[column],
            'standardize': STANDARDIZE_METHOD,
        })
    return pl.DataFrame(rows)


def _log_style_states(status: Mapping[str, str],
                      diagnostics: Mapping[str, Mapping[str, Any]]) -> None:
    """把各风格的可算状态与分量退化情形落成日志（只告警，不改任何暴露数值）。

    两类情形分开报：① 分量全缺 / 输入列缺失 → 风格 ``unavailable``（整列 null，
    这条是“计算失败”）；② 分量部分缺失或该行无任何有效分量 → 合法退化，只在
    计数里体现（按有效分量取均值 / 该行留空），不写 0。
    """
    for name in STYLES:
        column = STYLE_COLUMNS[name]
        entry = diagnostics.get(column)
        if status[column] == 'unavailable':
            if entry is None:
                logger.warning(f'风格 {column} 不可算（输入列缺失或整列无非空值），'
                               f'整列置 null 不填 0')
            else:
                logger.warning(f'风格 {column} 分量全缺（缺失列 '
                               f'{entry["missing_column"]}，整列为空 '
                               f'{entry["all_null_column"]}），整列置 null 不填 0')
            continue
        if entry is None or not entry['used']:
            continue
        if entry['n_no_component']:
            logger.warning(f'风格 {column} 有 {entry["n_no_component"]} 行无任何有效'
                           f'分量（暴露留空）、{entry["n_partial"]} 行仅用部分分量'
                           f'{entry["used"]}（分母只计有效分量，缺分量不按 0 参与）')
        elif entry['n_partial']:
            logger.debug(f'风格 {column} 有 {entry["n_partial"]} 行仅用部分分量'
                         f'{entry["used"]}，按有效分量取均值')


def build_style_exposure(
    features: pl.DataFrame,
    *,
    date_col: str = 'date',
    code_col: str = 'ts_code',
    industry_col: str = 'industry_l1',
    min_obs: int = DEFAULT_MIN_OBS,
    min_group_size: int = DEFAULT_MIN_GROUP_SIZE,
    momentum_window: int = DEFAULT_MOMENTUM_WINDOW,
    momentum_skip: int = DEFAULT_MOMENTUM_SKIP,
    vol_window: int = DEFAULT_VOL_WINDOW,
    residual_window: int = DEFAULT_RESIDUAL_WINDOW,
    liquidity_window: int = DEFAULT_LIQUIDITY_WINDOW,
) -> StyleExposureResult:
    """由本地特征长表生成十大风格暴露。

    Args:
        features: 长表，至少含有效的 ``date / ts_code / industry_l1 / total_mv``；
            其余列按风格取用，缺列的风格标 ``unavailable``。
        momentum_window / momentum_skip: 动量窗口（默认 252 日、跳过最近 21 日）。
        vol_window / residual_window: 波动与单因子残差窗口（默认各 60 日）。
        min_obs / min_group_size: 逐日样本下限与行业内样本下限（同 preprocess）。

    Returns:
        :class:`StyleExposureResult`。可用风格已完成「行业 + lnMV 中性化 →
        z-score」；``size`` 只做行业中性化（对 lnMV 中性化会恒为 0）。
    """
    frame = _normalize(features, date_col, code_col, industry_col)
    diagnostics = {
        STYLE_COLUMNS[name]: _component_diagnostics(frame, components)
        for name, components in STYLE_COMPONENTS.items()}
    if 'ret' not in frame.columns:
        price = pl.col('close').cast(pl.Float64)
        frame = frame.with_columns(
            (price / price.shift(1).over('ts_code') - 1.0).alias('ret'))
    frame = frame.with_columns(pl.col('ret').cast(pl.Float64).mean()
                               .over('date').alias('__market'))
    raws = _raw_exprs(frame, momentum_window=momentum_window,
                      momentum_skip=momentum_skip, vol_window=vol_window,
                      residual_window=residual_window,
                      liquidity_window=liquidity_window)

    status: dict[str, str] = {}
    raw_columns: dict[str, str] = {}
    work = frame
    for name in STYLES:
        column = STYLE_COLUMNS[name]
        expr = raws.get(name)
        if expr is None:
            status[column] = 'unavailable'
            continue
        status[column] = 'ok'
        raw_columns[name] = f'__raw_{name}'
        work = work.with_columns(expr.alias(raw_columns[name]))

    _log_style_states(status, diagnostics)

    work = work.with_columns(
        pl.when(pl.col('total_mv').cast(pl.Float64) > 0)
        .then(pl.col('total_mv').cast(pl.Float64).log())
        .otherwise(None).alias('ln_mv'))
    others = [raw_columns[name] for name in STYLES
              if name != 'size' and name in raw_columns]
    neu_names: list[str] = []
    if others:
        work, _ = neutralize_industry_mv(
            work, others, by='date', industry_col='industry_l1',
            mv_col='ln_mv', min_obs=min_obs, min_group_size=min_group_size,
            suffix='_neu', collect_diagnostics=False)
        neu_names.extend(f'{column}_neu' for column in others)
    if 'size' in raw_columns:
        work = work.with_columns(pl.lit(1.0).alias('__unit_mv'))
        work, _ = neutralize_industry_mv(
            work, [raw_columns['size']], by='date',
            industry_col='industry_l1', mv_col='__unit_mv',
            min_obs=min_obs, min_group_size=min_group_size,
            suffix='_neu', collect_diagnostics=False)
        neu_names.append(f'{raw_columns["size"]}_neu')
    if neu_names:
        work, _ = standardize(work, neu_names, by='date',
                              method=STANDARDIZE_METHOD, min_obs=min_obs,
                              suffix='_z', collect_diagnostics=False)

    select: list[pl.Expr] = [pl.col('date'), pl.col('ts_code')]
    for name in STYLES:
        column = STYLE_COLUMNS[name]
        if name in raw_columns:
            select.append(pl.col(f'{raw_columns[name]}_neu_z').alias(column))
        else:
            select.append(pl.lit(None, dtype=pl.Float64).alias(column))
    out = work.select(select)
    return StyleExposureResult(frame=out, status=status,
                              coverage=_coverage(out, status),
                              diagnostics=diagnostics)


# ---------------------------------------------------------------------------
# 本地数据装载：只读正式列存，按日期区间裁剪
# ---------------------------------------------------------------------------

def _ensure_columns(frame: pl.DataFrame, columns: Sequence[str]) -> pl.DataFrame:
    missing = [c for c in columns if c not in frame.columns]
    if not missing:
        return frame
    return frame.with_columns([pl.lit(None).alias(c) for c in missing])


def _scan_daily(path: Path, date_column: str, start: date, end: date,
                columns: Sequence[str], codes: Sequence[str] | None,
                ) -> pl.DataFrame:
    def _scan() -> pl.DataFrame:
        lazy = (pl.scan_parquet(str(path))
                .select(list(columns))
                .with_columns(pl.col(date_column).cast(pl.Date))
                .filter(pl.col(date_column).is_between(start, end))
                .rename({date_column: 'date'}))
        if codes is not None:
            lazy = lazy.filter(pl.col('ts_code').is_in(list(codes)))
        return lazy.collect()

    # path 为调用方传入的单一 parquet 文件（估值/因子/换手等主表）。若恰好
    # 撞上重写该文件的任务（如日更）导致的瞬时读取异常，重试后仍失败则降级
    # 为空 DataFrame（列名与正常路径一致，date_column 已重命名为 'date'），
    # 不让异常裸抛出来中断调用方的 join/filter 链路。
    # ts_code 为字符串标识，date_column 为日期，其余列（市值/因子/换手等）
    # 在调用方多有数值运算或比较（如 total_mv > 0），统一降级为 Float64，
    # 避免空表上的数值比较因类型不匹配而报错。
    empty_schema: dict[str, Any] = {c: (pl.Utf8 if c == 'ts_code' else pl.Float64)
                                    for c in columns}
    empty_schema[date_column] = pl.Date
    fallback = pl.DataFrame(schema=empty_schema).rename({date_column: 'date'})
    return read_parquet_with_retry(
        _scan, fallback=fallback, description=f'日频主表（{path}）')


def _financial_asof(base: pl.DataFrame, path: Path, columns: Sequence[str],
                    ) -> pl.DataFrame:
    """财务表按 ``ann_date``（缺失用 ``end_date``）asof 对齐到日频。

    公告延迟不可证（G-072）：``ann_date`` 为空时退化为 ``end_date``，
    等于把公告日当作期末，属乐观口径，使用处须标注。
    """
    if not path.is_file():
        return base.select(['ts_code', 'date']).with_columns(
            [pl.lit(None).alias(c) for c in columns])
    frame = pl.read_parquet(path, columns=['ts_code', 'ann_date', 'end_date',
                                           *columns])
    frame = frame.with_columns(
        pl.coalesce([pl.col('ann_date').cast(pl.Date),
                     pl.col('end_date').cast(pl.Date)]).alias('pit_date'))
    frame = (frame.filter(pl.col('pit_date').is_not_null())
             .sort(['ts_code', 'pit_date', 'end_date'])
             .group_by(['ts_code', 'pit_date'])
             .last()
             .select(['ts_code', 'pit_date', *columns])
             .sort(['ts_code', 'pit_date']))
    joined = base.select(['ts_code', 'date']).sort(['ts_code', 'date']).join_asof(
        frame, left_on='date', right_on='pit_date', by='ts_code',
        strategy='backward')
    return joined.select(['ts_code', 'date', *columns])


def _load_quotes(base_dir: Path, start: date, end: date,
                 codes: Sequence[str] | None) -> pl.DataFrame:
    def _scan() -> pl.DataFrame:
        # 文件数下限取 1（而非 stock 的 3,500）：本函数有既有降级契约——读竞态
        # 回退空帧、标的不足时相关风格整列 unavailable；下限只为拦住「目录整体
        # 读不到 / 布局深度写错被伪装成空态」，不把窗口内正常无数据判成硬失败。
        quotes = (scan_quotes(base_dir, 'stock',
                              columns=['date', 'ts_code', 'close', 'hfq_factor'],
                              min_files=1, context='style_exposure 行情快照')
                  .with_columns(pl.col('date').cast(pl.Date))
                  .filter(pl.col('date').is_between(start, end)))
        if codes is not None:
            quotes = quotes.filter(pl.col('ts_code').is_in(list(codes)))
        return quotes.collect().sort(['ts_code', 'date'])

    # 行情按标的/市场切分为大量小文件，若与并发运行的每日数据更新任务撞上
    # 写入竞态，scan_parquet().collect() 可能触发瞬时读取异常。此处与
    # build.py::_load_snapshot_columns 的保护模式对齐：重试后仍失败则降级为
    # 空 DataFrame，而不是让异常裸抛出来。
    frame = read_parquet_with_retry(
        _scan,
        fallback=pl.DataFrame(
            schema={'ts_code': pl.Utf8, 'date': pl.Date, 'ret': pl.Float64}),
        description='行情快照（quotes/stock）')
    if frame.is_empty():
        return frame.select(['ts_code', 'date', 'ret'])
    price = (pl.col('close').cast(pl.Float64)
             * pl.col('hfq_factor').cast(pl.Float64))
    return (frame.with_columns(price.alias('__price'))
            .with_columns((pl.col('__price')
                           / pl.col('__price').shift(1).over('ts_code') - 1.0)
                          .alias('ret'))
            .select(['ts_code', 'date', 'ret']))


def load_local_style_features(
    start: Any,
    end: Any,
    *,
    codes: Sequence[str] | None = None,
    root: Path | str | None = None,
) -> pl.DataFrame:
    """从本地正式列存装配风格暴露所需的特征长表（只读，按区间裁剪）。

    Returns:
        列：``date, ts_code, total_mv, industry_l1, ep, bp, dy, roe_ttm,
        debt_ratio, revenue_yoy, net_profit_yoy, ret, turn``。缺源文件时对应列
        整列 null（下游标 ``unavailable``），不填占位值。
    """
    base_dir = Path(root) if root is not None else store_root()
    start_day, end_day = as_date(start), as_date(end)
    if start_day is None or end_day is None:
        raise ValueError(f'日期区间不可解析: {start!r} ~ {end!r}')

    valuation_path = base_dir / VALUATION_PATH
    if not valuation_path.is_file():
        raise FileNotFoundError(f'估值主表不存在：{valuation_path}')
    valuation = _scan_daily(
        valuation_path, 'trade_date', start_day, end_day,
        ('ts_code', 'trade_date', 'total_mv', 'dv_ratio'), codes)
    valuation = valuation.filter(pl.col('total_mv') > 0)

    factor_path = base_dir / FACTOR_PANEL_PATH
    if factor_path.is_file():
        factors = _scan_daily(
            factor_path, 'signal_date', start_day, end_day,
            ('ts_code', 'signal_date', 'ep', 'bp', 'dy', 'roe_ttm',
             'industry_l1'), codes)
    else:
        factors = valuation.select('ts_code', 'date').with_columns(
            [pl.lit(None).alias(c)
             for c in ('ep', 'bp', 'dy', 'roe_ttm', 'industry_l1')])

    turnover_path = base_dir / TURNOVER_PATH
    if turnover_path.is_file():
        turnover = _scan_daily(
            turnover_path, 'trade_date', start_day, end_day,
            ('ts_code', 'trade_date', 'turn'), codes)
    else:
        turnover = valuation.select('ts_code', 'date').with_columns(
            pl.lit(None).alias('turn'))

    quotes = _load_quotes(base_dir, start_day, end_day, codes)

    merged = (valuation
              .join(factors, on=['ts_code', 'date'], how='left')
              .join(turnover, on=['ts_code', 'date'], how='left')
              .join(quotes, on=['ts_code', 'date'], how='left'))
    income = _financial_asof(merged, base_dir / INCOME_PATH,
                             ('revenue_yoy', 'net_profit_yoy'))
    balance = _financial_asof(merged, base_dir / BALANCE_PATH, ('debt_ratio',))
    merged = (merged.join(income, on=['ts_code', 'date'], how='left')
              .join(balance, on=['ts_code', 'date'], how='left'))
    merged = _ensure_columns(merged, [
        'industry_l1', 'ep', 'bp', 'dy', 'roe_ttm', 'debt_ratio',
        'revenue_yoy', 'net_profit_yoy', 'ret', 'turn', 'dv_ratio'])
    merged = merged.with_columns(
        pl.coalesce([pl.col('dy'), pl.col('dv_ratio')]).alias('dy'))
    return merged.select([
        'date', 'ts_code', 'total_mv', 'industry_l1', 'ep', 'bp', 'dy',
        'roe_ttm', 'debt_ratio', 'revenue_yoy', 'net_profit_yoy', 'ret',
        'turn']).sort(['ts_code', 'date'])


def panel_exposures_by_style(
        result: StyleExposureResult) -> dict[str, pl.DataFrame]:
    """按风格拆成长表 ``date, ts_code, exposure``（归因侧按风格取用）。"""
    return {
        column: result.frame.select(
            'date', 'ts_code', pl.col(column).alias('exposure'))
        for column in STYLE_COLUMNS.values()
    }
