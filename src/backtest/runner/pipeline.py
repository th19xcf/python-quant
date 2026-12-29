"""规格驱动的回测执行：成分构造 → 两腿信号 → 既有引擎 → 指标汇总。

引擎、成本口径与撮合全部复用 ``src/backtest`` 既有实现；本模块只做
「规格 → 引擎入参」的接线，不复制撮合、成本或下单腿算法。
"""
from __future__ import annotations

import time
from collections import Counter
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Set, Tuple

import numpy as np
import polars as pl
from loguru import logger

from src.backtest.costs.cost_model import CostModel
from src.backtest.engine.input_contract import BAR_CONTRACT
from src.backtest.engine.limit_table_rules import limit_table_enabled
from src.backtest.engine.portfolio_backtest_engine import PortfolioBacktestEngine
from src.backtest.strategies.base_strategy import BaseStrategy
from src.data.local_store.paths import store_root
from src.data.services.panel_inputs import load_local_dividends, load_st_status
from src.portfolio.optimizers import project_weights, summarize_solver_states
from src.risk import (
    DEFAULT_RISK_LIMITS,
    NoSuspendedTrade,
    PortfolioRiskLimits,
    PriceLimitTradable,
    Rule,
    load_portfolio_risk_limits,
)
from src.risk.tradability import latest_mean_amount
from src.utils.dates import as_date

from . import compute, constraints, extensions, portfolio, threshold
from .errors import SpecError
from .industry_mode import IndustryCoverageError, IndustryMappingMode
from .registry import CONDITIONS

#: 消费协方差估计器的权重方法（与 extensions 同一份定义，不另立清单）。
COVARIANCE_WEIGHTING: Tuple[str, ...] = extensions.COV_ESTIMATOR_METHODS


class SpecCostModel(CostModel):
    """规格成本适配器：只覆盖费率选择，成本计算仍走引擎 ``CostModel``。

    与引擎默认的两处显式差异（由规格决定，不改引擎默认值）：
    - 滑点固定为规格 bps（引擎默认按市值 15/20/30bp 分档）；
    - 印花税按 ``stamp_tax_basis`` 解析：``historical``（默认）按成交日取
      时间表（2023-08-28 起卖出 0.05%，之前 0.1%）；``fixed_0.0%`` 为零成本
      实验。旧值 ``fixed_0.1%`` 已废弃，传入时按 ``historical`` 处理。
    过户费不覆盖，沿用引擎默认。
    """

    def __init__(self, cost: Dict[str, Any]):
        params = {
            'commission_rate': cost['commission_rate'],
            'min_commission': cost['min_commission'],
            'slippage': cost['slippage_bps'] / 10000.0,
            'impact_coef': cost['impact_coef'],
        }
        basis = 'historical' if cost['stamp_tax_basis'] == 'fixed_0.1%' \
            else cost['stamp_tax_basis']
        if basis == 'fixed_0.0%':
            # 零成本实验：卖出印花税固定 0（spec 校验已强制 experimental=true）
            params['stamp_tax_rate'] = 0.0
        super().__init__(params)
        self.stamp_tax_basis = basis

    def slippage_rate(self, ts_code: str = '', adv20: float | None = None,
                      total_mv_yi: float | None = None,
                      category: str | None = None) -> float:
        return self.params['slippage']

    def _stamp_tax_rate(self, trade_date: Any, side: str, ts_code: str = '') -> float:
        if self.stamp_tax_basis == 'historical':
            return super()._stamp_tax_rate(trade_date, side, ts_code)
        if side != 'sell' or self._is_fund(ts_code):
            return 0.0
        return self.params['stamp_tax_rate']


class MonthlyTargetWeightStrategy(BaseStrategy):
    """「信号日 → (动作, 仓位口径)」调度表策略，无逐 bar 状态。

    调度值支持两种形态：``(action, target_weight)`` 二元组，或直接给出信号
    字典（``{'action': 'buy', 'fraction': 0.1}``），后者用于「按剩余现金比例
    买入」这类无法用目标权重表达的定投补仓。
    """

    def __init__(self, signals: Dict[date, Any], date_col: str = 'date'):
        super().__init__('spec_monthly_target')
        self.signals = signals
        self.date_col = date_col

    def __deepcopy__(self, memo: Dict[str, Any]) -> MonthlyTargetWeightStrategy:
        return self

    def generate_signal(self, row: Any, index: int) -> Any:
        return None

    def generate_signals_vectorized(self, df: pl.DataFrame) -> pl.Series:
        if self.date_col not in df.columns:
            return pl.Series('signal', [None] * df.height, dtype=pl.Object)
        out: List[Any] = []
        for value in df[self.date_col].to_list():
            item = self.signals.get(value)
            if item is None:
                out.append(None)
            elif isinstance(item, dict):
                out.append(item)
            else:
                out.append({'action': item[0], 'target_weight': item[1]})
        return pl.Series('signal', out, dtype=pl.Object)


# ---------------------------------------------------------------------------
# 成分构造
# ---------------------------------------------------------------------------

def build_path(ctx: compute.Context, spec: Dict[str, Any],  # noqa: C901 - 待拆分，见审查报告 7.4
               tradability: Any = None
               ) -> Tuple[Dict[date, List[str]], Dict[str, int]]:
    """按规格顺序执行剔除链 → 因子分位 → 可交易性过滤，返回成分与跳过计数。

    可交易性过滤位于「评分（因子分位）之后、建仓名单（path）确定之前」，
    关闭时 ``tradability`` 为 None，行为与未接入时逐值一致。
    """
    resolved = spec['_resolved']
    exclusions = resolved['exclusions']
    factor = resolved['factor']
    skip: Counter[str] = Counter()
    path: Dict[date, List[str]] = {}

    for day in ctx.days:
        base: Set[str] = set(ctx.quoted[day])
        if ctx.allowed is not None:
            base &= ctx.allowed
        if not base:
            skip['no_quote'] += 1
            continue

        keep = set(base)
        skipped_day = False
        for item in exclusions:
            fn = CONDITIONS.get(item['name']).func
            dropped = fn(ctx, item['params'], day, base)
            if dropped is None:
                skip[f"{item['name']}:cross_section_short"] += 1
                skipped_day = True
                break
            keep -= dropped
        if skipped_day:
            continue

        if factor is not None:
            panel = ctx.factor(factor['name'], factor['params'])
            values = panel.get(day) or {}
            q = factor['quantile']
            buckets = compute.bucket_slices(values, q['buckets'], q['min_names'],
                                            q['direction'])
            if not buckets:
                skip['factor:cross_section_short'] += 1
                continue
            picked = set(buckets[q['bucket'] - 1])
            if q['action'] == 'hold_bucket':
                keep = picked & keep
            else:
                keep -= picked

        if tradability is not None and keep:
            amounts = None
            if tradability.config.min_amount is not None:
                arrays = ctx.amount_arrays()
                window = tradability.config.amount_window
                amounts = {}
                for code in keep:
                    pair = arrays.get(code)
                    if pair is None:
                        continue
                    value = latest_mean_amount(pair[0], pair[1], day, window)
                    if value is not None:
                        amounts[code] = value
            result = tradability.filter_day(day, keep, amount=amounts)
            for item, count in result.summary().items():
                skip[f'tradability:{item}'] += count
            keep -= set(result.codes)

        if not keep:
            skip['empty_members'] += 1
            continue
        path[day] = sorted(keep)

    sizes = sorted(len(v) for v in path.values())
    if sizes:
        logger.info('成分路径：{} 个调仓日，成分数中位 {}，最少 {} / 最多 {}',
                    len(path), sizes[len(sizes) // 2], sizes[0], sizes[-1])
    if skip:
        logger.info('跳过统计：{}', dict(skip))
    return path, dict(skip)


def build_schedules(path: Dict[date, List[str]], prev_day: Dict[date, date],
                    cash_buffer: float,
                    weighting: str = 'equal',
                    weights_by_day: Dict[date, Dict[str, float]] | None = None
                    ) -> Dict[str, Dict[date, Tuple[str, float]]]:
    """把成分路径转成两腿信号表：前一日收盘卖、调仓日收盘买（引擎次日开盘撮合）。

    语义已定案（2026-11-30，不在运行期再分支）：

    - **调仓日买腿**：当日全部成分按 ``weight=(1-cash_buffer)*w`` 下
      ``target_weight`` 买单，把不足目标权重的部分补到目标；
    - **前一日卖腿**：同一批成分按同一 ``weight`` 下 ``target_weight`` 卖单，
      只把**超出**新目标权重的部分减到目标（缩量，不是全清）；新进成分当日
      无持仓，这笔卖单是空操作；
    - **被剔除成分**才在卖腿日给 ``target_weight=0`` 全清。

    卖腿比买腿早一个交易日，目的是让卖出现金在买入腿执行前入账；保留成分
    因此可能短暂低于目标权重，由次日买腿补回。需要「调仓日一次性换仓」
    的调用方应自行改信号，不在本函数加开关。

    ``weights_by_day`` 给出每个调仓日归一化到 1 的目标权重（score /
    inverse_vol / risk_parity / erc / mean_variance / 约束调整后）；缺省时按
    ``equal`` 逐值计算，与解冻前完全一致。非 equal 方法缺显式权重直接报错，
    不回退等权。
    """
    schedules: Dict[str, Dict[date, Tuple[str, float]]] = {}
    if weighting != 'equal' and weights_by_day is None:
        raise SpecError(
            f'weighting={weighting} 需要显式的每日目标权重（weights_by_day），'
            '不得静默回退等权')
    prev: Set[str] = set()
    for day in sorted(path):
        codes = path[day]
        if not codes:
            continue
        if weights_by_day is None:
            day_weights = {code: (1.0 - cash_buffer) / len(codes) for code in codes}
        else:
            source = weights_by_day.get(day)
            if source is None:
                raise SpecError(f'weights_by_day 缺少调仓日 {day} 的目标权重')
            missing = [code for code in codes if code not in source]
            if missing:
                raise SpecError(
                    f'weights_by_day[{day}] 缺少成分权重：{missing[:5]}')
            day_weights = {code: float(source[code]) * (1.0 - cash_buffer)
                           for code in codes}
        sell_day = prev_day.get(day)
        current = set(codes)
        for code in codes:
            sig = schedules.setdefault(code, {})
            # 卖腿日若本身也是调仓日（threshold 连续触发），只留买腿避免
            # 同一天同一标的被卖/买信号互相覆盖。
            if sell_day is not None and sell_day not in path:
                sig[sell_day] = ('sell', day_weights[code])
            sig[day] = ('buy', day_weights[code])
        for code in prev - current:
            if sell_day is not None:
                schedules.setdefault(code, {})[sell_day] = ('sell', 0.0)
        prev = current
    return schedules


# ---------------------------------------------------------------------------
# 引擎调用
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# 目标权重与组合约束
# ---------------------------------------------------------------------------

STYLE_LABELS_FILE = store_root() / 'meta' / 'style_labels.parquet'
STYLE_EXPOSURE_FILE = store_root() / 'meta' / 'style_exposure.parquet'
BENCHMARK_DAILY_FILE = store_root() / 'meta' / 'benchmark_daily.parquet'


def _simple_return_maps(data: Dict[str, pl.DataFrame],
                        codes: Set[str] | None = None) -> Dict[str, Dict[date, float]]:
    """逐标的日收益映射（``close_t/close_{t-1}-1``），供风险平价与约束使用。

    ``codes`` 非空时只计算这些标的：权重与约束只消费成分内的收益，避免
    全市场回测把整池收益摊成字典。
    """
    out: Dict[str, Dict[date, float]] = {}
    for code, df in data.items():
        if codes is not None and code not in codes:
            continue
        days = df['date'].to_list()
        close = df['close'].to_numpy().astype('float64')
        series: Dict[date, float] = {}
        for i in range(1, close.size):
            prev, cur = close[i - 1], close[i]
            if prev > 0 and cur > 0:
                series[days[i]] = float(cur / prev - 1.0)
        out[code] = series
    return out


#: 协方差口径组合波动上限的收益窗口（交易日）：只用最近一年收益估协方差。
COVARIANCE_RETURN_WINDOW = 252


def _covariance_returns(data: Dict[str, pl.DataFrame]
                        ) -> Tuple[np.ndarray, Tuple[str, ...]]:
    """用回测已加载的行情构造 ``(T, N)`` 收益矩阵，列序同返回的代码元组。

    停牌 / 未上市造成的缺失按「前收盘延续」补齐（该日收益记 0），再取最近
    ``COVARIANCE_RETURN_WINDOW + 1`` 个交易日算日收益。不新增数据源；矩阵为空
    或不足两行时抛 ``SpecError``，不静默跳过。
    """
    codes = tuple(sorted(
        code for code, df in data.items()
        if df is not None and df.height > 1 and 'close' in df.columns))
    if not codes:
        raise SpecError(
            '组合波动上限已启用（max_covariance_volatility 非 null），但资产收益'
            '矩阵为空：回测输入没有可用于估协方差的标的（需至少 2 个交易日的 '
            'close 行情）')
    panel = pl.concat([
        data[code].select([pl.col('date'), pl.col('close').cast(pl.Float64)])
        .with_columns(pl.lit(code).alias('ts_code'))
        for code in codes], how='vertical')
    wide = (panel.pivot(values='close', index='date', on='ts_code',
                       aggregate_function='last')
            .sort('date')
            .select([pl.col('date'),
                     pl.all().exclude('date').forward_fill().backward_fill()])
            .tail(COVARIANCE_RETURN_WINDOW + 1))
    closes = wide.select(pl.all().exclude('date'))
    empty = [code for code in closes.columns
             if closes[code].null_count() == closes.height]
    if empty:
        raise SpecError(
            f'组合波动上限已启用，但资产收益矩阵缺失 {len(empty)} 个标的的行情'
            f'（例如 {empty[:5]}）：回测已加载数据中这些标的的 close 全为空')
    returns = closes.select([
        (pl.col(code) / pl.col(code).shift(1) - 1.0).alias(code)
        for code in closes.columns]).slice(1)
    matrix = returns.to_numpy().astype('float64')
    if matrix.shape[0] < 2 or not np.all(np.isfinite(matrix)):
        raise SpecError(
            f'组合波动上限已启用，但资产收益矩阵不可用：有效行数 {matrix.shape[0]}'
            f'（至少 2 行），标的数 {matrix.shape[1]}，需检查回测区间的行情覆盖')
    return matrix, codes


def _risk_rule_inputs(limits: PortfolioRiskLimits,
                      data: Dict[str, pl.DataFrame]) -> Dict[str, Any]:
    """两项新增限额（风格暴露 / 协方差波动）的注入输入。

    关闭态直接返回空字典（既不读面板也不建收益矩阵，结果逐值不变）；打开后
    风格暴露面板沿用 ``STYLE_EXPOSURE_FILE`` 既有目录约定，收益矩阵取回测已
    加载的行情，不新增数据源。依赖缺失由 ``build_rules`` 抛 ``SpecError``。
    """
    inputs: Dict[str, Any] = {}
    if not limits.enabled:
        return inputs
    if limits.max_style_exposure is not None:
        inputs['style_exposure_path'] = STYLE_EXPOSURE_FILE
    if limits.max_covariance_volatility is not None:
        returns, codes = _covariance_returns(data)
        inputs['asset_returns'] = returns
        inputs['asset_codes'] = codes
    return inputs


def _load_optional_frame(path: Any, columns: List[str]) -> pl.DataFrame | None:
    if not path.is_file():
        return None
    from src.data.local_store import read_parquet_frame

    try:
        return read_parquet_frame(path, columns=columns)
    except (OSError, ValueError, KeyError, pl.exceptions.PolarsError) as exc:
        logger.warning('可选标签/基准文件不可读，按 requires_data 处理：{}（{}）',
                       path, type(exc).__name__)
        return None


def _load_style_labels() -> Dict[str, str] | None:
    """可选风格标签（``ts_code, style``）；文件缺失即视为无标签来源。"""
    frame = _load_optional_frame(STYLE_LABELS_FILE, ['ts_code', 'style'])
    if frame is None:
        return None
    return dict(zip(frame['ts_code'].to_list(), frame['style'].to_list(),
                    strict=False))


def _load_benchmark_returns() -> Dict[date, float] | None:
    """可选基准日收益（``date/trade_date, close``）。

    返回值语义（TODO-0093）：文件不存在 → ``None``（未配置基准，由
    ``_require_benchmark_returns`` 按开关决定是否失败）；文件存在但读取失败、
    或含价格缺失/非正的交易日 → 抛 ``SpecError``。TE 限额按这份样本计算，
    静默丢弃日期等于静默改变样本，超额收益与跟踪误差都会在无记录的情况下失真。
    """
    from src.data.local_store import read_parquet_frame

    if not BENCHMARK_DAILY_FILE.is_file():
        return None
    try:
        columns = read_parquet_frame(BENCHMARK_DAILY_FILE).columns
        date_col = 'trade_date' if 'trade_date' in columns else 'date'
        frame = read_parquet_frame(BENCHMARK_DAILY_FILE,
                                   columns=[date_col, 'close']).sort(date_col)
    except (OSError, ValueError, KeyError, pl.exceptions.PolarsError) as exc:
        raise SpecError(
            f'基准日行情不可读：{BENCHMARK_DAILY_FILE}'
            f'（{type(exc).__name__}: {exc}）；不得按「无基准」静默继续，'
            '请修复该文件后重跑，或将 constraints.te_limit 设为 null') from exc
    days = [as_date(d) for d in frame[date_col].to_list()]
    close = frame['close'].to_numpy().astype('float64')
    out: Dict[date, float] = {}
    dropped: list = []
    for i in range(1, close.size):
        day = days[i]
        if day is None or not np.isfinite(close[i - 1]) or not np.isfinite(close[i]) \
                or close[i - 1] <= 0 or close[i] <= 0:
            dropped.append(f'{day.isoformat() if day else "None"}'
                           f'(prev={close[i - 1]!r}, cur={close[i]!r})')
            continue
        out[day] = float(close[i] / close[i - 1] - 1.0)
    if dropped:
        raise SpecError(
            f'基准日行情存在 {len(dropped)} 个不可用交易日（日期缺失或收盘价非正），'
            f'这些日期会被静默裁掉、改变 TE 样本：'
            f'{", ".join(dropped[:3])}{" 等" if len(dropped) > 3 else ""}；'
            f'请修复 {BENCHMARK_DAILY_FILE} 后重跑')
    return out


def _require_style_labels() -> Dict[str, str]:
    """开关打开时的风格标签：文件缺失或为空即显式失败，不得静默退回。"""
    hint = (f'constraints.style_neutral 已开启，但风格标签不可用：{STYLE_LABELS_FILE}；'
            '该约束需要该文件（列 ts_code, style）')
    if not STYLE_LABELS_FILE.is_file():
        raise SpecError(f'{hint}。补齐该文件后重跑，或将 constraints.style_neutral 设为 false')
    labels = _load_style_labels()
    if not labels:
        raise SpecError(f'{hint}（文件为空或不可读）。补齐后重跑，'
                        '或将 constraints.style_neutral 设为 false')
    return labels


def _require_benchmark_returns() -> Dict[date, float]:
    """开关打开时的基准日收益：文件缺失或为空即显式失败，不得静默退回。"""
    hint = (f'constraints.te_limit 已开启，但基准日行情不可用：{BENCHMARK_DAILY_FILE}；'
            '该约束需要该文件（列 date/trade_date 与 close）')
    if not BENCHMARK_DAILY_FILE.is_file():
        raise SpecError(f'{hint}。补齐该文件后重跑，或将 constraints.te_limit 设为 null')
    benchmark = _load_benchmark_returns()
    if not benchmark:
        raise SpecError(f'{hint}（文件为空或不可读）。补齐后重跑，'
                        '或将 constraints.te_limit 设为 null')
    return benchmark


def _load_style_exposures() -> Dict[date, Dict[str, Dict[str, float]]] | None:
    """可选风格暴露面板（``date/trade_date, ts_code, local_style_*``）。"""
    from src.data.local_store import read_parquet_frame
    from src.risk.style_exposure import STYLE_PREFIX

    if not STYLE_EXPOSURE_FILE.is_file():
        return None
    try:
        columns = read_parquet_frame(STYLE_EXPOSURE_FILE).columns
        date_col = 'trade_date' if 'trade_date' in columns else 'date'
        styles = [c for c in columns if c.startswith(STYLE_PREFIX)]
        if 'ts_code' not in columns or date_col not in columns or not styles:
            return None
        frame = read_parquet_frame(
            STYLE_EXPOSURE_FILE, columns=[date_col, 'ts_code', *styles])
    except (OSError, ValueError, KeyError, pl.exceptions.PolarsError):
        return None
    out: Dict[date, Dict[str, Dict[str, float]]] = {}
    for row in frame.iter_rows(named=True):
        day = as_date(row[date_col])
        if day is None:
            continue
        values = {style: float(row[style]) for style in styles
                  if row[style] is not None}
        if values:
            out.setdefault(day, {})[str(row['ts_code'])] = values
    return out


def _require_style_exposures() -> Dict[date, Dict[str, Dict[str, float]]]:
    """回归中性化打开时的暴露面板：文件缺失或为空即显式失败，不静默退回。"""
    hint = (f'constraints.style_neutral_method=regression 需要风格暴露面板：'
            f'{STYLE_EXPOSURE_FILE}（列 date/trade_date, ts_code, local_style_*）；'
            '可用 src.risk.style_exposure.load_local_style_features + '
            'build_style_exposure 生成后落盘')
    if not STYLE_EXPOSURE_FILE.is_file():
        raise SpecError(f'{hint}。补齐后重跑，或将 style_neutral_method 改回 '
                        'equal_group 或关闭 style_neutral')
    exposures = _load_style_exposures()
    if not exposures:
        raise SpecError(f'{hint}（文件为空或不可读）。补齐后重跑，或将 '
                        'style_neutral_method 改回 equal_group')
    return exposures


def _require_industry_labels(industry_lookup: Any,
                             weights_by_day: Dict[date, Dict[str, float]]
                             ) -> None:
    """``industry_neutral`` 打开时的行业标签来源：缺失/为空/当日全空即显式失败。

    ``constraints.neutralize`` 对缺标签只记 ``requires_data`` 并保留原权重，
    回测会照常跑完；这里把接线缺口顶到回测开始前，避免开关静默不生效。
    """
    hint = (f'constraints.industry_neutral / max_industry_weight 已开启，但行业标签'
            f'不可用：{compute.INDUSTRY_PIT}；该约束需要该表（列 ts_code、'
            'industry_l1_name、in_date、out_date）')
    if not compute.INDUSTRY_PIT.is_file():
        raise SpecError(f'{hint}。补齐该表后重跑，或将 constraints.industry_neutral / '
                        'max_industry_weight 关闭')
    for day in sorted(weights_by_day):
        codes = list(weights_by_day[day])
        if not codes:
            continue
        labels = (industry_lookup.at(day, codes)
                  if industry_lookup is not None else {})
        if not labels:
            raise SpecError(
                f'{hint}（{day.isoformat()} 当日无任何生效行业标签，表为空或该日'
                '无覆盖）。补齐该日覆盖后重跑，或将 constraints.industry_neutral '
                '设为 false')


def _constraint_inputs(
        constraint_conf: Dict[str, Any],
        industry_lookup: Any = None,
        weights_by_day: Dict[date, Dict[str, float]] | None = None,
) -> Tuple[Dict[str, str] | None, Dict[date, float] | None,
           Dict[date, Dict[str, Dict[str, float]]] | None]:
    """按开关取约束依赖：关闭即返回 None 且不碰文件，开启则要求依赖可用。"""
    optimizer = constraint_conf.get('optimizer')
    if optimizer is not None \
            and constraint_conf.get('max_industry_weight') is None:
        raise SpecError(
            'constraints.optimizer 打开时必须同时给出 constraints.max_industry_weight'
            '（行业上限），不静默跳过行业约束')
    if constraint_conf.get('industry_neutral') \
            or constraint_conf.get('max_industry_weight') is not None \
            or optimizer is not None:
        _require_industry_labels(industry_lookup, weights_by_day or {})
    style_on = bool(constraint_conf.get('style_neutral'))
    method = str(constraint_conf.get('style_neutral_method', 'equal_group'))
    style_labels = _require_style_labels() if style_on and method == 'equal_group' \
        else None
    style_exposures = _require_style_exposures() \
        if style_on and method == 'regression' else None
    benchmark = _require_benchmark_returns() \
        if constraint_conf.get('te_limit') is not None else None
    return style_labels, benchmark, style_exposures


def _weight_maps(ctx: compute.Context, spec: Dict[str, Any],
                 path: Dict[date, List[str]],
                 returns: Dict[str, Dict[date, float]] | None,
                 solver_records: List[dict] | None = None,
                 ) -> Tuple[Dict[date, Dict[str, float]], int]:
    """按权重方法生成每个调仓日的目标权重（归一化到 1），返回 fallback 天数。

    ``score`` / ``inverse_vol`` / ``risk_parity`` 在数据缺失时退化为等权并计入
    ``fallback_days``（既有口径）；``erc`` / ``mean_variance`` 不退化为等权，
    任一调仓日窗口不足或样本退化即抛 ``SpecError``（原因码随消息给出）。
    """
    info = spec['_resolved']['extensions']['weighting']
    method = info['effective']
    params = info.get('parameters') or {}
    window = int(params.get('vol_window') or portfolio.DEFAULT_VOL_WINDOW)
    fallback = 0
    out: Dict[date, Dict[str, float]] = {}
    if method == 'equal':
        return {day: portfolio.equal_weights(codes) for day, codes in path.items()}, 0
    if method == 'score':
        factor = spec['_resolved']['factor']
        if factor is None:
            raise SpecError('weighting=score 需要 factor 截面（factor 不能为 null）')
        panel = ctx.factor(factor['name'], factor['params'])
        direction = factor['quantile']['direction']
        for day, codes in path.items():
            values = panel.get(day, {})
            scores = {code: values[code] for code in codes if code in values}
            weights = portfolio.score_weights(scores, direction)
            if not weights:
                weights = portfolio.equal_weights(codes)
                fallback += 1
            out[day] = {code: weights.get(code, 0.0) for code in codes}
        return out, fallback
    if method == 'inverse_vol':
        panel = ctx.factor('vol', {'window': window})
        for day, codes in path.items():
            values = panel.get(day, {})
            vols = {code: values[code] for code in codes if code in values}
            weights = portfolio.inverse_vol_weights(vols)
            if not weights:
                weights = portfolio.equal_weights(codes)
                fallback += 1
            out[day] = {code: weights.get(code, 0.0) for code in codes}
        return out, fallback
    if method in COVARIANCE_WEIGHTING:
        estimator = str(params.get('cov_estimator') or
                        portfolio.DEFAULT_COV_ESTIMATOR)
        solver = (portfolio.erc_weights if method == 'erc'
                  else portfolio.mean_variance_weights)
        for day, codes in path.items():
            weights, _usable, reason = solver(returns or {}, codes, day, window,
                                              estimator)
            if not weights:
                raise SpecError(
                    f'weighting={method} 在 {day.isoformat()} 无法求解：{reason}；'
                    f'窗口={window} 协方差={estimator}。该口径不做退化回退，'
                    '请延长预热窗口、补收益数据，或改用 cov_estimator=ledoit_wolf'
                    '（秩亏时）')
            out[day] = {code: weights.get(code, 0.0) for code in codes}
            if solver_records is not None:
                # 收敛摘要原料：键名与 ``solver_state`` 一致，逐调仓日记录一次求解。
                solver_records.append({
                    'solver': method,
                    'success': True,
                    'allow_nonconverged': False,
                    'n_nonzero': len(weights),
                    'date': day.isoformat(),
                })
        return out, 0
    for day, codes in path.items():
        weights, _usable, _reason = portfolio.risk_parity_weights(
            returns or {}, codes, day, window)
        if not weights:
            weights = portfolio.equal_weights(codes)
            fallback += 1
        out[day] = {code: weights.get(code, 0.0) for code in codes}
    return out, fallback


def _constraints_enabled(conf: Dict[str, Any]) -> bool:
    if conf.get('optimizer') is not None:
        return True
    if any(bool(conf.get(name)) for name in extensions.CONSTRAINT_FLAGS):
        return True
    return any(conf.get(name) is not None for name in extensions.CONSTRAINT_LIMITS)


def _apply_constraints(
    weights_by_day: Dict[date, Dict[str, float]], spec: Dict[str, Any],
    returns: Dict[str, Dict[date, float]] | None,
    benchmark: Dict[date, float] | None,
    industry_lookup: Any, style_labels: Dict[str, str] | None,
    style_exposures: Dict[date, Dict[str, Dict[str, float]]] | None = None,
    solver_records: List[dict] | None = None,
) -> Tuple[Dict[date, Dict[str, float]], Dict[date, Dict[str, Any]], int]:
    """逐调仓日施加组合约束、单票上限与行业上限，返回权重、逐日报告与触顶天数。

    ``constraints.optimizer`` 打开时，单票与行业上限改由
    :func:`src.portfolio.optimizers.project_weights` 做带约束求解（联合投影，
    剩余留现金），不再走「事后削顶」；关闭时逐位保持旧路径。
    """
    conf = spec['_resolved']['extensions']['constraints']['requested']
    info = spec['_resolved']['extensions']['weighting']
    cap = (info.get('parameters') or {}).get('max_weight')
    ind_cap = conf.get('max_industry_weight')
    optimizer = conf.get('optimizer')
    position_cap = (float(cap) if cap is not None
                    else float(DEFAULT_RISK_LIMITS['max_position_weight']))
    reports: Dict[date, Dict[str, Any]] = {}
    prev: Dict[str, float] | None = None
    cap_days = 0
    for day in sorted(weights_by_day):
        weights = dict(weights_by_day[day])
        labels = (industry_lookup.at(day, list(weights))
                  if industry_lookup is not None else None)
        weights, report = constraints.apply_constraints(
            weights, conf, day=day, industry_labels=labels,
            style_labels=style_labels,
            style_exposures=style_exposures.get(day) if style_exposures else None,
            returns=returns,
            benchmark_returns=benchmark, prev_weights=prev)
        if optimizer is not None:
            # 行业标签按约束后的持仓重取，缺标签归入 unmapped 单列一桶。
            ind_labels = (industry_lookup.at(day, list(weights))
                          if industry_lookup is not None else None)
            projection = project_weights(
                weights, max_weight=position_cap, industry_labels=ind_labels,
                industry_cap=float(ind_cap))
            weights = projection.weights
            touched = projection.deviation_l1 > 1e-12
            cap_days += int(touched)
            report['max_industry_weight'] = {
                'status': 'applied' if touched else 'not_binding',
                'value': (max(projection.industry_weights.values())
                          if projection.industry_weights else None),
                'limit': ind_cap, 'relaxed': False, 'scale': None,
                'cash': projection.cash,
                'deviation_l1': projection.deviation_l1,
                'max_industry_actual': max(projection.industry_weights.values(),
                                           default=0.0),
                'max_weight_actual': max(weights.values(), default=0.0),
                'capped_buckets': list(projection.capped_buckets),
                'note': projection.solver_state['message'],
            }
            if solver_records is not None:
                solver_records.append({
                    **projection.solver_state,
                    'date': day.isoformat(), 'path': 'optimizer',
                    'cash': projection.cash,
                    'deviation_l1': projection.deviation_l1,
                })
        else:
            weights, binding, _cash = portfolio.apply_position_cap(weights, cap)
            cap_days += int(binding)
            if ind_cap is not None:
                # 行业标签按单票削顶后的持仓重取，缺标签归入 unmapped 单列一桶。
                ind_labels = (industry_lookup.at(day, list(weights))
                              if industry_lookup is not None else None)
                weights, report['max_industry_weight'] = constraints.apply_industry_cap(
                    weights, ind_labels, float(ind_cap))
        weights_by_day[day] = weights
        if report:
            reports[day] = report
        prev = weights
    return weights_by_day, reports, cap_days


def _weights_report(method: str, spec: Dict[str, Any],
                    weights_by_day: Dict[date, Dict[str, float]],
                    fallback_days: int, cap_days: int,
                    data: Dict[str, pl.DataFrame],
                    reports: Dict[date, Dict[str, Any]] | None = None,
                    ) -> Dict[str, Any]:
    """权重报告：方法、集中度、有效持仓数、上限触顶与整手现金残差。"""
    info = spec['_resolved']['extensions']['weighting']
    params = info.get('parameters') or {}
    days = sorted(weights_by_day)
    stats = [portfolio.concentration(weights_by_day[day]) for day in days]
    sums = [item['weight_sum'] for item in stats]
    hhi = [item['hhi'] for item in stats if item['hhi'] is not None]
    eff = [item['effective_n'] for item in stats if item['effective_n'] is not None]
    maxima = [item['max_weight'] for item in stats
              if item['max_weight'] is not None]
    report: Dict[str, Any] = {
        'method': method,
        'max_weight': params.get('max_weight'),
        'vol_window': (params.get('vol_window') if method != 'equal' else None),
        'rebalances': len(days),
        'weight_sum_min': round(min(sums), 8) if sums else None,
        'weight_sum_max': round(max(sums), 8) if sums else None,
        'max_weight_actual': round(max(maxima), 6) if maxima else None,
        'hhi_mean': round(sum(hhi) / len(hhi), 6) if hhi else None,
        'effective_n_mean': round(sum(eff) / len(eff), 4) if eff else None,
        'cap_binding_days': cap_days,
        'fallback_days': fallback_days,
    }
    ind_cap = spec['_resolved']['extensions']['constraints']['requested'].get(
        'max_industry_weight')
    if ind_cap is not None:
        # 行业上限只在显式启用时进报告，未启用时报告逐字段与基线一致。
        items = [item['max_industry_weight']
                 for item in (reports or {}).values()
                 if 'max_industry_weight' in item]
        report['max_industry_weight'] = float(ind_cap)
        report['industry_cap_binding_days'] = sum(
            1 for item in items if item['status'] == 'applied')
        report['industry_cap_infeasible_days'] = sum(
            1 for item in items if item.get('cash', 0.0) > 1e-9)
        report['industry_cap_cash_max'] = round(
            max((item.get('cash', 0.0) for item in items), default=0.0), 8)
        report['industry_cap_deviation_l1_mean'] = round(
            sum(item.get('deviation_l1', 0.0) for item in items) / len(items), 6) \
            if items else 0.0
    if method in COVARIANCE_WEIGHTING:
        # 协方差口径与目标函数必须进记录：同方法不同估计器产出不同权重。
        report['cov_estimator'] = info.get('parameters', {}).get('cov_estimator')
        if info.get('objective'):
            report['objective'] = info['objective']
            report['objective_note'] = info.get('note', '')
    if days:
        first = days[0]
        prices: Dict[str, float] = {}
        for code in weights_by_day[first]:
            df = data.get(code)
            if df is None:
                continue
            dates = df['date'].to_numpy()
            idx = int(np.searchsorted(dates, np.datetime64(first)))
            if idx < dates.size and dates[idx] == np.datetime64(first):
                prices[code] = float(df['close'].to_numpy()[idx])
        portfolio_conf = spec['_resolved']['portfolio']
        lots = portfolio.round_to_lots(weights_by_day[first], prices,
                                       portfolio_conf['initial_capital'],
                                       portfolio_conf['lot_size'])
        report['lot_rounding'] = {
            'lot_size': portfolio_conf['lot_size'],
            'reference_date': first.isoformat(),
            'reference_capital': portfolio_conf['initial_capital'],
            'invested_weight': round(lots['invested_weight'], 8),
            'residual_cash_weight': round(lots['residual_cash_weight'], 8),
        }
    return report


def _constraints_report(per_day: Dict[date, Dict[str, Any]]) -> Dict[str, Any]:
    """把逐日约束报告汇总为「是否生效 / 实际值 / 限额 / 是否放松」。"""
    names = sorted({name for report in per_day.values() for name in report})
    out: Dict[str, Any] = {'days': len(per_day)}
    for name in names:
        items = [report[name] for report in per_day.values() if name in report]
        statuses = [item['status'] for item in items]
        values = [item['value'] for item in items if item['value'] is not None]
        notes = [item.get('note') for item in items if item.get('note')]
        if statuses and all(status == 'requires_data' for status in statuses):
            status = 'requires_data'
        elif 'applied' in statuses:
            status = 'applied'
        else:
            status = 'not_binding'
        out[name] = {
            'status': status,
            'value': max(values) if values else None,
            'limit': items[-1].get('limit'),
            'relaxed': any(bool(item.get('relaxed')) for item in items),
            'days': len(items),
            'applied_days': statuses.count('applied'),
            'not_binding_days': statuses.count('not_binding'),
            'requires_data_days': statuses.count('requires_data'),
            'note': notes[-1] if notes else '',
        }
    return out


def _latest_refresh_map(triggers: List[date], refresh: List[date]) -> Dict[date, date]:
    """触发日 → 最近一个目标刷新日。"""
    out: Dict[date, date] = {}
    index = 0
    for day in triggers:
        while index + 1 < len(refresh) and refresh[index + 1] <= day:
            index += 1
        out[day] = refresh[index]
    return out


def _assert_industry_rules_ready(risk_engine: Any, industry_map: Dict[str, str],
                                 codes: List[str]) -> None:
    """行业类风控已装配时，行业映射必须覆盖全部待撮合标的。

    规则在 ``order.industry`` 为空时会静默放行（视为无行业约束），这会让
    「装了行业风控但拿不到标签」变成空跑。这里改为显式报错，把接线缺口
    暴露在回测开始前，而不是产出看似正常的结果。
    """
    rules = list(getattr(risk_engine, 'rules', []) or [])
    needs = [getattr(rule, 'name', type(rule).__name__) for rule in rules
             if getattr(rule, 'requires_industry', False)]
    if not needs:
        return
    from src.core.market_rules import ExecutionRules

    # 场内基金（ETF / LOF / 分级）本身没有申万一级行业，行业集中度对它们
    # 无口径可评（``industry_pit_sw`` 只覆盖个股）。这类标的按「无行业约束」
    # 放行并记账；个股缺标签仍视为接线缺口，继续显式报错。
    funds = sorted(code for code in codes if ExecutionRules.is_fund(code))
    if funds:
        logger.info('行业类风控规则已装配，{} 只场内基金无申万行业，按无行业约束放行（{}{}）',
                    len(funds), funds[:5], '...' if len(funds) > 5 else '')
    missing = sorted(code for code in codes
                     if not ExecutionRules.is_fund(code)
                     and not industry_map.get(code))
    if missing:
        raise RuntimeError(
            f'行业类风控规则已装配（{needs}），但行业映射为空或未覆盖 {len(missing)} 只'
            f'（{missing[:10]}）；拒绝静默按空行业放行，请先补齐行业映射')


def resolve_industry_mapping(
    mode: IndustryMappingMode, codes: List[str], period_start: str,
    calendar: List[date], active_by_day: Dict[date, Set[str]],
) -> Tuple[Dict[str, str], Any, Dict[str, Any]]:
    """按模式装配行业映射：固定起始日快照或逐交易日 PIT。

    Returns:
        ``(init_map, provider, meta)``。``provider`` 仅逐日模式非空，签名为
        ``(trade_day, codes) -> {ts_code: industry}``；``meta`` 写入结果与日志，
        固定模式同样记录 ``as_of`` 与覆盖率，便于事后核对。
    """
    from src.core.market_rules import ExecutionRules

    if mode is IndustryMappingMode.FIXED_AT_START:
        mapping = compute.load_industry_map(codes, period_start)
        coverage = compute.industry_map_coverage(codes, mapping)
        return mapping, None, {
            'industry_mapping_mode': mode.value,
            'as_of': period_start,
            'coverage': coverage,
        }

    # 场内基金没有申万一级行业，与 ``_assert_industry_rules_ready`` 同口径跳过。
    lookup_codes = sorted(code for code in codes
                          if not ExecutionRules.is_fund(code))
    lookup = compute.IndustryPitLookup.load(lookup_codes)
    lookup_set = set(lookup_codes)
    active = {day: set(active_by_day.get(day, ())) & lookup_set
              for day in calendar}
    coverage = compute.industry_daily_coverage(lookup, calendar, active)
    meta = {
        'industry_mapping_mode': mode.value,
        'as_of': {'start': calendar[0].isoformat(),
                  'end': calendar[-1].isoformat()},
        'coverage': coverage,
    }
    if coverage['missing_days']:
        raise IndustryCoverageError(
            missing_days=coverage['missing_days'],
            first_missing_day=coverage['first_missing_day'],
            missing_code_days=coverage['missing_code_days'],
            sample=coverage['sample'],
        )
    init_map = lookup.at(calendar[0], lookup_codes)
    return init_map, lookup.at, meta


#: 组合级约束全集：关闭态逐条登记为「未判定」，下游不得把缺失当成「已通过」。
COMPOSITE_RULE_NAMES: Tuple[str, ...] = (
    'max_position_weight', 'max_industry_weight', 'max_industry_hhi',
    'max_gross_exposure', 'max_drawdown_circuit', 'min_cash_reserve',
    'max_order_volume_ratio', 'max_adv_participation',
    'max_portfolio_volatility',
)


def build_risk_profile(limits: PortfolioRiskLimits,
                       risk_engine: Any) -> Dict[str, Any]:
    """本次实际生效的风险约束快照（字段名与单机入口 ``risk_profile`` 一致）。

    研究链路没有「单票/组合放宽」这一步，限额全部来自
    ``PortfolioRiskLimits``，故 ``source='pipeline'``；未装配的规则一律逐条
    写入 ``not_evaluable``（``rule`` + ``reason``），表示「无法判定」而不是
    「合规」。拦单分布由 :func:`attach_risk_profile` 在指标算完后补进去。
    """
    rules = [rule.name for rule in (getattr(risk_engine, 'rules', None) or [])]
    if not limits.enabled:
        return {
            'source': 'pipeline',
            'mode': 'portfolio',
            'enabled': False,
            'shadow': False,
            'rules': rules,
            'effective_limits': dict.fromkeys((
                'max_position_weight', 'max_industry_weight', 'max_industry_hhi',
                'max_gross_exposure', 'max_drawdown', 'drawdown_window',
                'min_cash_reserve', 'max_order_volume_ratio',
                'max_adv_participation')),
            'notes': ['组合风险限额未启用（config/portfolio_risk_limits.json），'
                      '本次只有可交易性规则参与判定'],
            'not_evaluable': [
                {'rule': name, 'reason': '组合风险限额未启用，该规则未参与判定'}
                for name in COMPOSITE_RULE_NAMES],
        }
    _active, disabled = limits.rule_plan()
    shadow = bool(limits.shadow)
    return {
        'source': 'pipeline',
        'mode': 'portfolio',
        'enabled': True,
        'shadow': shadow,
        'rules': rules,
        'effective_limits': {
            'max_position_weight': limits.max_position_weight,
            'max_industry_weight': (limits.max_industry_weight
                                    if limits.include_industry else None),
            'max_industry_hhi': (limits.max_industry_hhi
                                 if limits.include_industry else None),
            'max_gross_exposure': limits.max_gross_exposure,
            'max_drawdown': limits.max_drawdown,
            'drawdown_window': int(limits.drawdown_window),
            'min_cash_reserve': limits.min_cash_reserve,
            'max_order_volume_ratio': (limits.max_order_volume_ratio
                                       if limits.include_liquidity else None),
            'max_adv_participation': (limits.max_adv_participation
                                      if limits.include_liquidity else None),
        },
        'notes': [
            '影子期（shadow=true）：组合限额违规只记入 shadow_rejected_orders，'
            '不拦截订单' if shadow else
            '真开限额（shadow=false）：组合限额违规订单被拒绝并写入 rejected_orders'
        ],
        'not_evaluable': [dict(item) for item in disabled],
    }


def attach_risk_profile(result: Dict[str, Any],
                        metrics: Dict[str, Any]) -> Dict[str, Any]:
    """把风险约束状态与拦单分布合并成可直接落盘的结构（不改引擎结果）。"""
    profile = dict(result.get('risk_profile') or {})
    profile.setdefault('source', 'pipeline')
    profile.setdefault('mode', 'portfolio')
    profile.setdefault('enabled', False)
    profile.setdefault('shadow', False)
    profile.setdefault('rules', [])
    profile.setdefault('effective_limits', {})
    profile.setdefault('notes', [])
    profile.setdefault('not_evaluable', [])
    profile['rejected_by_rule'] = dict(metrics.get('rejected_by_rule') or {})
    summary = result.get('risk_summary') or {}
    if summary.get('rules'):
        # 以闸门实际生效的规则集为准（可能含内核兜底装配），不用构造期快照覆盖
        profile['rules'] = list(summary['rules'])
    shadow_counts = summary.get('shadow_by_rule')
    if shadow_counts:
        # 影子拒单不得混入 rejected_by_rule（两者不可相加），单独成字段
        profile['shadow_rejected_by_rule'] = dict(sorted(shadow_counts.items()))
    return profile


def run_engine(data: Dict[str, pl.DataFrame],
               schedules: Dict[str, Dict[date, Any]],
               spec: Dict[str, Any], dividends: Any, st_status: Any,
               industry_map: Dict[str, str] | None = None,
               constraints: str = 'full',
               risk_limits: PortfolioRiskLimits | None = None,
               industry_map_provider: Any = None,
               ) -> Tuple[Dict[str, Any], int, float]:
    """装配并运行组合引擎。

    ``risk_limits`` 为组合风险限额开关：``None`` 时读取
    ``config/portfolio_risk_limits.json``（默认关闭）；关闭时不追加任何规则，
    结果与接入前逐值一致。启用后单票/行业/总仓位/回撤/波动等约束在成交前
    逐笔审查，拒绝原因写入结果 ``rejected_orders``。``shadow=True`` 时组合
    限额类规则只记录到 ``shadow_rejected_orders``（不计入 ``rejected_orders``），
    订单照常成交；涨跌停/停牌/流动性等硬拦截不受影子影响。
    """
    used = {code: data[code] for code in schedules if code in data}
    strategies: Dict[str, BaseStrategy] = {
        code: MonthlyTargetWeightStrategy(sig)
        for code, sig in schedules.items() if code in used and sig}
    used = {code: df for code, df in used.items() if code in strategies}
    portfolio = spec['_resolved']['portfolio']
    limits = (load_portfolio_risk_limits()
              if risk_limits is None else risk_limits)
    limits.validate()
    from src.backtest.engine.dividend_tax import DividendTaxPolicy

    dividend_tax = DividendTaxPolicy.from_mapping(
        spec['_resolved'].get('dividend_tax'))
    engine = PortfolioBacktestEngine(used)
    engine.input_contract = BAR_CONTRACT
    engine.price_basis = 'auto'
    lot_size = portfolio['lot_size']
    if constraints == 'none':
        if limits.enabled:
            # 影子模式同样要求风控闸门在跑：constraints='none' 会把 risk_engine
            # 置空，影子规则不会被判定，等于静默空跑，因此这里不放开。
            raise ValueError(
                "constraints='none' 会关闭撮合拦截与风控闸门，不能同时启用组合风险"
                "限额（含 shadow 模式）；请改用 constraints='full' 或先关闭 risk_limits")
        # 执行阶梯 R0–R2：撮合约束尚未开启（相当于「理想成交」档）。
        # 这是对照实验专用口径，默认 'full' 与会话外调用行为完全不变。
        engine.execution_constraints = 'none'
        engine.limit_table = False
        engine.risk_engine = None
        engine.risk_gate_policy = 'off'
        lot_size = 1
    elif constraints == 'full':
        # 涨跌停/可成交性默认由撮合侧 LimitTableRules 取新表；风控闸门只保留
        # 停牌校验，避免 A 侧 PriceLimitTradable 再按旧口径否决新表放行的订单。
        # QUANT_LIMIT_INPUT=self 时恢复旧的 A 侧双规则。
        if limit_table_enabled():
            engine.limit_table = True
            base_rules: List[Rule] = [NoSuspendedTrade()]
        else:
            engine.limit_table = False
            base_rules = [PriceLimitTradable(), NoSuspendedTrade()]
        # 关闭组合风险限额时与接入前完全一致：只装配上面的基础规则。
        # 开启后风格暴露 / 协方差波动两条按注入的面板与收益矩阵装配（默认 null
        # 关闭时 ``_risk_rule_inputs`` 返回空，仍走旧路径）。
        engine.risk_engine = limits.build_risk_engine(
            base_rules, **_risk_rule_inputs(limits, used))
        engine.risk_gate_policy = 'adv_gate'
    else:
        raise ValueError(f"constraints 必须是 'full' / 'none'，实际 {constraints!r}")
    # 风控装配快照在跑批前定格：下游只看结果就能判断「哪些规则生效 / 哪些无法判定」
    risk_profile = build_risk_profile(limits, engine.risk_engine)
    engine.set_strategies(strategies)
    engine.set_cost_model(SpecCostModel(spec['_resolved']['cost']))
    resolved_industry = dict(industry_map or {})
    # 逐日 PIT 模式的覆盖已由调用方按交易日校验过，不能再拿单一快照做
    # 「全标的都必须有标签」的静态断言（未上市标的首日无归属是合法的）。
    if industry_map_provider is None:
        _assert_industry_rules_ready(engine.risk_engine, resolved_industry, list(used))
    t0 = time.perf_counter()
    result = engine.run_backtest(
        initial_capital=portfolio['initial_capital'],
        lot_size=lot_size,
        industry_map=resolved_industry,
        industry_map_provider=industry_map_provider,
        st_status=st_status,
        dividends=dividends,
        dividend_tax=dividend_tax,
        pooled_cash=portfolio['pooled_cash'],
        cash_annual_rate=portfolio['cash_annual_rate'],
        # None = 按标的类型自动推断最小变动价位（price_tick，仅原始价口径生效）；
        # 数值为 spec 覆盖
        tick_size=portfolio.get('tick_size'),
    )
    if limits.enabled:
        # 仅启用时落盘配置快照；关闭时不新增结果键，保证结果逐值不变。
        result.setdefault('portfolio_risk_limits', limits.describe())
    result['risk_profile'] = risk_profile
    elapsed = time.perf_counter() - t0
    logger.info('回测完成：{} 只 / {:.1f}s', len(used), elapsed)
    return result, len(used), elapsed


# ---------------------------------------------------------------------------
# 指标
# ---------------------------------------------------------------------------

def to_date(value: Any) -> date | None:
    """委托统一真源 ``src.utils.dates.as_date``（额外覆盖 np.datetime64 / NaT / 非补零日期）。"""
    return as_date(value)


def performance_metrics(result: Dict[str, Any], spec: Dict[str, Any],
                        path_sizes: List[int]) -> Dict[str, Any]:
    """runner 口径指标——**对外报告与 run 记录的唯一口径**。

    区间裁剪到 ``period.start~end``，年化与最大回撤直接调用
    ``PerformanceAnalyzer`` 模块级唯一实现（365.25 日历天），单位小数；
    内核 ``result['performance']`` 是全样本内部诊断（百分数），不得对外引用。
    """
    from src.backtest.performance.performance_analyzer import (
        annualized_return,
        max_drawdown_curve,
    )

    period = spec['_resolved']['period']
    a = date.fromisoformat(period['start'])
    b = date.fromisoformat(period['end'])
    curve = [(d, float(e)) for d, e in
             ((to_date(r['date']), r['equity']) for r in result['equity_curve'])
             if d is not None and a <= d <= b]
    if len(curve) < 2:
        raise RuntimeError(f'净值曲线在 {a}~{b} 内不足两个点')
    start_day, start_eq = curve[0]
    end_day, end_eq = curve[-1]
    years = (end_day - start_day).days / 365.25
    annual = annualized_return(start_eq, end_eq, (end_day - start_day).days)

    max_dd, dd_day = max_drawdown_curve(curve)

    trades = [t for t in (result.get('trades') or [])
              if (d := to_date(t.get('date'))) is not None and a <= d <= b]
    buy = sum(t['price'] * t['shares'] for t in trades if t.get('signal') == 'buy')
    sell = sum(t['price'] * t['shares'] for t in trades if t.get('signal') == 'sell')
    cost = sum(float(t.get('cost') or 0.0) for t in trades)
    avg_eq = sum(eq for _, eq in curve) / len(curve)
    notional = buy + sell
    gross = end_eq - start_eq + cost
    commission_rate = spec['_resolved']['cost']['commission_rate']
    min_commission = spec['_resolved']['cost']['min_commission']
    commission_est = sum(max(t['price'] * t['shares'] * commission_rate, min_commission)
                         for t in trades)
    sizes = sorted(path_sizes)
    # 按规则分组的拦单分布：正式 run 事后可区分「被哪条约束拦下」，
    # 不再依赖临时脚本回捞 rejected_orders 明细。
    rejected = result.get('rejected_orders') or []
    by_rule: Dict[str, int] = {}
    for item in rejected:
        rule_name = str(item.get('rule') or 'unknown')
        by_rule[rule_name] = by_rule.get(rule_name, 0) + 1
    return {
        'start': start_day.isoformat(),
        'end': end_day.isoformat(),
        'years': round(years, 2),
        'final_equity': round(end_eq, 2),
        'annual': round(annual, 6),
        'max_drawdown': round(max_dd, 6),
        'max_dd_date': (dd_day or start_day).isoformat(),
        'trades': len(trades),
        'buy_notional': round(buy, 2),
        'sell_notional': round(sell, 2),
        'turnover_two_way': round(notional / avg_eq / years, 4) if years > 0 else 0.0,
        'turnover_one_way': round(buy / avg_eq / years, 4) if years > 0 else 0.0,
        'cost_total': round(cost, 2),
        'cost_bps': round(cost / notional * 1e4, 2) if notional else None,
        'cost_share_of_gross': round(cost / gross, 4) if gross > 0 else None,
        'commission_est': round(commission_est, 2),
        'commission_share_of_cost': round(commission_est / cost, 4) if cost else None,
        'gross_pnl': round(gross, 2),
        'avg_equity': round(avg_eq, 2),
        'rebalances': len(path_sizes),
        'members_median': sizes[len(sizes) // 2] if sizes else 0,
        'members_min': sizes[0] if sizes else 0,
        'members_max': sizes[-1] if sizes else 0,
        'expired_orders': len(result.get('expired_orders') or []),
        'rejected_orders': len(rejected),
        'rejected_by_rule': dict(sorted(by_rule.items())),
        'blocked_orders': len(result.get('blocked_orders') or []),
        'fill_confidence': result.get('fill_confidence'),
        'scaled_buy_orders': result.get('scaled_buy_orders', 0),
        'avg_buy_scale': result.get('avg_buy_scale'),
    }


# ---------------------------------------------------------------------------
# 编排
# ---------------------------------------------------------------------------

def _plan_schedules(
    ctx: compute.Context, spec: Dict[str, Any], data: Dict[str, pl.DataFrame],
    calendar: List[date], prev_day: Dict[date, date], path: Dict[date, List[str]],
    days: List[date], first_date: date, frequency: str,
    constraints_on: bool,
) -> Tuple[Dict[str, Dict[date, Any]], List[date],
           Dict[date, Dict[str, float]] | None, int,
           Dict[date, Dict[str, Any]], int, Dict[str, Any] | None,
           List[dict]]:
    """权重 → 约束 → 调仓日 → 信号表；返回信号表与全部报告原料。"""
    resolved = spec['_resolved']
    method = resolved['extensions']['weighting']['effective']
    constraint_conf = resolved['extensions']['constraints']['requested']
    need_weights = (method != 'equal' or constraints_on
                    or frequency == 'threshold')
    members = set().union(*(set(codes) for codes in path.values())) if path else set()
    returns = _simple_return_maps(data, members) \
        if (method == 'risk_parity' or method in COVARIANCE_WEIGHTING
            or constraints_on) else None
    reports: Dict[date, Dict[str, Any]] = {}
    cap_days = 0
    fallback_days = 0
    events: Dict[str, Any] | None = None
    if not need_weights:
        schedules = build_schedules(path, prev_day,
                                    resolved['portfolio']['cash_buffer'])
        return schedules, sorted(path), None, 0, reports, 0, None, []

    solver_records: List[dict] = []
    weights_by_day, fallback_days = _weight_maps(
        ctx, spec, path, returns, solver_records)
    weighted_days: List[date] = sorted(path)
    if frequency == 'threshold':
        drift = resolved['rebalance']['threshold']['max_drift']
        triggers, trigger_events, checks = threshold.simulate(
            calendar, threshold.price_series(data), weights_by_day, drift, first_date)
        if not triggers:
            raise RuntimeError('threshold 调仓未产生任何触发日')
        latest = _latest_refresh_map(triggers, days)
        weights_by_day = {t: dict(weights_by_day[latest[t]]) for t in triggers}
        weighted_days = triggers
        events = {'frequency': 'threshold', 'max_drift': drift,
                  'checks': checks, 'triggers': trigger_events}
    industry_lookup = (compute.IndustryPitLookup.load(list(data))
                       if constraint_conf.get('industry_neutral')
                       or constraint_conf.get('max_industry_weight') is not None
                       or constraint_conf.get('optimizer') is not None
                       else None)
    style_labels, benchmark, style_exposures = _constraint_inputs(
        constraint_conf, industry_lookup, weights_by_day)
    weights_by_day, reports, cap_days = _apply_constraints(
        weights_by_day, spec, returns, benchmark, industry_lookup, style_labels,
        style_exposures, solver_records)
    days_for_path = {day: sorted(weights_by_day[day]) for day in weighted_days}
    schedules = build_schedules(days_for_path, prev_day,
                                resolved['portfolio']['cash_buffer'],
                                method, weights_by_day)
    return (schedules, weighted_days, weights_by_day, fallback_days,
            reports, cap_days, events, solver_records)


def _solver_summary_block(solver_records: List[dict],
                          constraint_reports: Dict[date, Dict[str, Any]] | None,
                          constraints_conf: Dict[str, Any]) -> Dict[str, Any]:
    """收敛摘要：附带本次走哪条权重路径（weighting / optimizer）。"""
    summary = summarize_solver_states(solver_records)
    summary['path'] = ('optimizer' if constraints_conf.get('optimizer')
                       else 'weighting')
    if summary['path'] != 'optimizer':
        return summary
    items = [item['max_industry_weight']
             for item in (constraint_reports or {}).values()
             if 'max_industry_weight' in item]
    summary['optimizer'] = {
        'solver': 'water_filling',
        'industry_cap': constraints_conf['max_industry_weight'],
        'solves': len(solver_records),
        'binding_days': sum(1 for item in items
                            if item.get('status') == 'applied'),
        'cash_max': round(max((item.get('cash', 0.0) for item in items),
                              default=0.0), 8),
        'deviation_l1_mean': round(
            sum(item.get('deviation_l1', 0.0) for item in items) / len(items), 6)
        if items else 0.0,
        'max_weight_actual': round(max(
            (item.get('max_weight_actual', 0.0) for item in items),
            default=0.0), 6),
    }
    return summary


def execute(spec: Dict[str, Any], reporter: Any = None) -> Dict[str, Any]:
    """读规格 → 装数据 → 构造成分与信号 → 调引擎 → 指标与净值。"""
    t0 = time.perf_counter()
    resolved = spec['_resolved']
    ext = resolved['extensions']
    extensions.assert_executable(ext)
    period = resolved['period']
    data = compute.load_universe(period, resolved['universe'])
    data, violations = compute.drop_contract_violations(data)
    if not data:
        raise RuntimeError('行情为空：契约预筛后没有可用标的')

    calendar, month_ends, prev_day = compute.build_calendar(data)
    first_date = date.fromisoformat(resolved['rebalance']['first_date'])
    frequency = resolved['rebalance']['frequency']
    weight_info = ext['weighting']
    method = weight_info['effective']
    constraint_conf = ext['constraints']['requested']
    constraints_on = _constraints_enabled(constraint_conf)
    if frequency == 'threshold':
        # 目标成分按「首个交易日 + 自然月末」刷新，触发日由逐日漂移决定。
        days = threshold.refresh_days(calendar, month_ends, first_date)
    else:
        days = compute.rebalance_days(month_ends, frequency, first_date,
                                      calendar=calendar)
    if not days:
        raise RuntimeError('调仓日为空：请检查 rebalance.first_date 与行情覆盖区间')
    mode = IndustryMappingMode(resolved['industry_mapping_mode'])
    if mode is IndustryMappingMode.DAILY_POINT_IN_TIME:
        # 逐日模式需要全部交易日 × 当日有行情标的的覆盖情况，一次算出后
        # 再取调仓日子集；固定模式仍只算调仓日，默认路径零额外开销。
        active_by_day = compute.quoted_sets(data, calendar)
        quoted = {day: active_by_day[day] for day in days}
    else:
        active_by_day = {}
        quoted = compute.quoted_sets(data, days)
    st_status = load_st_status(None, data, None, period['warmup_start'],
                                period['end'], None, None)
    allowed = None
    if resolved['universe']['mode'] == 'explicit':
        allowed = set(resolved['universe']['codes'])
    ctx = compute.Context(data=data, days=days, quoted=quoted,
                          st_status=st_status or {}, allowed=allowed)
    tradability = None
    trad_cfg = resolved.get('tradability') or {}
    if trad_cfg.get('enabled'):
        from src.risk.tradability import TradabilityConfig, TradabilityFilter

        tradability = TradabilityFilter(
            TradabilityConfig(**trad_cfg),
            store_root=compute.ROOT / 'data' / 'local_store')
    path, skipped = build_path(ctx, spec, tradability)
    if not path:
        raise RuntimeError(f'成分路径为空；跳过统计：{skipped}')

    (schedules, weighted_days, weights_by_day, fallback_days,
     constraint_reports, cap_days, rebalance_events,
     solver_records) = _plan_schedules(
        ctx, spec, data, calendar, prev_day, path, days, first_date, frequency,
        constraints_on)
    if method != 'equal':
        logger.info('目标权重：method={} 调仓日 {} 个 fallback {} 个',
                    method, len(weighted_days), fallback_days)
    dividends = load_local_dividends(list(data), None, None)
    # 行业映射口径显式化（R-03）：固定起始日快照仍为默认；逐日 PIT 在任一
    # 交易日缺覆盖时抛 IndustryCoverageError，由入口返回 requires_data。
    industry_map, industry_map_provider, industry_meta = resolve_industry_mapping(
        mode, list(data), period['start'], calendar, active_by_day)
    logger.info('行业映射：mode={} as_of={} coverage={}',
                industry_meta['industry_mapping_mode'], industry_meta['as_of'],
                {key: industry_meta['coverage'].get(key)
                 for key in ('ratio', 'days', 'missing_days', 'first_missing_day')})
    if reporter is not None:
        from .progress import progress_scope
        with progress_scope(reporter):
            result, _used, engine_seconds = run_engine(
                data, schedules, spec, dividends, st_status, industry_map,
                industry_map_provider=industry_map_provider)
    else:
        result, _used, engine_seconds = run_engine(
            data, schedules, spec, dividends, st_status, industry_map,
            industry_map_provider=industry_map_provider)

    curve = [(d.isoformat(), float(e)) for d, e in
             ((to_date(r['date']), r['equity']) for r in result['equity_curve'])
             if d is not None]
    if weights_by_day is not None:
        path_sizes = [len(weights_by_day[day]) for day in weighted_days]
    else:
        path_sizes = [len(v) for v in path.values()]
    metrics = performance_metrics(result, spec, path_sizes)
    timing = {
        'engine_seconds': round(engine_seconds, 1),
        'elapsed_seconds': round(time.perf_counter() - t0, 1),
    }
    extras: Dict[str, Any] = {}
    solver_summary = _solver_summary_block(
        solver_records, constraint_reports, ext['constraints']['requested'])
    extras['solver_state_summary'] = solver_summary
    if solver_summary['nonconverged']:
        logger.warning(
            '组合求解未收敛 {} 次：放行 {} 次，未放行 {} 次，涉及调仓日 {}',
            solver_summary['nonconverged'],
            solver_summary['allow_nonconverged'],
            solver_summary['blocked'],
            solver_summary['rebalance_dates'])
    if weights_by_day is not None:
        extras['weights_report'] = _weights_report(
            method, spec, weights_by_day, fallback_days, cap_days, data,
            constraint_reports)
    if constraints_on:
        extras['constraints_report'] = _constraints_report(constraint_reports)
    if rebalance_events is not None:
        extras['rebalance_events'] = rebalance_events
    return {
        'metrics': metrics,
        'timing': timing,
        'nav': curve,
        # 逐笔成交：供「引擎可复现」哈希与手算对账直接消费，不额外落盘
        'trades': result.get('trades') or [],
        # 记录层：成交日收盘持仓快照，供 records 落 positions.parquet
        'position_snapshots': result.get('position_snapshots') or [],
        'skipped': skipped,
        'contract_violations': violations,
        'factor': resolved['factor'],
        'exclusions': resolved['exclusions'],
        'industry_mapping': industry_meta,
        'extensions': ext,
        # 风险约束状态（生效规则 / 未判定项 / 拦单分布）随 metrics.json 落盘
        'risk_profile': attach_risk_profile(result, metrics),
        **extras,
    }
