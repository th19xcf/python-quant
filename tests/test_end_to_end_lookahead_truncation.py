"""端到端防前视偏差不变量（合成行情，跑真实撮合链路）。

核心不变量：给定合成行情区间 ``[T0, T2]``，分别跑两次**完整回测**——

1. 全量跑 ``[T0, T2]``，之后只保留 ``<= T1`` 的结果；
2. 物理剔除 ``T1`` 之后所有 bar，跑 ``[T0, T1]``。

两次在 ``[T0, T1]`` 内的**逐日信号**、**成交价**、**成交数量**、**资金曲线**
必须完全一致。只要策略、指标/因子预计算、复权价与原始价的耦合、或横截面
标准化有任何一环偷看了 ``T1`` 之后的数据，两次运行就会在某个具体日期、某个
具体字段上分开，用例直接报出差异日期与字段。

与既有截断用例的边界（本文件三者都不改）：

- ``tests/test_no_lookahead_truncation.py``：只覆盖数据层（ST 区间、可交易宇宙），
  不跑回测引擎；
- ``tests/test_strategy_signal_truncation.py``：只比信号序列，不跑撮合；
- ``tests/test_factor_panel_truncation.py``：只比因子面板列值。

本用例补的是「**真实撮合链路**」这一层：信号是被引擎真正消费并产生成交、
现金与净值的那一份，比较对象是引擎产出的成交与权益曲线，而不是再调一次
信号函数。所有行情都是固定随机种子的合成数据，不含任何真实数据，可在没有
本地 ``data/local_store`` 的 CI 空数据环境独立运行。
"""
from __future__ import annotations

from datetime import date, datetime
from typing import Any

import numpy as np
import pandas as pd
import polars as pl
import pytest

from src.backtest.engine.backtest_engine import BacktestEngine
from src.backtest.engine.base_engine import BaseBacktestEngine
from src.backtest.engine.portfolio_backtest_engine import PortfolioBacktestEngine
from src.backtest.strategies.b_topn_strategy import (
    BTopNStrategy,
    _monthly_rebalance_dates,
    attach_industry_map,
)
from src.backtest.strategies.base_strategy import BaseStrategy
from src.backtest.strategies.ma_strategy import MAStrategy
from src.backtest.strategies.macd_strategy import MACDStrategy
from src.backtest.strategies.mean_reversion_strategy import MeanReversionStrategy
from src.backtest.strategies.multi_factor_strategy import MultiFactorStrategy
from src.backtest.strategies.multi_resonance_timing_v2 import (
    MultiResonanceTimingV2Strategy,
)
from src.backtest.strategies.multi_resonance_timing_v3 import (
    MultiResonanceTimingV3Strategy,
)
from src.backtest.strategies.supertrend_strategy import SupertrendStrategy
from src.backtest.strategies.trend_following_strategy import TrendFollowingStrategy

#: 合成行情长度（≈13 个月交易日）与三个截断时点（行号）。
#: 覆盖暖机期后不同阶段、跨月（验证月频调仓日列表在截断前后前缀一致）与接近末尾。
N_BARS = 260
CUT_INDICES = (90, 170, 250)

#: 单标的策略（全部支持无参构造，走引擎预计算 + 向量化信号）。
#: 均能在合成行情上产生真实成交（已实测），使撮合链路不是空转。
SINGLE_ASSET_STRATEGIES = [
    MAStrategy,
    MACDStrategy,
    MeanReversionStrategy,
    MultiFactorStrategy,
    TrendFollowingStrategy,
    SupertrendStrategy,
    MultiResonanceTimingV2Strategy,
    MultiResonanceTimingV3Strategy,
]
STRATEGY_IDS = [cls.__name__ for cls in SINGLE_ASSET_STRATEGIES]

# ---------------------------------------------------------------------------
# 合成行情
# ---------------------------------------------------------------------------

def _synthetic_bars(seed: int, n: int = N_BARS) -> pl.DataFrame:
    """一段含趋势/震荡交替的合成日线（固定 seed，可复现）。

    同时给出后复权价（``open/high/low/close``，策略信号用）与原始价
    （``raw_open/raw_close``，撮合成交与盯市用），两者由一个**只依赖行号**
    的平滑复权因子相连：``adjusted = raw * factor``。因子必须与总长度无关
    （不写 ``idx/n``），否则同一根 bar 在截断前后会被算出不同复权价，测试
    会误报。
    """
    rng = np.random.default_rng(seed)
    idx = np.arange(n)
    drift = 0.0009 * np.sin(2 * np.pi * idx / 34) + 0.0005 * np.sin(2 * np.pi * idx / 11)
    close = 20.0 * np.exp(np.cumsum(drift + rng.normal(0.0, 0.012, n)))
    open_ = close * (1 + rng.normal(0.0, 0.004, n))
    high = np.maximum(open_, close) * (1 + rng.uniform(0.0, 0.01, n))
    low = np.minimum(open_, close) * (1 - rng.uniform(0.0, 0.01, n))
    volume = rng.uniform(1e5, 1e6, n)
    # 只按行号衰减的平滑复权因子（0.95~1.05），与序列总长度无关。
    factor = 1.0 + 0.05 * np.sin(idx / 23.0)
    dates = pd.bdate_range('2020-01-02', periods=n)
    return pl.DataFrame({
        'date': dates,
        'open': open_,
        'high': high,
        'low': low,
        'close': close,
        'volume': volume,
        'raw_open': open_ / factor,
        'raw_close': close / factor,
    }).with_columns(pl.col('date').cast(pl.Date))


def _monotonic_bars(n: int = 80) -> pl.DataFrame:
    """单调上涨序列：保证 ``shift(-1)`` 在截断末端必然与全量不同。"""
    close = np.arange(1.0, n + 1.0)
    dates = pd.bdate_range('2022-01-03', periods=n)
    return pl.DataFrame({
        'date': dates,
        'open': close.copy(),
        'high': close * 1.01,
        'low': close * 0.99,
        'close': close,
        'volume': np.full(n, 1_000_000.0),
    }).with_columns(pl.col('date').cast(pl.Date))


def _factor_universe(n_codes: int = 8, n: int = N_BARS) -> dict[str, pl.DataFrame]:
    """横截面用例的多标的合成行情（含逐日变化的因子列 ``cfp_ttm``）。"""
    codes = [f'60000{i}.SH' for i in range(n_codes)]
    universe: dict[str, pl.DataFrame] = {}
    for i, code in enumerate(codes):
        frame = _synthetic_bars(seed=800 + i, n=n)
        # 因子按标的错开相位、随日期缓慢变化，使截面排名与调仓换手都非空
        cfp = 0.10 + 0.01 * i + 0.002 * np.arange(n) * (1 if i % 2 == 0 else -1)
        universe[code] = frame.with_columns(
            pl.Series('cfp_ttm', cfp, dtype=pl.Float64))
    return universe


# ---------------------------------------------------------------------------
# 结果归一化与比较
# ---------------------------------------------------------------------------

def _as_date(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return None


def _trades_within(trades: list[dict], cutoff: date) -> list[tuple]:
    """把 ``<= cutoff`` 的成交归一化成可直接逐条比较的元组列表。"""
    out: list[tuple] = []
    for trade in trades:
        day = _as_date(trade.get('date'))
        if day is None or day > cutoff:
            continue
        out.append((
            day.isoformat(),
            trade.get('stock_code'),
            trade.get('signal'),
            float(trade.get('price')),
            int(trade.get('shares')),
        ))
    out.sort(key=lambda row: (row[0], row[1] or '', row[2] or '', row[3], row[4]))
    return out


def _equity_within(curve: list[dict], cutoff: date) -> list[tuple[str, float]]:
    """把 ``<= cutoff`` 的权益曲线归一化成 ``(日期, 权益)`` 列表。"""
    out: list[tuple[str, float]] = []
    for row in curve:
        day = _as_date(row.get('date'))
        if day is None or day > cutoff:
            continue
        out.append((day.isoformat(), float(row.get('equity'))))
    return out


def _prefix_diff(full: list[Any], cut: list[Any], end: int) -> list[str]:
    """比对全量序列前 ``end+1`` 个元素与截断序列是否逐值相等。"""
    if len(cut) != end + 1:
        return [f'截断信号长度 {len(cut)} != {end + 1}']
    diffs = []
    for i, (a, b) in enumerate(zip(full[:end + 1], cut, strict=True)):
        if a != b:
            diffs.append(f'第 {i} 根 全量={a!r} 截断={b!r}')
    return diffs


def _single_signals(frame: pl.DataFrame, strategy: BaseStrategy) -> list[Any]:
    """走与引擎 ``SignalAssembler`` 相同的路径：预计算指标 → 向量化信号。"""
    engine = BaseBacktestEngine.__new__(BaseBacktestEngine)
    prepared = engine._precompute_indicators(frame, strategy)
    return strategy.generate_signals_vectorized(prepared).to_list()


def _prepared(frame: pl.DataFrame) -> pl.DataFrame:
    """预计算占位指标列，满足行情契约；不改变 date / cfp_ttm 等原始列。"""
    engine = BaseBacktestEngine.__new__(BaseBacktestEngine)
    return engine._precompute_indicators(frame, MAStrategy())


def _run_single(frame: pl.DataFrame, strategy: BaseStrategy) -> dict[str, Any]:
    engine = BacktestEngine(frame)
    engine.set_strategy(strategy)
    return engine.run_backtest(initial_capital=1_000_000.0, ts_code='600000.SH')


def _report(kind: str, cutoff: date, problems: list[str]) -> str:
    head = '\n'.join(problems[:20])
    return (f'{kind} 在 T1={cutoff.isoformat()} 前后不一致（疑似前视）：'
            f'\n{head}')


def _assert_single_invariants(strategy: BaseStrategy) -> None:
    """单标的：全量 vs 截断的信号/成交价/成交数量/权益曲线必须逐值一致。"""
    frame = _synthetic_bars(seed=29)
    dates = frame['date'].to_list()

    full = _run_single(frame, strategy)
    full_signals = _single_signals(frame, strategy)
    assert full['trades'], (
        f'{strategy.name} 在合成行情上未产生成交，端到端撮合用例将空转')

    for cut in CUT_INDICES:
        cutoff = dates[cut]
        cut_frame = frame.filter(pl.col('date') <= cutoff)
        cut_result = _run_single(cut_frame, strategy)
        cut_signals = _single_signals(cut_frame, strategy)

        problems = []
        for item in _prefix_diff(full_signals, cut_signals, cut):
            problems.append(f'T={cutoff} 信号 {item}')

        full_trades = _trades_within(full['trades'], cutoff)
        cut_trades = _trades_within(cut_result['trades'], cutoff)
        if full_trades != cut_trades:
            problems += _diff_trades(full_trades, cut_trades, cutoff)

        full_equity = _equity_within(full['equity_curve'], cutoff)
        cut_equity = _equity_within(cut_result['equity_curve'], cutoff)
        if full_equity != cut_equity:
            problems += _diff_equity(full_equity, cut_equity, cutoff)

        assert not problems, _report(strategy.name, cutoff, problems)


def _diff_trades(full: list[tuple], cut: list[tuple], cutoff: date) -> list[str]:
    """把两条成交列表的差异定位到具体日期与字段。"""
    out = []
    if len(full) != len(cut):
        out.append(f'T={cutoff} 成交笔数 全量={len(full)} 截断={len(cut)}')
    for a, b in zip(full, cut, strict=False):
        if a != b:
            for name, x, y in zip(('日期', '代码', '方向', '成交价', '数量'),
                                  a, b, strict=True):
                if x != y:
                    out.append(f'T={cutoff} 成交 {name} 全量={x!r} 截断={y!r}')
            break
    return out


def _diff_equity(full: list[tuple], cut: list[tuple], cutoff: date) -> list[str]:
    """把两条权益曲线的差异定位到具体日期。"""
    out = []
    if len(full) != len(cut):
        out.append(f'T={cutoff} 权益点数 全量={len(full)} 截断={len(cut)}')
    for (day_a, eq_a), (day_b, eq_b) in zip(full, cut, strict=False):
        if day_a != day_b or eq_a != eq_b:
            out.append(f'权益 {day_a} 全量={eq_a!r} 截断={day_b}={eq_b!r}')
            break
    return out


# ---------------------------------------------------------------------------
# 正样本：真实合成行情不得出现前视
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('strategy_cls', SINGLE_ASSET_STRATEGIES, ids=STRATEGY_IDS)
def test_single_asset_backtest_truncation(strategy_cls: type[BaseStrategy]) -> None:
    """单标的完整回测：截断到 T1 后重跑，成交与权益在 T1 及以前必须逐值不变。"""
    _assert_single_invariants(strategy_cls())


def _run_portfolio(panel: dict[str, pl.DataFrame],
                   strategies: dict[str, BaseStrategy] | None = None,
                   portfolio_strategy: Any | None = None) -> dict[str, Any]:
    engine = PortfolioBacktestEngine(panel)
    if strategies:
        engine.set_strategies(strategies)
    if portfolio_strategy is not None:
        engine.set_portfolio_strategy(portfolio_strategy)
    return engine.run_backtest(initial_capital=1_000_000.0)


def test_multi_asset_portfolio_backtest_truncation() -> None:
    """多标的组合（逐票独立策略）：截断后各标的成交与组合权益在 T1 及以前不变。"""
    universe = _factor_universe(n_codes=4)
    strategies = {
        code: MAStrategy(short_window=5, long_window=20) for code in universe}
    dates = universe[next(iter(universe))]['date'].to_list()

    full = _run_portfolio(universe, strategies=strategies)
    assert full['trades'], '多标的组合在合成行情上未产生成交，用例将空转'

    for cut in CUT_INDICES:
        cutoff = dates[cut]
        cut_universe = {
            code: frame.filter(pl.col('date') <= cutoff)
            for code, frame in universe.items()}
        cut_result = _run_portfolio(cut_universe, strategies={
            code: MAStrategy(short_window=5, long_window=20)
            for code in cut_universe})

        problems = _diff_trades(
            _trades_within(full['trades'], cutoff),
            _trades_within(cut_result['trades'], cutoff), cutoff)
        problems += _diff_equity(
            _equity_within(full['equity_curve'], cutoff),
            _equity_within(cut_result['equity_curve'], cutoff), cutoff)
        assert not problems, _report('多标的组合', cutoff, problems)


# ---------------------------------------------------------------------------
# 横截面（截面标准化/排名）层
# ---------------------------------------------------------------------------

class _CrossSectionalZScoreStrategy(BaseStrategy):
    """每调仓日对因子做**当日截面** z-score 标准化，取前 ``top_k`` 等权持有。

    只使用当日横截面（不引用全样本均值/方差）。若实现被改成全样本标准化，
    全量与截断两次运行会在调仓日给出不同入选名单，端到端用例立即失败。
    """

    def __init__(self, factor_col: str = 'cfp_ttm', top_k: int = 3,
                 rebalance_offset: int = 0) -> None:
        super().__init__('xsec-zscore')
        self.factor_col = factor_col
        self.top_k = top_k
        self.params['top_k'] = top_k
        self.params['rebalance_offset'] = rebalance_offset

    def generate_signal(self, row: Any, index: int) -> str:
        return 'hold'

    def generate_signals_vectorized(  # type: ignore[override]
            self, universe: dict[str, pl.DataFrame]) -> dict[str, pl.Series]:
        per_dates: dict[str, list] = {}
        per_factor: dict[str, dict] = {}
        all_dates: set = set()
        for code, frame in universe.items():
            dates = frame['date'].to_list()
            per_dates[code] = dates
            all_dates.update(dates)
            if self.factor_col in frame.columns:
                per_factor[code] = {
                    day: float(value)
                    for day, value in zip(
                        dates, frame[self.factor_col].to_list(), strict=True)
                    if value is not None}
            else:
                per_factor[code] = {}

        signals = {code: ['hold'] * len(dates)
                   for code, dates in per_dates.items()}
        target: set[str] = set()
        for day in _monthly_rebalance_dates(sorted(all_dates),
                                            int(self.params['rebalance_offset'])):
            values = {code: per_factor[code][day]
                      for code in universe if day in per_factor.get(code, {})}
            if not values:
                continue
            arr = np.array(list(values.values()), dtype=float)
            std = float(arr.std())
            mean = float(arr.mean())
            if std > 0:
                z = {code: (value - mean) / std for code, value in values.items()}
            else:  # 截面无离散度：按代码序兜底，仍只依赖当日数据
                z = dict.fromkeys(values, 0.0)
            ranked = sorted(z.items(), key=lambda kv: (-kv[1], kv[0]))
            new_target = {code for code, _ in ranked[:self.top_k]}

            for code in target - new_target:
                _mark(signals, per_dates, code, day, 'sell')
            for code in new_target - target:
                _mark(signals, per_dates, code, day, 'buy')
            target = new_target

        return {code: pl.Series('signal', sigs, dtype=pl.Utf8)
                for code, sigs in signals.items()}


def _mark(signals: dict[str, list[str]], per_dates: dict[str, list],
          code: str, day: Any, value: str) -> None:
    for i, current in enumerate(per_dates[code]):
        if current == day:
            signals[code][i] = value


def _portfolio_signals(panel: dict[str, pl.DataFrame],
                       strategy: BaseStrategy) -> dict[str, list]:
    """走引擎同样的组合级路径：预计算占位列 → 组合策略向量化信号。"""
    prepared = {code: _prepared(frame) for code, frame in panel.items()}
    return {code: series.to_list()
            for code, series in strategy.generate_signals_vectorized(prepared).items()}


def _assert_cross_sectional_invariants(strategy: BaseStrategy) -> None:
    universe = _factor_universe()
    dates = universe[next(iter(universe))]['date'].to_list()

    # 组合级信号优先；仍为每只标的备一份占位策略以触发指标预计算（满足行情契约）
    full = _run_portfolio(
        universe,
        strategies={code: MAStrategy(short_window=5, long_window=20)
                    for code in universe},
        portfolio_strategy=strategy)
    assert full['trades'], '横截面组合在合成行情上未产生成交，用例将空转'
    full_signals = _portfolio_signals(universe, strategy)

    for cut in CUT_INDICES:
        cutoff = dates[cut]
        cut_universe = {
            code: frame.filter(pl.col('date') <= cutoff)
            for code, frame in universe.items()}
        cut_result = _run_portfolio(
            cut_universe,
            strategies={code: MAStrategy(short_window=5, long_window=20)
                        for code in cut_universe},
            portfolio_strategy=strategy)
        cut_signals = _portfolio_signals(cut_universe, strategy)

        problems = []
        for code in universe:
            for item in _prefix_diff(full_signals[code], cut_signals[code], cut):
                problems.append(f'T={cutoff} {code} 信号 {item}')
        problems += _diff_trades(
            _trades_within(full['trades'], cutoff),
            _trades_within(cut_result['trades'], cutoff), cutoff)
        problems += _diff_equity(
            _equity_within(full['equity_curve'], cutoff),
            _equity_within(cut_result['equity_curve'], cutoff), cutoff)
        assert not problems, _report(type(strategy).__name__, cutoff, problems)


def test_cross_sectional_zscore_backtest_truncation() -> None:
    """截面 z-score 标准化 + 真实撮合：截断后入选名单、成交与权益在 T1 及以前不变。"""
    _assert_cross_sectional_invariants(
        _CrossSectionalZScoreStrategy(factor_col='cfp_ttm', top_k=3))


def test_b_topn_backtest_truncation() -> None:
    """项目既有 BTopN 截面排名 + 真实撮合：截断前后 T1 及以前结果逐值一致。"""
    universe = _factor_universe()
    codes = list(universe)
    industries = ['银行', '电子', '医药', '汽车']
    industry_map = {code: industries[i % len(industries)]
                    for i, code in enumerate(codes)}
    strategy = BTopNStrategy(top_n=3, n_industries=len(industries))
    attach_industry_map(strategy, industry_map)
    _assert_cross_sectional_invariants(strategy)


# ---------------------------------------------------------------------------
# 负面对照：护栏必须能捞出前视（证明用例不是永远为真）
# ---------------------------------------------------------------------------

class _FutureThresholdLeak(BaseStrategy):
    """故意用整段最后一行收盘价做阈值（读取未来），必须被成交级比对捞出来。"""

    def __init__(self) -> None:
        super().__init__('future-threshold-leak')

    def generate_signal(self, row: Any, index: int) -> str:
        return 'hold'

    def generate_signals_vectorized(self, df: pl.DataFrame) -> pl.Series:
        threshold = float(df['close'][-1])
        return df.select(
            pl.when(pl.col('close') > threshold)
            .then(pl.lit('buy'))
            .otherwise(pl.lit('sell'))
            .alias('signal')
        ).to_series()


def test_harness_detects_full_sample_leak_in_trades() -> None:
    """护栏自检：读取整段末值的泄漏策略必须让「成交」在 T1 及以前出现差异。"""
    frame = _synthetic_bars(seed=29)
    dates = frame['date'].to_list()
    full = _run_single(frame, _FutureThresholdLeak())

    detected = False
    for cut in CUT_INDICES:
        cutoff = dates[cut]
        cut_result = _run_single(
            frame.filter(pl.col('date') <= cutoff), _FutureThresholdLeak())
        if _trades_within(full['trades'], cutoff) != _trades_within(
                cut_result['trades'], cutoff):
            detected = True
            break
    assert detected, '护栏未识别「整段末值」型前视，端到端用例本身失效'


class _ShiftMinusOneLeak(BaseStrategy):
    """故意用 ``shift(-1)`` 读取未来一根 bar 的信号，必须被信号级比对捞出来。"""

    def __init__(self) -> None:
        super().__init__('shift-1-leak')

    def generate_signal(self, row: Any, index: int) -> str:
        return 'hold'

    def generate_signals_vectorized(self, df: pl.DataFrame) -> pl.Series:
        return df.select(
            pl.when(pl.col('close').shift(-1) > pl.col('close'))
            .then(pl.lit('buy'))
            .otherwise(pl.lit('hold'))
            .alias('signal')
        ).to_series()


def test_harness_detects_shift_minus_one_signal_leak() -> None:
    """护栏自检：``shift(-1)`` 型前视必须在截断末端被判为信号差异。"""
    frame = _monotonic_bars()
    strategy = _ShiftMinusOneLeak()
    full = _single_signals(frame, strategy)
    cut = 50
    cut_signals = _single_signals(frame.filter(
        pl.col('date') <= frame['date'].to_list()[cut]), strategy)
    assert _prefix_diff(full, cut_signals, cut), \
        '护栏未识别 shift(-1) 型前视，信号级比对失效'
