"""回测策略信号截断不变量（防前视偏差护栏）。

核心不变量：把行情「物理截断」到 T 日（只保留 ``date <= T`` 的行）重跑
「引擎指标预计算 → 策略生成信号」，T 及以前的每一根 bar 的信号必须与
全量行情的结果逐值完全相等。

只要策略/预计算里出现任何 `shift(-1)`、居中滚动窗口、全样本标准化、
用未来行做暖机或按整段行数判断的实现，截断后 T 处的信号就会不同，
本测试即失败。它与 ``tests/test_factor_panel_truncation.py``（推荐打分
因子面板）同源，但覆盖的是 ``src/backtest/strategies/`` 回测主链。

覆盖范围（``src/backtest/strategies/`` 下全部可执行的单标的策略）：
    MA / MACD / 均值回归 / 多因子 / 趋势跟踪 / Supertrend /
    多指标共振择时 v1、v2、v3

走的是与回测引擎 ``SignalAssembler`` 完全一致的路径：
``_precompute_indicators(df, strategy)`` → ``strategy.generate_signals_vectorized(df)``。
横截面组合策略 ``BTopNStrategy`` 另起一例：按组合引擎口径一次性喂
``{ts_code: DataFrame}``，比对截断前后的逐标的信号。

数据全部是合成行情（固定随机种子、不含任何真实数据），文件小、运行快，
可在没有本地 ``data/local_store`` 的 CI 空数据环境独立运行。
"""
from __future__ import annotations

from typing import Any, Dict, List, Tuple

import numpy as np
import pandas as pd
import polars as pl
import pytest

from src.backtest.engine.base_engine import BaseBacktestEngine
from src.backtest.strategies.b_topn_strategy import BTopNStrategy, attach_industry_map
from src.backtest.strategies.base_strategy import BaseStrategy
from src.backtest.strategies.ma_strategy import MAStrategy
from src.backtest.strategies.macd_strategy import MACDStrategy
from src.backtest.strategies.mean_reversion_strategy import MeanReversionStrategy
from src.backtest.strategies.multi_factor_strategy import MultiFactorStrategy
from src.backtest.strategies.multi_resonance_timing import MultiResonanceTimingStrategy
from src.backtest.strategies.multi_resonance_timing_v2 import (
    MultiResonanceTimingV2Strategy,
)
from src.backtest.strategies.multi_resonance_timing_v3 import (
    MultiResonanceTimingV3Strategy,
)
from src.backtest.strategies.supertrend_strategy import SupertrendStrategy
from src.backtest.strategies.trend_following_strategy import TrendFollowingStrategy

#: 单标的策略（全部支持无参构造，走引擎预计算 + 向量化信号）
SINGLE_ASSET_STRATEGIES = [
    MAStrategy,
    MACDStrategy,
    MeanReversionStrategy,
    MultiFactorStrategy,
    TrendFollowingStrategy,
    SupertrendStrategy,
    MultiResonanceTimingStrategy,
    MultiResonanceTimingV2Strategy,
    MultiResonanceTimingV3Strategy,
]
STRATEGY_IDS = [cls.__name__ for cls in SINGLE_ASSET_STRATEGIES]

N_BARS = 240
#: 截断时点（行号），覆盖暖机期之后的不同阶段与接近末尾的位置
CUT_INDICES = (80, 150, 210, N_BARS - 2)


def _synthetic_bars(seed: int, n: int = N_BARS) -> pl.DataFrame:
    """构造一段含趋势 / 震荡交替的合成日线（固定 seed，可复现）。

    收益由两条不同周期的正弦漂移叠加小幅噪声产生，使 RSI、MACD、
    Supertrend 与各共振条件都能被触发，而不是整段单边行情导致测试空转。
    """
    rng = np.random.default_rng(seed)
    idx = np.arange(n)
    drift = 0.0009 * np.sin(2 * np.pi * idx / 34) + 0.0005 * np.sin(2 * np.pi * idx / 11)
    close = 20.0 * np.exp(np.cumsum(drift + rng.normal(0.0, 0.012, n)))
    open_ = close * (1 + rng.normal(0.0, 0.004, n))
    high = np.maximum(open_, close) * (1 + rng.uniform(0.0, 0.01, n))
    low = np.minimum(open_, close) * (1 - rng.uniform(0.0, 0.01, n))
    volume = rng.uniform(1e5, 1e6, n)
    dates = pd.bdate_range('2022-01-03', periods=n)
    return pl.DataFrame({
        'date': dates,
        'open': open_,
        'high': high,
        'low': low,
        'close': close,
        'volume': volume,
    }).with_columns(pl.col('date').cast(pl.Date))


def _signals(frame: pl.DataFrame, strategy: BaseStrategy) -> List[Any]:
    """走与引擎 SignalAssembler 相同的路径：预计算指标 → 向量化信号。"""
    engine = BaseBacktestEngine.__new__(BaseBacktestEngine)
    prepared = engine._precompute_indicators(frame, strategy)
    return strategy.generate_signals_vectorized(prepared).to_list()


def _prefix_diff(full: List[Any], cut: List[Any], end: int) -> List[str]:
    """比对全量信号前 ``end+1`` 根与截断信号是否逐值相等。"""
    if len(cut) != end + 1:
        return [f'截断信号长度 {len(cut)} != {end + 1}']
    diffs = []
    for i, (a, b) in enumerate(zip(full[:end + 1], cut, strict=True)):
        if a != b:
            diffs.append(f'第 {i} 根 全量={a!r} 截断={b!r}')
    return diffs


def _is_active(signal: Any) -> bool:
    """信号是否为一次真实动作（非 hold / 非 None）。"""
    return signal is not None and signal != 'hold'


@pytest.mark.parametrize('strategy_cls', SINGLE_ASSET_STRATEGIES, ids=STRATEGY_IDS)
def test_single_asset_strategy_signal_truncation(strategy_cls: type[BaseStrategy]) -> None:
    """单标的策略：截断到 T 日后重算，T 及以前信号必须逐值不变。"""
    frame = _synthetic_bars(seed=29)
    strategy = strategy_cls()
    full = _signals(frame, strategy)
    assert any(_is_active(sig) for sig in full), \
        f'{strategy_cls.__name__} 在合成行情上未触发任何信号，截断测试将空转'

    dates = frame['date'].to_list()
    problems: List[str] = []
    for t in CUT_INDICES:
        cut = _signals(frame.head(t + 1), strategy)
        problems += [f'T={dates[t]} {item}' for item in _prefix_diff(full, cut, t)]
    assert not problems, (
        f'{strategy_cls.__name__} 截断前后信号不一致（疑似前视）：\n'
        + '\n'.join(problems[:20])
    )


def _b_topn_universe(n: int = 150) -> Tuple[Dict[str, pl.DataFrame], Dict[str, str]]:
    """构造横截面组合测试的合成行情（4 个行业 × 2 只，含随时间变化的 B 值）。"""
    codes = [f'60000{i}.SH' for i in range(8)]
    industries = ['银行', '电子', '医药', '汽车']
    universe: Dict[str, pl.DataFrame] = {}
    idx = np.arange(n)
    for i, code in enumerate(codes):
        frame = _synthetic_bars(seed=800 + i, n=n)
        # B 值（cfp_ttm）：按标的错开相位、随日期缓慢变化，使排名与调仓换手都非空
        cfp = 0.10 + 0.01 * i + 0.002 * idx * (1 if i % 2 == 0 else -1)
        universe[code] = frame.with_columns(
            pl.Series('cfp_ttm', cfp, dtype=pl.Float64)
        )
    industry_map = {code: industries[i % len(industries)] for i, code in enumerate(codes)}
    return universe, industry_map


@pytest.mark.xfail(
    strict=False,
    reason=(
        'BTopN 现有实现违反截断不变量：_monthly_rebalance_dates 返回 set，'
        'generate_signals_vectorized 以「for day in rebalance_dates」按集合哈希序'
        '而非日期序推进 target_tracker，增删未来调仓日会改变历史买入/卖出记账。'
        '本次只加护栏不改策略逻辑；待改为对调仓日排序后删除本标记。'
    ),
)
def test_b_topn_universe_signal_truncation() -> None:
    """横截面 BTopN：截断到 T 日后重算，各标的 T 及以前信号必须逐值不变。

    调仓日列表本身在截断前后一致（默认 ``rebalance_offset=0`` 取每月最早一根
    bar），但当前实现把调仓日放进 ``set`` 后按集合哈希序遍历，``target_tracker``
    的买入/卖出记账随遍历顺序变化，于是增删未来调仓日会改写历史信号。本用例
    以 xfail 登记该已知违反，根因见上方标记；修好后删除 xfail 即为正式护栏。
    """
    universe, industry_map = _b_topn_universe()
    history = dict(universe)
    strategy = BTopNStrategy(top_n=3, n_industries=len(set(industry_map.values())))
    attach_industry_map(strategy, industry_map)

    full = strategy.generate_signals_vectorized(history)
    assert any(sig != 'hold' for sigs in full.values() for sig in sigs), \
        '合成行情未产生任何调仓信号，截断测试将空转'

    dates = sorted(next(iter(history.values()))['date'].to_list())
    problems: List[str] = []
    for t in (60, 100, len(dates) - 2):
        cut_universe = {
            code: frame.filter(pl.col('date') <= dates[t])
            for code, frame in history.items()
        }
        cut = strategy.generate_signals_vectorized(cut_universe)
        for code in history:
            problems += [
                f'T={dates[t]} {code} {item}'
                for item in _prefix_diff(full[code].to_list(), cut[code].to_list(), t)
            ]
    assert not problems, (
        'BTopN 截断前后信号不一致（疑似前视）：\n' + '\n'.join(problems[:20])
    )


class _ShiftMinusOneLeak(BaseStrategy):
    """负面对照：故意用 ``shift(-1)`` 读取未来一根 bar，必须被护栏识别。"""

    def __init__(self) -> None:
        super().__init__('shift(-1) 泄漏对照')

    def generate_signal(self, row: Dict[str, Any], index: int) -> str:
        return 'hold'

    def generate_signals_vectorized(self, df: pl.DataFrame) -> pl.Series:
        return df.select(
            pl.when(pl.col('close').shift(-1) > pl.col('close'))
              .then(pl.lit('buy'))
              .otherwise(pl.lit('hold'))
              .alias('signal')
        ).to_series()


def _monotonic_bars(n: int = 60) -> pl.DataFrame:
    """单调上涨序列：保证 shift(-1) 在截断末端必然与全量不同。"""
    close = np.arange(1.0, n + 1.0)
    dates = pd.bdate_range('2023-01-02', periods=n).values
    return pl.DataFrame({
        'date': dates,
        'open': close,
        'high': close * 1.01,
        'low': close * 0.99,
        'close': close,
        'volume': np.full(n, 1_000_000.0),
    }).with_columns(pl.col('date').cast(pl.Date))


def test_harness_detects_shift_minus_one_leak() -> None:
    """护栏自检：``shift(-1)`` 型前视必须被比对逻辑判为不一致。"""
    frame = _monotonic_bars()
    strategy = _ShiftMinusOneLeak()
    full = _signals(frame, strategy)
    t = 40
    cut = _signals(frame.head(t + 1), strategy)
    assert _prefix_diff(full, cut, t), '护栏未识别 shift(-1) 前视，测试本身失效'
