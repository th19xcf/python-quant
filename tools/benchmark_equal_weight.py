#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 无稳定 CLI 契约（内部计算 / 研究模块），只读运行；不纳入 mypy 与冒烟门禁
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""判决基准：同期同池等权全市场（``equal_weight_all_market`` + ``total_return``）。

口径唯一出处：`docs/决策登记_基准口径与优化器开关_2026-12-24.md` §1.2。本工具
是该基准在仓库内的唯一实现，供 L3 判决链复现「全样本 2010-01-12~2026-10-27、
195 期、年化 8.48%」：

- 再平衡：每 ``step`` 个交易日一期（默认 ``step = horizon``，即 21），信号日 t
  收盘出信号，**t+1 开盘买入 / t+h+1 开盘卖出**（``open[t+h+1] / open[t+1] - 1``）；
- 价格：``open`` 已乘 ``hfq_factor``（后复权、分红再投），毛收益、不扣基准换手成本；
- 股票池：剔 ST（``meta/st/st_intervals.parquet`` 按日区间，区间含首尾）、
  上市满 60 个交易日、``volume > 0 & close > 0``（停牌/无价）、退市日及以后剔除；
- 门槛：信号日有效股数 ≥100 的调仓日才计入（不足的整期跳过，不做补齐）；
- 年化：252 交易日轴，``(1+累计)^(252/(K×horizon)) - 1``。

``--step`` 与 ``--horizon`` 解耦是为让因子探索层（``evaluate_all`` 默认 step=h=20）
能生成同 step/h 的基准网格：默认值不变（21/21），既有 195 期结果逐位不变；
``step != horizon`` 时逐期收益区间重叠或留空，年化仍按 ``horizon`` 折算，只用于
同网格对标的诊断用途。

``LOAD_START`` 与 ``--start`` 的关系：

- 常量 ``LOAD_START = 2008-12-01`` 是**面板起读日**的默认值，只为让再平衡网格有
  足够相位、并能算出「上市满 60 日」；它同时决定 ``--sample-start`` 的默认值
  来源。判决样本起点由 ``SAMPLE_START = 2010-01-01`` 单独控制。
- ``--start`` 同时覆盖这两处：给定 ``--start D`` 时面板从 ``D`` 起读，
  ``--sample-start`` 缺省也随之取 ``D``；显式给 ``--sample-start`` 时以它为准。
  故 ``--start 2005-01-04 --step 21 --horizon 21`` 即「2005-01-04 起算的同一口径」。
- ``--load-start`` 只覆盖**面板起读日**，不动 ``--sample-start`` 的缺省值：
  ``--load-start 2005-01-04`` 得到「2005 起读、2010 起算」，网格相位靠前但判决
  样本不变；与 ``--start`` 同给时面板起读日取 ``--load-start``。
- 不传 ``--start`` / ``--load-start`` 时不触碰任何默认值，输出与既有 195 期结果
  逐位一致（回归用例 ``test_default_start_keeps_legacy_window`` 守着
  ``resolve_start`` 的返回值）。

``--daily``：把判决基准展开成逐日净值正式产物（口径定版见
``work/等权基准逐日净值_结论_2026-12-27.md``）：期内成分固定、权重 buy-and-hold
自然漂移（不每日重置等权）；买点 ``t+1`` 与卖点 ``t+h+1`` 用后复权 ``open``、期内
中间日 ``t+2..t+h`` 用后复权 ``close`` 标记；期终结转强制取判决序列的期收益，故
逐日净值在每个 ``t+h+1`` 与 21 日序列逐点吻合。指标定义唯一出处是
:func:`risk_metrics`。**不传 ``--daily`` 时输出逐位不变**，判据位仍是 195 期 /
21 日 / 8.4781%。

用法::

    .venv\\Scripts\\python.exe tools/benchmark_equal_weight.py
    .venv\\Scripts\\python.exe tools/benchmark_equal_weight.py --json work/bench.json
    .venv\\Scripts\\python.exe tools/benchmark_equal_weight.py --daily --json work/bench.json
    .venv\\Scripts\\python.exe tools/benchmark_equal_weight.py --step 20 --horizon 20
    .venv\\Scripts\\python.exe tools/benchmark_equal_weight.py --start 2005-01-04
    .venv\\Scripts\\python.exe tools/benchmark_equal_weight.py --load-start 2005-01-04
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.advice.data import LocalPanelLoader  # noqa: E402
from src.data.local_store.store import LocalQuoteStore  # noqa: E402
from src.quant.factor_lib.evaluate import forward_returns  # noqa: E402

STORE = ROOT / 'data' / 'local_store'
#: 再平衡间隔（交易日）与年化轴
HORIZON = 21
TRADING_DAYS = 252.0
#: 面板起读日：早于样本起点，保证再平衡网格相位与「上市满 60 日」可算
LOAD_START = date(2008, 12, 1)
#: 判决样本起点（此前调仓日不计入）
SAMPLE_START = date(2010, 1, 1)
#: 上市满 60 个交易日才纳入；信号日有效股数下限
MIN_LISTED_DAYS = 60
MIN_NAMES = 100
#: 逐日产物的 Beta 参照指数（中证全指；不在库时自动跳过）
BETA_INDEX = '000985.SH'


def resolve_start(start: str | None = None,
                  sample_start: str | None = None,
                  load_start: str | None = None) -> tuple[date, date]:
    """把 ``--start`` / ``--sample-start`` / ``--load-start`` 解析成
    「面板起读日 + 判决样本起点」。

    缺省（三者都未给）时返回 ``(LOAD_START, SAMPLE_START)``，即 2008-12-01 /
    2010-01-01，与引入 ``--start`` 之前的硬编码行为逐位一致；只给 ``--start D``
    时样本起点跟随 ``D``；显式 ``--sample-start`` 优先。

    ``--load-start D`` 只抬起面板起读日、不改样本起点缺省值（前延到 2005 起读
    但判决样本仍从 2010 起算时用）；它与 ``--start`` 同时给出时，面板起读日取
    ``--load-start``，样本起点缺省仍跟随 ``--start``。
    """
    if load_start:
        load_start_date = date.fromisoformat(load_start)
    elif start:
        load_start_date = date.fromisoformat(start)
    else:
        load_start_date = LOAD_START
    if sample_start:
        sample = date.fromisoformat(sample_start)
    elif start:
        sample = date.fromisoformat(start)
    else:
        sample = SAMPLE_START
    if sample < load_start_date:
        raise ValueError(f'样本起点早于面板起读日：sample_start={sample} '
                         f'load_start={load_start_date}')
    return load_start_date, sample


def _calendar_index(calendar: list, values: pl.Series, default: int) -> np.ndarray:
    """把日期列映射到交易日历下标；空值取 ``default``。"""
    arr = np.array(calendar, dtype='datetime64[D]')
    raw = values.to_numpy().astype('datetime64[D]')
    idx = np.searchsorted(arr, raw)
    return np.where(values.is_null().to_numpy(), default, idx).astype(np.int64)


def _st_keys(calendar: list, st_intervals: pl.DataFrame) -> pl.DataFrame:
    """把 ST 区间展开成 ``(ts_code, cal_idx)`` 集合（区间含首尾）。"""
    arr = np.array(calendar, dtype='datetime64[D]')
    codes: list[np.ndarray] = []
    idxs: list[np.ndarray] = []
    for row in st_intervals.select(['ts_code', 'start_date', 'end_date']).iter_rows(
            named=True):
        lo = int(np.searchsorted(arr, np.datetime64(row['start_date'], 'D')))
        end = row['end_date']
        hi = (len(calendar) if end is None
              else int(np.searchsorted(arr, np.datetime64(end, 'D'), side='right')))
        if hi <= lo:
            continue
        codes.append(np.full(hi - lo, row['ts_code'], dtype=object))
        idxs.append(np.arange(lo, hi, dtype=np.int64))
    if not codes:
        return pl.DataFrame(schema={'ts_code': pl.String, 'cal_idx': pl.Int64})
    return pl.DataFrame({
        'ts_code': np.concatenate(codes),
        'cal_idx': np.concatenate(idxs),
    }).with_columns(pl.col('ts_code').cast(pl.String))


def _annualize(cumulative: float, periods: int, horizon: int) -> float:
    """252 交易日轴年化；累计收益 ≤ -1 或期数为 0 时返回 NaN。"""
    years = periods * horizon / TRADING_DAYS
    if periods <= 0 or years <= 0 or not np.isfinite(cumulative) or cumulative <= -1.0:
        return float('nan')
    return float((1.0 + cumulative) ** (1.0 / years) - 1.0)


def _grid(calendar: list, step: int, horizon: int) -> list:
    """调仓网格：末尾留足 ``horizon+1`` 日后按 ``step`` 等间隔取。

    ``step == horizon`` 时与 ``evaluate.rebalance_dates(panel, horizon)`` 逐位相同；
    ``step != horizon`` 时步长与持有期解耦（因子探索层同网格对标用）。
    """
    if len(calendar) <= horizon + 1:
        return []
    return calendar[: -(horizon + 1)][::step]


def benchmark_panel(
    panel: pl.DataFrame,
    basic: pl.DataFrame,
    st_intervals: pl.DataFrame | None,
    *,
    horizon: int = HORIZON,
    step: int | None = None,
    sample_start: date = SAMPLE_START,
    min_names: int = MIN_NAMES,
    min_listed_days: int = MIN_LISTED_DAYS,
) -> pl.DataFrame:
    """按判决口径筛出「调仓日 × 有效标的 × 远期收益」明细（逐期等权前的一步）。

    Args:
        panel: 行情面板，须含 ``date`` / ``ts_code`` / ``open`` / ``close`` /
            ``volume``；``open`` 为后复权价（已乘 ``hfq_factor``）。
        basic: 标的生命周期，须含 ``ts_code`` / ``list_date`` / ``delist_date``。
        st_intervals: ST 区间 ``ts_code`` / ``start_date`` / ``end_date``；
            ``end_date`` 为空表示至今，传 ``None`` 表示不做 ST 剔除。
        horizon: 持有期（交易日），远期收益 = ``open[t+h+1]/open[t+1]-1``。
        step: 再平衡步长（交易日）；``None`` 表示与 ``horizon`` 相同（默认口径）。
        sample_start: 样本起点（含），此前调仓日剔除。
        min_names: 信号日有效股数下限，不足的调仓日整期跳过。
        min_listed_days: 上市满多少交易日才纳入。

    Returns:
        ``date`` / ``ts_code`` / ``fwd`` / ``cal_idx`` 四列，已按全部口径过滤。
    """
    if horizon < 1 or (step is not None and step < 1):
        raise ValueError(f'step/horizon 必须是正整数：step={step!r} horizon={horizon!r}')
    step_value = horizon if step is None else int(step)
    calendar = panel['date'].unique().sort().to_list()
    rebal = _grid(calendar, step_value, horizon)
    if not rebal:
        raise ValueError(f'调仓日不足：交易日 {len(calendar)} 个、horizon={horizon}')

    fwd = forward_returns(panel.select(['date', 'ts_code', 'open']), horizon)
    frame = (
        panel.filter(pl.col('date').is_in(rebal))
        .select(['date', 'ts_code', 'open', 'close', 'volume'])
        .join(fwd, on=['date', 'ts_code'], how='left')
        .filter(pl.col('fwd').is_finite())
        .join(pl.DataFrame({'date': calendar,
                            'cal_idx': list(range(len(calendar)))}),
              on='date', how='left')
    )

    life = basic.select(['ts_code', 'list_date', 'delist_date']).unique(
        subset=['ts_code'], keep='first')
    # 上市序号必须取「真实上市日」，不能因面板截断被夹到 0：面板起点前已上市的
    # 存量股，list_date 早于 calendar[0]，searchsorted 只能返回 0，会把它们误判为
    # 「面板起点上市」再白等 min_listed_days 期，导致面板起点后若干期被整期跳过。
    # 故对「被夹到 0 且真实上市日早于面板起点」的标的记 ``_prelisted``，直接视为
    # 已满上市门槛（其真实上市日距面板起点至少早一个交易日）。
    cal = np.array(calendar, dtype='datetime64[D]')
    raw_list = life['list_date'].to_numpy().astype('datetime64[D]')
    prelisted = np.where(life['list_date'].is_null().to_numpy(), False,
                         raw_list < cal[0])
    life = life.with_columns([
        pl.Series('list_idx', _calendar_index(calendar, life['list_date'], 0)),
        pl.Series('delist_idx',
                  _calendar_index(calendar, life['delist_date'], len(calendar))),
        pl.Series('_prelisted', prelisted),
    ]).drop(['list_date', 'delist_date'])
    frame = frame.join(life, on='ts_code', how='left')

    frame = frame.filter(
        (pl.col('cal_idx') >= pl.col('list_idx') + min_listed_days)
        | pl.col('_prelisted'),
        pl.col('cal_idx') < pl.col('delist_idx'),
        pl.col('volume') > 0,
        pl.col('close') > 0,
    )
    if st_intervals is not None and st_intervals.height:
        frame = frame.join(
            _st_keys(calendar, st_intervals).with_columns(
                pl.lit(True).alias('_st')),
            on=['ts_code', 'cal_idx'], how='left').filter(
            pl.col('_st').is_null()).drop('_st')

    counts = frame.group_by('date').len().rename({'len': '_n'})
    frame = frame.join(counts, on='date', how='left').filter(
        pl.col('_n') >= min_names).drop('_n')
    return frame.filter(pl.col('date') >= pl.lit(sample_start)).drop('_prelisted')


def equal_weight_benchmark(
    panel: pl.DataFrame,
    basic: pl.DataFrame,
    st_intervals: pl.DataFrame | None,
    **kwargs,
) -> dict[str, object]:
    """同期同池等权基准：逐期收益、累计净值、年化、期数、起止日。"""
    horizon = int(kwargs.get('horizon', HORIZON))
    step = kwargs.get('step')
    step_value = horizon if step is None else int(step)
    frame = benchmark_panel(panel, basic, st_intervals, **kwargs)
    series = (frame.group_by('date').agg(
        pl.col('fwd').mean().alias('ret'),
        pl.len().alias('n')).sort('date'))
    dates = [str(value)[:10] for value in series['date'].to_list()]
    rets = series['ret'].to_numpy().astype(float)
    counts = series['n'].to_numpy().astype(int)
    nav = np.cumprod(1.0 + rets) if rets.size else np.array([], dtype=float)
    cumulative = float(nav[-1] - 1.0) if nav.size else 0.0
    return {
        'benchmark': 'equal_weight_all_market:total_return',
        'step': step_value,
        'horizon': horizon,
        'K': int(rets.size),
        'start': dates[0] if dates else None,
        'end': dates[-1] if dates else None,
        'annualized_return': _annualize(cumulative, int(rets.size), horizon),
        'cumulative_return': cumulative,
        'cumulative_nav': float(nav[-1]) if nav.size else 1.0,
        'periods': [
            {'date': d, 'n': int(n), 'return': float(r), 'nav': float(v)}
            for d, n, r, v in zip(dates, counts, rets, nav, strict=True)
        ],
    }


def _ffill_down(matrix: np.ndarray) -> np.ndarray:
    """按期内存量标记价向下前向填充（停牌日权重冻结在最近一次可得价）。"""
    out = matrix.copy()
    for i in range(1, out.shape[0]):
        missing = ~np.isfinite(out[i])
        out[i][missing] = out[i - 1][missing]
    return out


def period_path(price: np.ndarray,
                close: np.ndarray,
                row: int,
                cols: np.ndarray,
                horizon: int) -> tuple[np.ndarray, np.ndarray, np.ndarray, int, int]:
    """单期逐日净值比（buy-and-hold，期内不重置等权）。

    Args:
        price: 「交易日 × 标的」后复权 ``open`` 矩阵（``NaN`` 表示当日无价）。
        close: 同形状的后复权 ``close`` 矩阵。
        row: 信号日在交易日轴上的下标，买点 ``row+1``、卖点 ``row+horizon+1``。
        cols: 当期成分标的的列下标。
        horizon: 持有期（交易日）。

    Returns:
        ``(ratio, kept, raw, dropped, ffill_cells)``。``ratio`` 是该期 ``horizon+1``
        个标记点的等权净值比（首点恒为 1）；``kept`` 为买入日有价、实际留在组合里的
        列下标；``raw`` 是未填充的标记价矩阵；``dropped`` 为买入日无价被剔除的标的数；
        ``ffill_cells`` 为期内被前向填充的「标的-日」数。
    """
    buy, sell = row + 1, row + horizon + 1
    entry = price[buy][cols]
    keep = np.isfinite(entry)
    kept = cols[keep]
    raw = np.empty((horizon + 1, kept.size), dtype=float)
    raw[0] = entry[keep]
    raw[1:horizon] = close[buy + 1:sell][:, kept]
    raw[horizon] = price[sell][kept]
    filled = _ffill_down(raw)
    ratio = (filled / filled[0]).mean(axis=1)
    return ratio, kept, raw, int((~keep).sum()), int(np.isnan(raw[1:]).sum())


def risk_metrics(rets, dates, step: int = 1) -> dict:
    """对一串收益序列算全套风险指标（日频 ``step=1``、期频 ``step=horizon``）。

    指标定义唯一出处（别处不得另写一套）：

    - ``cagr``：``nav[-1] ** (252 / (N * step)) - 1``，``nav = cumprod(1 + r)``；
    - ``vol_ann``：``r.std(ddof=1) * sqrt(252 / step)``；
    - ``sharpe``：``cagr / vol_ann``（几何口径）；``sharpe_arith`` 为
      ``r.mean() * (252 / step) / vol_ann``（算术口径，仅作对照）；
    - ``mdd``：``min(nav / cummax - 1)``，峰值序列含起点 1.0（故恒 ≤ 0）；
    - ``calmar``：``cagr / abs(mdd)``；
    - ``longest_under_trading_days``：净值严格低于历史峰值的最长连续观测数乘
      ``step``（日频即交易日数）；
    - ``mdd_recovery_trading_days``：自谷底恢复到前高所需观测数乘 ``step``，
      未修复为 ``None``；``mdd_trough_date`` 为谷底日期；
    - ``yearly``：按 ``dates`` 的年份切分，年内收益复利（首年以净值 1.0 起算）。
    """
    r = np.asarray(rets, dtype=float)
    nav = np.cumprod(1.0 + r)
    n = r.size
    cagr = float(nav[-1] ** (TRADING_DAYS / (n * step)) - 1.0) if n else float('nan')
    vol = float(r.std(ddof=1) * np.sqrt(TRADING_DAYS / step)) if n > 1 else float('nan')
    sharpe = cagr / vol if vol else float('nan')
    sharpe_arith = (float(r.mean() * (TRADING_DAYS / step) / vol)
                    if vol else float('nan'))
    peak = np.maximum.accumulate(np.concatenate(([1.0], nav)))[1:]
    deficit = nav / peak - 1.0 if n else np.array([], dtype=float)
    mdd = float(deficit.min()) if n else float('nan')
    calmar = cagr / abs(mdd) if mdd else float('nan')
    under = nav < peak
    longest = cur = 0
    for flag in under:
        cur = cur + 1 if flag else 0
        longest = max(longest, cur)
    trough = int(np.argmin(deficit)) if n else 0
    recover = None
    if n:
        for j in range(trough + 1, n):
            if nav[j] >= peak[trough]:
                recover = j
                break
    yearly: dict[str, float] = {}
    prev_last, prev_year = 1.0, None
    for i, d in enumerate(dates):
        year = str(d)[:4]
        if prev_year is not None and year != prev_year:
            yearly[prev_year] = nav[i - 1] / prev_last - 1.0
            prev_last = nav[i - 1]
        prev_year = year
    if prev_year is not None and n:
        yearly[prev_year] = nav[-1] / prev_last - 1.0
    return {
        'N': int(n), 'step': int(step), 'cagr': cagr,
        'mdd': mdd, 'vol_ann': vol, 'sharpe': sharpe,
        'sharpe_arith': sharpe_arith, 'calmar': calmar,
        'nav_end': float(nav[-1]) if n else float('nan'),
        'longest_under_obs': int(longest),
        'longest_under_trading_days': int(longest * step),
        'mdd_trough_date': str(dates[trough]) if n else None,
        'mdd_recovery_trading_days': int((recover - trough) * step)
        if recover is not None else None,
        'mdd_recovered': recover is not None,
        'yearly': yearly,
    }


def beta_vs_index(rets, dates, index_code: str = BETA_INDEX,
                  min_pairs: int = 200) -> dict:
    """对指数（默认中证全指 ``000985.SH``）算 Beta 与相关系数。

    两边都用同一日历日的简单日收益；指数不在库、读取失败或有效配对不足
    ``min_pairs`` 时返回 ``beta=None`` 并在 ``skipped`` 说明原因，不抛错。
    """
    out: dict[str, object] = {'index': index_code, 'beta': None, 'corr': None,
                              'n_days': 0}
    try:
        store = LocalQuoteStore(STORE, enabled=True)
        idx = store.read_file('index', index_code).select(['date', 'close'])
    except Exception as exc:  # noqa: BLE001 - 指数缺失不应打断逐日产物
        out['skipped'] = f'{type(exc).__name__}: {exc}'
        return out
    idx = idx.sort('date').with_columns(
        (pl.col('close') / pl.col('close').shift(1) - 1.0).alias('idx_ret'))
    mapping = {str(d)[:10]: float(v) for d, v in
               zip(idx['date'].to_list(), idx['idx_ret'].to_list(), strict=True)
               if v is not None}
    pairs = [(float(a), mapping[d]) for a, d in zip(rets, dates, strict=True)
             if d in mapping]
    if len(pairs) < min_pairs:
        out['skipped'] = f'有效配对 {len(pairs)} 个 < {min_pairs}'
        return out
    a = np.array([item[0] for item in pairs])
    b = np.array([item[1] for item in pairs])
    out.update({'beta': float(np.cov(a, b)[0, 1] / b.var(ddof=1)),
                'corr': float(np.corrcoef(a, b)[0, 1]),
                'n_days': len(pairs)})
    return out


def daily_nav_series(panel: pl.DataFrame,
                     basic: pl.DataFrame,
                     st_intervals: pl.DataFrame | None,
                     *,
                     result: dict | None = None,
                     index_code: str = BETA_INDEX,
                     **kwargs) -> dict:
    """把判决基准展开成逐日净值序列 + 全套指标（``--daily`` 的唯一实现）。

    口径定版：``work/等权基准逐日净值_结论_2026-12-27.md``。成分、过滤、买点卖点、
    复权全部复用 :func:`benchmark_panel` / :func:`equal_weight_benchmark`；本函数
    只新增「期内逐日估值」与指标汇总。关键性质：

    - 期内成分固定、权重 buy-and-hold 自然漂移，**不做每日重置等权**；
    - 期终结转强制取判决序列的期收益（``fwd``，停牌隐式顺延），故逐日净值在每个
      ``t+h+1`` 与 21 日序列逐点吻合（``selfcheck.endpoint_max_rel_gap``）；
    - 逐日轴长度 = ``K * horizon``，与期轴 ``K * horizon / 252`` 年等价。

    Args:
        panel / basic / st_intervals: 同 :func:`benchmark_panel`。
        result: 已算好的 :func:`equal_weight_benchmark` 结果，传入可省一次全量筛选。
        index_code: 算 Beta 的指数代码；不在库时自动跳过并说明。
        **kwargs: 透传 ``horizon`` / ``step`` / ``sample_start`` / ``min_names`` /
            ``min_listed_days``；``--daily`` 要求 ``step == horizon``（期区间必须连续）。

    Returns:
        含 ``axis_days`` / ``metrics`` / ``sampled_metrics`` / ``selfcheck`` /
        ``turnover_mean_per_period`` / ``beta`` / ``diagnostics`` / ``series`` 的字典。
    """
    horizon = int(kwargs.get('horizon', HORIZON))
    step = kwargs.get('step')
    if step is not None and int(step) != horizon:
        raise ValueError(f'--daily 要求 step == horizon（当前 step={step} '
                         f'horizon={horizon}）：期收益区间不连续，拼不出逐日轴')
    if result is None:
        result = equal_weight_benchmark(panel, basic, st_intervals, **kwargs)
    members = benchmark_panel(panel, basic, st_intervals, **kwargs)

    dates = panel['date'].unique().sort().to_list()
    codes = panel['ts_code'].unique().sort().to_list()
    grid = (panel.select(['date', 'ts_code', 'open', 'close'])
            .join(pl.DataFrame({'date': dates,
                                '_di': np.arange(len(dates), dtype=np.int64)}),
                  on='date')
            .join(pl.DataFrame({'ts_code': codes,
                                '_ci': np.arange(len(codes), dtype=np.int64)}),
                  on='ts_code'))
    rows_i = grid['_di'].to_numpy()
    cols_i = grid['_ci'].to_numpy()
    price = np.full((len(dates), len(codes)), np.nan)
    close = np.full((len(dates), len(codes)), np.nan)
    price[rows_i, cols_i] = grid['open'].to_numpy().astype(float)
    close[rows_i, cols_i] = grid['close'].to_numpy().astype(float)
    didx = {d: i for i, d in enumerate(dates)}
    cidx = {code: i for i, code in enumerate(codes)}
    hold = {str(row['date'])[:10]: row['ts_code']
            for row in members.group_by('date', maintain_order=True)
            .agg(pl.col('ts_code')).iter_rows(named=True)}

    periods = result['periods']
    p_dates = [str(item['date'])[:10] for item in periods]
    p_rets = np.array([float(item['return']) for item in periods], dtype=float)
    p_nav = np.array([float(item['nav']) for item in periods], dtype=float)
    daily_rets: list[float] = []
    daily_dates: list[str] = []
    period_end: list[str] = []
    drift_weights: list[dict[str, float]] = []
    hold_sets: list[set[str]] = []
    dropped = ffill_cells = sell_missing = 0
    settle_gap = 0.0
    for p_date, target in zip(p_dates, p_rets, strict=True):
        row = didx[date.fromisoformat(p_date)]
        cols = np.array([cidx[code] for code in hold[p_date]], dtype=np.int64)
        ratio, kept, raw, n_dropped, n_ffill = period_path(
            price, close, row, cols, horizon)
        dropped += n_dropped
        ffill_cells += n_ffill
        sell_missing += int((~np.isfinite(raw[-1])).sum())
        settle_gap = max(settle_gap, abs(float(ratio[-1]) - (1.0 + float(target))))
        ratio = ratio.copy()
        ratio[-1] = 1.0 + float(target)
        daily_rets.extend((ratio[1:] / ratio[:-1] - 1.0).tolist())
        daily_dates.extend(str(v)[:10] for v in dates[row + 2:row + horizon + 2])
        period_end.append(str(dates[row + horizon + 1])[:10])
        weights = np.where(np.isfinite(raw[-1]), raw[-1] / raw[0], np.nan)
        weights = np.nan_to_num(weights, nan=1.0)
        weights = weights / weights.sum()
        drift_weights.append({str(codes[j]): float(v)
                              for j, v in zip(kept, weights, strict=True)})
        hold_sets.append({str(codes[j]) for j in kept})

    turns = []
    for k in range(len(drift_weights) - 1):
        drift = drift_weights[k]
        target_set = hold_sets[k + 1]
        equal = 1.0 / len(target_set)
        turns.append(0.5 * sum(abs((equal if c in target_set else 0.0)
                                   - drift.get(c, 0.0))
                               for c in set(drift) | target_set))

    nav = np.cumprod(1.0 + np.asarray(daily_rets, dtype=float))
    if p_rets.size:
        idx_end = np.cumsum([horizon] * p_rets.size) - 1
        gap = float(np.max(np.abs(nav[idx_end] / p_nav - 1.0)))
    else:
        gap = float('nan')
    daily = risk_metrics(daily_rets, daily_dates, 1)
    sampled = risk_metrics(p_rets, period_end, horizon)
    return {
        'axis_days': int(len(daily_rets)),
        'metrics': daily,
        'sampled_metrics': sampled,
        'selfcheck': {
            'endpoint_max_rel_gap': gap,
            'endpoint_tol': 1e-9,
            'endpoint_pass': bool(np.isfinite(gap) and gap <= 1e-9),
            'sampled_annual': float(sampled['cagr']),
            'daily_annual': float(daily['cagr']),
            'axis_equal': bool(np.isfinite(gap)
                               and abs(daily['cagr'] - sampled['cagr']) < 1e-12),
        },
        'turnover_mean_per_period': float(np.mean(turns)) if turns else None,
        'beta': beta_vs_index(daily_rets, daily_dates, index_code),
        'diagnostics': {'dropped_buyday': dropped, 'ffill_cells': ffill_cells,
                        'sell_missing': sell_missing,
                        'max_endpoint_settlement_gap': settle_gap},
        'series': [{'date': d, 'nav': float(v), 'ret': float(r)}
                   for d, v, r in zip(daily_dates, nav, daily_rets, strict=True)],
    }


def load_panel(load_start: date = LOAD_START,
               load_end: date | None = None) -> tuple[pl.DataFrame, pl.DataFrame,
                                                      pl.DataFrame]:
    """从本地列存读全市场行情面板 + 名录 + ST 区间。"""
    store = LocalQuoteStore(STORE, enabled=True)
    codes = store.codes('stock')
    if not codes:
        raise SystemExit(f'行情目录无 stock 标的：{STORE}')
    loader = LocalPanelLoader(config=None, store=store, min_rows=1)
    panel, _report = loader.load(codes, load_start, load_end)
    if panel.is_empty():
        raise SystemExit('行情面板为空')
    basic = pl.read_parquet(STORE / 'meta' / 'stock_basic.parquet')
    st_path = STORE / 'meta' / 'st' / 'st_intervals.parquet'
    st_intervals = pl.read_parquet(st_path) if st_path.is_file() else None
    return panel, basic, st_intervals


def main(argv: list[str] | None = None) -> int:
    """命令行入口：打印标量摘要，``--json`` 另存完整逐期结果。"""
    parser = argparse.ArgumentParser(
        description='同期同池等权判决基准（默认 21 日再平衡 / 持有 21 日）')
    parser.add_argument('--json', dest='json_path', default=None,
                        help='把完整结果（含逐期收益）写到该路径')
    parser.add_argument('--step', type=int, default=None,
                        help='再平衡步长（交易日），默认与 --horizon 相同')
    parser.add_argument('--horizon', type=int, default=HORIZON,
                        help='持有期（交易日），远期收益 open[t+h+1]/open[t+1]-1')
    parser.add_argument('--min-names', type=int, default=MIN_NAMES)
    parser.add_argument('--min-listed', type=int, default=MIN_LISTED_DAYS)
    parser.add_argument('--start', default=None,
                        help='面板起读日（默认 2008-12-01）；给定后 --sample-start '
                             '缺省同取该日')
    parser.add_argument('--load-start', dest='load_start', default=None,
                        help='只指定面板起读日（默认 2008-12-01），不改 --sample-start '
                             '缺省值；用于前延到 2005 起读而判决样本仍从 2010 起算')
    parser.add_argument('--sample-start', default=None,
                        help='判决样本起点（默认 2010-01-01，或 --start 的值）')
    parser.add_argument('--daily', action='store_true',
                        help='另出逐日净值序列与全套日频指标（CAGR/MDD/波动/Sharpe/'
                             'Calmar/水下/修复/分年度/Beta/换手）；不影响默认输出')
    args = parser.parse_args(argv)

    load_start, sample_start = resolve_start(args.start, args.sample_start,
                                             args.load_start)
    panel, basic, st_intervals = load_panel(load_start)
    result = equal_weight_benchmark(
        panel, basic, st_intervals, step=args.step, horizon=args.horizon,
        sample_start=sample_start,
        min_names=args.min_names, min_listed_days=args.min_listed)
    if args.daily:
        result['daily_nav'] = daily_nav_series(
            panel, basic, st_intervals, result=result, step=args.step,
            horizon=args.horizon, sample_start=sample_start,
            min_names=args.min_names, min_listed_days=args.min_listed)
    if args.json_path:
        target = Path(args.json_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(result, ensure_ascii=False, indent=2),
                          encoding='utf-8')
    summary = {key: value for key, value in result.items() if key != 'periods'}
    if args.daily:
        # 逐日序列（4k+ 行）只落盘，不回显到终端
        summary['daily_nav'] = {key: value
                                for key, value in summary['daily_nav'].items()
                                if key != 'series'}
    print(json.dumps(summary, ensure_ascii=False, indent=1))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
