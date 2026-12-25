#!/usr/bin/env python3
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

用法::

    .venv\\Scripts\\python.exe tools/benchmark_equal_weight.py
    .venv\\Scripts\\python.exe tools/benchmark_equal_weight.py --json work/bench.json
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
    args = parser.parse_args(argv)

    load_start, sample_start = resolve_start(args.start, args.sample_start,
                                             args.load_start)
    panel, basic, st_intervals = load_panel(load_start)
    result = equal_weight_benchmark(
        panel, basic, st_intervals, step=args.step, horizon=args.horizon,
        sample_start=sample_start,
        min_names=args.min_names, min_listed_days=args.min_listed)
    if args.json_path:
        target = Path(args.json_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(result, ensure_ascii=False, indent=2),
                          encoding='utf-8')
    summary = {key: value for key, value in result.items() if key != 'periods'}
    print(json.dumps(summary, ensure_ascii=False, indent=1))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
