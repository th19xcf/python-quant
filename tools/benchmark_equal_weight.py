#!/usr/bin/env python3
"""判决基准：同期同池等权全市场（``equal_weight_all_market`` + ``total_return``）。

口径唯一出处：`docs/决策登记_基准口径与优化器开关_2026-12-24.md` §1.2。本工具
是该基准在仓库内的唯一实现，供 L3 判决链复现「全样本 2010-01-12~2026-10-27、
195 期、年化 8.48%」：

- 再平衡：每 21 个交易日一期（非重叠），信号日 t 收盘出信号，
  **t+1 开盘买入 / t+22 开盘卖出**（``open[t+22] / open[t+1] - 1``）；
- 价格：``open`` 已乘 ``hfq_factor``（后复权、分红再投），毛收益、不扣基准换手成本；
- 股票池：剔 ST（``meta/st/st_intervals.parquet`` 按日区间，区间含首尾）、
  上市满 60 个交易日、``volume > 0 & close > 0``（停牌/无价）、退市日及以后剔除；
- 门槛：信号日有效股数 ≥100 的调仓日才计入（不足的整期跳过，不做补齐）；
- 年化：252 交易日轴，``(1+累计)^(252/(K×21)) - 1``。

用法::

    .venv\\Scripts\\python.exe tools/benchmark_equal_weight.py
    .venv\\Scripts\\python.exe tools/benchmark_equal_weight.py --json work/bench.json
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
from src.quant.factor_lib.evaluate import forward_returns, rebalance_dates  # noqa: E402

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


def benchmark_panel(
    panel: pl.DataFrame,
    basic: pl.DataFrame,
    st_intervals: pl.DataFrame | None,
    *,
    horizon: int = HORIZON,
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
        horizon: 再平衡间隔（交易日），远期收益 = ``open[t+h+1]/open[t+1]-1``。
        sample_start: 样本起点（含），此前调仓日剔除。
        min_names: 信号日有效股数下限，不足的调仓日整期跳过。
        min_listed_days: 上市满多少交易日才纳入。

    Returns:
        ``date`` / ``ts_code`` / ``fwd`` / ``cal_idx`` 四列，已按全部口径过滤。
    """
    calendar = panel['date'].unique().sort().to_list()
    rebal = rebalance_dates(panel.select(['date', 'ts_code']), horizon)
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
    life = life.with_columns([
        pl.Series('list_idx', _calendar_index(calendar, life['list_date'], 0)),
        pl.Series('delist_idx',
                  _calendar_index(calendar, life['delist_date'], len(calendar))),
    ]).drop(['list_date', 'delist_date'])
    frame = frame.join(life, on='ts_code', how='left')

    frame = frame.filter(
        pl.col('cal_idx') >= pl.col('list_idx') + min_listed_days,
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
    return frame.filter(pl.col('date') >= pl.lit(sample_start))


def equal_weight_benchmark(
    panel: pl.DataFrame,
    basic: pl.DataFrame,
    st_intervals: pl.DataFrame | None,
    **kwargs,
) -> dict[str, object]:
    """同期同池等权基准：逐期收益、累计净值、年化、期数、起止日。"""
    horizon = int(kwargs.get('horizon', HORIZON))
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
    parser = argparse.ArgumentParser(description='同期同池等权判决基准（21 日再平衡）')
    parser.add_argument('--json', dest='json_path', default=None,
                        help='把完整结果（含逐期收益）写到该路径')
    parser.add_argument('--horizon', type=int, default=HORIZON)
    parser.add_argument('--min-names', type=int, default=MIN_NAMES)
    parser.add_argument('--min-listed', type=int, default=MIN_LISTED_DAYS)
    parser.add_argument('--sample-start', default=SAMPLE_START.isoformat())
    args = parser.parse_args(argv)

    panel, basic, st_intervals = load_panel()
    result = equal_weight_benchmark(
        panel, basic, st_intervals, horizon=args.horizon,
        sample_start=date.fromisoformat(args.sample_start),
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
