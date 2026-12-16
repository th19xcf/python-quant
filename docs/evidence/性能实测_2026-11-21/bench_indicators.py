#!/usr/bin/env python3
"""技术指标批量计算实测（只读）。

口径：
- 股票池 = data/local_store/quotes/stock/{sh,sz,bj}/*.parquet 全部文件，按 ts_code 升序；
- 抽样 = 等距抽样 300 只（step = N // 300，取 index*step）；
- 区间 = 最近 10 年（2016-11-21 ~ 2026-11-20）的真实日线；
- 指标 = 20 个内置指标（清单见 INDICATORS），走生产同一条
  IndicatorManager.calculate_indicators → calculate_multiple_indicators_polars；
- 缓存关闭（cache_enabled=False），避免命中缓存掩盖真实计算开销。

计时分三档：
  T_load   读盘 + 时间过滤 + preprocess_data_polars（含 IO）
  T_calc   20 指标计算（数据已在内存，不含 IO）
  T_e2e    T_load + T_calc（生产端到端单票）
"""
from __future__ import annotations

import cProfile
import io
import json
import pstats
import statistics
import sys
import time
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from loguru import logger  # noqa: E402

logger.remove()

from src.tech_analysis.indicator_manager import (  # noqa: E402
    IndicatorManager,
    ensure_indicators_registered,
)

OUT = Path(__file__).resolve().parent
QUOTE_ROOT = ROOT / 'data' / 'local_store' / 'quotes' / 'stock'
START, END = '2016-11-21', '2026-11-20'
SAMPLE_N = 300
UNIVERSE_N = 5000  # 外推用：全市场股票数
INDICATORS = [
    'ma', 'vol_ma', 'macd', 'rsi', 'kdj', 'wr', 'boll', 'dmi', 'cci', 'roc',
    'mtm', 'bias', 'obv', 'vr', 'mfi', 'cmf', 'ema', 'skdj', 'psy', 'trix',
]


def list_universe() -> list[Path]:
    files = sorted(
        p for p in QUOTE_ROOT.glob('*/*.parquet')
        if p.is_file()
    )
    return files


def sample(files: list[Path], n: int) -> list[Path]:
    if len(files) <= n:
        return files
    step = len(files) / n
    return [files[int(i * step)] for i in range(n)]


def main() -> int:
    t0 = time.perf_counter()
    ensure_indicators_registered()
    register_s = time.perf_counter() - t0

    files = list_universe()
    picked = sample(files, SAMPLE_N)
    mgr = IndicatorManager(cache_enabled=False)
    pl_threads = pl.thread_pool_size()

    # ---- 读盘 + 预处理 ----
    frames: list[pl.DataFrame] = []
    load_times: list[float] = []
    total_rows = 0
    for path in picked:
        s = time.perf_counter()
        df = pl.read_parquet(path)
        df = df.filter(
            (pl.col('date') >= pl.lit(START).str.to_date())
            & (pl.col('date') <= pl.lit(END).str.to_date())
        )
        df = mgr._to_polars(df)
        df = __import__(
            'src.tech_analysis.indicator_calculator', fromlist=['preprocess_data_polars']
        ).preprocess_data_polars(df)
        load_times.append(time.perf_counter() - s)
        frames.append(df)
        total_rows += df.height

    # ---- 20 指标批量计算（纯计算）----
    calc_times: list[float] = []
    for df in frames:
        s = time.perf_counter()
        out = mgr.calculate_indicators(df, INDICATORS, return_polars=True)
        calc_times.append(time.perf_counter() - s)
        assert out.height == df.height

    t_load = sum(load_times)
    t_calc = sum(calc_times)

    # ---- 单指标耗时（每票单独调用一次）----
    single_calls: list[float] = []
    per_ind: dict[str, dict[str, float]] = {}
    for ind in INDICATORS:
        times = []
        for df in frames:
            s = time.perf_counter()
            mgr.calculate_indicators(df, [ind], return_polars=True)
            times.append(time.perf_counter() - s)
        per_ind[ind] = {
            'total_s': sum(times),
            'mean_ms': statistics.mean(times) * 1000,
            'median_ms': statistics.median(times) * 1000,
            'p95_ms': sorted(times)[int(len(times) * 0.95)] * 1000,
        }
        single_calls.append(sum(times))
    t_single_sum = sum(single_calls)

    rows_per_stock = total_rows / len(frames)
    est_rows_full = UNIVERSE_N * rows_per_stock
    s_per_row = t_calc / total_rows
    est_full_s = s_per_row * est_rows_full
    est_full_linear = t_calc * UNIVERSE_N / len(frames)

    summary = {
        'meta': {
            'universe_files': len(files),
            'sample_files': len(frames),
            'sample_rule': f'按 ts_code 升序等距抽样，step={len(files) / len(frames):.3f}',
            'window': [START, END],
            'pillars': INDICATORS,
            'pl_thread_pool_size': pl_threads,
            'indicator_register_once_s': round(register_s, 3),
            'cache_enabled': False,
        },
        'sample': {
            'rows': total_rows,
            'rows_per_stock': round(rows_per_stock, 1),
        },
        'timing_s': {
            't_load_includes_io': round(t_load, 3),
            't_calc_no_io': round(t_calc, 3),
            't_e2e': round(t_load + t_calc, 3),
            't_single_call_sum': round(t_single_sum, 3),
        },
        'per_stock_ms': {
            'load_mean': round(statistics.mean(load_times) * 1000, 2),
            'calc_mean': round(statistics.mean(calc_times) * 1000, 2),
            'calc_median': round(statistics.median(calc_times) * 1000, 2),
            'calc_p95': round(sorted(calc_times)[int(len(calc_times) * 0.95)] * 1000, 2),
        },
        'per_row_us_calc': round(s_per_row * 1e6, 2),
        'extrapolate_full_market': {
            'stocks': UNIVERSE_N,
            'est_rows': round(est_rows_full),
            'est_calc_s': round(est_full_s, 1),
            'est_calc_h': round(est_full_s / 3600, 2),
            'est_linear_from_sample_s': round(est_full_linear, 1),
        },
        'per_indicator': per_ind,
    }

    # ---- cProfile（全样本 300 只 × 20 指标）----
    prof = cProfile.Profile()
    prof.enable()
    for df in frames:
        mgr.calculate_indicators(df, INDICATORS, return_polars=True)
    prof.disable()
    buf = io.StringIO()
    ps = pstats.Stats(prof, stream=buf).sort_stats('cumulative')
    ps.print_stats(25)
    prof_text = buf.getvalue()

    # 精确提取累计耗时前 10（按 tottime 与 cumtime 两列）
    stats = pstats.Stats(prof)
    rows = []
    for (func, (cc, nc, tt, ct, _callers)) in stats.stats.items():
        rows.append({'func': f'{func[0].split("/")[-1].split(chr(92))[-1]}:{func[1]}:{func[2]}',
                     'ncalls': nc, 'tottime_s': round(tt, 4), 'cumtime_s': round(ct, 4)})
    rows.sort(key=lambda r: r['cumtime_s'], reverse=True)

    (OUT / 'bench_summary.json').write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
    (OUT / 'profile_stats.txt').write_text(prof_text, encoding='utf-8')

    import csv
    with (OUT / 'per_indicator.csv').open('w', newline='', encoding='utf-8-sig') as fh:
        w = csv.writer(fh)
        w.writerow(['indicator', 'total_s', 'mean_ms', 'median_ms', 'p95_ms'])
        for name, v in sorted(per_ind.items(), key=lambda kv: kv[1]['total_s'], reverse=True):
            w.writerow([name, round(v['total_s'], 4), round(v['mean_ms'], 2),
                        round(v['median_ms'], 2), round(v['p95_ms'], 2)])
    with (OUT / 'profile_top.csv').open('w', newline='', encoding='utf-8-sig') as fh:
        w = csv.writer(fh)
        w.writerow(['rank', 'func', 'ncalls', 'tottime_s', 'cumtime_s'])
        for i, r in enumerate(rows[:15], 1):
            w.writerow([i, r['func'], r['ncalls'], r['tottime_s'], r['cumtime_s']])

    print(json.dumps(summary, ensure_ascii=False, indent=2))
    print('\n--- profile top 8 ---')
    for r in rows[:8]:
        print(r)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
