#!/usr/bin/env python3
# [LEGACY] P2-1 冻结：不再新增功能（缺陷修复除外）。
# 无稳定 CLI 契约（内部计算 / 研究模块），只读运行；不纳入 mypy 与冒烟门禁
# 清单见 docs/tools正式入口与legacy清单_2026-12-05.md
"""客观行情标签（regime）：四象限二元切分，阈值只用扩张窗口中位数。

两列标签，语义不同，**永不互相替代**：

- ``regime_attrib``（归因用）：第 t 期的阈值取 ``1..t−1`` 期扩张窗口中位数，
  标签由 **t 期自身**收益 / 波动与阈值比较得出。它回答「这一期属于哪类行情」，
  只能用于事后归因、分组统计、报告描述；
  **禁止**用于择时、仓位、信号、任何需要「在 t 期开盘就能知道」的场合——因为
  标签用到了 t 期自身的收益与波动（当期尚未走完）。
- ``regime_lag1``（择时用）：第 t 期的标签只用 ``≤ t−1`` 的信息——取值取 **t−1
  期**的收益 / 波动，阈值取 ``≤ t−2`` 期扩张窗口中位数。**不触碰 t 期任何数值**，
  可用于 t 期开盘前的择时 / 仓位规则；
  **禁止**把它当「当期标签」写进归因表（它描述的是上一期行情，与当期收益不同步），
  也禁止用 ``regime_attrib`` 顶替它做择时。

口径细则（对应 `docs/因子双轨准入标准_2026-12-24.md` 第 3 节）：

- **趋势维度**：取值 vs 扩张窗口中位数，``≥ 中位数`` 记 ``up``，否则 ``down``；
- **波动维度**：期内日收益标准差 vs 同期扩张窗口中位数，
  ``≥ 中位数`` 记 ``high``，否则 ``low``；
- 两维合并即四象限（``up_high`` / ``up_low`` / ``down_high`` / ``down_low``）；
  扩张窗口可用样本不足 ``min_periods`` 期、或取值缺失时，该维度记
  ``unclassified``，整期标签为 ``unclassified``（不参与后续窗口的样本）；
- **冷启动**：默认用前置底池——``--judge-start`` 之前的期（面板可用起点
  2008-12-01 起）只作初始扩张窗口，不输出；故首个判决期即有阈值。``--no-seed``
  关闭该退化方案，前 ``min_periods`` 期记 ``unclassified``（NA），与旧版一致。
- 描述列不做判据：``size_spread``（等权基准期收益 − 000985 同期收益）与
  ``dispersion``（横截面收益标准差，若输入提供）。

输入：``tools/benchmark_equal_weight.py --json`` 的完整输出；每期日收益
（``{"periods": [{"date", "daily_returns": [...]}]}``，或逐日
``[{"date", "return"}]`` 按调仓日分箱）；可选的分化度与 000985 逐期收益。

用法::

    .venv\\Scripts\\python.exe tools/market_regime.py --bench-json work/bench.json
    .venv\\Scripts\\python.exe tools/market_regime.py --bench-json work/bench.json \\
        --seed-start 2008-12-01 --judge-start 2010-01-12 --daily-json work/daily.json
    .venv\\Scripts\\python.exe tools/market_regime.py --bench-json work/bench.json \\
        --no-seed --out-csv work/market_regime.csv
"""

from __future__ import annotations

import argparse
import bisect
import json
import math
from datetime import date, timedelta
from pathlib import Path
from statistics import median

#: 扩张窗口最少可用期数，不足则该维度记 unclassified（即 ``--no-seed`` 下的 NA 期数）
MIN_PERIODS = 12
#: 未分类标签（即 NA）
UNCLASSIFIED = 'unclassified'
#: 前置底池起点：基准面板可用最早日期
DEFAULT_SEED_START = '2008-12-01'
#: 四象限稳定输出顺序
LABEL_ORDER = ('up_high', 'up_low', 'down_high', 'down_low', UNCLASSIFIED)


def _finite(value: object) -> bool:
    """是否为有限实数（``None`` / ``NaN`` / 非数一律 False）。"""
    try:
        return value is not None and math.isfinite(float(value))
    except (TypeError, ValueError):
        return False


def _items(doc: object) -> list:
    """取逐期列表：支持 ``{"periods": [...]}`` 与裸列表两种形状。"""
    if isinstance(doc, dict):
        return list(doc.get('periods') or [])
    if isinstance(doc, list):
        return list(doc)
    return []


def parse_period_series(doc: object, field: str = 'return') -> dict[str, float | None]:
    """把逐期输入规整为 ``{date: value|None}``（``None`` 表示该期缺失）。"""
    out: dict[str, float | None] = {}
    for item in _items(doc):
        if not isinstance(item, dict) or 'date' not in item:
            continue
        raw = item.get(field)
        out[str(item['date'])[:10]] = float(raw) if _finite(raw) else None
    return out


def parse_daily(doc: object, period_dates: list[str]) -> dict[str, list[float]]:
    """把每期日收益规整为 ``{period_date: [daily return, ...]}``。

    支持两种形状：① ``{"periods": [{"date", "daily_returns": [...]}]}`` 直接按
    期给定；② 逐日 ``[{"date", "return"}]``，按调仓日前向区间
    ``(date_i, date_{i+1}]`` 分箱，末期的窗口长度取前期间隔中位数。
    """
    items = _items(doc)
    if items and isinstance(items[0], dict) and 'daily_returns' in items[0]:
        out: dict[str, list[float]] = {d: [] for d in period_dates}
        for item in items:
            key = str(item['date'])[:10]
            values = [float(v) for v in (item.get('daily_returns') or [])
                      if _finite(v)]
            out.setdefault(key, []).extend(values)
        return out
    if not period_dates:
        return {}
    pdays = [date.fromisoformat(d) for d in period_dates]
    gaps = [(b - a).days for a, b in zip(pdays, pdays[1:], strict=False)
            if (b - a).days > 0]
    tail = int(median(gaps)) if gaps else 21
    bounds = pdays[1:] + [pdays[-1] + timedelta(days=tail)]
    out = {d: [] for d in period_dates}
    for item in items:
        if not isinstance(item, dict) or not _finite(item.get('return')):
            continue
        day = date.fromisoformat(str(item['date'])[:10])
        idx = bisect.bisect_left(bounds, day)
        if idx < len(pdays) and day > pdays[idx]:
            out[period_dates[idx]].append(float(item['return']))
    return out


def realized_volatility(daily: list[float]) -> float | None:
    """期内日收益标准差（样本标准差，ddof=1）；不足 2 个观测返回 ``None``。"""
    count = len(daily)
    if count < 2:
        return None
    mean = sum(daily) / count
    var = sum((value - mean) ** 2 for value in daily) / (count - 1)
    return math.sqrt(var)


def _quadrant(value_up: bool | None, vol_high: bool | None) -> str:
    """两维分类合并为四象限；任一维无判定即 unclassified。"""
    if value_up is None or vol_high is None:
        return UNCLASSIFIED
    return f"{'up' if value_up else 'down'}_{'high' if vol_high else 'low'}"


def _label_periods(
    periods: list[dict],
    daily: dict[str, list[float]] | None,
    dispersion: dict[str, float | None] | None,
    index985: dict[str, float | None] | None,
    min_periods: int,
) -> list[dict[str, object]]:
    """同时产出 ``regime_attrib`` 与 ``regime_lag1`` 两列（见模块文档）。"""
    dates = [str(item['date'])[:10] for item in periods]
    rets = [float(item['return']) if _finite(item.get('return')) else None
            for item in periods]
    vols = [(realized_volatility(daily.get(day, [])) if daily is not None else None)
            for day in dates]

    def _median_of(values: list[float | None]) -> float | None:
        pool = [value for value in values if value is not None]
        return median(pool) if len(pool) >= min_periods else None

    rows: list[dict[str, object]] = []
    for index, day in enumerate(dates):
        ret, vol = rets[index], vols[index]
        # —— regime_attrib：阈值 1..t−1，取值 t 期自身 ——
        trend_med = _median_of(rets[:index])
        vol_med = _median_of(vols[:index])
        trend = None
        if ret is not None and trend_med is not None:
            trend = 'up' if ret >= trend_med else 'down'
        vol_class = None
        if vol is not None and vol_med is not None:
            vol_class = 'high' if vol >= vol_med else 'low'
        # —— regime_lag1：取值 t−1 期，阈值 ≤ t−2 ——
        prev_ret = rets[index - 1] if index >= 1 else None
        prev_vol = vols[index - 1] if index >= 1 else None
        lag_trend_med = _median_of(rets[:max(index - 1, 0)])
        lag_vol_med = _median_of(vols[:max(index - 1, 0)])
        lag_trend = None
        if prev_ret is not None and lag_trend_med is not None:
            lag_trend = 'up' if prev_ret >= lag_trend_med else 'down'
        lag_vol_class = None
        if prev_vol is not None and lag_vol_med is not None:
            lag_vol_class = 'high' if prev_vol >= lag_vol_med else 'low'
        index_ret = (index985 or {}).get(day)
        rows.append({
            'date': day,
            'period_return': ret,
            'realized_vol': vol,
            'trend_median': trend_med,
            'vol_median': vol_med,
            'trend': trend,
            'vol': vol_class,
            'regime_attrib': _quadrant(trend == 'up' if trend else None,
                                       vol_class == 'high' if vol_class else None),
            'prev_period_return': prev_ret,
            'prev_realized_vol': prev_vol,
            'trend_median_lag1': lag_trend_med,
            'vol_median_lag1': lag_vol_med,
            'trend_lag1': lag_trend,
            'vol_lag1': lag_vol_class,
            'regime_lag1': _quadrant(lag_trend == 'up' if lag_trend else None,
                                     lag_vol_class == 'high'
                                     if lag_vol_class else None),
            'size_spread': (ret - float(index_ret)
                            if ret is not None and _finite(index_ret) else None),
            'dispersion': (float(dispersion[day])
                           if dispersion and _finite(dispersion.get(day))
                           else None),
        })
    return rows


def label_regimes(
    bench_doc: object,
    *,
    daily_doc: object | None = None,
    dispersion_doc: object | None = None,
    index985_doc: object | None = None,
    min_periods: int = MIN_PERIODS,
    judge_start: str | None = None,
    seed_start: str | None = DEFAULT_SEED_START,
    use_seed: bool = True,
) -> list[dict[str, object]]:
    """按基准逐期收益产出每期两列四象限标签（见模块文档）。

    ``judge_start`` 给定时只输出该日及以后的期；其之前的期默认作为前置底池
    （``seed_start`` 起）参与扩张窗口、不输出。``use_seed=False``（``--no-seed``）
    则丢弃底池，前 ``min_periods`` 期记 ``unclassified``。
    """
    series = parse_period_series(bench_doc)
    periods = [{'date': day, 'return': value} for day, value in series.items()]
    if judge_start:
        cutoff = seed_start if use_seed else judge_start
        periods = [item for item in periods
                   if not cutoff or item['date'] >= cutoff]
    dates = [item['date'] for item in periods]
    daily = parse_daily(daily_doc, dates) if daily_doc is not None else None
    dispersion = (parse_period_series(dispersion_doc, field='dispersion')
                  if dispersion_doc is not None else None)
    index985 = (parse_period_series(index985_doc)
                if index985_doc is not None else None)
    rows = _label_periods(periods, daily, dispersion, index985, min_periods)
    if judge_start:
        rows = [row for row in rows if row['date'] >= judge_start]
    return rows


def summarize(rows: list[dict[str, object]],
              field: str = 'regime_attrib') -> dict[str, object]:
    """每类行数与日期清单（默认统计归因列，可指定 ``regime_lag1``）。"""
    classes = {label: {'count': 0, 'dates': []} for label in LABEL_ORDER}
    for row in rows:
        bucket = classes[row[field]]
        bucket['count'] += 1
        bucket['dates'].append(row['date'])
    return {'field': field, 'periods': len(rows), 'classes': classes}


def _load(path: str | None) -> object | None:
    if not path:
        return None
    return json.loads(Path(path).read_text(encoding='utf-8'))


def _write_csv(rows: list[dict[str, object]], path: str) -> None:
    columns = ['date', 'period_return', 'realized_vol', 'trend_median',
               'vol_median', 'trend', 'vol', 'regime_attrib',
               'prev_period_return', 'prev_realized_vol', 'trend_median_lag1',
               'vol_median_lag1', 'trend_lag1', 'vol_lag1', 'regime_lag1',
               'size_spread', 'dispersion']
    lines = [','.join(columns)]
    for row in rows:
        cells = []
        for column in columns:
            value = row[column]
            cells.append('' if value is None else
                         (value if isinstance(value, str) else repr(float(value))))
        lines.append(','.join(cells))
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text('\n'.join(lines) + '\n', encoding='utf-8')


def main(argv: list[str] | None = None) -> int:
    """命令行入口：打印两列每类期数摘要，可另存逐期标签表。"""
    parser = argparse.ArgumentParser(description='客观行情标签（四象限，双列）')
    parser.add_argument('--bench-json', required=True,
                        help='benchmark_equal_weight.py --json 的输出')
    parser.add_argument('--daily-json', default=None,
                        help='每期日收益（{"periods":[{"date","daily_returns"}]} 或逐日列表）')
    parser.add_argument('--dispersion-json', default=None,
                        help='每期横截面分化度（"dispersion" 字段，描述列）')
    parser.add_argument('--index985-json', default=None,
                        help='000985 逐期收益（描述列，不进判据）')
    parser.add_argument('--min-periods', type=int, default=MIN_PERIODS,
                        help='扩张窗口最少期数，也是 --no-seed 下的 NA 期数 N')
    parser.add_argument('--judge-start', default=None,
                        help='首个判决期，如 2010-01-12；之前的期只作前置底池')
    parser.add_argument('--seed-start', default=DEFAULT_SEED_START,
                        help='前置底池起点，默认 2008-12-01（基准面板可用起点）')
    parser.add_argument('--no-seed', action='store_true',
                        help='不用前置底池，前 N 期记 NA（与旧版一致）')
    parser.add_argument('--out-json', default=None)
    parser.add_argument('--out-csv', default=None)
    args = parser.parse_args(argv)

    rows = label_regimes(
        _load(args.bench_json),
        daily_doc=_load(args.daily_json),
        dispersion_doc=_load(args.dispersion_json),
        index985_doc=_load(args.index985_json),
        min_periods=args.min_periods,
        judge_start=args.judge_start,
        seed_start=args.seed_start,
        use_seed=not args.no_seed,
    )
    summary = {
        'periods': len(rows),
        'seed': ('none' if args.no_seed or not args.judge_start
                 else args.seed_start),
        'regime_attrib': summarize(rows, 'regime_attrib')['classes'],
        'regime_lag1': summarize(rows, 'regime_lag1')['classes'],
    }
    if args.out_json:
        target = Path(args.out_json)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps({'summary': summary, 'rows': rows},
                                     ensure_ascii=False, indent=2),
                          encoding='utf-8')
    if args.out_csv:
        _write_csv(rows, args.out_csv)
    print(json.dumps(summary, ensure_ascii=False, indent=1))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
