#!/usr/bin/env python3
"""客观行情标签（regime）：四象限二元切分，阈值只用扩张窗口中位数。

口径（对应 `docs/因子双轨准入标准_2026-12-24.md` 第 3 节）：

- **趋势维度**：当期基准收益 vs 截至 t−1 期的扩张窗口中位数，``≥ 中位数`` 记
  ``up``，否则 ``down``；
- **波动维度**：期内基准日收益标准差 vs 截至 t−1 期的扩张窗口中位数，
  ``≥ 中位数`` 记 ``high``，否则 ``low``；
- 两维合并即四象限（``up_high`` / ``up_low`` / ``down_high`` / ``down_low``）；
  扩张窗口可用样本不足 ``min_periods`` 期、或当期取值缺失时，该维度记
  ``unclassified``，整期标签为 ``unclassified``（不参与后续窗口的样本）；
- **第 t 期标签只用 t−1 及之前的数据**，当期取值只进标签、绝不进阈值；
- 描述列不做判据：``size_spread``（等权基准期收益 − 000985 同期收益）与
  ``dispersion``（横截面收益标准差，若输入提供）。

输入：``tools/benchmark_equal_weight.py --json`` 的完整输出；每期日收益
（``{"periods": [{"date", "daily_returns": [...]}]}``，或逐日
``[{"date", "return"}]`` 按调仓日分箱）；可选的分化度与 000985 逐期收益。

用法::

    .venv\\Scripts\\python.exe tools/market_regime.py --bench-json work/bench.json
    .venv\\Scripts\\python.exe tools/market_regime.py --bench-json work/bench.json \\
        --daily-json work/bench_daily.json --out-csv work/market_regime.csv
"""

from __future__ import annotations

import argparse
import bisect
import json
import math
from datetime import date, timedelta
from pathlib import Path
from statistics import median

#: 扩张窗口最少可用期数，不足则该维度记 unclassified
MIN_PERIODS = 12
#: 未分类标签
UNCLASSIFIED = 'unclassified'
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


def _label_periods(
    periods: list[dict],
    daily: dict[str, list[float]] | None,
    dispersion: dict[str, float | None] | None,
    index985: dict[str, float | None] | None,
    min_periods: int,
) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    hist_ret: list[float] = []
    hist_vol: list[float] = []
    for item in periods:
        day = str(item['date'])[:10]
        ret = float(item['return']) if _finite(item.get('return')) else None
        vol = (realized_volatility(daily.get(day, []))
               if daily is not None else None)
        # 阈值只用 t−1 及之前的样本，当期取值不参与
        trend_med = median(hist_ret) if len(hist_ret) >= min_periods else None
        vol_med = median(hist_vol) if len(hist_vol) >= min_periods else None
        trend = None
        if ret is not None and trend_med is not None:
            trend = 'up' if ret >= trend_med else 'down'
        vol_class = None
        if vol is not None and vol_med is not None:
            vol_class = 'high' if vol >= vol_med else 'low'
        label = (f'{trend}_{vol_class}' if trend and vol_class
                 else UNCLASSIFIED)
        index_ret = (index985 or {}).get(day)
        rows.append({
            'date': day,
            'period_return': ret,
            'realized_vol': vol,
            'trend_median': trend_med,
            'vol_median': vol_med,
            'trend': trend,
            'vol': vol_class,
            'label': label,
            'size_spread': (ret - float(index_ret)
                            if ret is not None and _finite(index_ret) else None),
            'dispersion': (float(dispersion[day])
                           if dispersion and _finite(dispersion.get(day))
                           else None),
        })
        if ret is not None:
            hist_ret.append(ret)
        if vol is not None:
            hist_vol.append(vol)
    return rows


def label_regimes(
    bench_doc: object,
    *,
    daily_doc: object | None = None,
    dispersion_doc: object | None = None,
    index985_doc: object | None = None,
    min_periods: int = MIN_PERIODS,
) -> list[dict[str, object]]:
    """按基准逐期收益产出每期四象限标签（见模块文档）。"""
    series = parse_period_series(bench_doc)
    periods = [{'date': day, 'return': value} for day, value in series.items()]
    dates = [item['date'] for item in periods]
    daily = parse_daily(daily_doc, dates) if daily_doc is not None else None
    dispersion = (parse_period_series(dispersion_doc, field='dispersion')
                  if dispersion_doc is not None else None)
    index985 = (parse_period_series(index985_doc)
                if index985_doc is not None else None)
    return _label_periods(periods, daily, dispersion, index985, min_periods)


def summarize(rows: list[dict[str, object]]) -> dict[str, object]:
    """每类行数与日期清单。"""
    classes = {label: {'count': 0, 'dates': []} for label in LABEL_ORDER}
    for row in rows:
        bucket = classes[row['label']]
        bucket['count'] += 1
        bucket['dates'].append(row['date'])
    return {'periods': len(rows), 'classes': classes}


def _load(path: str | None) -> object | None:
    if not path:
        return None
    return json.loads(Path(path).read_text(encoding='utf-8'))


def _write_csv(rows: list[dict[str, object]], path: str) -> None:
    columns = ['date', 'period_return', 'realized_vol', 'trend_median',
               'vol_median', 'trend', 'vol', 'label', 'size_spread',
               'dispersion']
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
    """命令行入口：打印每类期数摘要，可另存逐期标签表。"""
    parser = argparse.ArgumentParser(description='客观行情标签（四象限）')
    parser.add_argument('--bench-json', required=True,
                        help='benchmark_equal_weight.py --json 的输出')
    parser.add_argument('--daily-json', default=None,
                        help='每期日收益（{"periods":[{"date","daily_returns"}]} 或逐日列表）')
    parser.add_argument('--dispersion-json', default=None,
                        help='每期横截面分化度（"dispersion" 字段，描述列）')
    parser.add_argument('--index985-json', default=None,
                        help='000985 逐期收益（描述列，不进判据）')
    parser.add_argument('--min-periods', type=int, default=MIN_PERIODS)
    parser.add_argument('--out-json', default=None)
    parser.add_argument('--out-csv', default=None)
    args = parser.parse_args(argv)

    rows = label_regimes(
        _load(args.bench_json),
        daily_doc=_load(args.daily_json),
        dispersion_doc=_load(args.dispersion_json),
        index985_doc=_load(args.index985_json),
        min_periods=args.min_periods,
    )
    summary = summarize(rows)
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
