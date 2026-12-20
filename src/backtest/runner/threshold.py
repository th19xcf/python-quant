"""threshold 调仓：按 ``max_drift`` 触发，输出触发日与换手记录。

模型（2026-12-20 定版）：

- **目标成分刷新**：首个交易日（``>= first_date``）建初始组合，此后每个自然月
  末按当日截面刷新成分与权重；
- **漂移监测**：每个交易日用收盘价把上次调仓后的权重按个股收益漂移，与最新
  目标权重比较，``max|w_drift - w_target| >= max_drift`` 即触发调仓；
- **触发后**：权重回到最新目标，换手按 ``0.5·Σ|w_target - w_drift|`` 记账。

漂移只用于决定「哪天调仓」，真实成交仍由引擎按目标权重撮合。
"""
from __future__ import annotations

from datetime import date
from typing import Any, Dict, List, Mapping, Sequence, Tuple

import numpy as np


def refresh_days(calendar: Sequence[date], month_ends: Sequence[date],
                 first_date: date) -> List[date]:
    """目标成分刷新日：首个交易日 + 其后的自然月末。"""
    first = next((d for d in calendar if d >= first_date), None)
    if first is None:
        return []
    return [first] + [d for d in month_ends if d > first]


def price_series(data: Mapping[str, Any]) -> Dict[str, Tuple[np.ndarray, np.ndarray]]:
    """收盘价序列索引：``code -> (日期数组, 收盘价数组)``。"""
    out: Dict[str, Tuple[np.ndarray, np.ndarray]] = {}
    for code, df in data.items():
        out[code] = (df['date'].to_numpy().astype('datetime64[D]'),
                     df['close'].to_numpy().astype('float64'))
    return out


def _price_at(series: Mapping[str, Tuple[np.ndarray, np.ndarray]], code: str,
              day: np.datetime64) -> float | None:
    pair = series.get(code)
    if pair is None:
        return None
    dates, close = pair
    idx = int(np.searchsorted(dates, day))
    if idx < dates.size and dates[idx] == day:
        return float(close[idx])
    return None


def simulate(calendar: Sequence[date],
             prices: Mapping[str, Tuple[np.ndarray, np.ndarray]],
             targets: Mapping[date, Mapping[str, float]], max_drift: float,
             first_date: date) -> Tuple[List[date], List[Dict[str, Any]], int]:
    """逐日模拟漂移，返回 ``(触发日, 触发记录, 监测日数)``。"""
    refresh = sorted(targets)
    triggers: List[date] = []
    events: List[Dict[str, Any]] = []
    base: Dict[str, float] | None = None
    base_px: Dict[str, float] = {}
    target: Mapping[str, float] = {}
    index = 0
    checks = 0
    for day in calendar:
        if day < first_date:
            continue
        day_np = np.datetime64(day)
        while index < len(refresh) and refresh[index] <= day:
            target = targets[refresh[index]]
            index += 1
        if not target:
            continue
        price_now: Dict[str, float] = {}
        for code in set(target) | set(base or {}):
            price = _price_at(prices, code, day_np)
            if price is not None:
                price_now[code] = price
        if base is None:
            triggers.append(day)
            events.append({'date': day.isoformat(), 'max_drift': 0.0,
                           'turnover_one_way': float(sum(target.values())),
                           'reason': 'initial'})
            base = dict(target)
            base_px = price_now
            continue
        checks += 1
        grown: Dict[str, float] = {}
        for code, weight in base.items():
            start = base_px.get(code)
            end = price_now.get(code)
            grown[code] = weight * (end / start) if (start and end) else weight
        total = sum(grown.values())
        invested = sum(target.values())
        if total > 0:
            grown = {c: v * invested / total for c, v in grown.items()}
        codes = set(grown) | set(target)
        drift = max(abs(grown.get(c, 0.0) - float(target.get(c, 0.0)))
                    for c in codes)
        if drift >= max_drift - 1e-12:
            turnover = 0.5 * sum(
                abs(float(target.get(c, 0.0)) - grown.get(c, 0.0)) for c in codes)
            triggers.append(day)
            events.append({'date': day.isoformat(), 'max_drift': round(drift, 6),
                           'turnover_one_way': round(turnover, 6),
                           'reason': 'drift'})
            base = dict(target)
            base_px = price_now
    return triggers, events, checks
