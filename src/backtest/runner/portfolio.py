"""组合构建：目标权重（score / inverse_vol / risk_parity）、单票上限与整手现金残差。

口径 2026-12-20（详见 ``docs/runner_组合构建与约束_2026-12-20.md``）：

- ``score``：按因子方向把截面值转成「越高越好」，减去截面最小值后归一化；
  全相等或截面为空时退化为等权（调用方据返回标记计入 ``fallback_days``）。
- ``inverse_vol``：权重 ∝ 1/σ，σ 为该日为止 ``vol_window`` 个交易日 hfq 对数
  收益的样本标准差（与 ``compute.vol_panel`` 同口径）；缺窗口的标的不参与，
  全部缺失时退化为等权。
- ``risk_parity``：以同一窗口的对数收益协方差做等风险贡献，乘性迭代至收敛；
  与 ``inverse_vol`` 的差别是计入相关性。
- 单票上限：water-filling 迭代；上限之和不足 1 时保留现金残差，不加杠杆。
- 整手：``shares=floor(w*capital/price/lot)*lot``，残差留现金不四舍五入补满。

本模块只做权重算术，不涉及撮合、成本或引擎状态。
"""
from __future__ import annotations

import math
from datetime import date
from typing import Any, Dict, List, Mapping, Sequence, Tuple

import numpy as np

WEIGHTING_METHODS: Tuple[str, ...] = ('equal', 'score', 'inverse_vol', 'risk_parity')
DEFAULT_VOL_WINDOW = 60


def normalize(raw: Mapping[str, float]) -> Dict[str, float]:
    """只保留有限正数，归一化到和 1；无有效项时返回空字典。"""
    kept = {k: float(v) for k, v in raw.items()
            if math.isfinite(float(v)) and float(v) > 0}
    total = sum(kept.values())
    if total <= 0:
        return {}
    return {k: v / total for k, v in kept.items()}


def equal_weights(codes: Sequence[str]) -> Dict[str, float]:
    codes = list(dict.fromkeys(codes))
    if not codes:
        return {}
    return {code: 1.0 / len(codes) for code in codes}


def score_weights(scores: Mapping[str, float], direction: str = 'desc'
                  ) -> Dict[str, float]:
    """按评分加权：方向化为「越高越好」后减去最小值再归一化。"""
    oriented: Dict[str, float] = {}
    for code, raw in scores.items():
        try:
            value = float(raw)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(value):
            continue
        oriented[code] = value if direction == 'desc' else -value
    if not oriented:
        return {}
    low = min(oriented.values())
    shifted = normalize({code: value - low for code, value in oriented.items()})
    return shifted or equal_weights(list(oriented))


def inverse_vol_weights(vols: Mapping[str, float]) -> Dict[str, float]:
    inv = {code: 1.0 / float(v) for code, v in vols.items()
           if math.isfinite(float(v)) and float(v) > 0}
    return normalize(inv)


def aligned_returns(returns: Mapping[str, Mapping[date, float]],
                    codes: Sequence[str], day: date, window: int
                    ) -> Tuple[List[date], np.ndarray | None, str]:
    """取 ``day``（含）之前全部标的都有值的最近 ``window`` 个交易日收益矩阵。

    Returns:
        ``(dates, matrix, reason)``；矩阵为 ``T×N``，窗口不足或标的无数据时
        ``matrix`` 为 None，``reason`` 说明缺口（调用方据此记 requires_data）。
    """
    codes = list(codes)
    if not codes:
        return [], None, 'no_codes'
    date_sets: List[set] = []
    for code in codes:
        series = returns.get(code)
        if not series:
            return [], None, f'missing_returns:{code}'
        date_sets.append({d for d in series if d <= day})
    common = set.intersection(*date_sets)
    dates = sorted(common)
    if len(dates) < window:
        return dates, None, 'window_short'
    dates = dates[-window:]
    matrix = np.array([[float(returns[code][d]) for code in codes] for d in dates],
                      dtype=float)
    return dates, matrix, ''


def _risk_parity_core(cov: np.ndarray, max_iter: int = 500,
                      tol: float = 1e-10) -> np.ndarray:
    """等风险贡献的乘性迭代：``w_i ∝ sqrt(target / (w∘Σw)_i)``。"""
    n = cov.shape[0]
    weights = np.full(n, 1.0 / n)
    for _ in range(max_iter):
        contrib = weights * (cov @ weights)
        target = float(contrib.mean())
        if target <= 0:
            return weights
        nxt = weights * np.sqrt(target / np.maximum(contrib, 1e-18))
        total = float(nxt.sum())
        if total <= 0:
            return np.full(n, 1.0 / n)
        nxt /= total
        if float(np.max(np.abs(nxt - weights))) < tol:
            return nxt
        weights = nxt
    return weights


def risk_parity_weights(returns: Mapping[str, Mapping[date, float]],
                        codes: Sequence[str], day: date, window: int
                        ) -> Tuple[Dict[str, float], List[str], str]:
    """等风险贡献权重；返回 ``(weights, 参与标的, 失败原因)``。"""
    codes = list(codes)
    usable = [code for code in codes
              if len([d for d in (returns.get(code) or {}) if d <= day]) >= window]
    if len(usable) < 2:
        return {}, usable, 'insufficient_history'
    _dates, matrix, reason = aligned_returns(returns, usable, day, window)
    if matrix is None:
        return {}, usable, reason
    cov = np.atleast_2d(np.cov(matrix, rowvar=False, ddof=1))
    cov = cov + np.eye(len(usable)) * 1e-12
    weights = _risk_parity_core(cov)
    return ({code: float(v) for code, v in zip(usable, weights, strict=False)},
            usable, '')


def apply_position_cap(weights: Mapping[str, float], cap: float | None
                       ) -> Tuple[Dict[str, float], bool, float]:
    """单票上限（water-filling）；返回 ``(weights, cap_binding, cash_weight)``。"""
    out = {code: float(v) for code, v in weights.items() if float(v) > 0}
    if cap is None or not out:
        return out, False, max(0.0, 1.0 - sum(out.values()))
    capped: set = set()
    for _ in range(len(out) + 1):
        excess = sum(max(0.0, value - cap) for value in out.values())
        if excess <= 1e-15:
            break
        for code in list(out):
            if out[code] >= cap - 1e-15:
                out[code] = min(out[code], cap)
                capped.add(code)
        free = [code for code in out if code not in capped]
        if not free:
            break
        base = sum(out[code] for code in free)
        if base > 0:
            for code in free:
                out[code] += excess * out[code] / base
        else:
            for code in free:
                out[code] += excess / len(free)
    for code in out:
        out[code] = min(out[code], cap)
    total = sum(out.values())
    return out, bool(capped), max(0.0, 1.0 - total)


def round_to_lots(weights: Mapping[str, float], prices: Mapping[str, float],
                  capital: float, lot_size: int) -> Dict[str, Any]:
    """按整手取整成股数，返回实际投入权重与现金残差（不补满仓）。"""
    if capital <= 0 or lot_size < 1:
        raise ValueError(f'整手取整参数非法：capital={capital}, lot_size={lot_size}')
    shares: Dict[str, int] = {}
    invested = 0.0
    for code in sorted(weights):
        price = prices.get(code)
        weight = float(weights[code])
        if price is None or not math.isfinite(float(price)) or float(price) <= 0:
            continue
        lots = int((weight * capital) // (float(price) * lot_size))
        if lots <= 0:
            continue
        qty = lots * lot_size
        shares[code] = qty
        invested += qty * float(price)
    return {
        'shares': shares,
        'invested_weight': invested / capital,
        'residual_cash_weight': max(0.0, 1.0 - invested / capital),
    }


def concentration(weights: Mapping[str, float]) -> Dict[str, Any]:
    """集中度口径：HHI、有效持仓数 1/HHI、最大单票权重与权重和。"""
    total = sum(float(v) for v in weights.values() if v > 0)
    if total <= 0:
        return {'weight_sum': 0.0, 'hhi': None, 'effective_n': None,
                'max_weight': None}
    scaled = [float(v) / total for v in weights.values() if v > 0]
    hhi = sum(x * x for x in scaled)
    return {'weight_sum': total, 'hhi': hhi,
            'effective_n': (1.0 / hhi) if hhi > 0 else None,
            'max_weight': max(scaled)}
