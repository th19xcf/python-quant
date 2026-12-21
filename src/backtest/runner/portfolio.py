"""组合构建：目标权重（score / inverse_vol / risk_parity / erc / mean_variance）、
单票上限与整手现金残差。

口径 2026-12-20（详见 ``docs/runner_组合构建与约束_2026-12-20.md``）：

- ``score``：按因子方向把截面值转成「越高越好」，减去截面最小值后归一化；
  全相等或截面为空时退化为等权（调用方据返回标记计入 ``fallback_days``）。
- ``inverse_vol``：权重 ∝ 1/σ，σ 为该日为止 ``vol_window`` 个交易日 hfq 对数
  收益的样本标准差（与 ``compute.vol_panel`` 同口径）；缺窗口的标的不参与，
  全部缺失时退化为等权。
- ``risk_parity``：以同一窗口的对数收益协方差做等风险贡献，乘性迭代至收敛；
  与 ``inverse_vol`` 的差别是计入相关性。
- ``erc``（2026-12-21）：与 ``risk_parity`` 同一等风险贡献核，差别是协方差
  可选 ``sample``（样本，``np.cov(ddof=1)``）或 ``ledoit_wolf``（向 μI 收缩
  的简化 Ledoit-Wolf）；两资产时 ERC 恒等于逆波动率。
- ``mean_variance``（2026-12-21）：runner 无预期收益输入，固定按**最小方差**
  求解（仅多头、权重和=1，active-set 精确解）；需要 μ 的均值方差不在本模块
  实现，避免产出标注与实际口径不符的结果。
- 单票上限：water-filling 迭代；上限之和不足 1 时保留现金残差，不加杠杆。
- 整手：``shares=floor(w*capital/price/lot)*lot``，残差留现金不四舍五入补满。

``erc`` / ``mean_variance`` 在窗口不足或样本退化（非有限、零方差、样本协方差
秩亏）时**不**退化为等权：返回空权重与原因码，由调用方报错或记
``requires_data``。既有 ``score`` / ``inverse_vol`` / ``risk_parity`` 的退化
口径不变（仍退化为等权并计入 ``fallback_days``）。

本模块只做权重算术，不涉及撮合、成本或引擎状态。
"""
from __future__ import annotations

import math
from datetime import date
from typing import Any, Dict, List, Mapping, Sequence, Tuple

import numpy as np

WEIGHTING_METHODS: Tuple[str, ...] = (
    'equal', 'score', 'inverse_vol', 'risk_parity', 'erc', 'mean_variance')
DEFAULT_VOL_WINDOW = 60
COV_ESTIMATORS: Tuple[str, ...] = ('sample', 'ledoit_wolf')
DEFAULT_COV_ESTIMATOR = 'sample'
#: 与 ``risk_parity`` 同源的对角加性岭项，保证协方差正定可解。
COV_RIDGE = 1e-12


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


def ledoit_wolf_cov(matrix: np.ndarray) -> np.ndarray:
    """Ledoit-Wolf 简化实现：样本协方差向 ``μI`` 收缩，强度取解析最优值。

    口径（Ledoit & Wolf 2004 的「well-conditioned」目标）：

    - ``S = X_c'X_c / T``（列中心化后的有偏样本协方差，``μ = tr(S)/N``）；
    - ``δ = Σ_{i≥j}(S_ij − μ·1[i=j])²``，``β = Σ_{i≥j}Σ_t(x_ti·x_tj − S_ij)²``；
    - 收缩强度 ``λ = clip(β / (T·δ), 0, 1)``，``Σ̂ = (1−λ)S + λμI``。

    只用 numpy 与矩阵二次型，无随机成分：同一输入逐值确定。样本退化
    （``δ`` 非正、非有限或 ``T < 2``）抛 ``ValueError``，不返回静默结果。
    """
    x = np.asarray(matrix, dtype=float)
    t, n = x.shape
    if t < 2 or n < 1:
        raise ValueError(f'协方差样本不足：T={t}, N={n}（至少 2 行 1 列）')
    centered = x - x.mean(axis=0)
    emp = centered.T @ centered / t
    mu = float(np.trace(emp)) / n
    eye = np.eye(n)
    diff = emp - mu * eye
    delta = (float(np.sum(diff ** 2)) + float(np.sum(np.diag(diff) ** 2))) / 2.0
    squared = centered ** 2
    moments = squared.T @ squared
    beta = (float(np.sum(moments)) + float(np.trace(moments))) / 2.0
    beta -= t * (float(np.sum(emp ** 2)) + float(np.sum(np.diag(emp) ** 2))) / 2.0
    if not (math.isfinite(delta) and math.isfinite(beta)) or delta <= 0:
        raise ValueError('协方差收缩失败：样本二阶矩退化（δ 非正或非有限）')
    shrink = min(max(beta / (t * delta), 0.0), 1.0)
    return (1.0 - shrink) * emp + shrink * mu * eye


def covariance_estimate(matrix: np.ndarray, estimator: str = DEFAULT_COV_ESTIMATOR
                        ) -> np.ndarray:
    """按估计器算协方差矩阵（未加岭项）；非法估计器直接报参数错误。"""
    if estimator not in COV_ESTIMATORS:
        raise ValueError(
            f'协方差估计器必须是 {list(COV_ESTIMATORS)} 之一，收到 {estimator!r}')
    array = np.asarray(matrix, dtype=float)
    if estimator == 'ledoit_wolf':
        return ledoit_wolf_cov(array)
    n = array.shape[1]
    return np.atleast_2d(np.cov(array, rowvar=False, ddof=1)).reshape(n, n)


def covariance_problem(cov: np.ndarray) -> str:
    """协方差退化诊断：正常返回空串，否则返回原因码（调用方据此报错）。

    三类退化：非有限值、某标的方差非正（常数收益）、样本协方差秩亏
    （``N > T−1`` 等，ERC / 最小方差解不唯一）。秩亏用未加岭项的矩阵判定，
    否则 ``1e-12`` 岭项会把奇异矩阵「修」成全秩而漏报。
    """
    array = np.asarray(cov, dtype=float)
    if array.ndim != 2 or array.shape[0] != array.shape[1] or array.shape[0] == 0:
        return 'degenerate_sample:not_square'
    if not np.all(np.isfinite(array)):
        return 'degenerate_sample:non_finite'
    if float(np.min(np.diag(array))) <= 0:
        return 'degenerate_sample:zero_variance'
    if int(np.linalg.matrix_rank(array)) < array.shape[0]:
        return 'degenerate_sample:rank_deficient'
    return ''


def _covariance_inputs(returns: Mapping[str, Mapping[date, float]],
                       codes: Sequence[str], day: date, window: int,
                       estimator: str) -> Tuple[List[str], np.ndarray | None, str]:
    """协方差类权重的前置：筛可用标的 → 对齐窗口 → 估计协方差并诊断退化。"""
    usable = [code for code in codes
              if len([d for d in (returns.get(code) or {}) if d <= day]) >= window]
    if len(usable) < 2:
        return usable, None, 'insufficient_history'
    _dates, matrix, reason = aligned_returns(returns, usable, day, window)
    if matrix is None:
        return usable, None, reason
    try:
        cov = covariance_estimate(matrix, estimator)
    except ValueError as exc:
        return usable, None, f'degenerate_sample:{exc}'
    reason = covariance_problem(cov)
    if reason:
        return usable, None, reason
    return usable, cov + np.eye(len(usable)) * COV_RIDGE, ''


def erc_weights(returns: Mapping[str, Mapping[date, float]],
                codes: Sequence[str], day: date, window: int,
                cov_estimator: str = DEFAULT_COV_ESTIMATOR
                ) -> Tuple[Dict[str, float], List[str], str]:
    """等风险贡献权重（仅多头、和为 1）；返回 ``(weights, 参与标的, 失败原因)``。

    窗口不足或样本退化时返回空权重与原因码（``insufficient_history`` /
    ``window_short`` / ``degenerate_sample:*``），**不**退化为等权。
    """
    usable, cov, reason = _covariance_inputs(
        returns, list(codes), day, window, cov_estimator)
    if cov is None:
        return {}, usable, reason
    weights = _risk_parity_core(cov)
    return ({code: float(value) for code, value in zip(usable, weights, strict=False)},
            usable, '')


def _min_variance_long_only(cov: np.ndarray, tol: float = 1e-12
                            ) -> np.ndarray | None:
    """仅多头、和为 1 的最小方差解：``min w'Σw`` s.t. ``1'w=1``、``w≥0``。

    等式约束下的闭式解 ``w = Σ⁻¹1 / (1'Σ⁻¹1)``，出现负权重时按「去掉最负
    分量」逐个剔除后重解（无上界情形的标准 active-set 流程）。没有可行解
    （剔除后权重和仍非正或线性系统不可解）返回 ``None``，由调用方报错。
    """
    n = cov.shape[0]
    active = list(range(n))
    for _ in range(n):
        sub = cov[np.ix_(active, active)]
        ones = np.ones(len(active))
        try:
            sol = np.linalg.solve(sub, ones)
        except np.linalg.LinAlgError:
            sol = np.linalg.lstsq(sub, ones, rcond=None)[0]
        total = float(np.sum(sol))
        if not math.isfinite(total) or total <= 1e-15:
            return None
        weights = sol / total
        if float(np.min(weights)) >= -tol:
            out = np.zeros(n)
            out[active] = np.maximum(weights, 0.0)
            scale = float(np.sum(out))
            return out / scale if scale > 0 else None
        active.pop(int(np.argmin(weights)))
        if not active:
            return None
    return None


def mean_variance_weights(returns: Mapping[str, Mapping[date, float]],
                          codes: Sequence[str], day: date, window: int,
                          cov_estimator: str = DEFAULT_COV_ESTIMATOR
                          ) -> Tuple[Dict[str, float], List[str], str]:
    """均值方差权重；runner 无预期收益输入，按**最小方差**求解并返回原因码。

    约束仅多头、和为 1（不加杠杆、不做空）。窗口不足、样本退化或线性系统
    不可解时返回空权重与原因码，**不**退化为等权。
    """
    usable, cov, reason = _covariance_inputs(
        returns, list(codes), day, window, cov_estimator)
    if cov is None:
        return {}, usable, reason
    weights = _min_variance_long_only(cov)
    if weights is None:
        return {}, usable, 'degenerate_sample:singular'
    return ({code: float(value) for code, value in zip(usable, weights, strict=False)},
            usable, '')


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
