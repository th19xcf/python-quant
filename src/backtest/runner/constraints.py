"""组合约束：中性化、历史模拟 VaR/CVaR、事后跟踪误差与换手上限。

每项约束都是「目标权重 → 调整后权重 + 报告」的映射，不涉及撮合与成本：

- ``industry_neutral`` / ``style_neutral``：按标签把总权重均分到各组（组内按
  原权重比例分配），缺标签即 ``requires_data``，不按 0 暴露处理。
- ``var_limit`` / ``cvar_limit``：历史模拟法，取该日为止 ``var_window`` 个
  交易日组合收益的 ``var_confidence`` 分位（CVaR 取尾部均值）；超限按线性
  比例整体缩仓（现金残差自然增加）。
- ``te_limit``：相对基准的事后跟踪误差（``te_window`` 滚动窗口、年化），
  超限时在 ``[0,1]`` 内缩放风险资产；缩放后仍超限则 ``relaxed=true``。
- ``turnover_limit``：单边换手 ``0.5·Σ|w-w_prev|`` 超限时向昨仓线性回插。

缺基准、缺标签或窗口不足一律 ``status='requires_data'`` 且 ``value=None``，
不得用 0 代替。
"""
from __future__ import annotations

import math
from datetime import date
from typing import Any, Dict, List, Mapping, Tuple

import numpy as np

from . import portfolio

DEFAULT_VAR_WINDOW = 60
DEFAULT_VAR_CONFIDENCE = 0.95
DEFAULT_TE_WINDOW = 60
DEFAULT_PERIODS_PER_YEAR = 252.0


def _requires(limit: float | None, note: str) -> Dict[str, Any]:
    return {'status': 'requires_data', 'value': None, 'limit': limit,
            'relaxed': False, 'scale': None, 'note': note}


def neutralize(weights: Mapping[str, float], labels: Mapping[str, str] | None,
               kind: str) -> Tuple[Dict[str, float], Dict[str, Any]]:
    """按标签中性化：各组总权重相等，组内保持原权重比例。"""
    if not labels:
        return dict(weights), _requires(
            0.0, f'缺少{kind}标签来源，无法中性化（requires_data）')
    missing = sorted(code for code in weights if not labels.get(code))
    if missing:
        return dict(weights), _requires(
            0.0, f'{len(missing)} 只标的缺少{kind}标签：{missing[:5]}')
    groups: Dict[str, Dict[str, float]] = {}
    for code, weight in weights.items():
        if weight > 0:
            groups.setdefault(labels[code], {})[code] = float(weight)
    if not groups:
        return dict(weights), _requires(0.0, f'{kind}标签分组为空')
    share = 1.0 / len(groups)
    before = max(abs(sum(m.values()) - share) for m in groups.values())
    neutral: Dict[str, float] = {}
    for members in groups.values():
        total = sum(members.values())
        for code, weight in members.items():
            neutral[code] = share * (weight / total) if total > 0 \
                else share / len(members)
    return neutral, {
        'status': 'applied' if before > 1e-12 else 'not_binding',
        'value': float(before), 'limit': 0.0, 'relaxed': False,
        'scale': None, 'note': f'{len(groups)} 组{kind}中性',
    }


def _portfolio_returns(weights: Mapping[str, float],
                       returns: Mapping[str, Mapping[date, float]] | None,
                       day: date, window: int
                       ) -> Tuple[np.ndarray | None, List[date], str]:
    codes = sorted(code for code, weight in weights.items() if weight > 0)
    dates, matrix, reason = portfolio.aligned_returns(returns or {}, codes, day, window)
    if matrix is None:
        return None, dates, reason
    vec = np.array([float(weights[code]) for code in codes], dtype=float)
    return matrix @ vec, dates, ''


def apply_var(weights: Mapping[str, float], limit: float,
              returns: Mapping[str, Mapping[date, float]] | None, day: date,
              window: int, confidence: float, cvar: bool
              ) -> Tuple[Dict[str, float], Dict[str, Any]]:
    name = 'CVaR' if cvar else 'VaR'
    series, _dates, reason = _portfolio_returns(weights, returns, day, window)
    if series is None:
        return dict(weights), _requires(
            limit, f'{name} 需要 {window} 日完整历史：{reason}')
    if cvar:
        quantile = float(np.quantile(series, 1.0 - confidence))
        tail = series[series <= quantile]
        value = float(-tail.mean()) if tail.size else 0.0
    else:
        value = float(-np.quantile(series, 1.0 - confidence))
    value = max(0.0, value)
    if value <= limit:
        return dict(weights), {'status': 'not_binding', 'value': value,
                               'limit': limit, 'relaxed': False,
                               'scale': 1.0, 'note': ''}
    scale = limit / value
    scaled = {code: float(w) * scale for code, w in weights.items()}
    return scaled, {'status': 'applied', 'value': value, 'limit': limit,
                    'relaxed': False, 'scale': scale, 'note': ''}


def apply_te(weights: Mapping[str, float], limit: float,
             returns: Mapping[str, Mapping[date, float]] | None,
             benchmark: Mapping[date, float] | None, day: date, window: int,
             periods_per_year: float = DEFAULT_PERIODS_PER_YEAR
             ) -> Tuple[Dict[str, float], Dict[str, Any]]:
    """事后跟踪误差约束：按滚动窗口年化 TE 缩放风险资产。"""
    if not benchmark:
        return dict(weights), _requires(limit, '缺少基准收益序列（requires_data）')
    series, dates, reason = _portfolio_returns(weights, returns, day, window)
    if series is None:
        return dict(weights), _requires(
            limit, f'TE 需要 {window} 日完整历史：{reason}')
    try:
        bench = np.array([float(benchmark[d]) for d in dates], dtype=float)
    except KeyError as exc:
        return dict(weights), _requires(limit, f'基准缺少交易日 {exc}')

    def te(scale: float) -> float:
        return float(np.std(scale * series - bench, ddof=1)
                     * math.sqrt(periods_per_year))

    current = te(1.0)
    if current <= limit:
        return dict(weights), {'status': 'not_binding', 'value': current,
                               'limit': limit, 'relaxed': False,
                               'scale': 1.0, 'note': ''}
    var = float(np.var(series, ddof=1))
    cov = float(np.cov(series, bench, ddof=1)[0, 1])
    best = min(1.0, max(0.0, cov / var)) if var > 0 else 0.0
    if te(best) > limit:
        scale, relaxed = best, True
    else:
        low, high = best, 1.0
        for _ in range(80):
            mid = (low + high) / 2
            if te(mid) > limit:
                high = mid
            else:
                low = mid
        scale, relaxed = low, False
    scaled = {code: float(w) * scale for code, w in weights.items()}
    return scaled, {'status': 'applied', 'value': current, 'limit': limit,
                    'relaxed': relaxed, 'scale': scale,
                    'note': '缩放后仍超限（relaxed）' if relaxed else ''}


def apply_turnover(weights: Mapping[str, float], limit: float,
                   prev_weights: Mapping[str, float] | None
                   ) -> Tuple[Dict[str, float], Dict[str, Any]]:
    """换手上限：超限时向昨仓线性回插（保留部分调仓）。"""
    if not prev_weights:
        return dict(weights), {'status': 'not_binding', 'value': 0.0,
                               'limit': limit, 'relaxed': False, 'scale': 1.0,
                               'note': '首个调仓期无上期权重，换手按 0'}
    codes = set(weights) | set(prev_weights)
    turnover = 0.5 * sum(
        abs(float(weights.get(c, 0.0)) - float(prev_weights.get(c, 0.0)))
        for c in codes)
    if turnover <= limit:
        return dict(weights), {'status': 'not_binding', 'value': turnover,
                               'limit': limit, 'relaxed': False,
                               'scale': 1.0, 'note': ''}
    lam = limit / turnover
    blended = {c: float(prev_weights.get(c, 0.0))
               + lam * (float(weights.get(c, 0.0)) - float(prev_weights.get(c, 0.0)))
               for c in codes}
    kept = {c: v for c, v in blended.items() if v > 1e-15}
    return kept, {'status': 'applied', 'value': turnover, 'limit': limit,
                  'relaxed': False, 'scale': lam, 'note': ''}


def apply_constraints(
    weights: Mapping[str, float], config: Mapping[str, Any], *,
    day: date,
    industry_labels: Mapping[str, str] | None = None,
    style_labels: Mapping[str, str] | None = None,
    returns: Mapping[str, Mapping[date, float]] | None = None,
    benchmark_returns: Mapping[date, float] | None = None,
    prev_weights: Mapping[str, float] | None = None,
    periods_per_year: float = DEFAULT_PERIODS_PER_YEAR,
) -> Tuple[Dict[str, float], Dict[str, Any]]:
    """依次施加已启用的约束，返回调整后权重与逐项报告。"""
    current: Dict[str, float] = {c: float(w) for c, w in weights.items() if w > 0}
    report: Dict[str, Any] = {}
    if config.get('industry_neutral'):
        current, report['industry_neutral'] = neutralize(
            current, industry_labels, '行业')
    if config.get('style_neutral'):
        current, report['style_neutral'] = neutralize(
            current, style_labels, '风格')
    if config.get('var_limit') is not None:
        current, report['var_limit'] = apply_var(
            current, float(config['var_limit']), returns, day,
            int(config.get('var_window', DEFAULT_VAR_WINDOW)),
            float(config.get('var_confidence', DEFAULT_VAR_CONFIDENCE)),
            cvar=False)
    if config.get('cvar_limit') is not None:
        current, report['cvar_limit'] = apply_var(
            current, float(config['cvar_limit']), returns, day,
            int(config.get('var_window', DEFAULT_VAR_WINDOW)),
            float(config.get('var_confidence', DEFAULT_VAR_CONFIDENCE)),
            cvar=True)
    if config.get('te_limit') is not None:
        current, report['te_limit'] = apply_te(
            current, float(config['te_limit']), returns, benchmark_returns,
            day, int(config.get('te_window', DEFAULT_TE_WINDOW)),
            periods_per_year)
    if config.get('turnover_limit') is not None:
        current, report['turnover_limit'] = apply_turnover(
            current, float(config['turnover_limit']), prev_weights)
    return current, report
