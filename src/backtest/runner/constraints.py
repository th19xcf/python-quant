"""组合约束：中性化、历史模拟 VaR/CVaR、事后跟踪误差与换手上限。

每项约束都是「目标权重 → 调整后权重 + 报告」的映射，不涉及撮合与成本：

- ``industry_neutral``：按标签把总权重均分到各组（组内按原权重比例分配），
  缺标签即 ``requires_data``，不按 0 暴露处理。
- ``style_neutral``：默认（``style_neutral_method='equal_group'``）沿用旧的
  按风格标签均分组行为，历史结果逐位不变；改为 ``'regression'`` 时对当前
  权重做「行业哑变量 + 指定风格暴露」的截面 OLS，取正残差归一为新权重，
  使组合对控制风格无净暴露（缺暴露/行业标签即 ``requires_data``）。
- ``var_limit`` / ``cvar_limit``：历史模拟法，取该日为止 ``var_window`` 个
  交易日组合收益的 ``var_confidence`` 分位（CVaR 取尾部均值）；超限按线性
  比例整体缩仓（现金残差自然增加）。
- ``te_limit``：相对基准的事后跟踪误差（``te_window`` 滚动窗口、年化），
  超限时在 ``[0,1]`` 内缩放风险资产；缩放后仍超限则 ``relaxed=true``。
- ``turnover_limit``：单边换手 ``0.5·Σ|w-w_prev|`` 超限时向昨仓线性回插。
- ``max_industry_weight``：行业权重上限的凸投影（见 :func:`apply_industry_cap`），
  在组合约束与单票上限之后施加；缺行业标签的标的归入 ``unmapped`` 单列一桶。

缺基准、缺标签或窗口不足一律 ``status='requires_data'`` 且 ``value=None``，
不得用 0 代替。
"""
from __future__ import annotations

import math
from datetime import date
from typing import Any, Dict, List, Mapping, Sequence, Tuple

import numpy as np

from . import portfolio

DEFAULT_VAR_WINDOW = 60
DEFAULT_VAR_CONFIDENCE = 0.95
DEFAULT_TE_WINDOW = 60
DEFAULT_PERIODS_PER_YEAR = 252.0
DEFAULT_MAX_INDUSTRY_WEIGHT = 0.30
UNMAPPED_INDUSTRY = 'unmapped'


def _requires(limit: float | None, note: str) -> Dict[str, Any]:
    return {'status': 'requires_data', 'value': None, 'limit': limit,
            'relaxed': False, 'scale': None, 'note': note}


def neutralize_regression(
    weights: Mapping[str, float],
    exposures: Mapping[str, Mapping[str, float]] | None,
    *,
    industry_labels: Mapping[str, str] | None = None,
    controls: Sequence[str] = (),
) -> Tuple[Dict[str, float], Dict[str, Any]]:
    """回归中性化：对当前权重做「行业 + 指定风格」OLS，取正残差归一。

    模型 ``w = α + Σ_j γ_j·1[行业=j] + Σ_s β_s·exposure_s + ε``；把残差
    （截断为 0）归一回原总权重，使新组合对控制风格与行业均无净暴露。
    缺暴露面板、缺行业标签或权重标的缺暴露一律 ``requires_data``，不退回
    均权、也不按 0 暴露处理。
    """
    active = {code: float(weight) for code, weight in weights.items() if weight > 0}
    if not active:
        return dict(weights), _requires(0.0, '权重为空，无法回归中性化')
    if not exposures:
        return dict(weights), _requires(
            0.0, '缺少风格暴露面板（requires_data）：先用 '
            'src.risk.style_exposure 生成 local_style_* 暴露')
    if not industry_labels:
        return dict(weights), _requires(
            0.0, '回归中性化需要行业标签（requires_data）')
    codes = sorted(active)
    missing_industry = [c for c in codes if not industry_labels.get(c)]
    if missing_industry:
        return dict(weights), _requires(
            0.0, f'{len(missing_industry)} 只标的缺少行业标签：{missing_industry[:5]}')
    missing_exposure = [c for c in codes if not exposures.get(c)]
    if missing_exposure:
        return dict(weights), _requires(
            0.0, f'{len(missing_exposure)} 只标的缺少风格暴露：'
                 f'{missing_exposure[:5]}')
    controls = tuple(controls)
    if controls:
        incomplete = [c for c in codes
                      if any(exposures[c].get(style) is None for style in controls)]
        if incomplete:
            return dict(weights), _requires(
                0.0, f'{len(incomplete)} 只标的缺少控制风格暴露：{incomplete[:5]}')

    y = np.array([active[code] for code in codes], dtype=float)
    columns = [np.ones(len(codes))]
    industries = sorted({industry_labels[code] for code in codes})
    for industry in industries[1:]:
        columns.append(np.array([1.0 if industry_labels[code] == industry else 0.0
                                 for code in codes]))
    for style in controls:
        columns.append(np.array([float(exposures[code][style])
                                 for code in codes]))
    design = np.column_stack(columns)
    beta, *_ = np.linalg.lstsq(design, y, rcond=None)
    residual = y - design @ beta
    positive = np.clip(residual, 0.0, None)
    if positive.sum() <= 0.0:
        return dict(weights), {
            'status': 'not_binding', 'value': 0.0, 'limit': 0.0,
            'relaxed': False, 'scale': None,
            'note': '残差全非正，无可行重分配，保留原权重'}
    positive *= float(y.sum() / positive.sum())
    adjusted = {code: float(value) for code, value in zip(codes, positive,
                                                          strict=True)}
    before = _max_net_exposure(active, exposures, controls)
    after = _max_net_exposure(adjusted, exposures, controls)
    status = 'applied' if after <= max(before, 0.0) - 1e-12 else 'not_binding'
    return adjusted, {'status': status, 'value': before, 'limit': 0.0,
                      'relaxed': False, 'scale': None,
                      'note': (f'{len(controls)} 个控制风格 + {len(industries)} '
                               f'个行业；净暴露 {before:.6g} → {after:.6g}')}


def _max_net_exposure(weights: Mapping[str, float],
                      exposures: Mapping[str, Mapping[str, float]],
                      controls: Sequence[str]) -> float:
    total = sum(weights.values())
    if total <= 0 or not controls:
        return 0.0
    return max(abs(sum(weight * float(exposures[code][style])
                       for code, weight in weights.items()) / total)
               for style in controls)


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


def _soft_cap(members: Mapping[str, float], cap: float) -> Dict[str, float]:
    """组内软阈值投影：``min ½Σ(w-w0)²`` s.t. ``Σw ≤ cap``、``w ≥ 0``。

    解为 ``w_i = max(0, w0_i - λ)``，λ 由 ``Σw_i = cap`` 二分求得（λ 越大
    越接近等分，即 water-filling）；数值上用上界 ``hi`` 保证 ``Σw ≤ cap``。
    """
    total = sum(members.values())
    if total <= cap:
        return {code: float(value) for code, value in members.items()}
    lo, hi = 0.0, max(members.values())
    for _ in range(200):
        mid = (lo + hi) / 2.0
        left = sum(max(0.0, value - mid) for value in members.values())
        if left > cap:
            lo = mid
        else:
            hi = mid
        if hi - lo <= 1e-15:
            break
    out = {code: max(0.0, float(value) - hi)
           for code, value in members.items()}
    size = sum(out.values())
    if size <= 1e-15:
        return {}
    scale = min(1.0, cap / size)
    return {code: value * scale for code, value in out.items() if value * scale > 0}


def apply_industry_cap(weights: Mapping[str, float], labels: Mapping[str, str] | None,
                       cap: float | None) -> Tuple[Dict[str, float], Dict[str, Any]]:
    """行业权重上限的凸投影（事后构造约束，不改目标函数、不改单票上限）。

    约束为「各行业总权重 ≤ cap」且 ``w ≥ 0``，目标是最小化与原始权重的
    L2 偏离；行业分组互斥，故投影可按组独立求解（组内软阈值 = water-filling）。
    缺行业标签的标的归入 ``unmapped`` 单列一桶，与其它行业同受上限约束
    （不静默放宽）。投影只减仓、不再分配到其它行业，因此投影后总权重可能
    ``< 1``：这就是「上限不可行」的显式结果，以 ``cash`` / ``note`` 告警，
    ``relaxed`` 恒为 ``False``（不放宽上限）。
    """
    out = {code: float(weight) for code, weight in weights.items()
           if float(weight) > 0}
    if cap is None or not out:
        return out, {'status': 'not_binding', 'value': max(out.values(), default=None),
                     'limit': cap, 'relaxed': False, 'scale': None, 'cash': 0.0,
                     'deviation_l1': 0.0, 'note': '无权重或未设行业上限'}
    groups: Dict[str, Dict[str, float]] = {}
    for code, weight in out.items():
        bucket = (labels or {}).get(code) or UNMAPPED_INDUSTRY
        groups.setdefault(bucket, {})[code] = weight
    before = max(sum(members.values()) for members in groups.values())
    capped = sorted(name for name, members in groups.items()
                    if sum(members.values()) > cap + 1e-12)
    if not capped:
        return out, {'status': 'not_binding', 'value': float(before), 'limit': cap,
                     'relaxed': False, 'scale': None, 'cash': 0.0,
                     'deviation_l1': 0.0, 'note': ''}
    projected: Dict[str, float] = {}
    for name, members in groups.items():
        target = _soft_cap(members, cap) if name in capped else \
            {code: float(value) for code, value in members.items()}
        projected.update(target)
    deviation = sum(abs(projected.get(code, 0.0) - weight)
                    for code, weight in out.items())
    total = sum(projected.values())
    cash = max(0.0, 1.0 - total)
    after = max(sum(projected.get(code, 0.0) for code in members)
                for members in groups.values())
    warning = ''
    if cash > 1e-9:
        warning = (f'行业上限 × 可投行业数 < 100%：按 water-filling 填到各自上限后'
                   f'保留现金 {cash:.6f}（未放宽上限）')
    return projected, {
        'status': 'applied', 'value': float(before), 'limit': cap,
        'relaxed': False, 'scale': None, 'cash': float(cash),
        'deviation_l1': float(deviation), 'max_industry_actual': float(after),
        'capped_buckets': capped,
        'unmapped_weight': float(sum(projected.get(code, 0.0) for code in
                                     groups.get(UNMAPPED_INDUSTRY, {}))),
        'note': warning,
    }


def apply_constraints(
    weights: Mapping[str, float], config: Mapping[str, Any], *,
    day: date,
    industry_labels: Mapping[str, str] | None = None,
    style_labels: Mapping[str, str] | None = None,
    style_exposures: Mapping[str, Mapping[str, float]] | None = None,
    returns: Mapping[str, Mapping[date, float]] | None = None,
    benchmark_returns: Mapping[date, float] | None = None,
    prev_weights: Mapping[str, float] | None = None,
    periods_per_year: float = DEFAULT_PERIODS_PER_YEAR,
) -> Tuple[Dict[str, float], Dict[str, Any]]:
    """依次施加已启用的约束，返回调整后权重与逐项报告。

    ``style_neutral_method`` 缺省 ``'equal_group'``（旧行为，历史结果逐位不变）；
    显式设为 ``'regression'`` 才走 :func:`neutralize_regression`，控制风格取
    ``style_neutral_controls``（如 ``['local_style_size', 'local_style_value']``）。
    """
    current: Dict[str, float] = {c: float(w) for c, w in weights.items() if w > 0}
    report: Dict[str, Any] = {}
    if config.get('industry_neutral'):
        current, report['industry_neutral'] = neutralize(
            current, industry_labels, '行业')
    if config.get('style_neutral'):
        method = str(config.get('style_neutral_method', 'equal_group'))
        if method == 'regression':
            current, report['style_neutral'] = neutralize_regression(
                current, style_exposures, industry_labels=industry_labels,
                controls=tuple(config.get('style_neutral_controls') or ()))
        elif method == 'equal_group':
            current, report['style_neutral'] = neutralize(
                current, style_labels, '风格')
        else:
            current, report['style_neutral'] = current, _requires(
                0.0, f'未知 style_neutral_method：{method!r}')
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
