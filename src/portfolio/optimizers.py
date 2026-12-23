"""组合权重优化：最大 Sharpe、最小波动与风险平价。

本模块只做组合构建，不读写 ``data/``；回测侧仅在显式开关
``constraints.optimizer`` 打开时调用 :func:`project_weights` 做带约束求解。
输入与输出统一为年化口径（调用方保证预期收益与协方差已年化）：

- 输入：预期收益向量 + 协方差矩阵，或收益矩阵（用于估计协方差）；
- 输出：权重、组合年化收益 / 波动 / Sharpe、风险贡献与求解诊断；
- 收敛闸门：原生后端未收敛（``success=False``）时默认抛 ``not_converged`` 而不
  返回权重，显式 ``require_convergence=False`` 才放行并留证；
- 缺少数据或样本不足时抛 ``requires_data``，不填零、不伪造。

默认后端为 numpy / scipy 的 SLSQP；``pypfopt`` / ``riskfolio`` 仅是惰性
可选适配，未安装不影响默认路径。
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
from scipy.optimize import minimize

from src.portfolio.covariance import (
    condition_number,
    estimate_covariance,
    stabilize_covariance,
    validate_covariance,
)
from src.portfolio.errors import (
    OptimizationFailedError,
    PortfolioInputError,
    RequiresDataError,
)

METHODS = ('max_sharpe', 'min_volatility', 'risk_parity')
#: 目标严格凸、线性约束下最优点唯一的分支：可固定用解析梯度并收缩初值。
_CONVEX_METHODS = frozenset({'min_volatility'})
#: 需先做齐次变换再求解的分支：Sharpe 比在原空间非凸，变换后是线性约束下的
#: 严格凸二次规划（见 :meth:`PortfolioOptimizer._solve_convex_max_sharpe`）。
_CONVEX_FORM_METHODS = frozenset({'max_sharpe'})
#: 初值收缩为单一逆波动点的分支：凸目标下多初值必然收敛到同一最优点。
_SINGLE_START_METHODS = _CONVEX_METHODS | _CONVEX_FORM_METHODS
BACKENDS = ('native', 'pypfopt', 'riskfolio')
_EPS = 1e-12
_FEASIBILITY_TOL = 1e-6
_BACKEND_TOL = 1e-4


def _finite_or_none(value: float) -> float | None:
    """非有限标量（nan / inf）转为 ``None``，保证输出符合标准 JSON。"""
    number = float(value)
    return number if np.isfinite(number) else None


def _industry_constraint_jacobian(size: int, indices: np.ndarray) -> np.ndarray:
    """行业上限约束 ``cap - sum(w[indices])`` 的梯度：命中位 ``-1``，其余 ``0``。"""
    jacobian = np.zeros(size, dtype=float)
    jacobian[indices] = -1.0
    return jacobian


@dataclass(frozen=True)
class OptimizationResult:
    """单次组合优化的权重、组合指标、诊断与收敛判定。"""

    weights: np.ndarray
    asset_names: tuple[str, ...]
    expected_return: float
    volatility: float
    sharpe: float
    risk_contributions: np.ndarray
    diagnostics: dict[str, Any]
    converged: bool = True

    @property
    def convergence(self) -> dict[str, Any]:
        """收敛判定证据块：求解器状态、迭代与目标评估次数、初值点收敛数。

        ``converged=False`` 只可能出现在显式放行（``require_convergence=False``）
        的情形；默认路径未收敛即抛错，不产出权重。
        """
        diagnostics = self.diagnostics
        return {
            'converged': bool(self.converged),
            'solver_success': bool(diagnostics.get('solver_success', False)),
            'solver_status': int(diagnostics.get('solver_status', 0)),
            'solver_message': str(diagnostics.get('solver_message', '')),
            'iterations': int(diagnostics.get('solver_iterations', 0)),
            'evaluations': int(diagnostics.get('solver_evaluations', 0)),
            'starts': int(diagnostics.get('solver_starts', 0)),
            'converged_starts': int(diagnostics.get('solver_converged_starts', 0)),
            'nonconverged_allowed': bool(
                diagnostics.get('nonconverged_allowed', False)),
        }

    @property
    def solver_state(self) -> dict[str, Any]:
        """结构化求解状态：求解器名、成功标志、状态码、迭代数、消息、目标值、
        非零权重数与放行标志，供旁车落盘与下游门禁逐键校验。"""
        diagnostics = self.diagnostics
        return {
            'solver': str(diagnostics.get('solver_name', 'unknown')),
            'success': bool(diagnostics.get('solver_success', False)),
            'status_code': int(diagnostics.get('solver_status', 0)),
            'nit': int(diagnostics.get('solver_iterations', 0)),
            'message': str(diagnostics.get('solver_message', '')),
            'objective': diagnostics.get('objective'),
            'n_nonzero': int(diagnostics.get('n_nonzero', 0)),
            'allow_nonconverged': bool(
                diagnostics.get('nonconverged_allowed', False)),
        }

    def as_dict(self) -> dict[str, Any]:
        """转为可 JSON 序列化的字典（非有限标量转为 ``None``）。"""
        return {
            'weights': {
                name: float(weight)
                for name, weight in zip(self.asset_names, self.weights, strict=True)
            },
            'portfolio_return': float(self.expected_return),
            'portfolio_volatility': float(self.volatility),
            'sharpe': _finite_or_none(self.sharpe),
            'risk_contributions': {
                name: float(value)
                for name, value in zip(
                    self.asset_names, self.risk_contributions, strict=True)
            },
            'converged': bool(self.converged),
            'convergence': self.convergence,
            'solver_state': self.solver_state,
            'diagnostics': dict(self.diagnostics),
        }


def summarize_solver_states(
    states: list[dict[str, Any]],
    rebalance_dates: list[str] | None = None,
) -> dict[str, Any]:
    """把逐次求解的 ``solver_state`` 汇总为回测结果顶层的收敛摘要。

    键名沿用 ``solver_state`` 已有字段：``success`` / ``allow_nonconverged``；
    计数键为 ``solves``（总求解次数）、``nonconverged``（不收敛次数）、
    ``blocked``（不收敛且未放行即失败次数）与 ``allow_nonconverged``（放行次
    数），日期键 ``rebalance_dates`` 列出涉及不收敛的再平衡日。``failed`` 为
    门禁判定结果（``blocked > 0``）。
    """
    rows = list(states)
    nonconverged = [row for row in rows if not bool(row.get('success'))]
    blocked = [row for row in nonconverged
               if not bool(row.get('allow_nonconverged'))]
    allowed = [row for row in nonconverged
               if bool(row.get('allow_nonconverged'))]
    if rebalance_dates is None:
        dates = [str(row['date']) for row in nonconverged if row.get('date')]
    else:
        dates = [str(day) for day in rebalance_dates]
    return {
        'solves': len(rows),
        'nonconverged': len(nonconverged),
        'blocked': len(blocked),
        'allow_nonconverged': len(allowed),
        'rebalance_dates': list(dict.fromkeys(dates)),
        'failed': bool(blocked),
    }


def require_solver_convergence(summary: dict[str, Any]) -> None:
    """门禁：存在「不收敛且未放行」即抛错，退出码语义沿用 CLI 的 5。

    只有显式放行（``allow_nonconverged=True``）的记录才允许进入汇总，
    其余一律判失败，禁止把不收敛解当正常回测结果静默消费。
    """
    from src.portfolio.errors import OptimizationFailedError

    blocked = int(summary.get('blocked') or 0)
    if not blocked:
        return
    dates = ', '.join(str(day) for day in (summary.get('rebalance_dates') or []))
    raise OptimizationFailedError(
        f'{blocked} 次组合求解未收敛且未放行（再平衡日：{dates or "unknown"}）',
        code='not_converged',
    )


@dataclass(frozen=True)
class ProjectionResult:
    """目标权重到「单票上限 + 行业上限 + 权重和 ≤ 1」可行域的凸投影结果。"""

    weights: dict[str, float]
    solver_state: dict[str, Any]
    cash: float
    deviation_l1: float
    industry_weights: dict[str, float]
    capped_buckets: tuple[str, ...]


def _water_level(values: Sequence[float], cap: float) -> tuple[float, int]:
    """带下界 0 的 water-filling 水平线：解 ``Σ max(0, v−λ) ≤ cap`` 的最小 λ。"""
    lo, hi = 0.0, max(values)
    steps = 0
    for _ in range(200):
        mid = (lo + hi) / 2.0
        if sum(max(0.0, value - mid) for value in values) > cap:
            lo = mid
        else:
            hi = mid
        steps += 1
        if hi - lo <= 1e-15:
            break
    return hi, steps


def project_weights(
    target_weights: Mapping[str, float],
    *,
    max_weight: float | None = None,
    industry_labels: Mapping[str, str] | None = None,
    industry_cap: float | None = None,
    unmapped_bucket: str = 'unmapped',
) -> ProjectionResult:
    """把目标权重投影到上限可行域（不改目标偏好、不引入 μ）。

    求解 ``min ½Σ(w−w0)²``，约束为 ``0 ≤ w_i ≤ max_weight``、每个行业桶
    ``Σ_{i∈桶} w_i ≤ industry_cap`` 与 ``Σ w_i ≤ 1``。行业分组互斥，故最优解
    按桶独立求解，每桶是带单票上界的 water-filling（``min(u_i, max(0, w0_i−λ))``，
    只减不增，故 ``Σ w ≤ Σ w0`` 自动成立）。缺标签的标的归入 ``unmapped`` 单列
    一桶、同受上限约束；上限之和不够 100% 时填到各自上限、剩余留现金，不放宽
    上限（下游 ``relaxed`` 恒 False）。
    """
    targets = {str(code): float(weight) for code, weight in target_weights.items()
               if float(weight) > 0}
    if not targets:
        raise PortfolioInputError('目标权重为空，无法做上限投影')
    if not np.all(np.isfinite(np.fromiter(targets.values(), dtype=float))):
        raise PortfolioInputError('目标权重含 NaN / inf')
    upper = 1.0
    if max_weight is not None:
        upper = float(max_weight)
        if not 0.0 < upper <= 1.0:
            raise PortfolioInputError(f'单票上限须在 (0, 1]，实际 {upper}')
    cap = None
    if industry_cap is not None:
        cap = float(industry_cap)
        if not 0.0 < cap <= 1.0:
            raise PortfolioInputError(f'行业上限须在 (0, 1]，实际 {cap}')
        if industry_labels is None:
            raise PortfolioInputError('行业上限需要行业标签，不接受空标签')
    groups: dict[str, list[str]] = {}
    for code in targets:
        bucket = (industry_labels or {}).get(code) or unmapped_bucket
        groups.setdefault(str(bucket), []).append(code)

    weights: dict[str, float] = {}
    capped: list[str] = []
    iterations = 0
    for bucket in sorted(groups):
        codes = sorted(groups[bucket])
        # 单票上限先投影（只减不增），再按桶 water-filling 到行业上限。
        base = {code: min(upper, targets[code]) for code in codes}
        if cap is not None and sum(base.values()) > cap + 1e-12:
            level, steps = _water_level([base[code] for code in codes], cap)
            iterations += steps
            base = {code: max(0.0, base[code] - level) for code in codes}
            capped.append(bucket)
        weights.update({code: value for code, value in base.items()
                        if value > 1e-15})
    total = float(sum(weights.values()))
    cash = max(0.0, 1.0 - total)
    deviation = float(sum(abs(weights.get(code, 0.0) - weight)
                          for code, weight in targets.items()))
    industry_weights = {bucket: float(sum(weights.get(code, 0.0) for code in codes))
                        for bucket, codes in groups.items()}
    message = ''
    if cash > 1e-9:
        message = (f'行业上限 × 可投桶数 < 100%：water-filling 填到各自上限后'
                   f'保留现金 {cash:.6f}（未放宽上限）')
    return ProjectionResult(
        weights=weights,
        solver_state={
            'solver': 'water_filling',
            'success': True,
            'status_code': 0,
            'nit': iterations,
            'message': message,
            'objective': None,
            'n_nonzero': len(weights),
            'allow_nonconverged': False,
        },
        cash=cash,
        deviation_l1=deviation,
        industry_weights=industry_weights,
        capped_buckets=tuple(capped),
    )


@dataclass
class PortfolioOptimizer:
    """组合优化器（默认 numpy / scipy 原生实现）。

    Args:
        method: ``max_sharpe`` / ``min_volatility`` / ``risk_parity``。
        weight_bounds: 全资产统一 ``(下界, 上界)``，默认 long-only ``(0, 1)``。
        max_weight: 单票上限，叠加在 ``weight_bounds`` 上界之上。
        industry_map: ``资产名 -> 行业``，与 ``industry_caps`` 同时提供时生效。
        industry_caps: ``行业 -> 权重上限``；未列出的行业不加上限。
        style_exposures: ``资产名 -> {风格名: 暴露}``，与 ``style_exposure_caps``
            同时提供时生效（如 ``local_style_size``）。
        style_exposure_caps: ``风格名 -> |组合净暴露| 上限``；关闭（``None``）时
            不添加任何约束，结果与加入该能力前逐位一致。
        risk_free_rate: 年化无风险利率，仅 Sharpe 与诊断使用。
        covariance_method: 由收益矩阵估计协方差的方法（``sample`` / ``ledoit_wolf``）。
        backend: ``native``（默认）或惰性可选的 ``pypfopt`` / ``riskfolio``。
        annualize_covariance: 估计协方差时是否年化；直接给定协方差时不生效。
        periods_per_year: 年化周期数，默认 252。
        analytic_gradient: 原生后端是否使用目标函数解析梯度；默认 ``False``
            （有限差分，与基线行为一致）。置 ``True`` 可把目标评估次数降
            1~2 个数量级，但 max_sharpe 在 n≥100 时可能触发 SLSQP 线搜索
            失败（已知问题，不在本补丁修求解器）。凸分支 ``min_volatility``
            无条件走解析梯度，不受该开关影响；线性约束恒用解析 Jacobian。
        require_convergence: 原生后端是否要求求解器收敛；默认 ``True``。
            未收敛（``success=False``，如 SLSQP ``status=8``）时抛
            ``optimization_failed``（``code='not_converged'``），不返回权重；
            置 ``False`` 为显式放行，结果 ``converged=False`` 并在
            ``convergence`` / ``diagnostics`` 中留证。
    """

    method: str = 'max_sharpe'
    weight_bounds: tuple[float, float] = (0.0, 1.0)
    max_weight: float | None = None
    industry_map: Mapping[str, str] | None = None
    industry_caps: Mapping[str, float] | None = None
    style_exposures: Mapping[str, Mapping[str, float]] | None = None
    style_exposure_caps: Mapping[str, float] | None = None
    risk_free_rate: float = 0.0
    covariance_method: str = 'sample'
    backend: str = 'native'
    annualize_covariance: bool = True
    periods_per_year: int = 252
    analytic_gradient: bool = False
    require_convergence: bool = True

    def optimize(
        self,
        expected_returns: Any,
        covariance: Any = None,
        *,
        returns: Any = None,
        asset_names: Sequence[str] | None = None,
    ) -> OptimizationResult:
        """求解组合权重。

        ``covariance`` 优先于 ``returns``：同时提供时直接使用协方差矩阵，
        收益矩阵只作为后端适配的补充输入。两者都缺时抛 ``requires_data``。
        """
        self._validate_method_and_backend()
        mu = self._validate_expected_returns(expected_returns)
        n_assets = int(mu.size)
        names = self._validate_asset_names(asset_names, n_assets)

        covariance_source = 'input'
        shrinkage: float | None = None
        n_observations: int | None = None
        if covariance is not None:
            cov = validate_covariance(covariance, n_assets)
        else:
            if returns is None:
                raise RequiresDataError(
                    '缺少协方差矩阵或收益矩阵，无法构建组合（requires_data）')
            estimate = estimate_covariance(
                returns,
                method=self.covariance_method,
                annualize=self.annualize_covariance,
                periods_per_year=self.periods_per_year,
            )
            if estimate.n_assets != n_assets:
                raise PortfolioInputError(
                    f'收益矩阵资产数 {estimate.n_assets} 与预期收益维度 {n_assets} 不一致')
            cov = estimate.covariance
            covariance_source = f'estimated:{estimate.method}'
            shrinkage = estimate.shrinkage
            n_observations = estimate.n_observations

        cov, regularized = stabilize_covariance(cov)
        lower, upper = self._resolve_bounds(n_assets)
        industry = self._resolve_industry_constraints(names, lower)
        style = self._resolve_style_constraints(names)
        if style and self.backend != 'native':
            raise PortfolioInputError(
                '风格暴露上限目前只在 native 后端实现，'
                f'当前 backend={self.backend!r}')

        if self.backend == 'native':
            weights, solver, solve_stats = self._solve_native(
                mu, cov, lower, upper, industry, style)
            converged = bool(solver.success)
        else:
            weights = self._backend_weights(
                mu, cov, names, lower, upper, industry, returns, style)
            solver = _BackendSolver(self.backend)
            # 第三方后端在适配层内部已判定成功与否，失败会抛错而非返回权重。
            solve_stats = {}
            converged = True

        return self._build_result(
            weights, mu, cov, names,
            covariance_source=covariance_source,
            shrinkage=shrinkage,
            n_observations=n_observations,
            regularized=regularized,
            lower=lower,
            upper=upper,
            solver=solver,
            converged=converged,
            solve_stats=solve_stats,
        )

    def _validate_method_and_backend(self) -> None:
        if self.method not in METHODS:
            raise PortfolioInputError(
                f'未知优化方法：{self.method!r}，可选 {", ".join(METHODS)}')
        if self.backend not in BACKENDS:
            raise PortfolioInputError(
                f'未知后端：{self.backend!r}，可选 {", ".join(BACKENDS)}')

    @staticmethod
    def _validate_expected_returns(expected_returns: Any) -> np.ndarray:
        if expected_returns is None:
            raise RequiresDataError('缺少预期收益向量（requires_data）')
        try:
            mu = np.asarray(expected_returns, dtype=float)
        except (TypeError, ValueError) as exc:
            raise PortfolioInputError(f'预期收益无法转为浮点数组：{exc}') from exc
        mu = np.ravel(mu)
        if mu.size == 0:
            raise RequiresDataError('预期收益为空（requires_data）')
        if not np.all(np.isfinite(mu)):
            raise PortfolioInputError('预期收益含 NaN / inf')
        return mu

    @staticmethod
    def _validate_asset_names(
        asset_names: Sequence[str] | None, n_assets: int,
    ) -> tuple[str, ...]:
        if asset_names is None:
            return tuple(f'asset_{index}' for index in range(n_assets))
        names = tuple(str(name) for name in asset_names)
        if len(names) != n_assets:
            raise PortfolioInputError(
                f'资产名数量 {len(names)} 与预期收益维度 {n_assets} 不一致')
        if len(set(names)) != n_assets:
            raise PortfolioInputError('资产名重复，权重无法按名称唯一映射')
        return names

    def _resolve_bounds(self, n_assets: int) -> tuple[np.ndarray, np.ndarray]:
        try:
            lower_value, upper_value = self.weight_bounds
        except (TypeError, ValueError) as exc:
            raise PortfolioInputError(
                f'weight_bounds 须为 (下界, 上界)，实际 {self.weight_bounds!r}') from exc
        lower_value = float(lower_value)
        upper_value = float(upper_value)
        if not np.isfinite([lower_value, upper_value]).all():
            raise PortfolioInputError('weight_bounds 含 NaN / inf')
        if lower_value > upper_value:
            raise PortfolioInputError(
                f'权重下界 {lower_value} 大于上界 {upper_value}')
        lower = np.full(n_assets, lower_value)
        upper = np.full(n_assets, upper_value)
        if self.max_weight is not None:
            cap = float(self.max_weight)
            if not 0.0 < cap <= 1.0:
                raise PortfolioInputError(f'单票上限须在 (0, 1]，实际 {cap}')
            upper = np.minimum(upper, cap)
        if np.any(lower > upper + _FEASIBILITY_TOL):
            raise PortfolioInputError('权重下界大于有效上界（单票上限过紧）')
        if float(np.sum(upper)) < 1.0 - _FEASIBILITY_TOL:
            raise PortfolioInputError('权重上界之和 < 1，约束不可行')
        if float(np.sum(lower)) > 1.0 + _FEASIBILITY_TOL:
            raise PortfolioInputError('权重下界之和 > 1，约束不可行')
        return lower, upper

    def _resolve_industry_constraints(
        self, names: tuple[str, ...], lower: np.ndarray,
    ) -> tuple[tuple[np.ndarray, float], ...]:
        if self.industry_map is None and self.industry_caps is None:
            return ()
        if self.industry_map is None or self.industry_caps is None:
            raise PortfolioInputError('行业上限需同时提供 industry_map 与 industry_caps')
        mapping = {str(key): str(value) for key, value in self.industry_map.items()}
        caps = {str(key): float(value) for key, value in self.industry_caps.items()}
        missing = [name for name in names if name not in mapping]
        if missing:
            raise PortfolioInputError(f'行业映射缺少资产：{missing}')
        groups: dict[str, list[int]] = {}
        for index, name in enumerate(names):
            groups.setdefault(mapping[name], []).append(index)
        constraints: list[tuple[np.ndarray, float]] = []
        for industry in sorted(caps):
            cap = caps[industry]
            if not 0.0 < cap <= 1.0:
                raise PortfolioInputError(f'行业 {industry!r} 上限须在 (0, 1]，实际 {cap}')
            indices = groups.get(industry)
            if not indices:
                raise PortfolioInputError(f'行业上限指向不存在的行业：{industry!r}')
            index_array = np.asarray(indices, dtype=int)
            if float(lower[index_array].sum()) > cap + _FEASIBILITY_TOL:
                raise PortfolioInputError(f'行业 {industry!r} 的下界之和超过上限 {cap}')
            constraints.append((index_array, cap))
        if len(constraints) == len(groups):
            total_cap = sum(cap for _, cap in constraints)
            if total_cap < 1.0 - _FEASIBILITY_TOL:
                raise PortfolioInputError('全部行业上限之和 < 1，权重和无法达到 1')
        return tuple(constraints)

    def _resolve_style_constraints(
        self, names: tuple[str, ...],
    ) -> tuple[tuple[np.ndarray, float, str], ...]:
        """风格暴露上限：``|Σ w_i·e_i| <= cap``，与行业 caps 并列的线性约束。"""
        if self.style_exposure_caps is None:
            return ()
        if self.style_exposures is None:
            raise PortfolioInputError(
                '风格暴露上限需同时提供 style_exposures 与 style_exposure_caps')
        missing = [name for name in names if name not in self.style_exposures]
        if missing:
            raise PortfolioInputError(f'风格暴露缺少资产：{missing}')
        constraints: list[tuple[np.ndarray, float, str]] = []
        for style in sorted(self.style_exposure_caps):
            cap = float(self.style_exposure_caps[style])
            if not np.isfinite(cap) or cap <= 0.0:
                raise PortfolioInputError(
                    f'风格 {style!r} 暴露上限须为正数，实际 {cap}')
            vector = np.array(
                [float(self.style_exposures[name].get(style, float('nan')))
                 for name in names], dtype=float)
            if not np.all(np.isfinite(vector)):
                raise PortfolioInputError(f'风格 {style!r} 暴露含缺失或非有限值')
            constraints.append((vector, cap, style))
        return tuple(constraints)

    def _solve_native(
        self,
        mu: np.ndarray,
        cov: np.ndarray,
        lower: np.ndarray,
        upper: np.ndarray,
        industry: tuple[tuple[np.ndarray, float], ...],
        style: tuple[tuple[np.ndarray, float, str], ...] = (),
    ) -> tuple[np.ndarray, Any, dict[str, int]]:
        """多初值 SLSQP；返回 ``(权重, 最优初值的 OptimizeResult, 初值统计)``。

        ``require_convergence=True`` 时只在收敛初值之间比目标值，无收敛初值才退回
        未收敛最优解并按 ``not_converged`` 抛错，不把未收敛权重交给下游；
        ``require_convergence=False`` 时按目标值取解并放行、留证。
        """
        # max_sharpe 走凸形式（齐次变换后的严格凸 QP）：原空间的 Sharpe 比非凸，
        # SLSQP 会在最优点附近误报 status=8 而默认路径直接拿不到权重。全部资产
        # 超额收益 ≤ 0 时齐次归一化 (μ−r_f)'y = 1 不可行，退回下面的多初值路径。
        if self.method in _CONVEX_FORM_METHODS and float(
                np.max(mu - float(self.risk_free_rate))) > _EPS:
            return self._solve_convex_max_sharpe(
                mu, cov, lower, upper, industry, style)
        bounds = [
            (float(low), float(high))
            for low, high in zip(lower, upper, strict=True)
        ]
        constraints: list[dict[str, Any]] = [{
            'type': 'eq',
            'fun': lambda w: float(np.sum(w)) - 1.0,
        }]
        for indices, cap in industry:
            constraints.append({
                'type': 'ineq',
                'fun': lambda w, idx=indices, limit=cap: limit - float(np.sum(w[idx])),
            })
        offset = len(constraints)
        for vector, cap, _style in style:
            constraints.append({
                'type': 'ineq',
                'fun': lambda w, vec=vector, limit=cap: limit - float(w @ vec),
            })
            constraints.append({
                'type': 'ineq',
                'fun': lambda w, vec=vector, limit=cap: limit + float(w @ vec),
            })
        objective = self._objective(mu, cov)
        # 凸分支（min_volatility）无条件接解析梯度：梯度公式与目标一一对应且无
        # 奇点（不像 max_sharpe 有 w'μ−r_f 符号与接近零波动率的病态），恒优于
        # 有限差分；非凸分支仍按 analytic_gradient 开关决定。
        use_analytic_gradient = (
            self.analytic_gradient or self.method in _CONVEX_METHODS)
        gradient = self._gradient(mu, cov) if use_analytic_gradient else None
        # 约束均为线性，恒用解析 Jacobian：既省去无意义的有限差分，
        # 也避免约束梯度噪声污染解；目标梯度仍可按开关退回有限差分。
        constraints[0]['jac'] = lambda w: np.ones(int(np.size(w)))
        for constraint, (indices, _cap) in zip(
                constraints[1:offset], industry, strict=True):
            constraint['jac'] = (
                lambda w, idx=indices: _industry_constraint_jacobian(
                    int(np.size(w)), idx))
        for index, (vector, _cap, _style) in enumerate(style):
            constraints[offset + 2 * index]['jac'] = (
                lambda w, vec=vector: -vec)
            constraints[offset + 2 * index + 1]['jac'] = (
                lambda w, vec=vector: vec)
        best: tuple[float, np.ndarray, Any] | None = None
        converged_best: tuple[float, np.ndarray, Any] | None = None
        solve_stats = {'starts': 0, 'converged_starts': 0}
        for start in self._starting_points(mu, cov, lower, upper, self.method):
            outcome = minimize(
                objective,
                start,
                jac=gradient,
                method='SLSQP',
                bounds=bounds,
                constraints=constraints,
                options={'maxiter': 500, 'ftol': 1e-12},
            )
            solve_stats['starts'] += 1
            if bool(outcome.success):
                solve_stats['converged_starts'] += 1
            weights = np.asarray(outcome.x, dtype=float)
            penalty = self._infeasibility(weights, lower, upper, industry, style)
            value = float(outcome.fun) if np.isfinite(outcome.fun) else float('inf')
            # 容差内的约束残差视为 0，避免机器精度噪声（~1e-16）压过目标差（~1e-12）
            # 主导多初值点选择；超出容差仍按 1e6 重罚。
            excess = max(0.0, penalty - _FEASIBILITY_TOL)
            score = value + excess * 1e6
            if best is None or score < best[0]:
                best = (score, weights, outcome)
            if bool(outcome.success) and (
                    converged_best is None or score < converged_best[0]):
                converged_best = (score, weights, outcome)
        if best is None:
            raise OptimizationFailedError('SLSQP 未返回任何解')
        # 要求收敛时只在收敛解之间比目标值：未收敛解的目标值常只低 ~1e-10（机器精度
        # 噪声），若参与比较会盖掉已收敛解并触发误拦。全部未收敛才退回未收敛最优解，
        # 交由下面的闸门按原语义报错。
        pool = converged_best if (
            self.require_convergence and converged_best is not None) else best
        _, weights, outcome = pool
        violation = self._infeasibility(weights, lower, upper, industry, style)
        if violation > _FEASIBILITY_TOL:
            raise OptimizationFailedError(
                f'组合约束不可行或求解失败（违反量 {violation:.3g}）：{outcome.message}')
        if not bool(outcome.success) and self.require_convergence:
            raise OptimizationFailedError(
                f'求解器未收敛（success=False，status={int(outcome.status)}，'
                f'nit={int(getattr(outcome, "nit", 0))}，'
                f'nfev={int(getattr(outcome, "nfev", 0))}，'
                f'约束违反量 {violation:.3g}）：{outcome.message}；'
                f'{solve_stats["converged_starts"]}/{solve_stats["starts"]} 个初值收敛；'
                '如需接受该解请显式放行 require_convergence=False'
                '（CLI: --allow-nonconverged）',
                code='not_converged',
            )
        return weights, outcome, solve_stats

    def _solve_convex_max_sharpe(
        self,
        mu: np.ndarray,
        cov: np.ndarray,
        lower: np.ndarray,
        upper: np.ndarray,
        industry: tuple[tuple[np.ndarray, float], ...],
        style: tuple[tuple[np.ndarray, float, str], ...] = (),
    ) -> tuple[np.ndarray, Any, dict[str, int]]:
        """max_sharpe 的凸形式：齐次变换后解线性约束下的严格凸 QP。

        Sharpe ``(w'μ−r_f)/√(w'Σw)`` 在原空间非凸；取 ``y = w/(w'(μ−r_f))`` 后
        ``y'Σy = 1/Sharpe²``，故最小化 ``y'Σy`` 等价于最大化 Sharpe，且权重上下
        界、行业上限、风格暴露上限在 ``y`` 空间仍是齐次线性的：:

            min_y   y'Σy
            s.t.    (μ−r_f)'y = 1
                    lower·Σy ≤ y ≤ upper·Σy
                    Σ_{i∈I} y_i ≤ cap·Σy        （行业上限）
                    |y'vec| ≤ cap·Σy            （风格暴露上限）

        再按 ``w = y/Σy`` 还原。线性约束 + 严格凸二次目标对 SLSQP 是良性问题，
        不再出现原非凸 Sharpe 问题上的 ``status=8``（Positive directional
        derivative）误判；梯度复用 :meth:`_gradient` 的二次型分支，初值与
        ``min_volatility`` 一致只用单一逆波动点。``objective`` 仍回报原问题的负
        Sharpe（变换目标与尺度耦合，不对外暴露），其余诊断字段语义不变。
        """
        n_assets = int(mu.size)
        excess = np.asarray(mu, dtype=float) - float(self.risk_free_rate)
        ones = np.ones(n_assets)
        identity = np.eye(n_assets)
        # 每条约束都是 ``row @ y >= 0``：权重上下界与行业 / 风格上限在齐次变换下
        # 全部线性，合并成一个向量不等式，避免逐资产构造 2n 条约束函数。
        rows = [
            -np.outer(lower, ones) + identity,
            np.outer(upper, ones) - identity,
        ]
        for indices, cap in industry:
            row = float(cap) * ones
            row[indices] -= 1.0
            rows.append(row)
        for vector, cap, _style in style:
            rows.append(float(cap) * ones - vector)
            rows.append(float(cap) * ones + vector)
        if float(lower.min()) < 0.0:
            # 允许做空时 Σy<0 一侧等价于负 Sharpe 分支，加 Σy ≥ 0 把解限制在
            # 原问题要求的正超额收益一侧。
            rows.append(ones)
        matrix = np.vstack(rows)
        constraints: list[dict[str, Any]] = [
            {'type': 'eq', 'fun': lambda y: float(y @ excess) - 1.0,
             'jac': lambda y: excess},
            {'type': 'ineq', 'fun': lambda y: matrix @ y,
             'jac': lambda y: matrix},
        ]
        start = self._starting_points(mu, cov, lower, upper, self.method)[0]
        scale = float(start @ excess)
        if scale <= _EPS:
            # 逆波动初值落在非正超额上：朝正超额资产倾斜后再归一化，保证起点
            # 能缩放到 (μ−r_f)'y = 1。
            tilt = np.maximum(excess, 0.0)
            tilt = tilt / float(tilt.sum())
            start = np.clip(0.5 * start + 0.5 * tilt, lower, upper)
            start = start / float(start.sum())
            scale = float(start @ excess)
        if scale <= _EPS:
            raise OptimizationFailedError(
                'max_sharpe 凸形式无法归一化：初值超额收益不为正',
                code='not_converged')
        outcome = minimize(
            lambda y: float(y @ cov @ y),
            start / scale,
            jac=self._gradient(mu, cov, convex_form=True),
            method='SLSQP',
            constraints=constraints,
            options={'maxiter': 500, 'ftol': 1e-12},
        )
        y = np.asarray(outcome.x, dtype=float)
        total = float(np.sum(y))
        if not np.all(np.isfinite(y)) or total <= _EPS:
            raise OptimizationFailedError(
                f'max_sharpe 凸形式解不可用（Σy={total:.3g}）：{outcome.message}')
        weights = y / total
        violation = self._infeasibility(weights, lower, upper, industry, style)
        if violation > _FEASIBILITY_TOL:
            raise OptimizationFailedError(
                f'组合约束不可行或求解失败（违反量 {violation:.3g}）：{outcome.message}')
        if not bool(outcome.success) and self.require_convergence:
            raise OptimizationFailedError(
                f'求解器未收敛（success=False，status={int(outcome.status)}，'
                f'nit={int(getattr(outcome, "nit", 0))}，'
                f'nfev={int(getattr(outcome, "nfev", 0))}，'
                f'约束违反量 {violation:.3g}）：{outcome.message}；'
                f'{int(bool(outcome.success))}/1 个初值收敛；'
                '如需接受该解请显式放行 require_convergence=False'
                '（CLI: --allow-nonconverged）',
                code='not_converged',
            )
        # 变换目标 y'Σy 与尺度耦合，对外仍回报原问题的负 Sharpe。
        outcome.fun = self._objective(mu, cov)(weights)
        return weights, outcome, {
            'starts': 1, 'converged_starts': int(bool(outcome.success))}

    @staticmethod
    def _starting_points(
        mu: np.ndarray,
        cov: np.ndarray,
        lower: np.ndarray,
        upper: np.ndarray,
        method: str = 'max_sharpe',
    ) -> list[np.ndarray]:
        """按 ``method`` 收缩初值集合。

        - 凸分支（``min_volatility`` 与凸形式的 ``max_sharpe``）：目标严格凸、
          线性约束下最优点唯一，故只保留逆波动初值这一个初值——等权初值与朝高
          ``mu`` 集中的初值只会收敛到同一最优点，白付迭代与目标评估；200 组随机
          子集（含 0.02 下界、0.3~1.0 上界、行业上限）实测全部收敛且目标值与三
          初值有限差分基线最大差 < 5e-13。
        - 非凸分支（``risk_parity``，及超额收益全非正时退回的 ``max_sharpe``）：
          保留三个初值以降低落入局部最优的风险，不做收缩。
        """
        n_assets = int(mu.size)
        diagonal = np.diag(cov).astype(float)
        inverse_vol = np.where(
            diagonal > _EPS, 1.0 / np.sqrt(np.maximum(diagonal, _EPS)), 1.0)
        inverse_vol = inverse_vol / inverse_vol.sum()
        if method in _SINGLE_START_METHODS:
            return [np.clip(inverse_vol, lower, upper)]
        starts = [np.clip(np.full(n_assets, 1.0 / n_assets), lower, upper)]
        starts.append(np.clip(inverse_vol, lower, upper))
        concentrated = lower.copy()
        remaining = 1.0 - float(concentrated.sum())
        for index in np.argsort(-mu):
            if remaining <= _EPS:
                break
            addition = min(float(upper[index] - concentrated[index]), remaining)
            if addition > 0.0:
                concentrated[index] += addition
                remaining -= addition
        if remaining <= _FEASIBILITY_TOL:
            starts.append(concentrated)
        return starts

    @staticmethod
    def _infeasibility(
        weights: np.ndarray,
        lower: np.ndarray,
        upper: np.ndarray,
        industry: tuple[tuple[np.ndarray, float], ...],
        style: tuple[tuple[np.ndarray, float, str], ...] = (),
    ) -> float:
        array = np.asarray(weights, dtype=float)
        violation = abs(float(array.sum()) - 1.0)
        violation += float(np.maximum(lower - array, 0.0).sum())
        violation += float(np.maximum(array - upper, 0.0).sum())
        for indices, cap in industry:
            violation += max(0.0, float(array[indices].sum()) - cap)
        for vector, cap, _style in style:
            violation += max(0.0, abs(float(array @ vector)) - cap)
        return violation

    def _objective(self, mu: np.ndarray, cov: np.ndarray) -> Callable[[np.ndarray], float]:
        if self.method == 'min_volatility':
            return lambda w: float(w @ cov @ w)
        if self.method == 'max_sharpe':
            risk_free_rate = float(self.risk_free_rate)

            def negative_sharpe(w: np.ndarray) -> float:
                variance = float(w @ cov @ w)
                volatility = np.sqrt(max(variance, _EPS))
                return -(float(w @ mu) - risk_free_rate) / volatility

            return negative_sharpe
        n_assets = int(mu.size)

        def risk_parity(w: np.ndarray) -> float:
            marginal = cov @ w
            contributions = w * marginal
            target = float(w @ marginal) / n_assets
            return float(np.sum((contributions - target) ** 2))

        return risk_parity

    def _gradient(
        self, mu: np.ndarray, cov: np.ndarray, *, convex_form: bool = False,
    ) -> Callable[[np.ndarray], np.ndarray]:
        """目标函数的解析梯度，与 :meth:`_objective` 的各分支一一对应。

        ``convex_form=True`` 取凸形式变换目标的梯度 ``2Σy``（与 ``min_volatility``
        同形）：:meth:`_solve_convex_max_sharpe` 的齐次目标就是二次型 ``y'Σy``。
        """
        if convex_form or self.method == 'min_volatility':
            return lambda w: 2.0 * (cov @ w)
        if self.method == 'max_sharpe':
            risk_free_rate = float(self.risk_free_rate)

            def negative_sharpe_gradient(w: np.ndarray) -> np.ndarray:
                covariance_w = cov @ w
                variance = float(w @ covariance_w)
                effective = max(variance, _EPS)
                volatility = np.sqrt(effective)
                excess = float(w @ mu) - risk_free_rate
                return -(mu - excess * covariance_w / effective) / volatility

            return negative_sharpe_gradient
        n_assets = int(mu.size)

        def risk_parity_gradient(w: np.ndarray) -> np.ndarray:
            marginal = cov @ w
            contributions = w * marginal
            target = float(w @ marginal) / n_assets
            deviation = contributions - target
            return 2.0 * (deviation * marginal + cov @ (w * deviation))

        return risk_parity_gradient

    def _backend_weights(
        self,
        mu: np.ndarray,
        cov: np.ndarray,
        names: tuple[str, ...],
        lower: np.ndarray,
        upper: np.ndarray,
        industry: tuple[tuple[np.ndarray, float], ...],
        returns: Any,
        style: tuple[tuple[np.ndarray, float, str], ...] = (),
    ) -> np.ndarray:
        from src.portfolio.adapters import optimize_with_backend

        weights = optimize_with_backend(
            self.backend,
            mu,
            cov,
            method=self.method,
            lower=float(lower[0]),
            upper=float(upper[0]),
            industry=industry,
            risk_free_rate=float(self.risk_free_rate),
            returns=returns,
            asset_names=names,
        )
        array = np.asarray(weights, dtype=float).reshape(-1)
        if array.size != mu.size:
            raise OptimizationFailedError(
                f'后端 {self.backend} 返回权重数量 {array.size} 与资产数 {mu.size} 不一致')
        violation = self._infeasibility(array, lower, upper, industry, style)
        if violation > _BACKEND_TOL:
            raise OptimizationFailedError(
                f'后端 {self.backend} 返回的权重不满足约束（违反量 {violation:.3g}）')
        return array

    def _build_result(
        self,
        weights: np.ndarray,
        mu: np.ndarray,
        cov: np.ndarray,
        names: tuple[str, ...],
        *,
        covariance_source: str,
        shrinkage: float | None,
        n_observations: int | None,
        regularized: bool,
        lower: np.ndarray,
        upper: np.ndarray,
        solver: Any,
        converged: bool,
        solve_stats: Mapping[str, int],
    ) -> OptimizationResult:
        array = np.asarray(weights, dtype=float)
        expected_return = float(array @ mu)
        variance = float(array @ cov @ array)
        volatility = float(np.sqrt(max(variance, 0.0)))
        if volatility > _EPS:
            sharpe = (expected_return - float(self.risk_free_rate)) / volatility
        else:
            sharpe = float('nan')
        contributions = array * (cov @ array)
        total = float(contributions.sum())
        if total > _EPS:
            risk_contributions = contributions / total
        else:
            risk_contributions = np.zeros_like(array)

        industry_weights: dict[str, float] = {}
        if self.industry_map is not None:
            mapping = {str(key): str(value) for key, value in self.industry_map.items()}
            for name, weight in zip(names, array, strict=True):
                industry = mapping.get(name, 'unmapped')
                industry_weights[industry] = (
                    industry_weights.get(industry, 0.0) + float(weight))

        sum_squares = float(np.sum(array ** 2))
        condition = float(condition_number(cov))
        n_effective = float(1.0 / sum_squares) if sum_squares > _EPS else float('nan')
        diagnostics: dict[str, Any] = {
            'method': self.method,
            'backend': self.backend,
            'covariance_source': covariance_source,
            'covariance_shrinkage': shrinkage,
            'covariance_regularized': bool(regularized),
            'covariance_condition_number': _finite_or_none(condition),
            'n_assets': int(array.size),
            'n_observations': n_observations,
            'weights_sum': float(array.sum()),
            'max_weight': float(array.max()),
            'n_effective': _finite_or_none(n_effective),
            'lower_bound': float(lower.min()),
            'upper_bound': float(upper.min()),
            'industry_weights': industry_weights,
            'solver_success': bool(solver.success),
            'solver_status': int(solver.status),
            'solver_message': str(solver.message),
            'solver_name': 'SLSQP' if self.backend == 'native' else str(self.backend),
            'solver_iterations': int(getattr(solver, 'nit', 0)),
            'solver_evaluations': int(getattr(solver, 'nfev', 0)),
            'solver_starts': int(solve_stats.get('starts', 0)),
            'solver_converged_starts': int(solve_stats.get('converged_starts', 0)),
            'converged': bool(converged),
            'nonconverged_allowed': not self.require_convergence,
            'objective': _finite_or_none(float(getattr(solver, 'fun', float('nan')))),
            'n_nonzero': int(np.count_nonzero(np.abs(array) > _EPS)),
        }
        return OptimizationResult(
            weights=array,
            asset_names=names,
            expected_return=expected_return,
            volatility=volatility,
            sharpe=sharpe,
            risk_contributions=risk_contributions,
            diagnostics=diagnostics,
            converged=bool(converged),
        )


class _BackendSolver:
    """把第三方后端包装成与 scipy OptimizeResult 同形的诊断对象。"""

    def __init__(self, backend: str) -> None:
        self.success = True
        self.status = 0
        self.message = f'{backend} 后端'
        self.nit = 0
        self.fun = float('nan')


def optimize_portfolio(
    expected_returns: Any,
    covariance: Any = None,
    *,
    returns: Any = None,
    method: str = 'max_sharpe',
    asset_names: Sequence[str] | None = None,
    weight_bounds: tuple[float, float] = (0.0, 1.0),
    max_weight: float | None = None,
    industry_map: Mapping[str, str] | None = None,
    industry_caps: Mapping[str, float] | None = None,
    style_exposures: Mapping[str, Mapping[str, float]] | None = None,
    style_exposure_caps: Mapping[str, float] | None = None,
    risk_free_rate: float = 0.0,
    covariance_method: str = 'sample',
    backend: str = 'native',
    annualize_covariance: bool = True,
    periods_per_year: int = 252,
    analytic_gradient: bool = False,
    require_convergence: bool = True,
) -> OptimizationResult:
    """无状态便捷入口，参数语义见 :class:`PortfolioOptimizer`。"""
    optimizer = PortfolioOptimizer(
        method=method,
        weight_bounds=weight_bounds,
        max_weight=max_weight,
        industry_map=industry_map,
        industry_caps=industry_caps,
        style_exposures=style_exposures,
        style_exposure_caps=style_exposure_caps,
        risk_free_rate=risk_free_rate,
        covariance_method=covariance_method,
        backend=backend,
        annualize_covariance=annualize_covariance,
        periods_per_year=periods_per_year,
        analytic_gradient=analytic_gradient,
        require_convergence=require_convergence,
    )
    return optimizer.optimize(
        expected_returns, covariance, returns=returns, asset_names=asset_names)
