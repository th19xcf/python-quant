"""runner 扩展点：权重方式、调仓频率与组合约束的解析与执行状态。

三组字段都是「默认关闭 / 默认等于现状」的扩展位：解析通过后一律把
实际生效值与执行状态写进 ``_resolved['extensions']``，供运行计划、
``metrics.json`` 与 ``--parse-only`` 摘要直接展示。未实现的取值不报错、
也不静默忽略，而是在 ``not_executed`` 中显式登记，并在真正执行回测前由
:func:`assert_executable` 拒绝，避免产出「标注与实际口径不一致」的结果。
"""
from __future__ import annotations

from typing import Any, Dict, List, Tuple

from .errors import SpecError

WEIGHTING_METHODS: Tuple[str, ...] = ('equal', 'score', 'inverse_vol', 'risk_parity')
IMPLEMENTED_WEIGHTING = frozenset({'equal'})

REBALANCE_FREQUENCIES: Tuple[str, ...] = (
    'monthly', 'quarterly', 'semi', 'weekly', 'threshold')
IMPLEMENTED_REBALANCE = frozenset({'monthly', 'quarterly', 'semi', 'weekly'})

CONSTRAINT_FLAGS: Tuple[str, ...] = ('industry_neutral', 'style_neutral')
CONSTRAINT_LIMITS: Tuple[str, ...] = (
    'var_limit', 'cvar_limit', 'te_limit', 'turnover_limit')
CONSTRAINT_FIELDS: Tuple[str, ...] = CONSTRAINT_FLAGS + CONSTRAINT_LIMITS


def constraint_defaults() -> Dict[str, Any]:
    """组合约束缺省值：中性化关闭、四类限额未设（均等价于不约束）。"""
    defaults: Dict[str, Any] = dict.fromkeys(CONSTRAINT_FLAGS, False)
    defaults.update(dict.fromkeys(CONSTRAINT_LIMITS))
    return defaults


def resolve_weighting(value: Any) -> str:
    if value is None:
        return 'equal'
    if not isinstance(value, str):
        raise SpecError(f'weighting 必须是字符串，收到 {value!r}')
    if value not in WEIGHTING_METHODS:
        raise SpecError(
            f'weighting 必须是 {list(WEIGHTING_METHODS)} 之一，收到 {value!r}')
    return value


def resolve_constraints(obj: Any) -> Dict[str, Any]:
    """组合约束占位：缺省全关；显式给对象时按白名单校验并补默认值。"""
    conf = constraint_defaults()
    if obj is None:
        return conf
    if not isinstance(obj, dict):
        raise SpecError('constraints 必须是对象（缺省即全部关闭）')
    unknown = sorted(set(obj) - set(CONSTRAINT_FIELDS))
    if unknown:
        raise SpecError(
            f'constraints 出现未知字段 {unknown}；'
            f'允许字段：{", ".join(CONSTRAINT_FIELDS)}')
    for name in CONSTRAINT_FLAGS:
        if name not in obj:
            continue
        flag = obj[name]
        if not isinstance(flag, bool):
            raise SpecError(f'constraints.{name} 必须是布尔值，收到 {flag!r}')
        conf[name] = flag
    for name in CONSTRAINT_LIMITS:
        if name not in obj:
            continue
        limit = obj[name]
        if limit is None or limit is False:
            conf[name] = None
            continue
        if isinstance(limit, bool) or not isinstance(limit, (int, float)) or limit <= 0:
            raise SpecError(
                f'constraints.{name} 必须是正数或 null（关闭），收到 {limit!r}')
        conf[name] = float(limit)
    return conf


def resolve(weighting: Any, rebalance_frequency: str,
            constraints: Any) -> Dict[str, Any]:
    """汇总三组扩展点的实际生效配置与执行状态。"""
    method = resolve_weighting(weighting)
    conf = resolve_constraints(constraints)
    enabled: List[str] = [name for name in CONSTRAINT_FLAGS if conf[name]]
    enabled += [f'{name}={conf[name]}' for name in CONSTRAINT_LIMITS
                if conf[name] is not None]

    not_executed: List[str] = []
    if method not in IMPLEMENTED_WEIGHTING:
        not_executed.append(f'weighting={method}')
    if rebalance_frequency not in IMPLEMENTED_REBALANCE:
        not_executed.append(f'rebalance.frequency={rebalance_frequency}')
    not_executed += [f'constraints.{item}' for item in enabled]

    return {
        'weighting': {
            'requested': method,
            'effective': method,
            'status': 'executed' if method in IMPLEMENTED_WEIGHTING else 'not_executed',
        },
        'rebalance_frequency': {
            'requested': rebalance_frequency,
            'effective': rebalance_frequency,
            'status': ('executed' if rebalance_frequency in IMPLEMENTED_REBALANCE
                       else 'not_executed'),
        },
        'constraints': {
            'requested': conf,
            'enabled': enabled,
            'status': 'not_executed' if enabled else 'disabled',
        },
        'not_executed': not_executed,
    }


def assert_executable(ext: Dict[str, Any]) -> None:
    """执行前闸门：请求了未实现能力即拒绝，不产出与标注不符的结果。"""
    pending = list(ext.get('not_executed') or [])
    if pending:
        raise SpecError(
            '以下扩展能力尚未实现（not_executed），不能用于回测执行：'
            f'{", ".join(pending)}；请改回默认值（weighting=equal、'
            'rebalance.frequency=monthly/quarterly/semi/weekly、constraints 全部关闭）'
            '或等待对应能力落地')
