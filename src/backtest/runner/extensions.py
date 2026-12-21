"""runner 扩展点：权重方式、调仓频率与组合约束的解析与执行状态。

三组字段都是「默认关闭 / 默认等于现状」的扩展位：解析通过后一律把
实际生效值与执行状态写进 ``_resolved['extensions']``，供运行计划、
``metrics.json`` 与 ``--parse-only`` 摘要直接展示。默认取值（``equal``、
月/季/半年/周频、约束全关）与解冻前逐值一致；未实现的取值不报错、
也不静默忽略，而是在 ``not_executed`` 中显式登记，并在真正执行回测前由
:func:`assert_executable` 拒绝，避免产出「标注与实际口径不一致」的结果。
"""
from __future__ import annotations

from typing import Any, Dict, List, Tuple

from .errors import SpecError

WEIGHTING_METHODS: Tuple[str, ...] = ('equal', 'score', 'inverse_vol', 'risk_parity')
IMPLEMENTED_WEIGHTING = frozenset(WEIGHTING_METHODS)

REBALANCE_FREQUENCIES: Tuple[str, ...] = (
    'monthly', 'quarterly', 'semi', 'weekly', 'threshold')
IMPLEMENTED_REBALANCE = frozenset(REBALANCE_FREQUENCIES)

CONSTRAINT_FLAGS: Tuple[str, ...] = ('industry_neutral', 'style_neutral')
CONSTRAINT_LIMITS: Tuple[str, ...] = (
    'var_limit', 'cvar_limit', 'te_limit', 'turnover_limit')
CONSTRAINT_TUNING: Tuple[str, ...] = ('var_window', 'te_window', 'var_confidence')
STYLE_NEUTRAL_METHODS: Tuple[str, ...] = ('equal_group', 'regression')
CONSTRAINT_OPTIONS: Tuple[str, ...] = (
    'style_neutral_method', 'style_neutral_controls')
CONSTRAINT_FIELDS: Tuple[str, ...] = (
    CONSTRAINT_FLAGS + CONSTRAINT_LIMITS + CONSTRAINT_TUNING + CONSTRAINT_OPTIONS)

DEFAULT_VOL_WINDOW = 60
DEFAULT_VAR_WINDOW = 60
DEFAULT_TE_WINDOW = 60
DEFAULT_VAR_CONFIDENCE = 0.95
WEIGHTING_KEYS: Tuple[str, ...] = ('method', 'max_weight', 'vol_window')


def constraint_defaults() -> Dict[str, Any]:
    """组合约束缺省值：中性化关闭、四类限额未设（均等价于不约束）。"""
    defaults: Dict[str, Any] = dict.fromkeys(CONSTRAINT_FLAGS, False)
    defaults.update(dict.fromkeys(CONSTRAINT_LIMITS))
    defaults['style_neutral_method'] = 'equal_group'
    defaults['style_neutral_controls'] = []
    return defaults


def resolve_weighting(value: Any) -> Dict[str, Any]:
    """权重配置：字符串（方法名）或对象（方法 + 单票上限 + 波动窗口）。"""
    conf: Dict[str, Any] = {
        'method': 'equal', 'max_weight': None, 'vol_window': DEFAULT_VOL_WINDOW}
    if value is None:
        return conf
    if isinstance(value, str):
        conf['method'] = _weighting_method(value)
        return conf
    if not isinstance(value, dict):
        raise SpecError('weighting 必须是字符串或对象'
                        '（{method, max_weight, vol_window}）')
    unknown = sorted(set(value) - set(WEIGHTING_KEYS))
    if unknown:
        raise SpecError(
            f'weighting 出现未知字段 {unknown}；允许字段：{", ".join(WEIGHTING_KEYS)}')
    if 'method' not in value:
        raise SpecError('weighting 对象必须给出 method')
    conf['method'] = _weighting_method(value['method'])
    if 'max_weight' in value:
        cap = value['max_weight']
        if cap is not None:
            if isinstance(cap, bool) or not isinstance(cap, (int, float)) \
                    or not (0 < cap <= 1):
                raise SpecError(
                    f'weighting.max_weight 必须在 (0, 1] 内或 null，收到 {cap!r}')
            cap = float(cap)
        if conf['method'] == 'equal' and cap is not None:
            raise SpecError(
                'weighting.max_weight 与 equal 冲突：equal 必须逐值不变，'
                '需要上限请改 score / inverse_vol / risk_parity')
        conf['max_weight'] = cap
    if 'vol_window' in value:
        window = value['vol_window']
        if isinstance(window, bool) or not isinstance(window, int) or window < 2:
            raise SpecError(f'weighting.vol_window 必须是 >=2 的整数，收到 {window!r}')
        if conf['method'] == 'equal':
            raise SpecError('weighting.vol_window 只在非 equal 方法下有效'
                            '（参数无人消费，不静默忽略）')
        conf['vol_window'] = window
    return conf


def _weighting_method(value: Any) -> str:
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
    for name in CONSTRAINT_TUNING:
        if name not in obj:
            continue
        conf[name] = _tuning_value(name, obj[name])
    return _style_option_values(conf, obj)


def _style_option_values(conf: Dict[str, Any], obj: Dict[str, Any],
                         ) -> Dict[str, Any]:
    """校验风格中性化的两个选项字段，并保证 controls 不被静默忽略。"""
    if 'style_neutral_method' in obj:
        method = obj['style_neutral_method']
        if method not in STYLE_NEUTRAL_METHODS:
            raise SpecError(
                f'constraints.style_neutral_method 必须是 '
                f'{list(STYLE_NEUTRAL_METHODS)} 之一，收到 {method!r}')
        conf['style_neutral_method'] = method
    if 'style_neutral_controls' in obj:
        controls = obj['style_neutral_controls']
        if not isinstance(controls, (list, tuple)) or not all(
                isinstance(item, str) and item for item in controls):
            raise SpecError(
                'constraints.style_neutral_controls 必须是风格名列表，'
                f'收到 {controls!r}')
        conf['style_neutral_controls'] = list(controls)
    if conf['style_neutral_controls'] \
            and conf['style_neutral_method'] != 'regression':
        raise SpecError(
            'style_neutral_controls 只在 style_neutral_method=regression 下生效，'
            '不为 equal_group 静默忽略')
    return conf


def _tuning_value(name: str, value: Any) -> Any:
    if name in ('var_window', 'te_window'):
        if isinstance(value, bool) or not isinstance(value, int) or value < 2:
            raise SpecError(f'constraints.{name} 必须是 >=2 的整数，收到 {value!r}')
        return value
    if isinstance(value, bool) or not isinstance(value, (int, float)) \
            or not (0 < value < 1):
        raise SpecError(f'constraints.{name} 必须在 (0, 1) 内，收到 {value!r}')
    return float(value)


def resolve(weighting: Any, rebalance_frequency: str,
            constraints: Any) -> Dict[str, Any]:
    """汇总三组扩展点的实际生效配置与执行状态。"""
    conf = weighting if isinstance(weighting, dict) else resolve_weighting(weighting)
    method = conf['method']
    limits = resolve_constraints(constraints)
    enabled: List[str] = [name for name in CONSTRAINT_FLAGS if limits[name]]
    enabled += [f'{name}={limits[name]}' for name in CONSTRAINT_LIMITS
                if limits[name] is not None]

    not_executed: List[str] = []
    if method not in IMPLEMENTED_WEIGHTING:
        not_executed.append(f'weighting={method}')
    if rebalance_frequency not in IMPLEMENTED_REBALANCE:
        not_executed.append(f'rebalance.frequency={rebalance_frequency}')
    constraints_status = 'enabled' if enabled else 'disabled'

    weighting_info: Dict[str, Any] = {
        'requested': method,
        'effective': method,
        'status': 'executed' if method in IMPLEMENTED_WEIGHTING else 'not_executed',
    }
    if method != 'equal':
        # 默认 equal 不加参数键，保持解冻前结果逐值不变。
        weighting_info['parameters'] = {
            'max_weight': conf['max_weight'],
            'vol_window': conf['vol_window'],
        }
    constraints_info: Dict[str, Any] = {
        'requested': limits,
        'enabled': enabled,
        'status': constraints_status,
    }
    tuning = {name: limits[name] for name in CONSTRAINT_TUNING if name in limits}
    if tuning:
        constraints_info['parameters'] = tuning
    if (limits['style_neutral_method'] != 'equal_group'
            or limits['style_neutral_controls']):
        constraints_info['options'] = {
            'style_neutral_method': limits['style_neutral_method'],
            'style_neutral_controls': list(limits['style_neutral_controls']),
        }
    return {
        'weighting': weighting_info,
        'rebalance_frequency': {
            'requested': rebalance_frequency,
            'effective': rebalance_frequency,
            'status': ('executed' if rebalance_frequency in IMPLEMENTED_REBALANCE
                       else 'not_executed'),
        },
        'constraints': constraints_info,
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
