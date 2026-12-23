"""runner 扩展点：权重方式、调仓频率与组合约束的解析与执行状态。

三组字段都是「默认关闭 / 默认等于现状」的扩展位：解析通过后一律把
实际生效值与执行状态写进 ``_resolved['extensions']``，供运行计划、
``metrics.json`` 与 ``--parse-only`` 摘要直接展示。默认取值（``equal``、
月/季/半年/周频、约束全关）与解冻前逐值一致；未实现的取值不报错、
也不静默忽略，而是在 ``not_executed`` 中显式登记，并在真正执行回测前由
:func:`assert_executable` 拒绝，避免产出「标注与实际口径不一致」的结果。

2026-12-21 新增两个权重方法（协方差类）：

- ``erc``：等风险贡献（精确解，乘性迭代），协方差可由 ``cov_estimator``
  选 ``sample``（样本协方差）或 ``ledoit_wolf``（收缩估计，默认不开启）；
- ``mean_variance``：均值方差；runner 当前无预期收益输入，一律按
  **最小方差**（仅多头、和为 1）求解，并在 ``_resolved`` 与权重报告里
  以 ``objective='min_variance'`` 标注，不静默冒充带 μ 的均值方差。

``cov_estimator`` 只对上述两个方法生效，其它方法显式配置即报错（参数无
人消费不静默忽略）；默认 ``sample``，与既有 ``risk_parity`` 口径一致。
"""
from __future__ import annotations

from typing import Any, Dict, List, Tuple

from .errors import SpecError

WEIGHTING_METHODS: Tuple[str, ...] = (
    'equal', 'score', 'inverse_vol', 'risk_parity', 'erc', 'mean_variance')
IMPLEMENTED_WEIGHTING = frozenset(WEIGHTING_METHODS)

#: 协方差估计器：仅 ``erc`` / ``mean_variance`` 消费；缺省取 ``sample``。
COV_ESTIMATORS: Tuple[str, ...] = ('sample', 'ledoit_wolf')
COV_ESTIMATOR_METHODS: Tuple[str, ...] = ('erc', 'mean_variance')
DEFAULT_COV_ESTIMATOR = 'sample'

REBALANCE_FREQUENCIES: Tuple[str, ...] = (
    'monthly', 'quarterly', 'semi', 'weekly', 'threshold')
IMPLEMENTED_REBALANCE = frozenset(REBALANCE_FREQUENCIES)

CONSTRAINT_FLAGS: Tuple[str, ...] = ('industry_neutral', 'style_neutral')
CONSTRAINT_LIMITS: Tuple[str, ...] = (
    'var_limit', 'cvar_limit', 'te_limit', 'turnover_limit',
    'max_industry_weight')
CONSTRAINT_TUNING: Tuple[str, ...] = ('var_window', 'te_window', 'var_confidence')
STYLE_NEUTRAL_METHODS: Tuple[str, ...] = ('equal_group', 'regression')
CONSTRAINT_OPTIONS: Tuple[str, ...] = (
    'style_neutral_method', 'style_neutral_controls', 'optimizer')
CONSTRAINT_FIELDS: Tuple[str, ...] = (
    CONSTRAINT_FLAGS + CONSTRAINT_LIMITS + CONSTRAINT_TUNING + CONSTRAINT_OPTIONS)

DEFAULT_VOL_WINDOW = 60
DEFAULT_VAR_WINDOW = 60
DEFAULT_TE_WINDOW = 60
DEFAULT_VAR_CONFIDENCE = 0.95
WEIGHTING_KEYS: Tuple[str, ...] = (
    'method', 'max_weight', 'vol_window', 'cov_estimator')


def constraint_defaults() -> Dict[str, Any]:
    """组合约束缺省值：中性化关闭、四类限额未设（均等价于不约束）。"""
    defaults: Dict[str, Any] = dict.fromkeys(CONSTRAINT_FLAGS, False)
    defaults.update(dict.fromkeys(CONSTRAINT_LIMITS))
    defaults['style_neutral_method'] = 'equal_group'
    defaults['style_neutral_controls'] = []
    # 组合优化路径：null/false 关闭（权重逐位不变），true/'projection' 打开。
    defaults['optimizer'] = None
    return defaults


def resolve_weighting(value: Any) -> Dict[str, Any]:
    """权重配置：字符串（方法名）或对象（方法 + 单票上限 + 波动窗口 + 协方差估计）。

    字符串形式只写方法名，``cov_estimator`` 对 ``erc`` / ``mean_variance``
    取缺省 ``sample``；对象形式显式给出的 ``cov_estimator`` 只允许与这两个
    方法搭配，其它方法配置即报错（参数无人消费不静默忽略）。
    """
    conf: Dict[str, Any] = {
        'method': 'equal', 'max_weight': None, 'vol_window': DEFAULT_VOL_WINDOW}
    if value is None:
        return conf
    if isinstance(value, str):
        conf['method'] = _weighting_method(value)
        if conf['method'] in COV_ESTIMATOR_METHODS:
            conf['cov_estimator'] = DEFAULT_COV_ESTIMATOR
        return conf
    if not isinstance(value, dict):
        raise SpecError('weighting 必须是字符串或对象'
                        '（{method, max_weight, vol_window, cov_estimator}）')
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
                '需要上限请改 score / inverse_vol / risk_parity / erc / '
                'mean_variance')
        conf['max_weight'] = cap
    if 'vol_window' in value:
        window = value['vol_window']
        if isinstance(window, bool) or not isinstance(window, int) or window < 2:
            raise SpecError(f'weighting.vol_window 必须是 >=2 的整数，收到 {window!r}')
        if conf['method'] == 'equal':
            raise SpecError('weighting.vol_window 只在非 equal 方法下有效'
                            '（参数无人消费，不静默忽略）')
        conf['vol_window'] = window
    conf.update(_cov_estimator_value(conf['method'], value.get('cov_estimator'),
                                     'cov_estimator' in value))
    return conf


def _cov_estimator_value(method: str, value: Any, given: bool) -> Dict[str, Any]:
    """校验协方差估计器：只对协方差类方法生效，未给时补缺省 ``sample``。"""
    if not given:
        return ({'cov_estimator': DEFAULT_COV_ESTIMATOR}
                if method in COV_ESTIMATOR_METHODS else {})
    if method not in COV_ESTIMATOR_METHODS:
        raise SpecError(
            f'weighting.cov_estimator 只在 {list(COV_ESTIMATOR_METHODS)} 下有效，'
            f'当前 method={method!r}（参数无人消费，不静默忽略）')
    if value not in COV_ESTIMATORS:
        raise SpecError(
            f'weighting.cov_estimator 必须是 {list(COV_ESTIMATORS)} 之一，'
            f'收到 {value!r}')
    return {'cov_estimator': value}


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
        if name == 'max_industry_weight' and limit > 1:
            raise SpecError(
                'constraints.max_industry_weight 是单行业占总仓位的比例，'
                f'必须在 (0, 1] 内，收到 {limit!r}')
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
    if 'optimizer' in obj:
        conf['optimizer'] = _optimizer_value(obj['optimizer'])
    return conf


def _optimizer_value(value: Any) -> str | None:
    """组合优化开关：``null`` / ``false`` 关闭，``true`` / ``'projection'`` 打开。

    打开后目标权重经 ``src.portfolio.optimizers.project_weights`` 做带约束求解
    （单票上限 + 行业上限 + 权重和 ≤ 1），替代事后削顶；目标偏好仍取
    ``weighting.method`` 产出的权重，不引入 μ。
    """
    if value is None or value is False:
        return None
    if value is True or value == 'projection':
        return 'projection'
    raise SpecError(
        'constraints.optimizer 只接受 null/false（关闭）或 true/"projection"（打开），'
        f'收到 {value!r}')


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
    if limits.get('optimizer'):
        enabled.append(f"optimizer={limits['optimizer']}")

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
    if method in COV_ESTIMATOR_METHODS:
        # 协方差估计口径必须进记录：sample 与 ledoit_wolf 产出不同权重。
        weighting_info['parameters']['cov_estimator'] = conf.get(
            'cov_estimator') or DEFAULT_COV_ESTIMATOR
    if method == 'mean_variance':
        # runner 无预期收益输入：按最小方差求解，标注口径避免被读成带 μ 的均值方差。
        weighting_info['objective'] = 'min_variance'
        weighting_info['note'] = (
            '无预期收益输入（runner 只给收益协方差），按最小方差'
            '（仅多头、权重和=1）求解')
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
