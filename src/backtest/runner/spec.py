"""回测规格（spec.json）的结构校验与规范化。

严格模式：未知字段、未实现名字、参数无人消费、取值越界一律抛 ``SpecError``；
校验通过后把补全默认值的可执行参数挂到 ``_resolved``，供运行期直接消费。
"""
from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Any, Dict, List

from src.backtest.engine.execution_constants import DEFAULT_POOLED_CASH

from . import extensions
from .errors import SpecError
from .industry_mode import IndustryMappingMode
from .registry import CONDITIONS, FACTORS

SPEC_VERSION = 'backtest_spec/v1'
_NAME_CHARS = set('abcdefghijklmnopqrstuvwxyz0123456789_')
#: ``numpy.random.seed`` 只接受 [0, 2**32) 的整数；负数与大整数按模映射。
NUMPY_SEED_MODULUS = 2 ** 32


def load_spec(path: Path) -> Dict[str, Any]:
    try:
        raw = json.loads(Path(path).read_text(encoding='utf-8'))
    except FileNotFoundError as exc:
        raise SpecError(f'规格文件不存在：{path}') from exc
    except json.JSONDecodeError as exc:
        raise SpecError(f'规格文件不是合法 JSON：{path}（{exc}）') from exc
    return validate_spec(raw)


def validate_spec(raw: Any) -> Dict[str, Any]:
    if not isinstance(raw, dict):
        raise SpecError('规格顶层必须是 JSON 对象')
    _reject_unknown(raw, {'spec_version', 'name', 'description', 'period', 'universe',
                          'factor', 'exclusions', 'tradability', 'rebalance',
                          'portfolio', 'cost', 'dividend_tax', 'experimental',
                          'random', 'random_seed', 'industry_mapping_mode',
                          'weighting', 'constraints'}, '规格')
    if raw.get('spec_version') != SPEC_VERSION:
        raise SpecError(f"spec_version 必须是 '{SPEC_VERSION}'，收到 {raw.get('spec_version')!r}")

    name = raw.get('name')
    if (not isinstance(name, str) or not name or set(name) - _NAME_CHARS
            or name[0].isdigit()):
        raise SpecError(f"name 必须是英文 snake_case（小写字母/数字/下划线，不以数字开头）：{name!r}")

    description = raw.get('description', '')
    if not isinstance(description, str):
        raise SpecError('description 必须是字符串')

    period = _period(raw.get('period'))
    universe = _universe(raw.get('universe'))
    factor = _factor(raw.get('factor'))
    exclusions = _exclusions(raw.get('exclusions'))
    tradability = _tradability(raw.get('tradability'))
    rebalance = _rebalance(raw.get('rebalance'), period['warmup_start'])
    portfolio = _portfolio(raw.get('portfolio'))
    experimental = raw.get('experimental', False)
    if not isinstance(experimental, bool):
        raise SpecError(f'experimental 必须是布尔值，收到 {experimental!r}')
    cost = _cost(raw.get('cost'))
    if cost['stamp_tax_basis'] == 'fixed_0.0%' and not experimental:
        raise SpecError('印花税固定千0 只允许用于零成本实验（experimental=true）；'
                        '正式 spec 或 formal run 不得使用 0 税率')
    dividend_tax = _dividend_tax(raw.get('dividend_tax'))
    industry_mapping_mode = _industry_mapping_mode(raw.get('industry_mapping_mode'))
    weighting = extensions.resolve_weighting(raw.get('weighting'))
    constraints = extensions.resolve_constraints(raw.get('constraints'))
    ext = extensions.resolve(weighting, rebalance['frequency'],
                             raw.get('constraints'))
    if weighting['method'] == 'score' and factor is None:
        raise SpecError('weighting=score 需要 factor 截面（factor 不能为 null）')
    seed = raw.get('random_seed')
    if seed is not None and (isinstance(seed, bool) or not isinstance(seed, int)):
        raise SpecError(f'random_seed 必须是整数或 null，收到 {seed!r}')
    random_block = _random_config(raw.get('random'), seed)

    spec: Dict[str, Any] = {
        'spec_version': SPEC_VERSION,
        'name': name,
        'description': description,
        'period': period,
        'universe': universe,
        'factor': factor['raw'] if factor else None,
        'exclusions': [x['raw'] for x in exclusions],
        'tradability': tradability,
        'rebalance': rebalance,
        'portfolio': portfolio,
        'cost': cost,
        'dividend_tax': dividend_tax,
        'experimental': experimental,
        'random_seed': seed,
    }
    # ``random.seed`` 是唯一被消费的随机种子入口；未显式配置时不写入公开
    # spec，保证既有配方的 canonical 字节与 spec_sha256 逐字不变。
    if raw.get('random') is not None:
        spec['random'] = {'seed': random_block['effective']}
    # 默认 fixed_at_start：未显式配置时不写入公开 spec，保证既有配方的
    # canonical 字节与 spec_sha256 逐字不变（结果口径由 _resolved 承载）。
    if raw.get('industry_mapping_mode') is not None:
        spec['industry_mapping_mode'] = industry_mapping_mode.value
    # 扩展点同理：未显式配置不写入公开 spec，保证既有配方 canonical 字节不变；
    # 实际生效值与执行状态一律由 _resolved['extensions'] 承载。字符串形式保持
    # 原样（只写方法名），对象形式写全量参数，便于 spec_sha256 区分口径。
    if raw.get('weighting') is not None:
        if isinstance(raw.get('weighting'), str):
            spec['weighting'] = weighting['method']
        else:
            spec['weighting'] = dict(weighting)
    if raw.get('constraints') is not None:
        spec['constraints'] = constraints
    spec['_resolved'] = {
        'factor': factor['resolved'] if factor else None,
        'exclusions': [x['resolved'] for x in exclusions],
        'tradability': tradability,
        'period': period,
        'rebalance': rebalance,
        'portfolio': portfolio,
        'cost': cost,
        'dividend_tax': dividend_tax,
        'universe': universe,
        'random_seed': seed,
        'random': random_block,
        'industry_mapping_mode': industry_mapping_mode.value,
        'extensions': ext,
    }
    return spec


def dump_spec(spec: Dict[str, Any]) -> bytes:
    """规范化 JSON 字节：键排序、两空格缩进、末尾换行；同一语义逐字相同。"""
    public = {k: v for k, v in spec.items() if not k.startswith('_')}
    return (json.dumps(public, ensure_ascii=False, indent=2, sort_keys=True) + '\n').encode('utf-8')


def summary(spec: Dict[str, Any]) -> Dict[str, Any]:
    """解析结果摘要：供「只看解析结果」命令人工确认执行链。"""
    resolved = spec['_resolved']
    factor = resolved['factor']
    return {
        'spec_version': spec['spec_version'],
        'name': spec['name'],
        'description': spec['description'],
        'period': resolved['period'],
        'universe': resolved['universe'],
        'factor': factor,
        'exclusion_chain': [
            {'step': i + 1, 'name': x['name'], 'params': x['params']}
            for i, x in enumerate(resolved['exclusions'])],
        'tradability': resolved['tradability'],
        'rebalance': resolved['rebalance'],
        'portfolio': resolved['portfolio'],
        'cost': resolved['cost'],
        'dividend_tax': resolved['dividend_tax'],
        'industry_mapping_mode': resolved['industry_mapping_mode'],
        'extensions': resolved['extensions'],
        'random_seed': resolved['random_seed'],
        'random': resolved['random'],
        'registry': {'factors': FACTORS.names(), 'conditions': CONDITIONS.names()},
    }


# ---------------------------------------------------------------------------
# 随机种子：解析 → 入口注入 → 实际生效值回写
# ---------------------------------------------------------------------------

def _random_config(obj: Any, legacy_seed: int | None) -> Dict[str, Any]:
    """解析可选 ``random.seed``；未配置即不注入任何随机源。

    旧的顶层 ``random_seed`` 保留为惰性元数据（只记录、不消费），避免既有
    规格因本改动产生行为漂移；真正驱动 RNG 的只有 ``random.seed`` 或 CLI
    ``--seed``。
    """
    base: Dict[str, Any] = {
        'requested': None,
        'effective': None,
        'source': 'default',
        'applied': None,
        'legacy_seed': legacy_seed,
        'note': '未指定 random.seed：不注入 RNG，数值行为与改动前一致',
    }
    if obj is None:
        return base
    if not isinstance(obj, dict):
        raise SpecError(f'random 必须是对象或省略，收到 {obj!r}')
    _reject_unknown(obj, {'seed'}, 'random')
    seed = obj.get('seed')
    if seed is not None and (isinstance(seed, bool) or not isinstance(seed, int)):
        raise SpecError(f'random.seed 必须是整数或 null，收到 {seed!r}')
    if seed is None:
        return base
    return {
        'requested': seed,
        'effective': seed,
        'source': 'spec',
        'applied': None,
        'legacy_seed': legacy_seed,
        'note': '由 spec.random.seed 指定',
    }


def apply_seed(spec: Dict[str, Any], seed: int | None) -> Dict[str, Any]:
    """把 CLI ``--seed`` 合入规格：写回公开 ``random.seed`` 并更新 ``_resolved``。

    ``None`` 表示未传 ``--seed``，原样返回。写回公开块后 ``dump_spec`` 的
    规范化字节与 ``spec_sha256`` 都会包含该种子，run 记录里的规格快照与
    实际执行口径不再分叉。
    """
    if seed is None:
        return spec
    if isinstance(seed, bool) or not isinstance(seed, int):
        raise SpecError(f'--seed 必须是整数，收到 {seed!r}')
    out = dict(spec)
    out['random'] = {'seed': seed}
    resolved = dict(spec['_resolved'])
    block = dict(resolved.get('random') or {})
    block['effective'] = seed
    block['source'] = 'cli'
    block.setdefault('requested', None)
    block.setdefault('applied', None)
    block['note'] = '由命令行 --seed 覆盖'
    resolved['random'] = block
    out['_resolved'] = resolved
    return out


def seed_everything(seed: int | None) -> Dict[str, Any] | None:
    """把种子注入进程级随机源；``None`` 时不做任何事并返回 ``None``。

    覆盖 Python ``random``（MT19937）与 ``numpy.random`` 的全局 legacy
    RandomState。回测主链当前没有随机成分，这两处是既有与未来随机位置
    （bootstrap / 抽样 / 优化初始化）的统一入口；显式构造的
    ``numpy.random.default_rng(seed)`` 自带种子，不受全局状态影响。
    """
    if seed is None:
        return None
    import random as py_random

    import numpy as np

    py_random.seed(seed)
    numpy_seed = seed % NUMPY_SEED_MODULUS
    np.random.seed(numpy_seed)
    return {
        'python_random': seed,
        'numpy_random_global': numpy_seed,
        'generator': 'MT19937/RandomState(legacy)',
        'sources': ['random', 'numpy.random'],
    }


def activate_random(spec: Dict[str, Any]) -> Dict[str, Any]:
    """按已解析规格注入随机源，并把实际生效值回写 ``_resolved['random']``。"""
    block = spec['_resolved']['random']
    applied = seed_everything(block.get('effective'))
    if applied is not None:
        block['applied'] = applied
    return block


# ---------------------------------------------------------------------------
# 分节校验
# ---------------------------------------------------------------------------

def _reject_unknown(obj: Dict[str, Any], allowed: set, where: str) -> None:
    unknown = sorted(set(obj) - allowed)
    if unknown:
        raise SpecError(f'{where} 出现未知字段 {unknown}；允许字段：{", ".join(sorted(allowed))}')


def _iso(value: Any, where: str) -> str:
    if not isinstance(value, str):
        raise SpecError(f'{where} 必须是 YYYY-MM-DD 字符串，收到 {value!r}')
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError as exc:
        raise SpecError(f'{where} 不是合法日期：{value!r}') from exc


def _period(obj: Any) -> Dict[str, str]:
    if not isinstance(obj, dict):
        raise SpecError('period 必须是对象')
    _reject_unknown(obj, {'warmup_start', 'start', 'end'}, 'period')
    for key in ('warmup_start', 'start', 'end'):
        if key not in obj:
            raise SpecError(f'period 缺少必填字段 {key}')
    warmup = _iso(obj['warmup_start'], 'period.warmup_start')
    start = _iso(obj['start'], 'period.start')
    end = _iso(obj['end'], 'period.end')
    if not (warmup <= start <= end):
        raise SpecError(f'period 日期顺序非法：预热 {warmup} / 起 {start} / 止 {end}')
    return {'warmup_start': warmup, 'start': start, 'end': end}


def _universe(obj: Any) -> Dict[str, Any]:
    if not isinstance(obj, dict):
        raise SpecError('universe 必须是对象')
    _reject_unknown(obj, {'mode', 'codes'}, 'universe')
    mode = obj.get('mode')
    if mode not in ('all_market', 'explicit'):
        raise SpecError(f"universe.mode 必须是 'all_market' 或 'explicit'，收到 {mode!r}")
    codes = obj.get('codes', [])
    if not isinstance(codes, list) or any(not isinstance(c, str) for c in codes):
        raise SpecError('universe.codes 必须是字符串数组')
    if mode == 'explicit' and not codes:
        raise SpecError('universe.mode=explicit 时 codes 不能为空')
    if mode == 'all_market' and codes:
        raise SpecError('universe.mode=all_market 时 codes 必须为空（语义冲突，不静默忽略）')
    return {'mode': mode, 'codes': sorted(codes) if codes else []}


def _factor(obj: Any) -> Dict[str, Any] | None:
    if obj is None:
        return None
    if not isinstance(obj, dict):
        raise SpecError('factor 必须是对象或 null')
    _reject_unknown(obj, {'name', 'params', 'quantile'}, 'factor')
    name = obj.get('name')
    if not isinstance(name, str):
        raise SpecError('factor.name 必须是字符串')
    params = FACTORS.resolve(name, obj.get('params') or {})
    q = obj.get('quantile')
    if not isinstance(q, dict):
        raise SpecError('factor.quantile 必须是对象')
    _reject_unknown(q, {'buckets', 'direction', 'action', 'bucket', 'min_names'},
                    'factor.quantile')
    buckets = q.get('buckets')
    if isinstance(buckets, bool) or not isinstance(buckets, int) or buckets < 2 or buckets > 20:
        raise SpecError(f'factor.quantile.buckets 必须是 2~20 的整数，收到 {buckets!r}')
    direction = q.get('direction')
    if direction not in ('asc', 'desc'):
        raise SpecError(f"factor.quantile.direction 必须是 'asc' 或 'desc'，收到 {direction!r}")
    action = q.get('action')
    if action not in ('hold_bucket', 'exclude_bucket'):
        raise SpecError(
            "factor.quantile.action 必须是 'hold_bucket' 或 'exclude_bucket'，"
            f'收到 {action!r}；等权全持请把 factor 写成 null')
    min_names = q.get('min_names', 50)
    if isinstance(min_names, bool) or not isinstance(min_names, int) or min_names < 1:
        raise SpecError(f'factor.quantile.min_names 必须是正整数，收到 {min_names!r}')
    bucket = q.get('bucket')
    if isinstance(bucket, bool) or not isinstance(bucket, int):
        raise SpecError(f'factor.quantile.bucket 必须是整数，收到 {bucket!r}')
    if not (1 <= bucket <= buckets):
        raise SpecError(
            f'factor.quantile.bucket={bucket} 越界，必须在 1~{buckets} 内')
    quantile = {'buckets': buckets, 'direction': direction, 'action': action,
                'min_names': min_names, 'bucket': bucket}
    return {
        'raw': {'name': name, 'params': dict(obj.get('params') or {}), 'quantile': quantile},
        'resolved': {'name': name, 'params': params, 'quantile': quantile},
    }


def _exclusions(obj: Any) -> List[Dict[str, Any]]:
    if obj is None:
        obj = []
    if not isinstance(obj, list):
        raise SpecError('exclusions 必须是数组（顺序即执行顺序）')
    seen: List[str] = []
    out: List[Dict[str, Any]] = []
    for i, item in enumerate(obj):
        if not isinstance(item, dict):
            raise SpecError(f'exclusions[{i}] 必须是对象')
        _reject_unknown(item, {'name', 'params'}, f'exclusions[{i}]')
        name = item.get('name')
        if not isinstance(name, str) or not name:
            raise SpecError(f'exclusions[{i}].name 必须是非空字符串')
        if name in seen:
            raise SpecError(
                f'剔除条件重复出现：{name}；同一条件只允许出现一次'
                f'（当前链：{seen or "空"}）')
        seen.append(name)
        resolved = CONDITIONS.resolve(name, item.get('params') or {})
        out.append({
            'raw': {'name': name, 'params': dict(item.get('params') or {})},
            'resolved': {'name': name, 'params': resolved},
        })
    return out


def _tradability(obj: Any) -> Dict[str, Any]:
    """可交易性过滤配置：缺省关闭；显式给对象时按白名单校验并补默认值。"""
    from src.risk.tradability import TradabilityConfig

    if obj is None:
        return TradabilityConfig.research_default().__dict__.copy()
    if not isinstance(obj, dict):
        raise SpecError('tradability 必须是对象（缺省即关闭）')
    allowed = set(TradabilityConfig.__dataclass_fields__)
    _reject_unknown(obj, allowed, 'tradability')
    conf = TradabilityConfig(**obj)
    try:
        conf.validate()
    except ValueError as exc:
        raise SpecError(f'tradability 配置非法：{exc}') from exc
    return dict(conf.__dict__)


def _rebalance(obj: Any, warmup_start: str) -> Dict[str, Any]:
    if not isinstance(obj, dict):
        raise SpecError('rebalance 必须是对象')
    _reject_unknown(obj, {'frequency', 'first_date', 'threshold'}, 'rebalance')
    freq = obj.get('frequency')
    if freq not in extensions.REBALANCE_FREQUENCIES:
        raise SpecError(
            f'rebalance.frequency 必须是 {list(extensions.REBALANCE_FREQUENCIES)} 之一，'
            f'收到 {freq!r}')
    first = obj.get('first_date', warmup_start)
    first = _iso(first, 'rebalance.first_date')
    if first < warmup_start:
        raise SpecError(f'rebalance.first_date={first} 早于预热起点 {warmup_start}')
    out: Dict[str, Any] = {'frequency': freq, 'first_date': first}
    threshold = obj.get('threshold')
    if freq == 'threshold':
        if not isinstance(threshold, dict):
            raise SpecError('rebalance.frequency=threshold 时必须给出 threshold 对象')
        _reject_unknown(threshold, {'max_drift'}, 'rebalance.threshold')
        drift = threshold.get('max_drift')
        if isinstance(drift, bool) or not isinstance(drift, (int, float)) \
                or not (0 < drift < 1):
            raise SpecError(f'rebalance.threshold.max_drift 必须在 (0, 1) 内，收到 {drift!r}')
        # threshold 执行态由 extensions 标 executed，触发逻辑见 threshold.py。
        out['threshold'] = {'max_drift': float(drift)}
    elif threshold is not None:
        raise SpecError(
            "rebalance.threshold 只在 frequency='threshold' 时有效（语义冲突，"
            '不静默忽略）')
    return out


def _portfolio(obj: Any) -> Dict[str, Any]:
    if not isinstance(obj, dict):
        raise SpecError('portfolio 必须是对象')
    _reject_unknown(obj, {'initial_capital', 'lot_size', 'cash_buffer', 'pooled_cash',
                          'cash_annual_rate', 'tick_size'},
                    'portfolio')
    capital = obj.get('initial_capital')
    if isinstance(capital, bool) or not isinstance(capital, (int, float)) or capital <= 0:
        raise SpecError(f'portfolio.initial_capital 必须是正数，收到 {capital!r}')
    lot = obj.get('lot_size', 100)
    if isinstance(lot, bool) or not isinstance(lot, int) or lot < 1:
        raise SpecError(f'portfolio.lot_size 必须是正整数，收到 {lot!r}')
    buffer = obj.get('cash_buffer', 0.01)
    if isinstance(buffer, bool) or not isinstance(buffer, (int, float)) or not (0 <= buffer < 1):
        raise SpecError(f'portfolio.cash_buffer 必须在 [0, 1) 内，收到 {buffer!r}')
    # 统一取 DEFAULT_POOLED_CASH（False=逐票等额分桶），与引擎、recipe、
    # strategy_lab 的兜底同源。生产配方/规则都会显式写 pooled_cash，这里只
    # 影响手写 JSON 未填该字段时的兜底。
    pooled = obj.get('pooled_cash', DEFAULT_POOLED_CASH)
    if not isinstance(pooled, bool):
        raise SpecError(f'portfolio.pooled_cash 必须是布尔值，收到 {pooled!r}')
    cash_rate = obj.get('cash_annual_rate', 0.0)
    if isinstance(cash_rate, bool) or not isinstance(cash_rate, (int, float)):
        raise SpecError(f'portfolio.cash_annual_rate 必须是数字，收到 {cash_rate!r}')
    # 最小变动价位：'auto'（默认，按标的类型推断）或正数（整份覆盖，单位元）。
    # 与 lot_size 同处：两者都是报单微观结构参数，且都直接改变撮合价与成本。
    tick = obj.get('tick_size', 'auto')
    # 显式 None 等同 'auto'：validate_spec 的输出本身就是归一化后的 None，
    # 二次校验（如 grid.build_point_specs 回灌 spec）不能因此被拒。
    if tick is None:
        tick = 'auto'
    if isinstance(tick, str):
        if tick != 'auto':
            raise SpecError(f"portfolio.tick_size 只接受 'auto' 或正数，收到 {tick!r}")
        tick = None
    elif isinstance(tick, bool) or not isinstance(tick, (int, float)) or tick <= 0:
        raise SpecError(f'portfolio.tick_size 必须是正数或 auto，收到 {tick!r}')
    return {'initial_capital': float(capital), 'lot_size': lot,
            'cash_buffer': float(buffer), 'pooled_cash': pooled,
            'cash_annual_rate': float(cash_rate),
            'tick_size': (float(tick) if tick is not None else None)}


def _cost(obj: Any) -> Dict[str, Any]:
    if not isinstance(obj, dict):
        raise SpecError('cost 必须是对象')
    _reject_unknown(obj, {'slippage_bps', 'impact_coef', 'commission_rate',
                          'min_commission', 'stamp_tax_basis'}, 'cost')
    for key in ('slippage_bps', 'stamp_tax_basis'):
        if key not in obj:
            raise SpecError(f'cost 缺少必填字段 {key}')
    slip = obj['slippage_bps']
    if isinstance(slip, bool) or not isinstance(slip, (int, float)) or slip < 0:
        raise SpecError(f'cost.slippage_bps 必须是非负数，收到 {slip!r}')
    basis = obj['stamp_tax_basis']
    if basis not in ('fixed_0.1%', 'fixed_0.0%', 'historical'):
        raise SpecError(
            "cost.stamp_tax_basis 必须是 'historical' 或 'fixed_0.0%'，"
            f"收到 {basis!r}")
    # 向后兼容：旧的固定千 1 已过时（2023-08-28 起卖出印花税 0.05%），
    # 统一解析为按成交日取的历史口径，不报错、也不再按 10bp 静态计费。
    if basis == 'fixed_0.1%':
        basis = 'historical'
    # 2026-11-23：默认冲击系数归零——滑点已是"含冲击"的全额余额，
    # 再叠加 0.015×sqrt(参与率) 属重复计入；需要冲击时显式传 >0。
    impact = obj.get('impact_coef', 0.0)
    if isinstance(impact, bool) or not isinstance(impact, (int, float)) or impact < 0:
        raise SpecError(f'cost.impact_coef 必须是非负数，收到 {impact!r}')
    commission = obj.get('commission_rate', 0.00025)
    if isinstance(commission, bool) or not isinstance(commission, (int, float)) or commission < 0:
        raise SpecError(f'cost.commission_rate 必须是非负数，收到 {commission!r}')
    min_commission = obj.get('min_commission', 5.0)
    if isinstance(min_commission, bool) or not isinstance(min_commission, (int, float)) \
            or min_commission < 0:
        raise SpecError(f'cost.min_commission 必须是非负数，收到 {min_commission!r}')
    return {'slippage_bps': float(slip), 'impact_coef': float(impact),
            'commission_rate': float(commission),
            'min_commission': float(min_commission), 'stamp_tax_basis': basis}


def _industry_mapping_mode(value: Any) -> IndustryMappingMode:
    """行业映射模式：缺省固定起始日快照；非法取值直接报参数错误。"""
    if value is None:
        return IndustryMappingMode.FIXED_AT_START
    if not isinstance(value, str):
        raise SpecError(f'industry_mapping_mode 必须是字符串，收到 {value!r}')
    try:
        return IndustryMappingMode(value)
    except ValueError as exc:
        allowed = [m.value for m in IndustryMappingMode]
        raise SpecError(
            f'industry_mapping_mode 必须是 {allowed} 之一，收到 {value!r}') from exc


def _dividend_tax(obj: Any) -> Dict[str, Any]:
    """分红税配置：缺省即政策原文默认档（个股按持股期限、基金免税）。

    显式传 ``mode='flat', flat_rate=0`` 可复现旧版「统一 0 税」口径，
    但正式结论必须使用默认分档口径。
    """
    from src.backtest.engine.dividend_tax import DividendTaxPolicy

    if obj is None:
        policy = DividendTaxPolicy()
    else:
        if not isinstance(obj, dict):
            raise SpecError('dividend_tax 必须是对象或 null')
        _reject_unknown(obj, {'mode', 'flat_rate', 'stock', 'fund'}, 'dividend_tax')
        stock = obj.get('stock') or {}
        fund = obj.get('fund') or {}
        if not isinstance(stock, dict):
            raise SpecError('dividend_tax.stock 必须是对象')
        if not isinstance(fund, dict):
            raise SpecError('dividend_tax.fund 必须是对象')
        _reject_unknown(stock, {'short_rate', 'mid_rate', 'long_rate',
                                'short_max_months', 'long_min_years'},
                        'dividend_tax.stock')
        _reject_unknown(fund, {'rate'}, 'dividend_tax.fund')
        try:
            policy = DividendTaxPolicy.from_mapping(obj)
            policy.validate()
        except (TypeError, ValueError) as exc:
            raise SpecError(f'dividend_tax 配置非法：{exc}') from exc
    return {
        'mode': policy.mode,
        'flat_rate': float(policy.flat_rate),
        'stock': policy.stock.describe(),
        'fund': {'rate': float(policy.fund_rate)},
    }
