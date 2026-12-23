"""bootstrap 置信区间与参数邻域敏感性（回测缺口清单纯代码项）。

两条独立能力，都不改引擎与撮合口径：

1. **bootstrap**：对一份 run 目录（``daily_nav.csv``）或一条收益序列做有放回
   重采样，给出年化 / Sharpe / 最大回撤 / 胜率的置信区间，区分 IID 与移动
   分块（block）两种口径，并回传样本量与退化提示。
2. **参数邻域**：以 base spec 为中心，对指定参数逐一做 ±step 网格扰动（单参数
   逐点 OAT，不是笛卡尔积），复用 ``grid`` 的规格构造与 ``execution`` 的执行
   路径，输出每点指标与相对基准的差值；越界（``bounds``）与不可执行
   （``assert_executable`` 拒绝或规格校验失败）的组合只标记状态与原因，不丢点。

口径声明（与 run 记录的两处已知差异，引用时必须一并说明）：

- run 记录的 ``annual`` 按日历天 365.25 折算；bootstrap 重采样会打乱日期，
  故这里统一按观测数年化（日频 252），两者在小数第 3 位可能有差异；
- 回撤与 Sharpe 沿用 ``reporting.metrics`` 的符号与公式：回撤取正数幅度，
  ``Sharpe = mean/std(ddof=1)*sqrt(252)``（无风险利率 0）；
- 胜率 = 正收益期占比，不是逐笔交易胜率。

固定 ``seed`` 后同一输入的结果逐位可复现；样本少于 ``min_obs`` 时返回
``requires_data``，不产出任何置信区间数值。
"""
from __future__ import annotations

import csv
import json
import math
from collections import Counter
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import numpy as np
import numpy.typing as npt

from . import grid
from .execution import Runner, run_specs

BOOT_SCHEMA = 'backtest_bootstrap/v1'
NEIGHBOR_SCHEMA = 'backtest_neighborhood/v1'
DEFAULT_N_BOOT = 1000
DEFAULT_SEED = 20261220
DEFAULT_BLOCK_LENGTH = 20
DEFAULT_MIN_OBS = 30
#: 日频年化因子；与 ``reporting.metrics.resolve_periods_per_year('daily')`` 同值，
#: 由 ``tests/test_repro_neighborhood.py`` 断言，不在这里重复维护映射表。
PERIODS_PER_YEAR = 252.0
METRIC_KEYS: Tuple[str, ...] = ('annual', 'sharpe', 'max_drawdown', 'win_rate')
METHODS: Tuple[str, ...] = ('iid', 'block')

Bounds = Dict[str, Tuple[float | None, float | None]]


def _as_returns(returns: Iterable[float]) -> npt.NDArray[np.float64]:
    # float64 ndarray 直接复用：与 ``np.asarray(list(...))`` 逐位同值，
    # 但省掉每次重采样的 list 往返（bootstrap 循环内的主要开销之一）。
    if isinstance(returns, np.ndarray) and returns.dtype == np.float64:
        values = returns
    else:
        values = np.asarray(list(returns), dtype=np.float64)
    if values.size and float(values.min()) <= -1.0:
        raise ValueError('收益率必须大于 -1（不含 -1），收到 ≤ -1 的取值')
    return values


def returns_from_equity(equity: Sequence[float]) -> List[float]:
    """净值序列 → 简单收益率（首点无收益，不插值、不回填）。"""
    values = [float(value) for value in equity]
    if any(value <= 0 for value in values):
        raise ValueError('净值序列必须全部为正数')
    return [values[i] / values[i - 1] - 1.0 for i in range(1, len(values))]


def returns_from_nav(nav: Sequence[Any]) -> List[float]:
    """``[[日期, 净值], ...]`` → 收益率；元素也可以是 ``{'equity': x}``。"""
    equity: List[float] = []
    for row in nav:
        if isinstance(row, dict):
            equity.append(float(row['equity']))
        elif isinstance(row, (list, tuple)) and len(row) >= 2:
            equity.append(float(row[1]))
        else:
            raise ValueError(f'净值行格式不支持：{row!r}（需要 [日期, 净值]）')
    return returns_from_equity(equity)


def summarize_returns(returns: Iterable[float], *,
                      periods_per_year: float = PERIODS_PER_YEAR
                      ) -> Dict[str, Any]:
    """一次样本的指标：年化（按观测数）、Sharpe、最大回撤（正数）、胜率。"""
    values = _as_returns(returns)
    n = int(values.size)
    if n == 0:
        return {'observations': 0, **dict.fromkeys(METRIC_KEYS)}
    growth = float(np.prod(1.0 + values))
    annual = growth ** (periods_per_year / n) - 1.0 if growth > 0 else -1.0
    sharpe: float | None = None
    if n >= 2 and not bool(np.all(values == values[0])):
        std = float(values.std(ddof=1))
        if std > 0:
            sharpe = float(values.mean()) / std * math.sqrt(periods_per_year)
    curve = np.cumprod(1.0 + values)
    drawdown = float(np.min(curve / np.maximum.accumulate(curve) - 1.0))
    return {'observations': n, 'annual': annual, 'sharpe': sharpe,
            'max_drawdown': abs(drawdown),
            'win_rate': float(np.mean(values > 0))}


def _resample_indices(rng: np.random.Generator, n: int, block: int,
                      n_boot: int) -> npt.NDArray[np.int64]:
    """一次生成 ``(n_boot, n)`` 的重采样索引矩阵。

    ``rng.integers`` 按行主序消费随机流，故二维一次抽取与逐次一维抽取
    （``n_boot`` 次、每次长度 ``n`` 或 ``ceil(n/block)``）取到的数值序列
    完全相同，固定 ``seed`` 下结果逐位可复现。``block=1`` 即 IID 口径。
    """
    if block == 1:
        return rng.integers(0, n, size=(n_boot, n), dtype=np.int64)
    n_blocks = math.ceil(n / block)
    starts = rng.integers(
        0, n - block + 1, size=(n_boot, n_blocks), dtype=np.int64)
    offsets = np.arange(block, dtype=np.int64)
    return (starts[:, :, None] + offsets[None, None, :]).reshape(
        n_boot, n_blocks * block)[:, :n]


def _interval(samples: Sequence[float], level: float
              ) -> Dict[str, float | int] | None:
    if not samples:
        return None
    array = np.asarray(samples, dtype=np.float64)
    alpha = (1.0 - level) / 2.0
    return {'low': float(np.quantile(array, alpha)),
            'high': float(np.quantile(array, 1.0 - alpha)),
            'mean': float(array.mean()),
            'median': float(np.median(array)),
            'count': int(array.size)}


def bootstrap_ci(returns: Iterable[float], *, method: str = 'iid',
                 n_boot: int = DEFAULT_N_BOOT, seed: int = DEFAULT_SEED,
                 block_length: int = DEFAULT_BLOCK_LENGTH, level: float = 0.95,
                 min_obs: int = DEFAULT_MIN_OBS,
                 periods_per_year: float = PERIODS_PER_YEAR) -> Dict[str, Any]:
    """单一口径的 bootstrap 置信区间。

    Args:
        method: ``iid``（逐点有放回）或 ``block``（移动分块，保留块内自相关）。
        block_length: 分块长度，仅 ``block`` 使用；必须 ``1 <= block <= n``。
        min_obs: 最小观测数；不足直接返回 ``requires_data``，不算任何区间。

    Returns:
        含 ``status`` / ``point`` / ``ci`` / ``warnings`` 的字典；``ci`` 为
        ``{指标: {low, high, mean, median, count}}``，退化指标为 ``None``。
    """
    if method not in METHODS:
        raise ValueError(f'method 必须是 {list(METHODS)} 之一，收到 {method!r}')
    if n_boot < 1:
        raise ValueError(f'n_boot 必须 >= 1，收到 {n_boot!r}')
    if not 0.0 < level < 1.0:
        raise ValueError(f'level 必须在 (0, 1) 内，收到 {level!r}')
    if isinstance(seed, bool) or not isinstance(seed, int):
        raise TypeError(f'seed 必须是整数，收到 {seed!r}')
    values = _as_returns(returns)
    n = int(values.size)
    warnings: List[str] = []
    payload: Dict[str, Any] = {
        'method': method, 'n_boot': n_boot, 'seed': seed,
        'block_length': block_length if method == 'block' else None,
        'level': level, 'periods_per_year': periods_per_year,
        'observations': n,
        'point': summarize_returns(values, periods_per_year=periods_per_year),
        'ci': dict.fromkeys(METRIC_KEYS), 'warnings': warnings,
    }
    if n < min_obs:
        payload['status'] = 'requires_data'
        payload['reason'] = f'样本量 {n} 小于最小要求 {min_obs}，不计算置信区间'
        warnings.append('sample_limited')
        return payload
    if method == 'block':
        if isinstance(block_length, bool) or not isinstance(block_length, int):
            raise ValueError(f'block_length 必须是整数，收到 {block_length!r}')
        if not 1 <= block_length <= n:
            raise ValueError(f'block_length 必须在 1~{n} 内，收到 {block_length!r}')
        if block_length > n // 2:
            warnings.append('block_length_large')
    if n < int(periods_per_year):
        warnings.append('short_sample')

    rng = np.random.default_rng(seed)
    block = block_length if method == 'block' else 1
    samples: Dict[str, List[float]] = {key: [] for key in METRIC_KEYS}
    # 索引矩阵一次生成，替代循环内 ``n_boot`` 次一维抽取；每行仍交给
    # ``summarize_returns``（指标口径单一来源），故结果逐位不变。
    indices = _resample_indices(rng, n, block, n_boot)
    for index in indices:
        stats = summarize_returns(values[index], periods_per_year=periods_per_year)
        for key in METRIC_KEYS:
            value = stats.get(key)
            if value is not None:
                samples[key].append(float(value))
    payload['ci'] = {key: _interval(samples[key], level) for key in METRIC_KEYS}
    if payload['point']['sharpe'] is None:
        warnings.append('zero_variance')
        payload['status'] = 'degenerate'
        payload['reason'] = '收益序列方差为 0，Sharpe 无定义'
    else:
        payload['status'] = 'ok'
    return payload


def bootstrap_report(returns: Iterable[float], *,
                     methods: Sequence[str] = METHODS,
                     n_boot: int = DEFAULT_N_BOOT, seed: int = DEFAULT_SEED,
                     block_length: int = DEFAULT_BLOCK_LENGTH, level: float = 0.95,
                     min_obs: int = DEFAULT_MIN_OBS,
                     periods_per_year: float = PERIODS_PER_YEAR) -> Dict[str, Any]:
    """两种口径一起出：``iid`` / ``block`` 各自一段，外层给统一状态。"""
    values = _as_returns(returns)
    payload: Dict[str, Any] = {
        'schema': BOOT_SCHEMA, 'seed': seed, 'n_boot': n_boot,
        'block_length': block_length, 'level': level,
        'periods_per_year': periods_per_year, 'observations': int(values.size),
        'methods': list(methods), 'warnings': [],
    }
    statuses: List[str] = []
    for method in methods:
        section = bootstrap_ci(values, method=method, n_boot=n_boot, seed=seed,
                               block_length=block_length, level=level,
                               min_obs=min_obs,
                               periods_per_year=periods_per_year)
        payload[method] = section
        statuses.append(str(section['status']))
        for warning in section['warnings']:
            if warning not in payload['warnings']:
                payload['warnings'].append(warning)
    if 'requires_data' in statuses:
        payload['status'] = 'requires_data'
        payload['reason'] = f'样本量 {int(values.size)} 小于最小要求 {min_obs}'
    elif 'degenerate' in statuses:
        payload['status'] = 'degenerate'
        payload['reason'] = '收益序列方差为 0，Sharpe 无定义'
    else:
        payload['status'] = 'ok'
    first = payload.get(methods[0]) if methods else None
    payload['point'] = (first or {}).get('point')
    return payload


def _read_column(path: Path, candidates: Sequence[str]) -> Tuple[str, List[float]]:
    with path.open('r', encoding='utf-8', newline='') as handle:
        reader = csv.DictReader(handle)
        fields = list(reader.fieldnames or [])
        if not fields:
            raise ValueError(f'{path.name} 没有表头')
        lowered = {name.lower(): name for name in fields}
        chosen = next((lowered[name] for name in candidates if name in lowered),
                      fields[-1] if len(fields) == 1 else None)
        if chosen is None:
            raise ValueError(
                f'{path.name} 缺少收益列（支持 {list(candidates)} 或单列）；'
                f'实际列：{fields}')
        values = [float(row[chosen]) for row in reader
                  if row.get(chosen) not in (None, '')]
    return chosen, values


def load_run_returns(run_dir: Path) -> Dict[str, Any]:
    """从 run 目录取收益序列：只认 ``daily_nav.csv``（``date,equity``）。"""
    directory = Path(run_dir)
    nav_path = directory / 'daily_nav.csv'
    if not nav_path.is_file():
        return {'status': 'requires_data', 'source': str(directory),
                'returns': [],
                'reason': f'{directory.name or directory} 缺少 daily_nav.csv'}
    try:
        _field, equity = _read_column(nav_path, ('equity', 'nav', 'net_value'))
        returns = returns_from_equity(equity)
    except (OSError, ValueError) as exc:
        return {'status': 'requires_data', 'source': str(nav_path),
                'returns': [], 'reason': f'{type(exc).__name__}: {exc}'}
    if len(returns) < 2:
        return {'status': 'requires_data', 'source': str(nav_path),
                'returns': [], 'reason': f'净值点 {len(equity)} 个，不足两点'}
    return {'status': 'ok', 'source': str(nav_path), 'returns': returns}


def load_run_seed(run_dir: Path) -> int | None:
    """读 run 目录 ``metrics.json`` 记录的种子（``random.effective_seed``）。

    该值是 run 执行时真正注入进程随机源的值（``records.random_record`` 落盘），
    bootstrap 默认沿用它，使「run 记录的种子 → 重采样」同源；文件缺失、字段
    缺失或不是整数时返回 ``None``（调用方退回 ``DEFAULT_SEED``），不猜值。
    """
    directory = Path(run_dir)
    path = directory / 'metrics.json'
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    block = payload.get('random')
    if not isinstance(block, dict):
        return None
    seed = block.get('effective_seed')
    if isinstance(seed, bool) or not isinstance(seed, int):
        return None
    return seed


def load_returns_file(path: Path) -> Dict[str, Any]:
    """从 CSV 取收益：有 equity 列先折算，否则读 ret/return/单列。"""
    source = Path(path)
    if not source.is_file():
        return {'status': 'requires_data', 'source': str(source), 'returns': [],
                'reason': f'{source.name} 不存在'}
    try:
        with source.open('r', encoding='utf-8', newline='') as handle:
            header = next(csv.reader(handle), [])
        lowered = {name.lower() for name in header}
        if lowered & {'equity', 'nav', 'net_value'}:
            _field, equity = _read_column(source, ('equity', 'nav', 'net_value'))
            returns = returns_from_equity(equity)
        else:
            _field, returns = _read_column(
                source, ('ret', 'return', 'returns', 'excess_ret'))
    except (OSError, ValueError) as exc:
        return {'status': 'requires_data', 'source': str(source),
                'returns': [], 'reason': f'{type(exc).__name__}: {exc}'}
    if not returns:
        return {'status': 'requires_data', 'source': str(source), 'returns': [],
                'reason': '收益列为空'}
    return {'status': 'ok', 'source': str(source), 'returns': returns}


def read_param(raw: Dict[str, Any], path: str) -> Any:
    """按点路径读公开 spec 的叶子字段；路径不存在直接报错，不静默跳过。"""
    node: Any = raw
    walked: List[str] = []
    for part in path.split('.'):
        walked.append(part)
        if not isinstance(node, dict) or part not in node:
            raise ValueError(
                f'参数路径不存在：{path}（在 {".".join(walked)} 处断开）；'
                '请用公开 spec 中已有的字段')
        node = node[part]
    return node


def neighbor_values(base: float, step: float, steps: int = 1) -> List[float]:
    """基准值 ±k*step（k=0..steps），升序去重；整数输入保持整数。"""
    if isinstance(steps, bool) or not isinstance(steps, int) or steps < 1:
        raise ValueError(f'steps 必须是 >= 1 的整数，收到 {steps!r}')
    if isinstance(base, bool) or not isinstance(base, (int, float)):
        raise TypeError(f'基准值必须是数字，收到 {base!r}')
    if isinstance(step, bool) or not isinstance(step, (int, float)) \
            or not math.isfinite(step) or step <= 0:
        raise ValueError(f'step 必须是正数，收到 {step!r}')
    integral = isinstance(base, int) and isinstance(step, int)
    values: List[float] = []
    for offset in range(-steps, steps + 1):
        value = base + offset * step
        if integral:
            value = int(value)
        if value not in values:
            values.append(value)
    return values


def _bound_text(low: float | None, high: float | None) -> str:
    left = '-inf' if low is None else f'{low:g}'
    right = '+inf' if high is None else f'{high:g}'
    return f'[{left}, {right}]'


def build_neighbor_points(spec: Dict[str, Any], params: Dict[str, float], *,
                          steps: int = 1,
                          bounds: Bounds | None = None) -> List[Dict[str, Any]]:
    """构造邻域点：base 点 + 每个参数的 ±step 扰动（单参数 OAT）。"""
    if not params:
        raise ValueError('至少给一个 --neighbor 参数')
    raw = {key: value for key, value in spec.items()
           if not str(key).startswith('_')}
    points: List[Dict[str, Any]] = [{
        'point': 1, 'path': None, 'offset': 0, 'params': {}, 'is_base': True,
        'out_of_bounds': False, 'reason': None}]
    for path in sorted(params):
        base_value = read_param(raw, path)
        if isinstance(base_value, bool) or not isinstance(base_value, (int, float)):
            raise TypeError(
                f'参数 {path} 的基准值不是数字（{base_value!r}），无法做 ±step 扰动')
        step = params[path]
        low, high = (bounds or {}).get(path, (None, None))
        for value in neighbor_values(base_value, step, steps):
            if value == base_value:
                continue
            reason = None
            if (low is not None and value < low) or (high is not None and value > high):
                reason = f'取值 {value:g} 超出允许区间 {_bound_text(low, high)}'
            points.append({
                'point': len(points) + 1, 'path': path,
                'offset': int(round((float(value) - float(base_value)) / float(step))),
                'params': {path: value}, 'is_base': False,
                'out_of_bounds': reason is not None, 'reason': reason})
    return points


def _difference(left: Any, right: Any) -> float | None:
    if isinstance(left, (int, float)) and isinstance(right, (int, float)) \
            and not isinstance(left, bool) and not isinstance(right, bool):
        return float(left) - float(right)
    return None


def _point_stats(result: Dict[str, Any] | None, *, min_obs: int,
                 periods_per_year: float) -> Dict[str, Any]:
    try:
        returns = returns_from_nav((result or {}).get('nav') or [])
    except (KeyError, TypeError, ValueError) as exc:
        return {'status': 'requires_data', 'reason': f'净值不可用：{exc}',
                'observations': 0, **dict.fromkeys(METRIC_KEYS)}
    if len(returns) < min_obs:
        return {'status': 'requires_data',
                'reason': f'收益点 {len(returns)} 少于最小要求 {min_obs}',
                'observations': len(returns), **dict.fromkeys(METRIC_KEYS)}
    stats = summarize_returns(returns, periods_per_year=periods_per_year)
    stats['status'] = 'ok'
    metrics = (result or {}).get('metrics') or {}
    stats['trades'] = metrics.get('trades')
    return stats


def run_neighborhood(spec: Dict[str, Any], params: Dict[str, float], *,
                     steps: int = 1, bounds: Bounds | None = None,
                     workers: int = 1, runner: Runner | None = None,
                     min_obs: int = DEFAULT_MIN_OBS,
                     periods_per_year: float = PERIODS_PER_YEAR
                     ) -> Dict[str, Any]:
    """执行邻域网格：越界/不可执行只标记，执行失败只废该点，delta 相对 base。"""
    from src.backtest.runner import extensions
    from src.backtest.runner.errors import SpecError

    points = build_neighbor_points(spec, params, steps=steps, bounds=bounds)
    built = grid.build_point_specs(spec, [point['params'] for point in points])
    runnable: List[int] = []
    for index, (built_spec, error) in enumerate(built):
        point = points[index]
        if point['out_of_bounds']:
            point['status'] = 'out_of_bounds'
            continue
        if built_spec is None:
            point['status'] = 'not_executed'
            point['reason'] = error
            continue
        try:
            extensions.assert_executable(built_spec['_resolved']['extensions'])
        except SpecError as exc:
            point['status'] = 'not_executed'
            point['reason'] = f'{type(exc).__name__}: {exc}'
            continue
        point['status'] = 'pending'
        runnable.append(index)

    runnable_specs: List[Dict[str, Any]] = []
    for index in runnable:
        candidate = built[index][0]
        assert candidate is not None  # 上面已把 None 标记成 not_executed
        runnable_specs.append(candidate)
    outcomes = run_specs(
        runnable_specs, workers=workers, runner=runner,
        params=[points[index]['params'] for index in runnable])
    by_index = {outcome.index: outcome for outcome in outcomes}
    for position, index in enumerate(runnable):
        point = points[index]
        outcome = by_index[position]
        if outcome.status != 'ok':
            point['status'] = 'failed'
            point['reason'] = outcome.error
            point.update(dict.fromkeys(METRIC_KEYS))
            point['observations'] = 0
            continue
        stats = _point_stats(outcome.result, min_obs=min_obs,
                             periods_per_year=periods_per_year)
        point['status'] = stats.pop('status')
        if point['status'] != 'ok':
            point['reason'] = stats.pop('reason', '净值不可用')
        point.update(stats)

    base = points[0]
    base_metrics = {key: base.get(key) for key in METRIC_KEYS}
    for point in points:
        for key in METRIC_KEYS:
            point[f'delta_{key}'] = _difference(point.get(key), base_metrics[key])
    counts = Counter(str(point['status']) for point in points)
    ok = counts.get('ok', 0)
    status = ('ok' if ok == len(points)
              else 'all_failed' if ok == 0 else 'partial')
    bound_map = bounds or {}
    return {
        'schema': NEIGHBOR_SCHEMA,
        'name': spec.get('name'),
        'params': {path: params[path] for path in sorted(params)},
        'steps': steps,
        'bounds': [{'path': path, 'low': bound_map[path][0],
                    'high': bound_map[path][1]}
                   for path in sorted(bound_map)],
        'base': {'point': 1, 'status': base['status'],
                 'metrics': base_metrics},
        'points': points,
        'summary': {'total': len(points), 'ok': ok,
                    'failed': counts.get('failed', 0),
                    'not_executed': counts.get('not_executed', 0),
                    'out_of_bounds': counts.get('out_of_bounds', 0),
                    'requires_data': counts.get('requires_data', 0)},
        'status': status,
    }


def write_neighbor_csv(path: Path, rows: Sequence[Dict[str, Any]]) -> Path:
    """邻域明细 CSV：固定前置列 + 指标列 + 差值列 + 原因列。"""
    fixed = ['point', 'status', 'path', 'offset', 'annual', 'sharpe',
             'max_drawdown', 'win_rate', 'delta_annual', 'delta_sharpe',
             'delta_max_drawdown', 'delta_win_rate', 'observations', 'trades',
             'reason']
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=fixed, extrasaction='ignore')
        writer.writeheader()
        for row in rows:
            writer.writerow({key: row.get(key) for key in fixed})
    return target
