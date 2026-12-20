"""规格执行与并行/串行一致性（缺口 #21）。

执行一律走 ``src/backtest.runner.pipeline.execute``（不改引擎）。并行只在
进程级做：每个任务一个独立进程，互不共享缓存；串行与并行返回同一份精简
结果（``metrics`` / ``nav`` / ``trades`` 等比对必需字段），避免两边字段集
不同造成假差异。
"""
from __future__ import annotations

import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence

#: 逐值比对盲区：浮点按绝对误差比较，其余类型必须完全相等。
DEFAULT_TOLERANCE = 1e-12

#: 并行只回传比对与汇总需要的字段（持仓快照只在单跑落盘时使用）。
SLIM_KEYS = ('metrics', 'nav', 'trades', 'timing', 'skipped',
             'contract_violations', 'industry_mapping', 'extensions',
             'factor', 'exclusions')

Runner = Callable[[Dict[str, Any]], Dict[str, Any]]


@dataclass
class Outcome:
    """单次执行的结局：成功带结果，失败带原因，不抛给调用方。"""

    index: int
    status: str
    result: Dict[str, Any] | None = None
    error: str | None = None
    seconds: float = 0.0
    params: Dict[str, Any] = field(default_factory=dict)

    def as_row(self) -> Dict[str, Any]:
        return {'index': self.index, 'status': self.status,
                'error': self.error, 'seconds': round(self.seconds, 3)}


def run_spec(spec: Dict[str, Any]) -> Dict[str, Any]:
    """默认执行器：现有 runner 的唯一执行入口。"""
    from src.backtest.runner import pipeline

    return pipeline.execute(spec, None)


def slim(result: Dict[str, Any]) -> Dict[str, Any]:
    return {key: result.get(key) for key in SLIM_KEYS}


def _execute(payload: Dict[str, Any]) -> Dict[str, Any]:
    """进程池任务：必须是模块级函数，才能在 spawn/fork 下被子进程反序列化。"""
    return slim(run_spec(payload))


def _run_one(index: int, spec: Dict[str, Any], runner: Runner,
             params: Dict[str, Any] | None) -> Outcome:
    started = time.perf_counter()
    try:
        result = runner(spec)
    except Exception as exc:  # noqa: BLE001  单点失败隔离：记录原因继续下一项
        return Outcome(index=index, status='failed',
                       error=f'{type(exc).__name__}: {exc}',
                       seconds=time.perf_counter() - started,
                       params=dict(params or {}))
    return Outcome(index=index, status='ok', result=slim(result),
                   seconds=time.perf_counter() - started,
                   params=dict(params or {}))


def run_specs(specs: Sequence[Dict[str, Any]], *, workers: int = 1,
              runner: Runner | None = None,
              params: Sequence[Dict[str, Any]] | None = None
              ) -> List[Outcome]:
    """批量执行；``workers>1`` 走进程池，单点异常转成 failed 结局。

    ``runner`` 非空时（测试替身，通常不可 pickle）改用线程池，保证替身也
    能验证并行编排本身。
    """
    items = list(specs)
    if not items:
        return []
    meta = list(params) if params is not None else [{} for _ in items]
    if workers <= 1 or len(items) == 1:
        active: Runner = runner if runner is not None else run_spec
        return [_run_one(i, spec, active, meta[i]) for i, spec in enumerate(items)]

    if runner is not None:
        # 替身 runner 通常不可 pickle：用线程池验证并行编排本身。
        with ThreadPoolExecutor(max_workers=workers) as pool:
            threaded = [pool.submit(_run_one, i, spec, runner, meta[i])
                        for i, spec in enumerate(items)]
        return [f.result() for f in threaded]

    with ProcessPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(_execute, spec) for spec in items]
        outcomes: List[Outcome] = []
        for index, future in enumerate(futures):
            started = time.perf_counter()
            try:
                result = future.result()
            except Exception as exc:  # noqa: BLE001  子进程异常同样只记该点失败
                outcomes.append(Outcome(index=index, status='failed',
                                        error=f'{type(exc).__name__}: {exc}',
                                        seconds=time.perf_counter() - started,
                                        params=dict(meta[index])))
                continue
            outcomes.append(Outcome(index=index, status='ok', result=result,
                                    seconds=time.perf_counter() - started,
                                    params=dict(meta[index])))
    return outcomes


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _values_equal(left: Any, right: Any, tolerance: float) -> bool:
    if _is_number(left) and _is_number(right):
        if left == right:
            return True
        return abs(float(left) - float(right)) <= tolerance
    return left == right


def compare_results(left: Any, right: Any, *,
                    tolerance: float = DEFAULT_TOLERANCE,
                    max_diffs: int = 20,
                    path: str = '') -> Dict[str, Any]:
    """逐值比对两次结果，返回带字段路径与行号（列表下标）的差异清单。"""
    differences: List[Dict[str, Any]] = []

    def walk(a: Any, b: Any, where: str, row: int | None) -> None:
        if len(differences) >= max_diffs:
            return
        if isinstance(a, dict) and isinstance(b, dict):
            for key in sorted(set(a) | set(b)):
                child = f'{where}.{key}' if where else str(key)
                if key not in a or key not in b:
                    differences.append({
                        'field': child, 'index': row,
                        'left': a.get(key), 'right': b.get(key),
                        'reason': '字段缺失（仅一侧存在）'})
                    continue
                walk(a[key], b[key], child, row)
            return
        if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
            if len(a) != len(b):
                differences.append({
                    'field': f'{where}.length', 'index': row,
                    'left': len(a), 'right': len(b), 'reason': '长度不一致'})
            for i in range(min(len(a), len(b))):
                # 行号取路径里第一层列表下标：``nav[3][1]`` 的行号是 3。
                walk(a[i], b[i], f'{where}[{i}]', row if row is not None else i)
            return
        if not _values_equal(a, b, tolerance):
            differences.append({'field': where or '<root>', 'index': row,
                                'left': a, 'right': b, 'reason': '取值不一致'})

    walk(left, right, path, None)
    first = differences[0] if differences else None
    return {'ok': not differences, 'count': len(differences),
            'first': first, 'differences': differences,
            'tolerance': tolerance}


def check_consistency(specs: Sequence[Dict[str, Any]], *, workers: int = 1,
                      runner: Runner | None = None,
                      tolerance: float = DEFAULT_TOLERANCE
                      ) -> Dict[str, Any]:
    """同 spec 同数据跑「串行 vs 并行」，逐值断言一致。"""
    items = list(specs)
    if not items:
        raise ValueError('一致性校验至少需要一个 spec')
    if workers <= 1:
        raise ValueError('一致性校验要求 workers >= 2（否则没有可比的并行结果）')
    serial = run_specs(items, workers=1, runner=runner)
    parallel = run_specs(items, workers=workers, runner=runner)
    folds: List[Dict[str, Any]] = []
    for left, right in zip(serial, parallel, strict=True):
        if left.status != 'ok' or right.status != 'ok':
            folds.append({
                'index': left.index, 'ok': False,
                'first': {'field': '<status>', 'index': None,
                          'left': left.status, 'right': right.status,
                          'reason': '串行或并行执行失败'},
                'count': 1})
            continue
        comparison = compare_results(left.result, right.result,
                                     tolerance=tolerance)
        folds.append({'index': left.index, 'ok': comparison['ok'],
                      'first': comparison['first'],
                      'count': comparison['count']})
    first_bad = next((item for item in folds if not item['ok']), None)
    return {'ok': first_bad is None, 'workers': workers,
            'cases': len(items), 'folds': folds,
            'first': (first_bad or {}).get('first')}


def outcome_status(outcomes: Sequence[Outcome]) -> str:
    """批量结局归类：全部成功 / 部分失败 / 全部失败。"""
    if not outcomes:
        return 'empty'
    failed = sum(1 for item in outcomes if item.status != 'ok')
    if failed == 0:
        return 'ok'
    if failed == len(outcomes):
        return 'all_failed'
    return 'partial'
