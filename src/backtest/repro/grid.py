"""批量参数扫描（缺口 #25）：``--grid key=v1,v2`` 笛卡尔积 + 失败隔离。

参数键写成点路径（``cost.slippage_bps`` / ``factor.quantile.buckets`` /
``portfolio.pooled_cash``），必须命中公开 spec 里已有的叶子字段：写错路径
直接报错，不静默忽略。每个取值按字面类型解析（int / float / bool / null /
字符串），展开后逐个重新 ``validate_spec``，因此非法组合只在它自己那一格
失败，不会拖垮整批。
"""
from __future__ import annotations

import copy
import csv
import itertools
from pathlib import Path
from typing import Any, Dict, List, Sequence, Tuple

from .execution import Outcome, Runner, outcome_status, run_specs

GRID_SCHEMA = 'backtest_grid/v1'
NULL_TOKENS = ('null', 'none', '~')


def coerce_scalar(text: str) -> Any:
    """字面量解析：true/false/null → 对应常量，整数/小数 → 数字，其余原样。"""
    raw = text.strip()
    lowered = raw.lower()
    if lowered == 'true':
        return True
    if lowered == 'false':
        return False
    if lowered in NULL_TOKENS:
        return None
    try:
        return int(raw)
    except ValueError:
        pass
    try:
        return float(raw)
    except ValueError:
        return raw


def parse_grid(pairs: Sequence[str]) -> Dict[str, List[Any]]:
    """解析 ``key=v1,v2``；重复键、空值、缺 ``=`` 一律报错。"""
    grid: Dict[str, List[Any]] = {}
    for item in pairs:
        text = item.strip()
        if not text:
            raise ValueError('--grid 出现空项')
        if '=' not in text:
            raise ValueError(f'--grid 项缺少 "="：{item!r}（正确写法 key=v1,v2）')
        key, _, values = text.partition('=')
        key = key.strip()
        if not key:
            raise ValueError(f'--grid 项缺少参数名：{item!r}')
        if key in grid:
            raise ValueError(f'--grid 参数重复：{key}（同一参数只允许给一行）')
        parsed = [coerce_scalar(v) for v in values.split(',') if v.strip() != '']
        if not parsed:
            raise ValueError(f'--grid 参数 {key} 没有取值：{item!r}')
        grid[key] = parsed
    return grid


def expand_grid(grid: Dict[str, List[Any]]) -> List[Dict[str, Any]]:
    """笛卡尔积；键按字典序输出，保证同输入两次展开顺序一致。"""
    if not grid:
        raise ValueError('网格为空：至少给一个 --grid key=v1,v2')
    keys = sorted(grid)
    combos = itertools.product(*(grid[key] for key in keys))
    return [dict(zip(keys, values, strict=True)) for values in combos]


def _leaf_container(raw: Dict[str, Any], path: str) -> Tuple[Dict[str, Any], str]:
    parts = path.split('.')
    node: Any = raw
    walked: List[str] = []
    for part in parts[:-1]:
        walked.append(part)
        if not isinstance(node, dict) or part not in node:
            raise ValueError(
                f'参数路径不存在：{path}（在 {".".join(walked)} 处断开）；'
                '请用公开 spec 中已有的字段')
        node = node[part]
    if not isinstance(node, dict) or parts[-1] not in node:
        raise ValueError(f'参数路径不存在：{path}；请用公开 spec 中已有的字段')
    return node, parts[-1]


def apply_overrides(raw: Dict[str, Any],
                    overrides: Dict[str, Any]) -> Dict[str, Any]:
    """把一格参数写到 spec 副本上，返回可直接 ``validate_spec`` 的原始 dict。"""
    out = copy.deepcopy(raw)
    for key in sorted(overrides):
        container, leaf = _leaf_container(out, key)
        container[leaf] = overrides[key]
    return out


def build_point_specs(spec: Dict[str, Any],
                      points: Sequence[Dict[str, Any]]
                      ) -> List[Tuple[Dict[str, Any] | None, str | None]]:
    """逐点构造并校验 spec；返回 (spec, 错误信息)，坏点只标记不抛出。"""
    from src.backtest.runner import spec as spec_mod

    raw = {k: v for k, v in spec.items() if not str(k).startswith('_')}
    built: List[Tuple[Dict[str, Any] | None, str | None]] = []
    for point in points:
        try:
            candidate = apply_overrides(raw, point)
            built.append((spec_mod.validate_spec(candidate), None))
        except Exception as exc:  # noqa: BLE001  单点规格非法只废该点
            built.append((None, f'{type(exc).__name__}: {exc}'))
    return built


def _point_metrics(result: Dict[str, Any] | None) -> Dict[str, Any]:
    metrics = (result or {}).get('metrics') or {}
    return {key: metrics.get(key) for key in
            ('annual', 'max_drawdown', 'final_equity', 'trades',
             'turnover_two_way', 'cost_bps')}


def run_grid(spec: Dict[str, Any], grid: Dict[str, List[Any]], *,
             workers: int = 1, runner: Runner | None = None,
             check_serial: bool = False,
             include_nav: bool = False) -> Dict[str, Any]:
    """执行网格：逐点隔离失败，返回结果行 + 汇总。

    ``check_serial`` 为真时同一批点再串行跑一遍，逐值比对并行结果，
    不一致即把首个差异写进 ``consistency``（由 CLI 转成退出码 6）。
    ``include_nav`` 为真时每个成功点额外保留净值序列（供 PBO/DSR 的收益矩阵
    直出使用）；默认不写，避免结果 JSON 体积膨胀。
    """
    points = expand_grid(grid)
    built = build_point_specs(spec, points)
    runnable: List[Tuple[int, Dict[str, Any]]] = []
    for index, (built_spec, _error) in enumerate(built):
        if built_spec is not None:
            runnable.append((index, built_spec))
    specs = [item[1] for item in runnable]
    point_params = [points[i] for i, _ in runnable]
    outcomes = run_specs(specs, workers=workers, runner=runner,
                         params=point_params)
    by_index = {outcome.index: outcome for outcome in outcomes}
    position_of = {original: position
                   for position, (original, _) in enumerate(runnable)}
    consistency = None
    if check_serial:
        if workers <= 1:
            raise ValueError('--check-serial 要求 --workers >= 2（否则没有可比的并行结果）')
        serial = run_specs(specs, workers=1, runner=runner, params=point_params)
        consistency = compare_serial_points(serial, outcomes, runnable)

    rows: List[Dict[str, Any]] = []
    statuses: List[str] = []
    for index, (built_spec, error) in enumerate(built):
        row: Dict[str, Any] = {'point': index + 1}
        row.update({key: points[index][key] for key in sorted(points[index])})
        if built_spec is None:
            row.update({'status': 'failed', 'error': error})
            row.update(dict.fromkeys(_point_metrics(None)))
            statuses.append('failed')
            rows.append(row)
            continue
        outcome = by_index[position_of[index]]
        row['status'] = outcome.status
        row['error'] = outcome.error
        row.update(_point_metrics(outcome.result))
        from .fingerprint import artifact_digests
        digests = artifact_digests(outcome.result or {})
        row['trades_sha256'] = digests['trades']['sha256']
        row['metrics_sha256'] = digests['metrics']['sha256']
        if include_nav:
            row['nav'] = (outcome.result or {}).get('nav') or []
        statuses.append(outcome.status)
        rows.append(row)

    ok_rows = [row for row in rows if row['status'] == 'ok']
    best = None
    if ok_rows:
        ranked = [row for row in ok_rows
                  if isinstance(row.get('annual'), (int, float))]
        if ranked:
            top = max(ranked, key=lambda row: float(row['annual']))
            best = {'point': top['point'], 'annual': top['annual'],
                    'params': {key: top[key] for key in grid}}
    payload: Dict[str, Any] = {
        'schema': GRID_SCHEMA,
        'name': spec.get('name'),
        'grid': {key: list(grid[key]) for key in sorted(grid)},
        'points': rows,
        'summary': {
            'total': len(rows),
            'ok': len(ok_rows),
            'failed': len(rows) - len(ok_rows),
            'best_by_annual': best,
        },
        'status': ('ok' if statuses and all(s == 'ok' for s in statuses)
                   else 'all_failed' if statuses and all(s != 'ok' for s in statuses)
                   else 'partial' if statuses else 'empty'),
    }
    if consistency is not None:
        payload['consistency'] = consistency
    return payload


def compare_serial_points(serial: Sequence[Outcome], parallel: Sequence[Outcome],
                          runnable: Sequence[Tuple[int, Dict[str, Any]]]
                          ) -> Dict[str, Any]:
    """网格级一致性：逐点比对串行与并行结果，返回首个差异。"""
    from .execution import compare_results

    cases: List[Dict[str, Any]] = []
    for position, (left, right) in enumerate(zip(serial, parallel, strict=True)):
        point = runnable[position][0] + 1
        if left.status != 'ok' or right.status != 'ok':
            cases.append({'point': point, 'ok': left.status == right.status,
                          'first': None})
            continue
        comparison = compare_results(left.result, right.result)
        cases.append({'point': point, 'ok': comparison['ok'],
                      'first': comparison['first']})
    bad = next((case for case in cases if not case['ok']), None)
    return {'ok': bad is None, 'points': cases,
            'first': (bad or {}).get('first'),
            'first_point': (bad or {}).get('point')}


def write_summary_csv(path: Path, rows: Sequence[Dict[str, Any]],
                      grid_keys: Sequence[str]) -> Path:
    """汇总 CSV：固定前置列 + 参数列 + 指标列，失败行保留错误原因。"""
    fixed = ['point', 'status'] + list(grid_keys) + [
        'annual', 'max_drawdown', 'final_equity', 'trades', 'turnover_two_way',
        'cost_bps', 'trades_sha256', 'metrics_sha256', 'error']
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=fixed, extrasaction='ignore')
        writer.writeheader()
        for row in rows:
            writer.writerow({key: row.get(key) for key in fixed})
    return path


def batch_status(outcomes: Sequence[Outcome]) -> str:
    return outcome_status(outcomes)
