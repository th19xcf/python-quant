"""walk-forward 窗口切分与汇总（缺口 #17）。

窗口只切 ``spec.period``，其余规格（universe / factor / cost / portfolio）
原样继承并**重新走一遍** ``validate_spec``：切窗后的 start/end 与
``rebalance.first_date`` 必须重新通过校验，不绕过 runner 的口径检查。

验证窗口沿用原始 ``period.warmup_start`` 作为预热起点，因此样本外区间在
第一天就有历史，不会因为冷启动把首个调仓日推后。样本外区间的首个调仓日
取 ``max(原 first_date, 测试窗口起点)``，保证样本外指标只由窗口内的调仓
决定。
"""
from __future__ import annotations

import copy
import statistics
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Dict, List, Sequence

from .execution import Outcome, Runner, outcome_status, run_specs

WALK_FORWARD_SCHEMA = 'walk_forward/v1'
FOLD_METRIC_KEYS = ('annual', 'max_drawdown', 'turnover_two_way', 'cost_bps',
                    'cost_share_of_gross', 'trades', 'final_equity')


@dataclass(frozen=True)
class WindowPlan:
    index: int
    train_start: date
    train_end: date
    test_start: date
    test_end: date
    truncated: bool = False

    def as_dict(self) -> Dict[str, Any]:
        return {
            'fold': self.index,
            'train': [self.train_start.isoformat(), self.train_end.isoformat()],
            'test': [self.test_start.isoformat(), self.test_end.isoformat()],
            'truncated': self.truncated,
        }


def build_windows(start: str, end: str, *, train_days: int, test_days: int,
                  step_days: int | None = None,
                  min_test_days: int = 20) -> List[WindowPlan]:
    """滚动切窗：训练窗固定长度、测试窗紧随其后、按 ``step_days`` 前移。

    ``test_end`` 超出区间末尾时按 ``end`` 截断；截断后不足
    ``min_test_days`` 的尾窗直接跳过，不让残窗污染稳定性统计。
    """
    if train_days < 1 or test_days < 1:
        raise ValueError(f'train_days / test_days 必须 >= 1，收到 {train_days} / {test_days}')
    step = step_days or test_days
    if step < 1:
        raise ValueError(f'step_days 必须 >= 1，收到 {step}')
    first = date.fromisoformat(start)
    last = date.fromisoformat(end)
    if first > last:
        raise ValueError(f'区间非法：start={start} 晚于 end={end}')

    plans: List[WindowPlan] = []
    index = 1
    train_start = first
    while True:
        train_end = train_start + timedelta(days=train_days - 1)
        test_start = train_end + timedelta(days=1)
        if test_start > last:
            break
        test_end = test_start + timedelta(days=test_days - 1)
        truncated = test_end > last
        if truncated:
            test_end = last
        span = (test_end - test_start).days + 1
        if span < min_test_days:
            break
        plans.append(WindowPlan(index=index, train_start=train_start,
                                train_end=train_end, test_start=test_start,
                                test_end=test_end, truncated=truncated))
        index += 1
        train_start = train_start + timedelta(days=step)
    return plans


def window_spec(spec: Dict[str, Any], start: date, end: date) -> Dict[str, Any]:
    """把 spec 的评估区间改成 [start, end] 并重新校验（不绕过 validate_spec）。"""
    from src.backtest.runner import spec as spec_mod

    raw = copy.deepcopy({k: v for k, v in spec.items()
                         if not str(k).startswith('_')})
    warmup = str((spec.get('_resolved') or {}).get('period', {}).get('warmup_start')
                 or raw['period']['warmup_start'])
    period = dict(raw['period'])
    period['start'] = max(start.isoformat(), warmup)
    period['end'] = end.isoformat()
    if period['start'] > period['end']:
        raise ValueError(f'窗口 {period["start"]}~{period["end"]} 为空')
    raw['period'] = period
    rebalance = dict(raw.get('rebalance') or {})
    first_date = max(str(rebalance.get('first_date') or period['start']),
                     period['start'])
    rebalance['first_date'] = first_date
    raw['rebalance'] = rebalance
    return spec_mod.validate_spec(raw)


def _fold_metrics(result: Dict[str, Any] | None) -> Dict[str, Any]:
    metrics = (result or {}).get('metrics') or {}
    return {key: metrics.get(key) for key in FOLD_METRIC_KEYS}


def _stability(values: Sequence[float]) -> Dict[str, Any]:
    numbers = [float(v) for v in values if isinstance(v, (int, float))
               and not isinstance(v, bool)]
    if not numbers:
        return {'n': 0, 'mean': None, 'std': None, 'win_rate': None,
                'min': None, 'max': None}
    return {
        'n': len(numbers),
        'mean': round(statistics.fmean(numbers), 6),
        'std': round(statistics.stdev(numbers), 6) if len(numbers) > 1 else 0.0,
        'win_rate': round(sum(1 for v in numbers if v > 0) / len(numbers), 4),
        'min': round(min(numbers), 6),
        'max': round(max(numbers), 6),
    }


def summarize(folds: Sequence[Dict[str, Any]], part: str) -> Dict[str, Any]:
    """按指标汇总均值 / 标准差 / 胜率；胜率定义为单位数 > 0 的折占比。"""
    ok = [item for item in folds if item[part].get('status') == 'ok']
    out: Dict[str, Any] = {'folds': len(ok),
                           'folds_expected': len(folds)}
    for key in FOLD_METRIC_KEYS:
        out[key] = _stability([item[part]['metrics'].get(key) for item in ok])
    # 最大回撤越小越好：单列「回撤 < 20% 的折占比」，与 annual 胜率区分开。
    drawdowns = [item[part]['metrics'].get('max_drawdown') for item in ok]
    usable = [abs(float(d)) for d in drawdowns
              if isinstance(d, (int, float)) and not isinstance(d, bool)]
    out['drawdown_below_20pct'] = (
        round(sum(1 for d in usable if d < 0.2) / len(usable), 4) if usable else None)
    return out


def run_walk_forward(spec: Dict[str, Any], *, train_days: int, test_days: int,
                     step_days: int | None = None, min_test_days: int = 20,
                     workers: int = 1, runner: Runner | None = None,
                     skip_train: bool = False,
                     manifest_dir: Path | None = None) -> Dict[str, Any]:
    """逐折执行（训练 + 验证），返回每折参数、样本外指标与汇总稳定性。

    ``manifest_dir`` 非空时，为每个成功的折写一份 manifest.json（含产物
    指纹与 spec 哈希），供事后 ``--verify-manifest`` 复跑比对。
    """
    period = (spec.get('_resolved') or {}).get('period') or spec.get('period') or {}
    plans = build_windows(str(period['start']), str(period['end']),
                          train_days=train_days, test_days=test_days,
                          step_days=step_days, min_test_days=min_test_days)
    if not plans:
        raise ValueError(
            f'没有任何完整窗口：区间 {period["start"]}~{period["end"]}，'
            f'训练 {train_days} 天 / 测试 {test_days} 天 / 最小测试 {min_test_days} 天')

    specs: List[Dict[str, Any]] = []
    layout: List[Dict[str, Any]] = []
    for plan in plans:
        if not skip_train:
            specs.append(window_spec(spec, plan.train_start, plan.train_end))
            layout.append({'fold': plan.index, 'part': 'train'})
        specs.append(window_spec(spec, plan.test_start, plan.test_end))
        layout.append({'fold': plan.index, 'part': 'test'})

    outcomes = run_specs(specs, workers=workers, runner=runner,
                         params=[{'fold': item['fold'], 'part': item['part']}
                                 for item in layout])
    by_key = {(item.params['fold'], item.params['part']): item
              for item in outcomes}
    spec_by_key = {(meta['fold'], meta['part']): spec_obj
                   for spec_obj, meta in zip(specs, layout, strict=True)}

    folds: List[Dict[str, Any]] = []
    for plan in plans:
        entry: Dict[str, Any] = {
            'fold': plan.index,
            'window': plan.as_dict(),
            'params': _window_params(specs, layout, plan.index),
        }
        for part in ('train', 'test'):
            outcome: Outcome | None = by_key.get((plan.index, part))
            if outcome is None:
                entry[part] = {'status': 'skipped', 'metrics': {}}
                continue
            entry[part] = {
                'status': outcome.status,
                'metrics': _fold_metrics(outcome.result),
                'error': outcome.error,
                'seconds': round(outcome.seconds, 3),
            }
        folds.append(entry)

    train_ok = [f for f in folds if f['train'].get('status') == 'ok']
    test_ok = [f for f in folds if f['test'].get('status') == 'ok']
    degradation = None
    if train_ok and test_ok:
        train_mean = statistics.fmean(
            float(f['train']['metrics']['annual']) for f in train_ok
            if isinstance(f['train']['metrics'].get('annual'), (int, float)))
        test_mean = statistics.fmean(
            float(f['test']['metrics']['annual']) for f in test_ok
            if isinstance(f['test']['metrics'].get('annual'), (int, float)))
        degradation = round(test_mean - train_mean, 6)

    payload = {
        'schema': WALK_FORWARD_SCHEMA,
        'name': spec.get('name'),
        'windows': {'train_days': train_days, 'test_days': test_days,
                    'step_days': step_days or test_days,
                    'min_test_days': min_test_days,
                    'skip_train': skip_train, 'count': len(plans)},
        'period': dict(period),
        'workers': workers,
        'folds': folds,
        'summary': {'test': summarize(folds, 'test'),
                    'train': ({} if skip_train else summarize(folds, 'train')),
                    'annual_degradation': degradation},
        'status': outcome_status(outcomes),
    }
    if manifest_dir is not None:
        payload['manifests'] = _write_fold_manifests(
            Path(manifest_dir), by_key, spec_by_key)
    return payload


def _write_fold_manifests(manifest_dir: Path,
                          by_key: Dict[tuple, Outcome],
                          spec_by_key: Dict[tuple, Dict[str, Any]]) -> List[str]:
    """为每个成功的折写 manifest.json；返回写入的相对路径清单。"""
    from src.backtest.runner import records
    from src.backtest.runner import spec as spec_mod

    from . import fingerprint

    written: List[str] = []
    for key in sorted(by_key):
        outcome = by_key[key]
        if outcome.status != 'ok':
            continue
        fold_spec = spec_by_key[key]
        spec_bytes = spec_mod.dump_spec(fold_spec)
        repro = records.collect_repro(spec_bytes, Path(__file__).resolve())
        manifest = fingerprint.build_manifest(
            fold_spec, outcome.result or {}, spec_bytes=spec_bytes, repro=repro,
            data_basis=records.store_data_basis(),
            run_id=f'fold{key[0]:02d}_{key[1]}',
            extra={'fold': key[0], 'part': key[1]})
        target = manifest_dir / f'fold_{key[0]:02d}_{key[1]}.manifest.json'
        fingerprint.write_manifest(target, manifest)
        written.append(str(target))
    return written



def _window_params(specs: Sequence[Dict[str, Any]],
                   layout: Sequence[Dict[str, Any]], fold: int) -> Dict[str, Any]:
    """每折实际生效的参数：只列随折变化的项（区间与首个调仓日）。"""
    for spec, meta in zip(specs, layout, strict=True):
        if meta['fold'] != fold or meta['part'] != 'test':
            continue
        resolved = spec.get('_resolved') or {}
        return {'period': resolved.get('period'),
                'rebalance_first_date': (resolved.get('rebalance') or {}).get('first_date'),
                'name': spec.get('name')}
    return {}
