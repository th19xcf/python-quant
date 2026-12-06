#!/usr/bin/env python3
"""L3 第二实现对拍（S9）：A/B 逐字段比较与 import 独立性断言。

A 侧：``tools/l3_windows.py``、``tools/l3_stats.py``、``tools/l3_diagnostics.py``、
``tools/l3_judge_model.py``、``src/backtest/performance/benchmark_eval.py``。
B 侧：``tools/l3_second_impl.py``（禁止 import A 的任何统计函数）。

对拍输入：S1 契约字段名 + 固定冻结重采样集；S5 汇总段同时喂入 S3 形状的窗口
键与 S4 形状的窗口净收益，逐字段比较典型统计量、DSR、两阶段 p、V3 bootstrap
与横截面零分布。输出 JSON 差异报告，差异非零退出码 2。

用法::

    python tools/l3_crosscheck.py --self-check
    python tools/l3_crosscheck.py --input bundle.json --json
"""
from __future__ import annotations

import argparse
import ast
import json
import math
import sys
from pathlib import Path
from typing import Any, Mapping, Sequence

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.backtest.performance.benchmark_eval import (  # noqa: E402
    l3_deflated_sharpe_ratio,
)
from tools import l3_contract as contract  # noqa: E402
from tools import l3_diagnostics as diag_a  # noqa: E402
from tools import l3_frozen_sample as freeze  # noqa: E402
from tools import l3_judge_model as judge_a  # noqa: E402
from tools import l3_second_impl as second  # noqa: E402
from tools import l3_stats as stats_a  # noqa: E402
from tools import l3_windows as windows_a  # noqa: E402

TOLERANCE = 1e-12
SECOND_IMPL = ROOT / 'tools' / 'l3_second_impl.py'
FORBIDDEN_IMPORTS = (
    'tools.l3_windows',
    'tools.l3_stats',
    'tools.l3_diagnostics',
    'tools.l3_judge_model',
    'tools.l3_thresholds_ts',
    'tools.l3_thresholds_cs',
    'src.backtest.performance.benchmark_eval',
)
A_SIDE_FILES = (
    'tools/l3_windows.py',
    'tools/l3_stats.py',
    'tools/l3_diagnostics.py',
    'tools/l3_judge_model.py',
    'src/backtest/performance/benchmark_eval.py',
)
P_STAGE_KEYS = ('p_empirical', 'p_first', 'stage', 'B', 'B_final',
                'expanded', 'n_duplicate_null_samples',
                'unique_null_samples', 'p_expand_blocked')
BOOT_KEYS = ('v_boot', 'p05', 'p95', 'status')
CROSS_SECTION_KEYS = ('p_empirical', 'actual', 'null_mean', 'null_p95', 'B',
                      'status')


def _imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding='utf-8-sig'))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module)
    return found


def independence_report() -> dict[str, Any]:
    """B 不 import A 统计模块，A 也不 import B。"""
    violations: list[str] = []
    imported = _imported_modules(SECOND_IMPL)
    for module in FORBIDDEN_IMPORTS:
        if module in imported:
            violations.append(f'{SECOND_IMPL.name} 导入了 {module}')
    for relative in A_SIDE_FILES:
        text = (ROOT / relative).read_text(encoding='utf-8-sig',
                                           errors='ignore')
        if 'l3_second_impl' in text:
            violations.append(f'{relative} 导入了 l3_second_impl')
    return {'ok': not violations, 'violations': violations,
            'b_imports': sorted(imported)}


def _diff(expected: Any, actual: Any,
          path: str = '') -> list[dict[str, Any]]:
    where = path or '<root>'
    if isinstance(expected, Mapping) and isinstance(actual, Mapping):
        out: list[dict[str, Any]] = []
        for key in sorted(set(expected) | set(actual)):
            if key not in expected:
                out.append({'path': f'{where}.{key}', 'reason': 'B 多出字段'})
            elif key not in actual:
                out.append({'path': f'{where}.{key}', 'reason': 'B 缺字段'})
            else:
                out.extend(_diff(expected[key], actual[key], f'{where}.{key}'))
        return out
    if isinstance(expected, (list, tuple)) and isinstance(actual, (list, tuple)):
        if len(expected) != len(actual):
            return [{'path': where, 'reason': '长度不同',
                     'a': len(expected), 'b': len(actual)}]
        out = []
        for index, (left, right) in enumerate(
                zip(expected, actual, strict=False)):
            out.extend(_diff(left, right, f'{where}[{index}]'))
        return out
    if isinstance(expected, float) or isinstance(actual, float):
        left = float(expected)
        right = float(actual)
        if math.isnan(left) and math.isnan(right):
            return []
        if math.isnan(left) or math.isnan(right) or not math.isclose(
                left, right, rel_tol=TOLERANCE, abs_tol=TOLERANCE):
            return [{'path': where, 'reason': '数值不同',
                     'a': expected, 'b': actual}]
        return []
    if expected != actual:
        return [{'path': where, 'reason': '取值不同',
                 'a': expected, 'b': actual}]
    return []


def compare_section(name: str, expected: Any,
                    actual: Any) -> dict[str, Any]:
    differences = _diff(expected, actual, name)
    return {'ok': not differences, 'differences': differences[:50],
            'difference_count': len(differences)}


def _weekdays(start: Any, count: int) -> list[Any]:
    from datetime import date, timedelta

    days: list[date] = []
    current = start
    while len(days) < count:
        if current.weekday() < 5:
            days.append(current)
        current += timedelta(days=1)
    return days


def _frozen_and_frames(series: Mapping[str, Sequence[Any]]):
    codes = sorted(series)
    start = min(min(days) for days in series.values())
    end = max(max(days) for days in series.values())
    spec = {
        'hold_period_h': 1,
        'signal_definition': {'input_fields': ['close']},
        'stock_universe': {'codes': codes, 'start': start.isoformat()},
    }

    def provider(requested, _start, _end, _frequency, _adjustment, _as_of):
        return {
            code: pl.DataFrame({
                'date': list(series[code]),
                'close': [100.0 + index
                          for index in range(len(series[code]))],
            })
            for code in requested
        }

    frozen = freeze.build_frozen_sample(
        spec, end.isoformat(), provider=provider)
    frames = {code: pl.DataFrame({'date': list(days)})
              for code, days in series.items()}
    return frozen, frames


def fixture_windows() -> dict[str, Any]:
    from datetime import date

    days = _weekdays(date(2024, 1, 2), 240)
    frozen, frames = _frozen_and_frames({'510050.SH': days})
    kwargs = {
        'h': 6,
        'line': 'ts_long_flat',
        'segment_rule': 'alternative_three',
        'segment_boundaries': [days[60].isoformat(), days[160].isoformat()],
    }
    a_result = windows_a.build_windows(frozen, frames, **kwargs)
    b_result = second.recompute_windows(frozen, frames, **kwargs)
    a_evidence = windows_a.window_evidence(a_result)
    b_evidence = {key: b_result[key] for key in second.WINDOW_EVIDENCE_KEYS}
    invalid = sorted(set(b_evidence) - set(contract.EVIDENCE_FIELDS))
    return {
        'a': a_evidence,
        'b': b_evidence,
        'contract_invalid_keys': invalid,
    }


def fixture_statistics() -> dict[str, Any]:
    rng = np.random.default_rng(20261206)
    returns = rng.normal(0.004, 0.03, 210)
    sharpe = float(np.mean(returns) / np.std(returns, ddof=1))
    from scipy.stats import kurtosis, skew

    skewness = float(skew(returns, bias=False))
    kurt = float(kurtosis(returns, fisher=False, bias=False))
    dsr_cases = []
    for n_trials in (1, 4, 10, 20):
        a_value = l3_deflated_sharpe_ratio(
            sharpe, skewness, kurt, 210, n_trials, 0.00509)
        b_value = second.recompute_dsr(
            sharpe, skewness, kurt, 210, n_trials, 0.00509)
        dsr_cases.append({'n_trials': n_trials, 'a': a_value, 'b': b_value})

    nulls = rng.normal(0.0, 1.0, 5000)
    p_cases = {}
    for label, actual in (('expanded', 3.5), ('first_stage', 0.0)):
        a_out = stats_a.two_stage_empirical_p(
            actual, lambda _rng, n: nulls[:n], seed=20261206)
        b_out = second.recompute_two_stage_p(actual, nulls)
        p_cases[label] = {
            key: {'a': a_out.get(key), 'b': b_out.get(key)}
            for key in P_STAGE_KEYS
        }
    return {'dsr': dsr_cases, 'empirical_p': p_cases}


def _windows_payload(returns: Sequence[float], *, h: int,
                     line: str = 'ts_long_flat') -> dict[str, Any]:
    k = len(returns)
    return {
        'line': line, 'h': h, 'K': k, 'K_full': k, 'K_void': 0,
        'K_void_ratio': 0.0, 'K_seg': [k, 0, 0], 'K_void_seg': [0, 0, 0],
        'T_eff': k * h, 'tail_days': 3,
        'shift_count': max(k * h - 2 * h + 1, 0),
        'data_state': '数据充分', 'data_sufficient': True,
        'data_insufficient_reasons': [],
    }


def _execution_payload(returns: Sequence[float],
                       line: str = 'ts_long_flat') -> dict[str, Any]:
    total = max(len(returns), 1)
    rows = []
    for index, value in enumerate(returns):
        rows.append({
            'window_id': f'{line}#{index:04d}',
            'index': index,
            'segment': min(2, index * 3 // total),
            'net_return': float(value),
        })
    return {'window_returns': rows}


def fixture_statistics_engine() -> dict[str, Any]:
    """S5 汇总段：S3 窗口键 + S4 窗口净收益 → 典型统计/DSR/p/bootstrap/零分布。"""
    rng = np.random.default_rng(20261206)
    returns = rng.normal(0.004, 0.03, 210)
    h = 21
    spec_hash = 'a' * 64
    data_end = '2026-12-04'
    seed = stats_a.derive_seed(spec_hash, data_end)
    boot_seed = stats_a.derive_seed(spec_hash, data_end,
                                    salt=stats_a.BOOT_SALT)
    nulls = np.random.default_rng(7).normal(0.0, 1.0, 5000)
    windows = _windows_payload(returns.tolist(), h=h)
    execution = _execution_payload(returns.tolist())
    a_out = stats_a.evaluate(
        windows, execution, n_trials=4, seed=seed, spec_hash=spec_hash,
        data_end=data_end, frozen_null_samples=nulls, n_boot=1000)
    b_out = second.recompute_statistics(
        returns, h=h, n_trials=4, effective_variance=h / (210 * h),
        v_rule='V1', n_boot=1000, bootstrap_seed=boot_seed)
    b_p = second.recompute_two_stage_p(float(a_out['DSR']), nulls)
    a_boot = stats_a.v3_variance_bootstrap(
        returns, n_boot=1000, seed=boot_seed)
    b_boot = second.recompute_v3_bootstrap(
        returns, n_boot=1000, seed=boot_seed)
    signal = np.random.default_rng(11).normal(size=(20, 60))
    forward = (0.05 * signal
               + np.random.default_rng(12).normal(size=(20, 60)))
    a_cs = stats_a.cross_section_null_rank_ic(
        signal, forward, n_perm=199, seed=17)
    b_cs = second.recompute_cross_section_null(
        signal, forward, n_perm=199, seed=17)
    return {
        'a': {
            'stat': a_out['stat'], 'DSR': a_out['DSR'],
            'p': {key: a_out['p'].get(key) for key in P_STAGE_KEYS},
            'bootstrap': {key: a_boot[key] for key in BOOT_KEYS},
            'cross_section': {key: a_cs[key] for key in CROSS_SECTION_KEYS},
        },
        'b': {
            'stat': b_out['stat'], 'DSR': b_out['DSR'],
            'p': {key: b_p.get(key) for key in P_STAGE_KEYS},
            'bootstrap': {key: b_boot[key] for key in BOOT_KEYS},
            'cross_section': {key: b_cs[key] for key in CROSS_SECTION_KEYS},
        },
    }


def fixture_diagnostics() -> dict[str, Any]:
    from datetime import date, timedelta

    rng = np.random.default_rng(11)
    daily = rng.normal(0.0004, 0.01, 300)
    dates = [date(2016, 1, 4) + timedelta(days=i) for i in range(300)]
    ts_inputs = {
        'daily_net_returns': daily.tolist(),
        'position': [1.0] * 300,
        'dates': [day.isoformat() for day in dates],
        'turnover_events': 40,
        'one_way_cost': 0.000825,
        'segments': [daily[:100].tolist(), daily[100:200].tolist(),
                     daily[200:].tolist()],
        'accepted_net_returns': [rng.normal(0, 0.01, 300).tolist()],
        'n_windows': 100,
        'n_void_windows': 2,
        'shift_count': 99,
    }
    rank_ic = rng.normal(0.03, 0.10, 60)
    cs_inputs = {
        'rank_ic': rank_ic.tolist(),
        'long_excess': rng.normal(0.004, 0.02, 60).tolist(),
        'cost': np.full(60, 0.000825).tolist(),
        'decile_annual_net_excess': rng.normal(0.01, 0.02, 10).tolist(),
        'year_net_excess': [0.1, -0.03, 0.05, 0.02, -0.01],
        'segment_rank_ic': [rank_ic[:20].tolist(),
                            rank_ic[20:40].tolist(),
                            rank_ic[40:].tolist()],
        'ic_by_lag': [0.10, 0.08, 0.06],
        'accepted_rank_ic': [rng.normal(0.01, 0.1, 60).tolist()],
        'stock_counts': [300 + i % 7 for i in range(60)],
        'weights': [rng.uniform(0.001, 0.02, 100).tolist()],
        'n_windows': 60,
        'n_void_windows': 1,
    }
    return {
        'ts_long_flat': {
            'inputs': ts_inputs,
            'a': diag_a.diagnose('ts_long_flat', **ts_inputs),
            'b': second.recompute_diagnose('ts_long_flat', **ts_inputs),
        },
        'cs_top_decile_long': {
            'inputs': cs_inputs,
            'a': diag_a.diagnose('cs_top_decile_long', **cs_inputs),
            'b': second.recompute_diagnose('cs_top_decile_long', **cs_inputs),
        },
    }


def fixture_state() -> list[dict[str, Any]]:
    cases = [
        (0.90, 0.01, {}),
        (0.86, 0.06, {}),
        (0.82, 0.01, {}),
        (0.79, 0.01, {}),
        (None, 0.01, {}),
        (0.90, 0.01, {'data_insufficient': True}),
        (0.90, 0.01, {'rejudged': True}),
        (0.90, 0.01, {'reopen_first': True}),
    ]
    rows = []
    for dsr, p, extra in cases:
        rows.append({
            'dsr': dsr, 'p': p, 'extra': extra,
            'a': judge_a.classify(dsr, p, **extra),
            'b': second.recompute_classify(dsr, p, **extra),
        })
    return rows


def _summarise_windows(payload: Mapping[str, Any]) -> dict[str, Any]:
    a_evidence = payload['a']
    b_evidence = payload['b']
    if payload['contract_invalid_keys']:
        return {'ok': False, 'differences': [{
            'path': 'contract_invalid_keys', 'reason': 'B 使用了契约外字段',
            'a': [], 'b': payload['contract_invalid_keys']}],
            'difference_count': len(payload['contract_invalid_keys'])}
    return compare_section('windows', a_evidence, b_evidence)


def _summarise_statistics(payload: Mapping[str, Any]) -> dict[str, Any]:
    expected = {'dsr': [row['a'] for row in payload['dsr']],
                'empirical_p': {
                    label: {key: values['a'] for key, values in case.items()}
                    for label, case in payload['empirical_p'].items()}}
    actual = {'dsr': [row['b'] for row in payload['dsr']],
              'empirical_p': {
                  label: {key: values['b'] for key, values in case.items()}
                  for label, case in payload['empirical_p'].items()}}
    return compare_section('statistics', expected, actual)


def _summarise_diagnostics(payload: Mapping[str, Any]) -> dict[str, Any]:
    return compare_section(
        'diagnostics',
        {line: case['a'] for line, case in payload.items()},
        {line: case['b'] for line, case in payload.items()})


def _summarise_state(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    return compare_section('state', [row['a'] for row in rows],
                           [row['b'] for row in rows])


def _summarise_statistics_engine(payload: Mapping[str, Any]) -> dict[str, Any]:
    return compare_section('statistics_engine', payload['a'], payload['b'])


def run_self_check() -> dict[str, Any]:
    """用内置固定输入跑全部 A/B 对拍，返回差异报告。"""
    windows = fixture_windows()
    statistics = fixture_statistics()
    engine = fixture_statistics_engine()
    diagnostics = fixture_diagnostics()
    state = fixture_state()
    sections = {
        'windows': _summarise_windows(windows),
        'statistics': _summarise_statistics(statistics),
        'statistics_engine': _summarise_statistics_engine(engine),
        'diagnostics': _summarise_diagnostics(diagnostics),
        'state': _summarise_state(state),
    }
    return _report(sections)


def _report(sections: Mapping[str, Any]) -> dict[str, Any]:
    independence = independence_report()
    failed = [name for name, section in sections.items() if not section['ok']]
    ok = not failed and independence['ok']
    return {'status': 'ok' if ok else 'mismatch',
            'failed_sections': failed,
            'sections': dict(sections),
            'independence': independence}


def _run_windows_bundle(spec: Mapping[str, Any]) -> dict[str, Any]:
    frozen = spec['frozen']
    frames = {code: pl.DataFrame({'date': list(dates)})
              for code, dates in spec['frames'].items()}
    kwargs = {key: spec[key] for key in (
        'h', 'line', 'analysis_start', 'segment_rule', 'segment_boundaries',
        'min_valid_stocks', 'primary_symbol') if key in spec}
    a_result = windows_a.build_windows(frozen, frames, **kwargs)
    b_result = second.recompute_windows(frozen, frames, **kwargs)
    a_evidence = windows_a.window_evidence(a_result)
    b_evidence = {key: b_result[key] for key in second.WINDOW_EVIDENCE_KEYS}
    invalid = sorted(set(b_evidence) - set(contract.EVIDENCE_FIELDS))
    return _summarise_windows({
        'a': a_evidence, 'b': b_evidence, 'contract_invalid_keys': invalid})


def _run_statistics_bundle(spec: Mapping[str, Any]) -> dict[str, Any]:
    a_value = l3_deflated_sharpe_ratio(
        spec['sharpe'], spec['skew'], spec['kurtosis'], spec['n_windows'],
        spec['n_trials'], spec['effective_variance'])
    b_value = second.recompute_dsr(
        spec['sharpe'], spec['skew'], spec['kurtosis'], spec['n_windows'],
        spec['n_trials'], spec['effective_variance'])
    expected: dict[str, Any] = {'dsr': a_value}
    actual: dict[str, Any] = {'dsr': b_value}
    if 'null_samples' in spec:
        values = np.asarray(spec['null_samples'], dtype=float)
        a_out = stats_a.two_stage_empirical_p(
            spec['actual'], lambda _rng, n: values[:n],
            seed=int(spec.get('seed', 20261206)))
        b_out = second.recompute_two_stage_p(spec['actual'], values)
        expected['empirical_p'] = {key: a_out.get(key) for key in P_STAGE_KEYS}
        actual['empirical_p'] = {key: b_out.get(key) for key in P_STAGE_KEYS}
    return compare_section('statistics', expected, actual)


def _run_statistics_engine_bundle(spec: Mapping[str, Any]) -> dict[str, Any]:
    returns = np.asarray(spec['window_returns'], dtype=float)
    h = int(spec.get('h', 21))
    n_trials = int(spec.get('n_trials', 4))
    spec_hash = spec.get('spec_hash', 'a' * 64)
    data_end = spec.get('data_end', '2026-12-04')
    seed = int(spec.get('seed', stats_a.derive_seed(spec_hash, data_end)))
    boot_seed = int(spec.get(
        'bootstrap_seed',
        stats_a.derive_seed(spec_hash, data_end, salt=stats_a.BOOT_SALT)))
    n_boot = int(spec.get('n_boot', 1000))
    v_rule = spec.get('v_rule', 'V1')
    windows = _windows_payload(returns.tolist(), h=h,
                               line=spec.get('line', 'ts_long_flat'))
    execution = _execution_payload(returns.tolist(),
                                   spec.get('line', 'ts_long_flat'))
    nulls = (np.asarray(spec['null_samples'], dtype=float)
             if 'null_samples' in spec else None)
    a_out = stats_a.evaluate(
        windows, execution, n_trials=n_trials, seed=seed,
        spec_hash=spec_hash, data_end=data_end, v_rule=v_rule,
        n_boot=n_boot, frozen_null_samples=nulls)
    effective_variance = (float(spec['effective_variance'])
                          if 'effective_variance' in spec
                          else h / (len(returns) * h))
    b_out = second.recompute_statistics(
        returns, h=h, n_trials=n_trials,
        effective_variance=effective_variance, v_rule=v_rule,
        n_boot=n_boot, bootstrap_seed=boot_seed)
    a_boot = stats_a.v3_variance_bootstrap(
        returns, n_boot=n_boot, seed=boot_seed)
    b_boot = second.recompute_v3_bootstrap(
        returns, n_boot=n_boot, seed=boot_seed)
    a_p = a_out['p'] or {}
    b_p = (second.recompute_two_stage_p(float(a_out['DSR']), nulls)
           if nulls is not None and a_out['DSR'] is not None else {})
    return _summarise_statistics_engine({
        'a': {
            'stat': a_out['stat'], 'DSR': a_out['DSR'],
            'p': {key: a_p.get(key) for key in P_STAGE_KEYS},
            'bootstrap': {key: a_boot[key] for key in BOOT_KEYS},
        },
        'b': {
            'stat': b_out['stat'], 'DSR': b_out['DSR'],
            'p': {key: b_p.get(key) for key in P_STAGE_KEYS},
            'bootstrap': {key: b_boot[key] for key in BOOT_KEYS},
        },
    })


def _run_diagnostics_bundle(spec: Mapping[str, Any]) -> dict[str, Any]:
    line = spec['line']
    inputs = spec['inputs']
    return compare_section(
        'diagnostics', diag_a.diagnose(line, **inputs),
        second.recompute_diagnose(line, **inputs))


def _run_state_bundle(spec: Mapping[str, Any]) -> dict[str, Any]:
    expected, actual = [], []
    for case in spec['cases']:
        extra = dict(case.get('extra', {}))
        expected.append(judge_a.classify(case['dsr'], case['p'], **extra))
        actual.append(second.recompute_classify(
            case['dsr'], case['p'], **extra))
    return compare_section('state', expected, actual)


def run_bundle(bundle: Mapping[str, Any]) -> dict[str, Any]:
    sections: dict[str, Any] = {}
    if 'windows' in bundle:
        sections['windows'] = _run_windows_bundle(bundle['windows'])
    if 'statistics' in bundle:
        sections['statistics'] = _run_statistics_bundle(
            bundle['statistics'])
    if 'statistics_engine' in bundle:
        sections['statistics_engine'] = _run_statistics_engine_bundle(
            bundle['statistics_engine'])
    if 'diagnostics' in bundle:
        sections['diagnostics'] = _run_diagnostics_bundle(
            bundle['diagnostics'])
    if 'state' in bundle:
        sections['state'] = _run_state_bundle(bundle['state'])
    if not sections:
        raise ValueError('bundle 至少需要 windows/statistics/statistics_engine/'
                         'diagnostics/state 之一')
    return _report(sections)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='L3 A/B 第二实现对拍')
    parser.add_argument('--self-check', action='store_true',
                        help='用内置固定输入跑全部对拍')
    parser.add_argument('--input', help='对拍输入 bundle JSON')
    parser.add_argument('--json', action='store_true', help='输出 JSON 报告')
    args = parser.parse_args(argv)
    if args.input:
        bundle = json.loads(Path(args.input).read_text(encoding='utf-8-sig'))
        report = run_bundle(bundle)
    else:
        report = run_self_check()
    if args.json:
        print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    else:
        print(f"[l3-crosscheck] {report['status']} "
              f"failed={report['failed_sections']} "
              f"independence={'ok' if report['independence']['ok'] else 'fail'}")
    return 0 if report['status'] == 'ok' else 2


if __name__ == '__main__':
    raise SystemExit(main())
