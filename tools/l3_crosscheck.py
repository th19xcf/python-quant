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
import hashlib
import json
import math
import sys
from datetime import datetime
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
from tools import l3_diagnostics_chain as diag_chain_a  # noqa: E402
from tools import l3_execution as execution_a  # noqa: E402
from tools import l3_frozen_sample as freeze  # noqa: E402
from tools import l3_judge_model as judge_a  # noqa: E402
from tools import l3_pipeline as pipeline_a  # noqa: E402
from tools import l3_second_impl as second  # noqa: E402
from tools import l3_shadow_guard as guard  # noqa: E402
from tools import l3_stats as stats_a  # noqa: E402
from tools import l3_windows as windows_a  # noqa: E402

TOLERANCE = 1e-12
#: 成本逐笔为同一算式，允许浮点重排误差；窗口净收益为多日连乘，放宽到 1e-10。
COST_TOLERANCE = 1e-12
EXECUTION_TOLERANCE = 1e-10
TOLERANCE_REASON = {
    'cost': '逐笔佣金/滑点均为 amount×费率，允许浮点重排误差 1e-12',
    'execution': '窗口净收益为多日 (1+gross-cost) 连乘，允许 1e-10 绝对/相对误差',
    'statistics': '统计量/DSR/p 用同一冻结样本与种子，允许 1e-12',
    'diagnostics': '诊断量为同一输入下的确定性函数，允许 1e-12',
    'windows': '窗口键与计数为整数/字符串，要求逐字段相等',
    'state': '状态与 verdict 为离散取值，要求完全相等',
}
SECOND_IMPL = ROOT / 'tools' / 'l3_second_impl.py'
EXECUTION_A = ROOT / 'tools' / 'l3_execution.py'
PIPELINE_A = ROOT / 'tools' / 'l3_pipeline.py'
FORBIDDEN_IMPORTS = (
    'tools.l3_windows',
    'tools.l3_stats',
    'tools.l3_diagnostics',
    'tools.l3_judge_model',
    'tools.l3_thresholds_ts',
    'tools.l3_thresholds_cs',
    'tools.l3_execution',
    'tools.l3_pipeline',
    'tools.l3_contract',
    'tools.l3_frozen_sample',
    'src.backtest.performance.benchmark_eval',
)
A_SIDE_FILES = (
    'tools/l3_windows.py',
    'tools/l3_stats.py',
    'tools/l3_diagnostics.py',
    'tools/l3_judge_model.py',
    'tools/l3_execution.py',
    'tools/l3_pipeline.py',
    'tools/l3_frozen_sample.py',
    'tools/l3_contract.py',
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
            found.update(f'{node.module}.{alias.name}'
                         for alias in node.names if alias.name != '*')
    return found


def independence_report(
        second_path: Path = SECOND_IMPL) -> dict[str, Any]:
    """B 不 import A 统计/执行/编排模块，A 也不 import B。"""
    violations: list[str] = []
    imported = _imported_modules(second_path)
    for module in FORBIDDEN_IMPORTS:
        if module in imported:
            violations.append(f'{second_path.name} 导入了 {module}')
    for relative in A_SIDE_FILES:
        text = (ROOT / relative).read_text(encoding='utf-8-sig',
                                           errors='ignore')
        if 'l3_second_impl' in text:
            violations.append(f'{relative} 导入了 l3_second_impl')
    return {'ok': not violations, 'violations': violations,
            'b_imports': sorted(imported)}


def _diff(expected: Any, actual: Any, path: str = '',
          tolerance: float = TOLERANCE) -> list[dict[str, Any]]:
    where = path or '<root>'
    if isinstance(expected, Mapping) and isinstance(actual, Mapping):
        out: list[dict[str, Any]] = []
        for key in sorted(set(expected) | set(actual)):
            if key not in expected:
                out.append({'path': f'{where}.{key}', 'reason': 'B 多出字段'})
            elif key not in actual:
                out.append({'path': f'{where}.{key}', 'reason': 'B 缺字段'})
            else:
                out.extend(_diff(expected[key], actual[key],
                                 f'{where}.{key}', tolerance))
        return out
    if isinstance(expected, (list, tuple)) and isinstance(actual, (list, tuple)):
        if len(expected) != len(actual):
            return [{'path': where, 'reason': '长度不同',
                     'a': len(expected), 'b': len(actual)}]
        out = []
        for index, (left, right) in enumerate(
                zip(expected, actual, strict=False)):
            out.extend(_diff(left, right, f'{where}[{index}]', tolerance))
        return out
    if expected is None or actual is None:
        if expected is None and actual is None:
            return []
        return [{'path': where, 'reason': '一侧未产出', 'a': expected,
                 'b': actual}]
    if isinstance(expected, float) or isinstance(actual, float):
        left = float(expected)
        right = float(actual)
        if math.isnan(left) and math.isnan(right):
            return []
        if math.isnan(left) or math.isnan(right) or not math.isclose(
                left, right, rel_tol=tolerance, abs_tol=tolerance):
            return [{'path': where, 'reason': '数值不同',
                     'a': expected, 'b': actual}]
        return []
    if expected != actual:
        return [{'path': where, 'reason': '取值不同',
                 'a': expected, 'b': actual}]
    return []


def compare_section(name: str, expected: Any, actual: Any, *,
                    tolerance: float = TOLERANCE,
                    tolerance_reason: str = '') -> dict[str, Any]:
    differences = _diff(expected, actual, name, tolerance)
    section = {'ok': not differences, 'differences': differences[:50],
               'difference_count': len(differences),
               'tolerance': tolerance}
    if tolerance_reason:
        section['tolerance_reason'] = tolerance_reason
    return section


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
    kwargs: dict[str, Any] = {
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


def _synthetic_frame(days: Sequence[Any], seed: int = 20261206):
    rng = np.random.default_rng(seed)
    noise = rng.normal(0.0, 0.008, len(days))
    close = 100.0 * np.cumprod(1.0 + 0.0002 + noise)
    open_ = close * (1.0 + rng.normal(0.0, 0.0008, len(days)))
    return pl.DataFrame({
        'date': list(days),
        'open': open_,
        'high': np.maximum(open_, close) * 1.002,
        'low': np.minimum(open_, close) * 0.998,
        'close': close,
        'volume': np.full(len(days), 1_000_000.0),
    })


def _frozen_from_frames(frames: Mapping[str, Any],
                        h: int = 5) -> dict[str, Any]:
    codes = sorted(frames)
    dates = frames[codes[0]]['date'].to_list()
    start = min(dates)
    end = max(dates)
    spec = {
        'hold_period_h': h,
        'signal_definition': {'input_fields': ['close']},
        'stock_universe': {'codes': codes, 'start': str(start)[:10]},
    }

    def provider(requested, _start, _end, _frequency, _adjustment, _as_of):
        return {code: frames[code] for code in requested}

    return freeze.build_frozen_sample(
        spec, str(end)[:10], start=str(start)[:10], provider=provider)


def _trades_view(trades: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    return [{'date': str(row['date'])[:10], 'ts_code': row['ts_code'],
             'side': row['side'], 'price': float(row['price']),
             'shares': int(row['shares']), 'cost': float(row['cost'])}
            for row in sorted(trades, key=lambda item: (
                str(item['date'])[:10], item['ts_code'], item['side']))]


def compare_costs(a_trades: Sequence[Mapping[str, Any]],
                  b_trades: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """逐笔比较 A 实际总成本与 B 独立佣金+滑点+税费合计。"""
    expected = _trades_view(a_trades)
    actual = _trades_view(b_trades)
    section = compare_section(
        'cost.trades', expected, actual, tolerance=COST_TOLERANCE,
        tolerance_reason=TOLERANCE_REASON['cost'])
    fee_diffs = []
    for row in b_trades:
        notional = float(row['price']) * int(row['shares'])
        commission = max(notional * second.DEFAULT_COST_PARAMS['commission_rate'],
                         second.DEFAULT_COST_PARAMS['min_commission'])
        slippage = notional * second.DEFAULT_COST_PARAMS['slippage']
        if not math.isclose(float(row['commission']), commission,
                            rel_tol=COST_TOLERANCE, abs_tol=COST_TOLERANCE):
            fee_diffs.append({'path': f"{row['date']}.commission",
                              'a': commission, 'b': row['commission']})
        if not math.isclose(float(row['slippage']), slippage,
                            rel_tol=COST_TOLERANCE, abs_tol=COST_TOLERANCE):
            fee_diffs.append({'path': f"{row['date']}.slippage",
                              'a': slippage, 'b': row['slippage']})
    section['fee_differences'] = fee_diffs[:50]
    section['fee_difference_count'] = len(fee_diffs)
    section['trade_count'] = len(actual)
    return section


def fixture_cost() -> dict[str, Any]:
    """清洁 ETF 样本上独立复算成交与费用（无涨跌停/停牌约束）。"""
    from datetime import date

    days = _weekdays(date(2024, 1, 2), 160)
    frame = _synthetic_frame(days)
    code = '510050.SH'
    frozen = _frozen_from_frames({code: frame})
    kwargs: dict[str, Any] = {
        'h': 5, 'line': 'ts_long_flat', 'segment_rule': 'alternative_three',
        'segment_boundaries': [days[50].isoformat(), days[100].isoformat()],
    }
    a_win = windows_a.build_windows(frozen, {code: frame}, **kwargs)
    b_win = second.recompute_windows(frozen, {code: frame}, **kwargs)
    signal = [0.0 if (index // 5) % 2 == 0 else 1.0 for index in range(100)]
    a_norm = pipeline_a.normalize_signal(signal, a_win)
    a_exec = execution_a.execute(a_norm, a_win, {code: frame},
                                 limit_table=False)
    b_exec = second.recompute_execution(signal, b_win, {code: frame})
    return {
        'a': a_exec, 'b': b_exec,
        'windows': compare_section(
            'cost.windows',
            [{'window_id': row['window_id'], 'net_return': row['net_return'],
              'gross_return': row['gross_return']}
             for row in a_exec['window_returns']],
            [{'window_id': row['window_id'], 'net_return': row['net_return'],
              'gross_return': row['gross_return']}
             for row in b_exec['window_returns']],
            tolerance=EXECUTION_TOLERANCE,
            tolerance_reason=TOLERANCE_REASON['execution']),
        'turnover': compare_section(
            'cost.turnover',
            {'target': a_exec['evidence']['target_turnover'],
             'actual': a_exec['evidence']['actual_turnover'],
             'gap': a_exec['evidence']['turnover_gap']},
            {'target': b_exec['target_turnover'],
             'actual': b_exec['actual_turnover'],
             'gap': b_exec['turnover_gap']},
            tolerance=COST_TOLERANCE,
            tolerance_reason=TOLERANCE_REASON['cost']),
        'trades': compare_costs(a_exec['trades'], b_exec['trades']),
    }


def _summarise_cost(payload: Mapping[str, Any]) -> dict[str, Any]:
    parts = {key: payload[key] for key in ('windows', 'turnover', 'trades')}
    failed = [name for name, value in parts.items() if not value['ok']]
    return {'ok': not failed, 'failed_parts': failed, 'parts': parts,
            'tolerance': COST_TOLERANCE,
            'tolerance_reason': TOLERANCE_REASON['cost']}


def _full_chain_case() -> tuple[dict[str, Any], list[Any], pl.DataFrame,
                                Any]:
    from datetime import date

    days = _weekdays(date(2022, 1, 3), 780)
    frame = _synthetic_frame(days)
    code = '510050.SH'
    spec = {
        'hold_period_h': 5,
        'signal_definition': {
            'input_fields': ['close', 'high', 'low', 'open', 'volume'],
            'lookback': 20, 'lag': 1,
            'transform_params': {
                'winsorize': 'none', 'winsorize_threshold': None,
                'standardize': 'zscore', 'missing': 'drop',
                'formula_digest': 'a' * 64,
                'formula_canonicalizer_version': contract.FORMULA_CANON_VERSION,
                'formula_digest_algorithm': contract.FORMULA_DIGEST_ALGORITHM,
                'formula_registry_version': 'L3-FORMULA-REG-v1',
            },
        },
        'ic_definition': {'method': 'spearman'},
        'stock_universe': {'codes': [code], 'start': days[0].isoformat()},
        'nw_lag_rule': contract.NW_LAG_RULE,
        'n_groups': 10,
        'segment_splits': list(contract.SEGMENT_SPLITS),
        'nominal_portfolio': {
            'name': 'ts_long_flat', 'etf_code': code,
            'etf_round_trip_bp': 16.5,
        },
        'null_distribution': {
            'method': 'circular_shift', 'B': 500, 'block_len': 5,
            'batch_key': 'b-crosscheck',
        },
        'exit_rules': dict(contract.EXIT_RULES),
        'etf_round_trip_bp': 16.5, 'direction': 'long', 'v_rule': 'V1',
        'benchmark_definition': dict(contract.BENCHMARK_FIXED['ts_long_flat']),
    }
    signal = [0.0 if (index // 5) % 2 == 0 else 1.0 for index in range(200)]
    case = {
        'family_id': 'fam-crosscheck', 'batch_key': 'b-crosscheck',
        'spec': spec, 'signal': signal,
        'sample_start': days[0].isoformat(),
        'segment_rule': 'alternative_three',
        'segment_boundaries': [days[260].isoformat(), days[520].isoformat()],
        'primary_symbol': code,
    }

    def provider(requested, _start, _end, _frequency, _adjustment, _as_of):
        return dict.fromkeys(requested, frame)

    return case, days, frame, provider


def _b_decision(b_stats: Mapping[str, Any], b_diag: Mapping[str, Any],
                windows: Mapping[str, Any]) -> tuple[str, list[str], list[str]]:
    diag_values = b_diag['diag_values']
    data_reasons: list[str] = []
    if not windows.get('data_sufficient', True):
        data_reasons.extend(windows.get('data_insufficient_reasons') or [])
    for name, row in diag_values.items():
        if isinstance(row, Mapping) and row.get('status') == 'data_insufficient':
            data_reasons.append(f'{name}: {row.get("reason", "")}')
    missing = list(b_diag['diag_missing'])
    if diag_values.get('9_max_abs_corr', {}).get('status') == 'no_control':
        missing = [item for item in missing if item != '9_max_abs_corr']
    availability = _p_availability(b_stats)
    if data_reasons:
        state = 'DATA_INSUFFICIENT'
    elif b_diag['veto']:
        state = 'ELIMINATED'
    elif missing:
        state = 'ELIMINATED'
    else:
        # p 未产出时传 None，由判定函数显式按「不显著」处理，不补 1.0。
        p_value = (availability['p_empirical']
                   if availability['p_produced'] else None)
        state = second.recompute_classify(b_stats.get('DSR'), p_value)
    return state, missing, data_reasons


def _p_availability(result: Mapping[str, Any]) -> dict[str, Any]:
    """统一判定「经验 p 是否产出」：需 DSR 可估、p 非空且无缺失项。

    B<500 不再视为「p 未产出」：按实际 M 出 p，只标记样本受限并在进入
    信号清单前触发人工复核。A/B 两侧各自独立按同一门禁判定。
    """
    p_block = result.get('p') or {}
    value = p_block.get('p_empirical')
    b = int(p_block.get('B') or 0)
    produced = (result.get('DSR') is not None
                and value is not None
                and 'p_empirical' not in (result.get('missing') or {}))
    return {'p_produced': produced, 'B': b,
            'sample_limited': b < 500,
            'p_empirical': float(value) if produced and value is not None else None}


def _veto_code(codes: Sequence[str]) -> str:
    mapping = {'DIRECTION_FLIP': 'V1', 'SEGMENT_REVERSE': 'V2',
               'CORR_LIMIT': 'V3', 'NO_CONTROL_INVALID': 'uncomputable'}
    return mapping.get(codes[0], 'none') if codes else 'none'


def _statistics_view(result: Mapping[str, Any]) -> dict[str, Any]:
    p_block = result.get('p') or {}
    return {
        'stat': result.get('stat') or {},
        'DSR': result.get('DSR'),
        'p': {key: p_block.get(key) for key in P_STAGE_KEYS},
    }


def run_full_chain(shadow_root: Path | str | None = None,
                   data_end: str | None = None) -> dict[str, Any]:
    """同一冻结样本上跑 A（l3_pipeline）与 B（第二实现）全链对拍。"""
    case, days, frame, provider = _full_chain_case()
    data_end = data_end or days[-1].isoformat()
    root = Path(shadow_root) if shadow_root is not None else guard.SHADOW_ROOT
    out_root = root / 'runs' / 'l3_crosscheck'
    ledger_path = out_root / 'trial_ledger.json'
    old_guard, old_contract = guard.SHADOW_ROOT, contract.SHADOW_ROOT
    if shadow_root is not None:
        guard.SHADOW_ROOT = root
        contract.SHADOW_ROOT = root
    try:
        a_run = pipeline_a.run_case(
            case, data_end=data_end, mode='shadow', provider=provider,
            out_root=out_root, ledger_path=ledger_path, limit_table=False)
    finally:
        guard.SHADOW_ROOT = old_guard
        contract.SHADOW_ROOT = old_contract
    if a_run['status'] != 'ok' or not a_run.get('verdict_path'):
        return {'ok': False, 'reason': 'A 侧 pipeline 未完成',
                'a_run': a_run, 'differences': []}
    out_dir = Path(a_run['verdict_path']).parent
    frozen = json.loads((out_dir / 'frozen.json').read_text(encoding='utf-8'))
    evidence = json.loads(
        (out_dir / 'evidence.json').read_text(encoding='utf-8'))
    frames = {case['spec']['stock_universe']['codes'][0]: frame}
    kwargs = {
        'h': int(case['spec']['hold_period_h']), 'line': 'ts_long_flat',
        'segment_rule': case['segment_rule'],
        'segment_boundaries': case['segment_boundaries'],
        'primary_symbol': case['primary_symbol'],
    }
    a_win = windows_a.build_windows(frozen, frames, **kwargs)
    b_win = second.recompute_windows(frozen, frames, **kwargs)
    a_signal = pipeline_a.normalize_signal(case['signal'], a_win)
    a_exec = execution_a.execute(a_signal, a_win, frames, limit_table=False)
    b_exec = second.recompute_execution(case['signal'], b_win, frames)
    a_daily = pipeline_a._daily_series(a_win, a_exec)
    a_stats = stats_a.evaluate(
        a_win, a_exec, n_trials=1, spec_hash=a_run['spec_hash'],
        data_end=data_end, v_rule='V1',
        shift_evaluator=pipeline_a._shift_evaluator(a_win, a_daily, 1))
    a_diag_inputs = pipeline_a._diagnostic_inputs(
        'ts_long_flat', a_win, a_exec, a_daily,
        case.get('accepted_net_returns'))
    a_diag = diag_chain_a.evaluate(
        'ts_long_flat', stats=a_stats, locked_direction=1, **a_diag_inputs)
    b_stats = second.recompute_statistics_chain(
        b_win, b_exec, n_trials=1, spec_hash=a_run['spec_hash'],
        data_end=data_end)
    b_daily = b_stats['daily']
    round_trip_bps = float(b_exec['cost_model']['round_trip_bps'])
    b_diag = second.recompute_diagnose(
        'ts_long_flat', daily_net_returns=b_daily['returns'],
        position=b_daily['positions'], dates=b_daily['dates'],
        turnover_events=len(b_exec['trades']),
        one_way_cost=round_trip_bps / 2.0 / 1e4,
        segments=b_daily['segments'], accepted_net_returns=[],
        n_windows=int(b_win['K']), n_void_windows=int(b_win['K_void']),
        shift_count=int(b_win['shift_count']))
    b_state, b_missing, b_data_reasons = _b_decision(b_stats, b_diag, b_win)

    ten_items = second.JUDGE_ITEMS['ts_long_flat']
    a_items = {key: a_diag['diagnostics']['diag_values'].get(key)
               for key in ten_items}
    b_items = {key: b_diag['diag_values'].get(key) for key in ten_items}
    a_veto = _veto_code(list(a_diag['hard_veto']['codes']))
    pipeline_veto = evidence.get('veto', 'none')
    a_avail = _p_availability(a_stats)
    b_avail = _p_availability(b_stats)
    sections = {
        'windows': compare_section(
            'full.windows',
            windows_a.window_evidence(a_win),
            {key: b_win[key] for key in second.WINDOW_EVIDENCE_KEYS},
            tolerance=0.0,
            tolerance_reason=TOLERANCE_REASON['windows']),
        'execution': compare_section(
            'full.execution',
            {'window_returns': [
                {'window_id': row['window_id'],
                 'net_return': row['net_return'],
                 'gross_return': row['gross_return'],
                 'weight_start': row['weight_start']}
                for row in a_exec['window_returns']],
             'target_turnover': a_exec['evidence']['target_turnover'],
             'actual_turnover': a_exec['evidence']['actual_turnover'],
             'round_trip_bps': a_exec['evidence']['cost_model'][
                 'round_trip_bps']},
            {'window_returns': [
                {'window_id': row['window_id'],
                 'net_return': row['net_return'],
                 'gross_return': row['gross_return'],
                 'weight_start': row['weight_start']}
                for row in b_exec['window_returns']],
             'target_turnover': b_exec['target_turnover'],
             'actual_turnover': b_exec['actual_turnover'],
             'round_trip_bps': b_exec['cost_model']['round_trip_bps']},
            tolerance=EXECUTION_TOLERANCE,
            tolerance_reason=TOLERANCE_REASON['execution']),
        'cost': compare_costs(a_exec['trades'], b_exec['trades']),
        'statistics': compare_section(
            'full.statistics', _statistics_view(a_stats),
            _statistics_view(b_stats), tolerance=TOLERANCE,
            tolerance_reason=TOLERANCE_REASON['statistics']),
        'pipeline_consistency': compare_section(
            'full.pipeline_consistency',
            {'DSR': a_stats.get('DSR'), 'stat': a_stats.get('stat'),
             'p_empirical': (a_avail['p_empirical']
                             if a_avail['p_produced'] else contract.NA),
             'sample_limited': a_avail['sample_limited']},
            {'DSR': evidence.get('DSR'), 'stat': evidence.get('stat'),
             'p_empirical': evidence.get('p_empirical'),
             'sample_limited': bool(evidence.get('sample_limited', False))},
            tolerance=TOLERANCE,
            tolerance_reason=TOLERANCE_REASON['statistics']),
        'statistics_availability': compare_section(
            'full.statistics_availability', a_avail, b_avail,
            tolerance=0.0, tolerance_reason=TOLERANCE_REASON['state']),
        'diagnostics': compare_section(
            'full.diagnostics', a_items, b_items, tolerance=TOLERANCE,
            tolerance_reason=TOLERANCE_REASON['diagnostics']),
        'veto': compare_section(
            'full.veto',
            {'veto': a_veto, 'pipeline_veto': pipeline_veto,
             'diag_missing': a_diag['evidence']['diag_missing'],
             'data_state': a_diag['evidence']['data_state']},
            {'veto': _veto_code(b_diag['veto']), 'pipeline_veto': pipeline_veto,
             'diag_missing': len(b_missing),
             'data_state': '数据不足' if b_data_reasons else '数据充分'},
            tolerance=0.0, tolerance_reason=TOLERANCE_REASON['state']),
        'state': compare_section(
            'full.state', {'state': a_run['state']}, {'state': b_state},
            tolerance=0.0, tolerance_reason=TOLERANCE_REASON['state']),
        'verdict': compare_section(
            'full.verdict', {'verdict': a_run['verdict']},
            {'verdict': second.recompute_verdict(b_state)},
            tolerance=0.0, tolerance_reason=TOLERANCE_REASON['state']),
    }
    failed = [name for name, value in sections.items() if not value['ok']]
    return {'ok': not failed, 'failed_sections': failed,
            'sections': sections, 'a_state': a_run['state'],
            'b_state': b_state, 'tolerance': {
                'execution': EXECUTION_TOLERANCE, 'cost': COST_TOLERANCE,
                'statistics': TOLERANCE, 'diagnostics': TOLERANCE},
            'tolerance_reason': TOLERANCE_REASON}


def run_self_check(shadow_root: Path | str | None = None) -> dict[str, Any]:
    """用内置固定输入跑全部 A/B 对拍，返回差异报告。"""
    windows = fixture_windows()
    statistics = fixture_statistics()
    engine = fixture_statistics_engine()
    diagnostics = fixture_diagnostics()
    state = fixture_state()
    cost = fixture_cost()
    full = run_full_chain(shadow_root=shadow_root)
    sections = {
        'windows': _summarise_windows(windows),
        'statistics': _summarise_statistics(statistics),
        'statistics_engine': _summarise_statistics_engine(engine),
        'diagnostics': _summarise_diagnostics(diagnostics),
        'state': _summarise_state(state),
        'cost': _summarise_cost(cost),
        'full_chain': {
            'ok': bool(full.get('ok')),
            'failed_sections': full.get('failed_sections', []),
            'reason': full.get('reason', ''),
            'sections': full.get('sections', {}),
            'a_state': full.get('a_state'),
            'b_state': full.get('b_state'),
            'tolerance': full.get('tolerance', {}),
        },
    }
    report = _report(sections)
    report['tolerance_reason'] = TOLERANCE_REASON
    return report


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


def write_report(report: Mapping[str, Any],
                 report_dir: Path | str = ROOT / 'work' / 'l3_crosscheck'
                 ) -> Path:
    """把对拍报告落盘，并返回契约 evidence 片段（status/路径/哈希）。"""
    directory = Path(report_dir)
    directory.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    target = directory / f'l3_crosscheck_{stamp}.json'
    body = json.dumps(report, ensure_ascii=False, sort_keys=True)
    contract_block = {
        'status': report.get('status'),
        'failed_sections': report.get('failed_sections', []),
        'tolerance': report.get('tolerance_reason', {}),
        'report': str(target),
        'report_sha256': hashlib.sha256(body.encode('utf-8')).hexdigest(),
    }
    document = dict(report)
    document['contract_evidence'] = {'crosscheck': contract_block}
    text = json.dumps(document, ensure_ascii=False, sort_keys=True) + '\n'
    target.write_text(text, encoding='utf-8')
    (directory / 'latest.json').write_text(text, encoding='utf-8')
    return target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='L3 A/B 第二实现对拍')
    parser.add_argument('--self-check', action='store_true',
                        help='用内置固定输入跑全部对拍')
    parser.add_argument('--input', help='对拍输入 bundle JSON')
    parser.add_argument('--json', action='store_true', help='输出 JSON 报告')
    parser.add_argument('--report-dir', type=Path,
                        default=ROOT / 'work' / 'l3_crosscheck',
                        help='对拍报告输出目录（默认 work/l3_crosscheck）')
    parser.add_argument('--shadow-root', type=Path, help='A 侧影子产物根目录')
    parser.add_argument('--no-report', action='store_true',
                        help='只比较不落盘（调试用）')
    args = parser.parse_args(argv)
    if args.input:
        bundle = json.loads(Path(args.input).read_text(encoding='utf-8-sig'))
        report = run_bundle(bundle)
    else:
        report = run_self_check(shadow_root=args.shadow_root)
    if not args.no_report:
        target = write_report(report, args.report_dir)
        report['report_path'] = str(target)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    else:
        print(f"[l3-crosscheck] {report['status']} "
              f"failed={report['failed_sections']} "
              f"independence={'ok' if report['independence']['ok'] else 'fail'}")
    return 0 if report['status'] == 'ok' else 2


if __name__ == '__main__':
    raise SystemExit(main())
