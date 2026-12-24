"""超额对标工具（``tools/excess_alignment.py``）的对齐与年化口径单元测试。"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import polars as pl
import pytest

from tools.benchmark_equal_weight import _annualize
from tools.excess_alignment import (
    TOL,
    WindowShiftError,
    align_excess,
    annualize,
    default_benchmark_path,
    main,
)

ROOT = Path(__file__).resolve().parents[1]
BENCH_JSON = ROOT / 'work' / 'benchmark_equal_weight_2026-12-24.json'
FIRST = dt.date(2010, 1, 12)


def _series(values: list[float], shift_days: int = 0) -> pl.DataFrame:
    """造 21 日一期的逐期收益序列，日期按 ``FIRST`` 递推。"""
    dates = [FIRST + dt.timedelta(days=29 * index + shift_days)
             for index in range(len(values))]
    return pl.DataFrame({'date': [day.isoformat() for day in dates],
                         'return': [float(value) for value in values]})


def _flat(count: int, value: float) -> list[float]:
    return [value] * count


def test_fully_aligned_reproduces_zero_excess():
    """完全对齐：逐期超额全 0，两侧年化相同、无剔除期。"""
    returns = _flat(100, 0.01)
    result = align_excess(_series(returns), _series(returns))
    assert result['K'] == result['strategy_periods'] == result['benchmark_periods'] == 100
    assert abs(result['coverage'] - 1.0) < TOL
    assert result['dropped']['count'] == 0 and result['dropped']['dates'] == []
    assert result['start'] == FIRST.isoformat()
    expected = (1.01 ** 100) ** (252.0 / (100 * 21)) - 1.0
    assert abs(result['strategy_annualized'] - expected) < 1e-12
    assert abs(result['annualized_net_excess']) < 1e-12
    assert abs(result['strategy_minus_benchmark']) < 1e-12


def test_strategy_shorter_than_benchmark_truncates():
    """策略短于基准：交集截断到策略窗口，缺口期进剔除清单。"""
    benchmark = _series(_flat(100, 0.005))
    strategy = _series(_flat(60, 0.02))
    with pytest.raises(ValueError, match='allow-partial'):
        align_excess(strategy, benchmark)
    with pytest.raises(WindowShiftError, match='窗口位移'):
        align_excess(strategy, benchmark, allow_partial=True)
    result = align_excess(strategy, benchmark, allow_partial=True,
                          accept_window_shift=True)
    assert result['K'] == 60
    assert result['start'] == FIRST.isoformat()
    assert result['dropped']['count'] == 40
    assert result['dropped']['dates'] == benchmark['date'].to_list()[60:]
    assert result['window_shift']['triggered'] is True


def test_middle_gap_dropped_on_both_sides():
    """中间缺期：该期两侧同时剔除，年化只按共同期数复利。"""
    both = _flat(90, 0.004)
    benchmark_returns = [value + 0.001 for value in both]
    strategy = _series(both)
    benchmark = _series(benchmark_returns)
    missing = strategy['date'][40]
    strategy = strategy.filter(pl.col('date') != missing)
    result = align_excess(strategy, benchmark, accept_window_shift=True)
    assert result['K'] == 89
    assert result['dropped']['count'] == 1
    assert result['dropped']['dates'] == [missing]
    assert result['window_shift']['triggered'] is True
    assert abs(result['window_shift']['impact'] - 0.0078) < 1e-4
    assert result['start'] == FIRST.isoformat()
    cum_s = 1.004 ** 89 - 1.0
    assert abs(result['strategy_cumulative'] - cum_s) < 1e-9
    # 基准侧同样只算 89 期：缺期不补、不插值
    assert abs(result['benchmark_cumulative'] - (1.005 ** 89 - 1.0)) < 1e-9


def test_date_index_misaligned_raises():
    """日期索引整体错位：显式报错，不静默取空交集。"""
    with pytest.raises(ValueError, match='交集为空'):
        align_excess(_series(_flat(50, 0.01), shift_days=1),
                     _series(_flat(50, 0.004)))


def test_coverage_guard_boundary():
    """覆盖率 80% 恰好在阈值上放行，79% 必须报错。"""
    benchmark = _series(_flat(100, 0.004))
    at_limit = align_excess(_series(_flat(80, 0.01)), benchmark,
                            accept_window_shift=True)
    assert at_limit['K'] == 80
    assert abs(at_limit['coverage'] - 0.8) < TOL
    with pytest.raises(ValueError, match='覆盖率'):
        align_excess(_series(_flat(79, 0.01)), benchmark)


def test_tail_big_period_triggers_window_shift_warning(tmp_path, capsys):
    """末尾 −12% 大单期被剔除时触发告警，未带 --accept-window-shift 退出码非 0。"""
    returns = _flat(60, 0.004)
    returns[-1] = -0.12
    benchmark = _series(returns)
    strategy = _series(returns[:-1])
    with pytest.raises(WindowShiftError, match='窗口位移'):
        align_excess(strategy, benchmark)
    strategy_path = tmp_path / 'strategy.csv'
    benchmark_path = tmp_path / 'benchmark.csv'
    strategy.write_csv(strategy_path)
    benchmark.write_csv(benchmark_path)
    argv = ['--strategy', str(strategy_path), '--benchmark', str(benchmark_path)]
    assert main(argv) == 2
    printed = capsys.readouterr().out
    assert '窗口位移告警' in printed
    assert '同窗口径' in printed and '交集口径' in printed
    assert main([*argv, '--accept-window-shift']) == 0
    assert '窗口位移告警' in capsys.readouterr().out


def test_duplicated_dates_rejected():
    """同一序列内日期重复直接报错，不做隐式去重。"""
    returns = _flat(10, 0.01)
    frame = _series(returns).vstack(_series(returns[:1]))
    with pytest.raises(ValueError, match='日期重复'):
        align_excess(frame, _series(returns))


def test_annualize_matches_benchmark_tool():
    """年化公式与判决基准工具逐位一致（同口径铁律，用容差比较）。"""
    assert abs(annualize(2.7523839510953563, 195) - 0.0847807900293418) < 1e-12
    assert abs(annualize(2.7523839510953563, 195)
               - _annualize(2.7523839510953563, 195, 21)) < TOL


@pytest.mark.skipif(not BENCH_JSON.is_file(), reason='本地无判决基准逐期产物')
def test_default_benchmark_resolves_to_tool_output():
    """``--benchmark`` 缺省时只认判决基准工具的逐期输出，不退回其它来源。"""
    assert default_benchmark_path().name.startswith('benchmark_equal_weight_')
    assert default_benchmark_path() == BENCH_JSON


@pytest.mark.skipif(not BENCH_JSON.is_file(), reason='本地无判决基准逐期产物')
def test_real_benchmark_series_reproduces_195_periods():
    """用真实判决基准逐期序列自对标：复现 195 期与 8.4796% 年化。"""
    raw = json.loads(BENCH_JSON.read_text(encoding='utf-8'))
    assert raw['K'] == 195
    result = align_excess(BENCH_JSON, BENCH_JSON)
    assert result['K'] == 195
    assert result['start'] == '2010-01-12' and result['end'] == '2026-10-27'
    assert result['dropped']['count'] == 0
    assert abs(result['strategy_annualized'] - raw['annualized_return']) < 1e-12
    assert abs(result['strategy_annualized'] - 0.0847807900293418) < 1e-9
