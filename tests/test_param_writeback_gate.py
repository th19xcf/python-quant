#!/usr/bin/env python3
"""Q-01 参数写回闸门回归测试（第三方审计 2026-12-19，唯一 P0）。

Q-01 原报告：样本外切分不可用时 ``best_params`` 只有「描述性参考」告警，
告警不阻止 ``self.strategy.set_params(best_params)``，含样本外段的全样本
参数会被写回策略实例，后续回测/信号沿用泄漏参数。

本文件锁定三条行为：
1. 选参样本不是 ``in_sample`` → 整批拒绝写回，异常带拒绝条数与首条样例，
   策略参数逐值保持原样（不允许部分写入）；
2. 合法（``in_sample``）→ 按 best_params 逐值写回，既有其它参数不被改写；
3. 显式 ``apply_best_params=False`` → 不写回，并在结果里留下可核对的台账。
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import polars as pl
import pytest

from src.backtest.engine.backtest_engine import (
    BacktestEngine,
    ParamWritebackRejected,
)
from src.backtest.strategies.ma_strategy import MAStrategy


def _osc_frame(days: int = 240) -> pl.DataFrame:
    """构造可切出样本内/样本外的振荡行情。"""
    dates = pd.date_range('2021-01-04', periods=days, freq='B')
    close = 100.0 + 12.0 * np.sin(np.arange(days) / 9.0)
    return pl.DataFrame({
        'date': dates,
        'open': close * 1.0005,
        'high': close * 1.01,
        'low': close * 0.99,
        'close': close,
        'volume': np.full(days, 1_000_000.0),
    })


def _engine(frame: pl.DataFrame) -> BacktestEngine:
    engine = BacktestEngine(frame)
    engine.set_strategy(MAStrategy(short_window=5, long_window=20))
    return engine


def test_oos_unavailable_rejects_writeback_with_count_and_sample():
    """样本外切分不可用时拒绝写回，异常含拒绝条数与首条样例。"""
    engine = _engine(_osc_frame(days=30))
    before = dict(engine.strategy.params)

    with pytest.raises(ParamWritebackRejected) as excinfo:
        engine.optimize_strategy(
            {'short_window': [3, 5]}, max_workers=1, oos_ratio=0.3)

    err = excinfo.value
    assert err.reason == 'sample_not_in_sample'
    assert err.selection_sample == 'full_sample_oos_unavailable'
    assert err.rejected_combinations == 2
    assert err.first_sample == {'short_window': 3}
    message = str(err)
    assert '拒绝写回 2 组参数组合' in message
    assert "{'short_window': 3}" in message
    assert '保持原值未被改写' in message
    # 已有合法参数逐值不变（整字典比对，防止部分写入）
    assert engine.strategy.params == before


def test_validation_none_rejects_writeback_by_default():
    """显式关闭验证（全样本选参）同样不允许写回。"""
    engine = _engine(_osc_frame())
    before = dict(engine.strategy.params)

    with pytest.raises(ParamWritebackRejected, match='full_sample_no_oos'):
        engine.optimize_strategy(
            {'short_window': [3, 5, 8]}, max_workers=1, validation='none')

    assert engine.strategy.params == before


def test_in_sample_writeback_applies_exact_values():
    """合法样本内选参：逐值写回，未参与本轮优化的既有参数不变。"""
    engine = _engine(_osc_frame())

    result = engine.optimize_strategy(
        {'short_window': [3, 5, 8]}, max_workers=1)

    assert result['selection_sample'] == 'in_sample'
    assert result['param_writeback'] == {
        'applied': True,
        'selection_sample': 'in_sample',
        'param_count': 1,
        'reason': None,
    }
    assert (engine.strategy.params['short_window']
            == result['best_params']['short_window'])
    assert engine.strategy.params['long_window'] == 20


def test_opt_out_records_reason_and_keeps_params():
    """显式 apply_best_params=False：不写回，但结果里留痕，不是静默跳过。"""
    engine = _engine(_osc_frame())
    before = dict(engine.strategy.params)

    result = engine.optimize_strategy(
        {'short_window': [3, 5]}, max_workers=1, validation='none',
        apply_best_params=False)

    assert result['param_writeback'] == {
        'applied': False,
        'selection_sample': 'full_sample_no_oos',
        'param_count': 0,
        'reason': 'disabled_by_caller',
    }
    assert engine.strategy.params == before


def test_failed_grid_raises_before_any_writeback(monkeypatch):
    """残缺网格的失败占比闸门先于写回：抛错路径不得留下已写参数。"""
    engine = _engine(_osc_frame())
    before = dict(engine.strategy.params)

    def boom(params, capital, context, data=None):
        raise RuntimeError('injected backend failure')

    monkeypatch.setattr(engine, '_run_single_backtest', boom)

    with pytest.raises(RuntimeError, match='失败组合占比'):
        engine.optimize_strategy(
            {'short_window': [3, 5]}, max_workers=1, validation='none')

    assert engine.strategy.params == before
