"""LimitTableRules：新表优先、缺行回退 A 侧自算、开关强制自算。

只用 tmp_path 下的月份 parquet，不读正式 data/local_store。
"""
from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from src.backtest.engine.limit_table_rules import LimitTableRules, limit_table_enabled

BAR = {'prev_close': 10.0, 'open_price': 10.0, 'high': 10.2, 'low': 9.9, 'close': 10.1,
       'volume': 1e6, 'ts_code': '600000.SH', 'is_st': False}


@pytest.fixture(autouse=True)
def _reset_stats(monkeypatch):
    # D4：统计为实例级，每个用例新建实例即为零，无需跨用例重置
    monkeypatch.delenv('QUANT_LIMIT_INPUT', raising=False)


def _write_month(root, rows):
    path = root / 'meta' / 'limit' / 'daily' / 'limit_daily_202406.parquet'
    path.parent.mkdir(parents=True)
    pl.DataFrame(rows, schema={'trade_date': pl.Date, 'ts_code': pl.Utf8,
                               'can_buy': pl.Boolean, 'can_sell': pl.Boolean,
                               'suspended': pl.Boolean}).write_parquet(path)


def test_switch_defaults_to_table_and_self_disables(monkeypatch):
    assert limit_table_enabled()
    monkeypatch.setenv('QUANT_LIMIT_INPUT', ' SELF ')
    assert not limit_table_enabled()


def test_table_row_decides_block_reason(tmp_path):
    _write_month(tmp_path, [
        {'trade_date': date(2024, 6, 3), 'ts_code': '600000.SH',
         'can_buy': False, 'can_sell': True, 'suspended': False},
        {'trade_date': date(2024, 6, 4), 'ts_code': '600000.SH',
         'can_buy': True, 'can_sell': False, 'suspended': False},
        {'trade_date': date(2024, 6, 5), 'ts_code': '600000.SH',
         'can_buy': True, 'can_sell': True, 'suspended': True},
    ])
    rules = LimitTableRules(store_root=tmp_path, mode='table')

    # 表里写「买不进」即使自算可成交也以表为准
    assert rules.block_reason('buy', trade_date=date(2024, 6, 3), **BAR) == 'limit_up'
    assert rules.block_reason('sell', trade_date=date(2024, 6, 3), **BAR) is None
    assert rules.block_reason('sell', trade_date='2024-06-04', **BAR) == 'limit_down'
    assert rules.block_reason('buy', trade_date='2024-06-05 00:00:00', **BAR) == 'suspended'
    assert rules.is_tradable('buy', trade_date=date(2024, 6, 4), **BAR)
    assert rules.stats['calls'] == 5
    assert rules.stats['hit'] == 5
    assert rules.stats['fallback'] == 0
    # D3：表命中后的拦截按方向分别计数（表只给 can_buy/can_sell，不区分原因）
    assert rules.stats['blocked_buy'] == 1
    assert rules.stats['blocked_sell'] == 1


def test_missing_row_month_or_file_falls_back_to_self_compute(tmp_path):
    _write_month(tmp_path, [
        {'trade_date': date(2024, 6, 3), 'ts_code': '000001.SZ',
         'can_buy': False, 'can_sell': False, 'suspended': False},
    ])
    rules = LimitTableRules(store_root=tmp_path, mode='table')

    # 代码不在表内 → 自算（开盘平开，可成交）
    assert rules.block_reason('buy', trade_date=date(2024, 6, 3), **BAR) is None
    # 月份文件不存在 → 自算
    assert rules.block_reason('buy', trade_date=date(2024, 7, 1), **BAR) is None
    # 自算判定照常生效：开盘一字涨停买不进
    up = dict(BAR, open_price=11.0, high=11.0, low=11.0, close=11.0)
    assert rules.block_reason('buy', trade_date=date(2024, 7, 1), **up) == 'limit_up'
    assert rules.stats['fallback'] == 3
    assert rules.stats['hit'] == 0
    # D2：回退原因分项可观测——1 次「文件在但无该行」+ 2 次「整月文件缺失」
    assert rules.stats['fallback_no_row'] == 1
    assert rules.stats['fallback_no_file'] == 2


def test_missing_month_file_warns_once_per_instance(tmp_path, caplog):
    """D2：缺涨跌停表必须显式告警，不能静默回退；同一实例同月只告警一次。"""
    rules = LimitTableRules(store_root=tmp_path, mode='table')
    with caplog.at_level('WARNING', logger='src.backtest.engine.limit_table_rules'):
        assert rules.block_reason('buy', trade_date=date(2024, 7, 1), **BAR) is None
        assert rules.block_reason('buy', trade_date=date(2024, 7, 2), **BAR) is None
    warnings = [r for r in caplog.records if '202407' in r.getMessage()]
    assert len(warnings) == 1
    assert '回退' in warnings[0].getMessage()
    assert rules.stats['fallback_no_file'] == 2


def test_self_mode_and_missing_keys_skip_table(tmp_path):
    _write_month(tmp_path, [
        {'trade_date': date(2024, 6, 3), 'ts_code': '600000.SH',
         'can_buy': False, 'can_sell': False, 'suspended': True},
    ])
    forced = LimitTableRules(store_root=tmp_path, mode='self')
    assert forced.block_reason('buy', trade_date=date(2024, 6, 3), **BAR) is None

    table = LimitTableRules(store_root=tmp_path, mode='table')
    no_date = table.block_reason('buy', trade_date=None, **BAR)
    no_code = table.block_reason('buy', trade_date=date(2024, 6, 3),
                                 **dict(BAR, ts_code=''))
    assert no_date is None and no_code is None
    assert table.stats['hit'] == 0


def test_month_cache_reloads_only_on_month_change(tmp_path, monkeypatch):
    _write_month(tmp_path, [
        {'trade_date': date(2024, 6, 3), 'ts_code': '600000.SH',
         'can_buy': True, 'can_sell': True, 'suspended': False},
    ])
    reads = []
    original = pl.read_parquet
    monkeypatch.setattr(pl, 'read_parquet',
                        lambda *a, **k: reads.append(a[0]) or original(*a, **k))
    rules = LimitTableRules(store_root=tmp_path, mode='table')
    for _ in range(3):
        rules.block_reason('buy', trade_date=date(2024, 6, 3), **BAR)
    assert len(reads) == 1
    rules.block_reason('buy', trade_date=date(2024, 7, 1), **BAR)   # 换月，文件缺失
    rules.block_reason('buy', trade_date=date(2024, 6, 3), **BAR)   # 换回 6 月需重读
    assert len(reads) == 2


def test_stats_are_instance_scoped_and_snapshot_copies(tmp_path):
    """D4：统计为实例级，跨实例不累加；snapshot 返回副本。"""
    _write_month(tmp_path, [
        {'trade_date': date(2024, 6, 3), 'ts_code': '600000.SH',
         'can_buy': True, 'can_sell': True, 'suspended': False},
    ])
    first = LimitTableRules(store_root=tmp_path, mode='table')
    second = LimitTableRules(store_root=tmp_path, mode='table')
    first.block_reason('buy', trade_date=date(2024, 6, 3), **BAR)
    assert first.stats['calls'] == 1
    assert second.stats['calls'] == 0
    snapshot = first.stats_snapshot()
    snapshot['calls'] = 99
    assert first.stats['calls'] == 1


def test_runner_result_exposes_limit_table_stats(monkeypatch):
    """D4：回测结果必须带出表/自算统计，不能只留在进程内。"""
    import numpy as np
    import pandas as pd
    import polars as pl

    from src.backtest.costs.cost_model import CostModel
    from src.backtest.engine.execution_core import EventBacktestRunner
    from src.backtest.performance.performance_analyzer import PerformanceAnalyzer
    from src.backtest.strategies.base_strategy import BaseStrategy

    class _BuyOnce(BaseStrategy):
        def __init__(self):
            super().__init__(name='buy_once')

        def generate_signal(self, data, index):
            return 'buy' if index == 0 else 'hold'

    monkeypatch.setattr(LimitTableRules, '_load_month', lambda self, month: None)
    monkeypatch.setattr(
        LimitTableRules, '_lookup',
        lambda self, trade_date, ts_code: (True, True, False))

    dates = pd.date_range('2024-06-03', periods=3, freq='B')
    frame = pl.DataFrame({
        'date': dates,
        'open': np.full(3, 10.0), 'high': np.full(3, 10.1),
        'low': np.full(3, 9.9), 'close': np.full(3, 10.0),
        'volume': np.full(3, 1e6),
    })
    runner = EventBacktestRunner(CostModel(), PerformanceAnalyzer())
    runner.limit_table = True
    runner.on_missing_risk = 'off'
    result = runner.run(
        universe={'600000.SH': frame},
        strategies={'600000.SH': _BuyOnce()},
    )
    stats = result['limit_table_stats']
    assert stats['calls'] >= 1
    assert stats['hit'] >= 1
    assert stats['fallback'] == 0


def test_env_mode_used_when_not_passed(tmp_path, monkeypatch):
    monkeypatch.setenv('QUANT_LIMIT_INPUT', 'self')
    assert LimitTableRules(store_root=tmp_path).mode == 'self'
    monkeypatch.delenv('QUANT_LIMIT_INPUT')
    assert LimitTableRules(store_root=tmp_path).mode == 'table'


def test_portfolio_engine_forwards_limit_table_flag(monkeypatch):
    """引擎层开关必须真正落到撮合侧（pipeline 只设 engine.limit_table）。

    回归：曾只在 PortfolioBacktestEngine 上设属性，构造 EventBacktestRunner
    时未传该开关，配置看起来打开、实际仍走 A 侧自算。
    """
    import numpy as np
    import pandas as pd

    from src.backtest.engine.portfolio_backtest_engine import PortfolioBacktestEngine
    from src.backtest.strategies.base_strategy import BaseStrategy

    class _BuyOnce(BaseStrategy):
        def __init__(self):
            super().__init__(name='buy_once')

        def generate_signal(self, data, index):
            return 'buy' if index == 0 else 'hold'

    monkeypatch.setattr(LimitTableRules, '_load_month', lambda self, month: None)
    monkeypatch.setattr(
        LimitTableRules, '_lookup',
        lambda self, trade_date, ts_code: (True, True, False))

    dates = pd.date_range('2024-06-03', periods=3, freq='B')
    frame = pl.DataFrame({
        'date': dates,
        'open': np.full(3, 10.0), 'high': np.full(3, 10.1),
        'low': np.full(3, 9.9), 'close': np.full(3, 10.0),
        'volume': np.full(3, 1e6),
    })

    def _run(enabled: bool):
        engine = PortfolioBacktestEngine({'600000.SH': frame})
        engine.limit_table = enabled
        engine.risk_gate_policy = 'off'
        engine.set_strategy(_BuyOnce(), '600000.SH')
        return engine.run_backtest(initial_capital=100000.0, lot_size=100)

    enabled = _run(True)
    assert 'limit_table_stats' in enabled
    assert enabled['limit_table_stats']['calls'] >= 1
    assert enabled['limit_table_stats']['hit'] >= 1

    # 默认关闭时保持 A 侧自算，结果键集合不新增（与改动前逐位一致）
    assert 'limit_table_stats' not in _run(False)
