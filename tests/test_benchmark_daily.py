"""``tools/benchmark_equal_weight.py --daily`` 的逐日净值口径测试。

合成面板：12 个交易日、``horizon=2``、5 期；每期中间日收盘价人为压到 8.0，
期末回到开盘价，故逐日净值在期内出现 -20% 的坑，而 21 日采样只看 t+1/t+3 开盘，
只在最后一期留下 -10%。
"""

from __future__ import annotations

import datetime as dt
import json

import numpy as np
import polars as pl
import pytest

from tools import benchmark_equal_weight as mod
from tools.benchmark_equal_weight import (
    daily_nav_series,
    equal_weight_benchmark,
    risk_metrics,
)

D0 = dt.date(2024, 1, 1)
HORIZON = 2
DAYS = 12
FLAGS = ['--horizon', str(HORIZON), '--min-names', '1', '--min-listed', '0']


def _dates(count: int = DAYS) -> list[dt.date]:
    return [D0 + dt.timedelta(days=offset) for offset in range(count)]


def _crash_panel() -> tuple[pl.DataFrame, pl.DataFrame]:
    """单票面板：开盘价前 10 日 10.0、末 2 日 9.0；中间日收盘价压到 8.0。"""
    dates = _dates()
    opens = [10.0] * 10 + [9.0, 9.0]
    closes = [8.0 if i in (2, 4, 6, 8, 10) else opens[i] for i in range(DAYS)]
    panel = pl.DataFrame({
        'date': dates,
        'ts_code': ['A.SZ'] * DAYS,
        'open': opens,
        'close': closes,
        'volume': [100.0] * DAYS,
    })
    basic = pl.DataFrame({'ts_code': ['A.SZ'], 'list_date': [dates[0]],
                          'delist_date': [None]},
                         schema={'ts_code': pl.String, 'list_date': pl.Date,
                                 'delist_date': pl.Date})
    return panel, basic


def _result(panel: pl.DataFrame, basic: pl.DataFrame) -> dict:
    return equal_weight_benchmark(panel, basic, None, horizon=HORIZON,
                                  min_names=1, min_listed_days=0)


def _daily(panel: pl.DataFrame, basic: pl.DataFrame, result: dict) -> dict:
    return daily_nav_series(panel, basic, None, result=result,
                            horizon=HORIZON, min_names=1, min_listed_days=0)


def _patch_load(monkeypatch, panel: pl.DataFrame, basic: pl.DataFrame) -> None:
    monkeypatch.setattr(mod, 'load_panel',
                        lambda *args, **kwargs: (panel, basic, None))


def test_without_daily_flag_is_bit_identical(monkeypatch, tmp_path):
    """不传 ``--daily`` 时输出与口径函数逐位一致，且不含逐日字段。"""
    panel, basic = _crash_panel()
    _patch_load(monkeypatch, panel, basic)
    plain = tmp_path / 'plain.json'
    with_daily = tmp_path / 'daily.json'
    assert mod.main(['--json', str(plain), *FLAGS]) == 0
    assert mod.main(['--json', str(with_daily), '--daily', *FLAGS]) == 0
    ref = json.loads(plain.read_text(encoding='utf-8'))
    daily = json.loads(with_daily.read_text(encoding='utf-8'))
    assert 'daily_nav' not in ref
    # --daily 只是追加键，既有键（含全部逐期收益）必须逐位不变
    assert {key: daily[key] for key in ref} == ref
    direct = json.loads(json.dumps(_result(panel, basic), ensure_ascii=False))
    assert ref == direct


def test_daily_nav_matches_sampled_at_rebalance_points():
    """逐日净值在每个期末（t+h+1）与 21 日序列净值吻合，容差 1e-9。"""
    panel, basic = _crash_panel()
    result = _result(panel, basic)
    daily = _daily(panel, basic, result)
    assert result['K'] == 5
    assert daily['axis_days'] == result['K'] * HORIZON
    nav = np.array([point['nav'] for point in daily['series']])
    ends = nav[np.arange(1, result['K'] + 1) * HORIZON - 1]
    sampled = np.array([period['nav'] for period in result['periods']])
    assert np.max(np.abs(ends / sampled - 1.0)) <= 1e-9
    assert daily['selfcheck']['endpoint_pass'] is True
    assert daily['selfcheck']['endpoint_max_rel_gap'] <= 1e-9


def test_daily_nav_endpoints_align_with_sampled_series():
    """逐日序列的首期期末 / 期末净值与 21 日序列首尾一致，期初净值为 1.0。"""
    panel, basic = _crash_panel()
    result = _result(panel, basic)
    series = _daily(panel, basic, result)['series']
    # 首点之前（买点 t+1）净值应为 1.0；首点是首期第一个逐日收益之后
    assert abs(series[0]['nav'] / (1.0 + series[0]['ret']) - 1.0) <= 1e-12
    assert abs(series[HORIZON - 1]['nav'] - result['periods'][0]['nav']) <= 1e-12
    assert abs(series[-1]['nav'] - result['periods'][-1]['nav']) <= 1e-12
    assert series[0]['date'] == str(_dates()[2])[:10]
    # 末点是最后一期的卖点 t+h+1，而非信号日
    assert series[-1]['date'] == str(_dates()[11])[:10]


def test_daily_mdd_is_negative_and_not_shallower_than_sampled():
    """逐日 MDD 为负且不比采样版更浅（回归上一轮 12.12pp 的差）。"""
    panel, basic = _crash_panel()
    result = _result(panel, basic)
    daily = _daily(panel, basic, result)
    assert daily['metrics']['mdd'] < 0
    assert daily['metrics']['mdd'] < daily['sampled_metrics']['mdd']
    assert abs(daily['metrics']['mdd'] - (-0.2)) <= 1e-12
    assert abs(daily['sampled_metrics']['mdd'] - (-0.1)) <= 1e-12


def test_beta_skipped_when_index_unavailable(monkeypatch):
    """000985 不在库 / 读取失败时 Beta 置空并在 ``skipped`` 说明，不抛错。"""

    def boom(*args, **kwargs):
        raise FileNotFoundError('index/000985.SH.parquet')

    monkeypatch.setattr(mod, 'LocalQuoteStore', boom)
    panel, basic = _crash_panel()
    payload = _daily(panel, basic, _result(panel, basic))
    assert payload['beta']['beta'] is None
    assert payload['beta']['corr'] is None
    assert 'skipped' in payload['beta']
    assert payload['metrics']['mdd'] < 0


def test_daily_rejects_step_mismatch():
    """step != horizon 时期区间不连续，拼不出逐日轴，直接报错。"""
    panel, basic = _crash_panel()
    with pytest.raises(ValueError, match='step == horizon'):
        daily_nav_series(panel, basic, None, horizon=HORIZON, step=3,
                         min_names=1, min_listed_days=0)


def test_risk_metrics_definitions():
    """指标定义自洽：CAGR 走 252 轴、MDD ≤ 0、最长水下为交易日数。"""
    rets = [0.1, -0.2, 0.05, -0.1]
    dates = [f'2020-01-0{i + 1}' for i in range(4)]
    out = risk_metrics(rets, dates, step=1)
    nav = np.cumprod(1.0 + np.array(rets))
    assert abs(out['cagr'] - (nav[-1] ** (252.0 / 4) - 1.0)) <= 1e-15
    assert out['mdd'] <= 0
    assert out['mdd'] < 0
    assert out['longest_under_trading_days'] == out['longest_under_obs']
    assert set(out['yearly']) == {'2020'}
