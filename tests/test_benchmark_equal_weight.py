"""判决基准工具（``tools/benchmark_equal_weight.py``）的口径单元测试。"""

from __future__ import annotations

import datetime as dt

import numpy as np
import polars as pl
import pytest

from tools.benchmark_equal_weight import (
    LOAD_START,
    SAMPLE_START,
    equal_weight_benchmark,
    resolve_start,
)

D0 = dt.date(2024, 1, 1)
HORIZON = 2  # 合成面板用 2 日再平衡，口径与生产 21 日同构
SCHEMA = {'ts_code': pl.String, 'list_date': pl.Date, 'delist_date': pl.Date}


def _dates(count: int) -> list[dt.date]:
    return [D0 + dt.timedelta(days=offset) for offset in range(count)]


def _panel(prices: dict[str, list[float]]) -> pl.DataFrame:
    """按 ``{ts_code: 逐日 open}`` 造面板（close=open、volume 恒定）。"""
    dates = _dates(len(next(iter(prices.values()))))
    rows = []
    for code, opens in prices.items():
        for day, price in zip(dates, opens, strict=True):
            rows.append({'date': day, 'ts_code': code, 'open': float(price),
                         'close': float(price), 'volume': 100.0})
    return pl.DataFrame(rows)


def _basic(rows: list[tuple[str, dt.date | None, dt.date | None]]) -> pl.DataFrame:
    return pl.DataFrame({
        'ts_code': [item[0] for item in rows],
        'list_date': [item[1] for item in rows],
        'delist_date': [item[2] for item in rows],
    }, schema=SCHEMA)


def _flat(count: int, price: float = 10.0) -> list[float]:
    return [price] * count


def _spike(count: int, index: int, price: float = 20.0) -> list[float]:
    values = _flat(count)
    values[index] = price
    return values


def _period(result: dict, position: int) -> dict:
    return result['periods'][position]


def test_st_interval_rows_are_excluded():
    """ST 区间内的调仓日不把该票计入等权。"""
    dates = _dates(12)
    panel = _panel({'A.SZ': _flat(12), 'B.SZ': _spike(12, 5)})
    st = pl.DataFrame({'ts_code': ['B.SZ'], 'start_date': [dates[2]],
                       'end_date': [dates[2]]},
                      schema={'ts_code': pl.String, 'start_date': pl.Date,
                              'end_date': pl.Date})
    result = equal_weight_benchmark(panel, _basic([('A.SZ', dates[0], None),
                                                   ('B.SZ', dates[0], None)]),
                                    st, horizon=HORIZON, min_names=1,
                                    min_listed_days=0)
    assert result['K'] == 5
    # dates[2] 落在 ST 区间：B 的 +100% 不得进等权，只剩 A
    assert _period(result, 1)['date'] == dates[2].isoformat()
    assert _period(result, 1)['n'] == 1
    assert abs(_period(result, 1)['return']) < 1e-12
    # 区间外（dates[4]）该票回到池内：A 0% 与 B -50% 的等权
    assert _period(result, 2)['n'] == 2
    assert abs(_period(result, 2)['return'] - (-0.25)) < 1e-12


def test_listed_days_gate():
    """上市不满 60（此处参数化 2）个交易日的标的被剔除。"""
    dates = _dates(12)
    panel = _panel({'A.SZ': _flat(12), 'C.SZ': _spike(12, 5)})
    basic = _basic([('A.SZ', dates[0], None), ('C.SZ', dates[2], None)])
    result = equal_weight_benchmark(panel, basic, None, horizon=HORIZON,
                                    min_names=1, min_listed_days=2)
    # dates[2] 是 C 上市第 0 日 < 2 日门槛：仅 A 计入（dates[0] 全员未满门槛整期跳过）
    assert [item['date'] for item in result['periods']][0] == dates[2].isoformat()
    assert _period(result, 0)['n'] == 1
    assert abs(_period(result, 0)['return']) < 1e-12
    # dates[4] 起满足门槛：C 的 -50% 与 A 的 0% 等权
    assert _period(result, 1)['n'] == 2
    assert abs(_period(result, 1)['return'] - (-0.25)) < 1e-12


def test_min_names_threshold_drops_whole_period():
    """有效股数不足门槛的调仓日整期跳过，不做任何补齐。"""
    panel = _panel({'A.SZ': _flat(12)})
    result = equal_weight_benchmark(panel, _basic([('A.SZ', D0, None)]), None,
                                    horizon=HORIZON, min_names=2,
                                    min_listed_days=0)
    assert result['K'] == 0
    assert result['periods'] == []
    assert result['start'] is None and result['end'] is None
    assert np.isnan(result['annualized_return'])


def test_delisted_stock_has_no_price_after_delist():
    """退市日及以后即使行情文件里仍有价格行，也不再计入。"""
    dates = _dates(12)
    panel = _panel({'A.SZ': _flat(12), 'D.SZ': _spike(12, 5)})
    basic = _basic([('A.SZ', dates[0], None), ('D.SZ', dates[0], dates[4])])
    result = equal_weight_benchmark(panel, basic, None, horizon=HORIZON,
                                    min_names=1, min_listed_days=0)
    assert _period(result, 0)['n'] == 2
    assert abs(_period(result, 1)['return'] - 0.5) < 1e-12
    # dates[4] 为退市日：D 的 -50% 必须缺席，只剩 A 的 0%
    assert _period(result, 2)['date'] == dates[4].isoformat()
    assert _period(result, 2)['n'] == 1
    assert abs(_period(result, 2)['return']) < 1e-12


def test_prelisted_stock_is_not_delayed_by_panel_start():
    """面板起点前已上市的老股不受「上市满 N 日」门槛延迟（list_idx 不夹到 0）。"""
    dates = _dates(12)
    panel = _panel({'A.SZ': _flat(12), 'B.SZ': _spike(12, 3)})
    # B 的真实上市日早于面板起点：面板截断后 searchsorted 只能给 0
    basic = _basic([('A.SZ', dates[0], None),
                    ('B.SZ', dates[0] - dt.timedelta(days=365), None)])
    result = equal_weight_benchmark(panel, basic, None, horizon=HORIZON,
                                    min_names=1, min_listed_days=4)
    # 首期就是面板起点：存量股 B 已视为满门槛，A 仍按真实上市日等 4 日
    assert _period(result, 0)['date'] == dates[0].isoformat()
    assert _period(result, 0)['n'] == 1
    assert abs(_period(result, 0)['return'] - 1.0) < 1e-12
    # A 满门槛（dates[4]）后两票同在池
    assert _period(result, 2)['date'] == dates[4].isoformat()
    assert _period(result, 2)['n'] == 2


def test_step_and_horizon_decouple_grid_and_holding():
    """``step`` 决定调仓间隔、``horizon`` 决定持有期，两者可不同。"""
    panel = _panel({'A.SZ': _spike(12, 4, 20.0)})
    result = equal_weight_benchmark(panel, _basic([('A.SZ', D0, None)]), None,
                                    step=3, horizon=2, min_names=1,
                                    min_listed_days=0)
    assert result['step'] == 3 and result['horizon'] == 2
    # 网格 = dates[:-(2+1)][::3] → dates[0], dates[3], dates[6]
    assert [item['date'] for item in result['periods']] == [
        _dates(12)[i].isoformat() for i in (0, 3, 6)]
    # 持有 2 日：dates[0] 买 open[1]=10 卖 open[3]=10 → 0；dates[3] 买 open[4]=20 卖 open[6]=10 → -50%
    assert abs(_period(result, 0)['return']) < 1e-12
    assert abs(_period(result, 1)['return'] + 0.5) < 1e-12
    assert abs(_period(result, 2)['return']) < 1e-12


def test_step_defaults_to_horizon():
    """不传 ``step`` 时步长等于持有期，与旧口径同网格。"""
    panel = _panel({'A.SZ': _flat(12), 'B.SZ': _spike(12, 5)})
    result = equal_weight_benchmark(panel, _basic([('A.SZ', D0, None),
                                                   ('B.SZ', D0, None)]), None,
                                    horizon=HORIZON, min_names=1,
                                    min_listed_days=0)
    assert result['step'] == HORIZON
    assert result['K'] == 5


def test_nav_and_annualization_follow_252_axis():
    """累计净值 = 逐期复利，年化 = 252 轴复利开方。"""
    panel = _panel({'A.SZ': _flat(12), 'B.SZ': _spike(12, 5)})
    result = equal_weight_benchmark(panel, _basic([('A.SZ', D0, None),
                                                   ('B.SZ', D0, None)]), None,
                                    horizon=HORIZON, min_names=1,
                                    min_listed_days=0)
    rets = np.array([item['return'] for item in result['periods']])
    nav = np.cumprod(1.0 + rets)
    assert result['K'] == len(rets) == 5
    assert abs(result['cumulative_nav'] - nav[-1]) < 1e-12
    assert abs(result['cumulative_return'] - (nav[-1] - 1.0)) < 1e-12
    expected = (nav[-1]) ** (252.0 / (len(rets) * HORIZON)) - 1.0
    assert abs(result['annualized_return'] - expected) < 1e-12


def test_default_start_keeps_legacy_window():
    """不传 ``--start`` 时面板起读日与样本起点仍是 2008-12-01 / 2010-01-01。

    这正是既有 195 期结果（2010-01-12~2026-10-27）的输入窗口；两者一旦漂移，
    默认输出就不再逐位一致。
    """
    assert resolve_start() == (LOAD_START, SAMPLE_START)
    assert resolve_start(None, None) == (dt.date(2008, 12, 1), dt.date(2010, 1, 1))


def test_start_moves_panel_and_sample_alike():
    """``--start`` 同时抬起面板起读日与样本起点；显式 ``--sample-start`` 优先。"""
    assert resolve_start('2005-01-04') == (dt.date(2005, 1, 4),
                                           dt.date(2005, 1, 4))
    assert resolve_start('2005-01-04', '2006-01-04') == (dt.date(2005, 1, 4),
                                                         dt.date(2006, 1, 4))
    assert resolve_start(None, '2012-01-04') == (LOAD_START,
                                                 dt.date(2012, 1, 4))


def test_start_before_sample_start_rejected():
    """样本起点早于面板起读日直接报错，不允许静默产出空序列。"""
    with pytest.raises(ValueError, match='样本起点早于面板起读日'):
        resolve_start('2010-01-04', '2009-01-04')


def test_load_start_only_moves_panel_read_start():
    """``--load-start`` 只抬面板起读日，判决样本起点仍是 2010-01-01。"""
    assert resolve_start(load_start='2005-01-04') == (dt.date(2005, 1, 4),
                                                     SAMPLE_START)
    assert resolve_start(None, '2012-01-04', '2005-01-04') == (
        dt.date(2005, 1, 4), dt.date(2012, 1, 4))
    # 与 --start 同给：面板起读日取 --load-start，样本起点缺省仍跟随 --start
    assert resolve_start('2010-01-04', None, '2005-01-04') == (
        dt.date(2005, 1, 4), dt.date(2010, 1, 4))


def test_load_start_default_is_bitwise_identical():
    """不传 ``--load-start`` 时返回值与传 ``2008-12-01`` 完全相同。"""
    assert resolve_start(None, None, None) == resolve_start(
        load_start=LOAD_START.isoformat()) == (LOAD_START, SAMPLE_START)


def test_load_start_after_sample_start_rejected():
    """面板起读日晚于样本起点同样报错。"""
    with pytest.raises(ValueError, match='样本起点早于面板起读日'):
        resolve_start(None, '2009-01-04', '2010-01-04')


def test_cli_load_start_reaches_load_panel(monkeypatch):
    """``--load-start`` 必须真的传进 ``load_panel``，默认仍传 ``LOAD_START``。"""
    from tools import benchmark_equal_weight as mod

    seen: list[dt.date] = []

    def fake_load_panel(load_start=LOAD_START, load_end=None):
        seen.append(load_start)
        return pl.DataFrame(), pl.DataFrame(), None

    def fake_benchmark(*args, **kwargs):
        return {'K': 0, 'periods': []}

    monkeypatch.setattr(mod, 'load_panel', fake_load_panel)
    monkeypatch.setattr(mod, 'equal_weight_benchmark', fake_benchmark)
    assert mod.main(['--load-start', '2005-01-04']) == 0
    assert mod.main([]) == 0
    assert seen == [dt.date(2005, 1, 4), LOAD_START]
