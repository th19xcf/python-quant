"""L5 阶梯配置真正接入引擎的行为回归（R0–R3 差异必须可观测）。

背景：``ladder_execution_config`` 一度没有运行时消费点，``run_ladder`` 只按
档位换 cost，于是 R1 与 R2 是逐字相同的 spec，R0/R1 的「收盘成交」与 R3 的
「涨跌停拦截 + 整手」也从未生效。本文件用合成面板（不依赖 data/local_store）
锁住三件事：

1. 每档的 timing / constraints 都被 run_ladder 消费；
2. R1（收盘成交）与 R2（T+1 开盘）产出不同净值，且成本配置一致；
3. R0/R1（无约束、lot_size=1）与 R3（全约束、lot_size=100）在涨跌停拦截与
   整手取整上行为不同。
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import polars as pl
import pytest

from src.core.market_rules import ExecutionRules
from tools import execution_ladder as el

CODES = ('510300.SH', '511010.SH', '518880.SH')
DAYS = 380


def _synthetic_panel() -> tuple[dict[str, pl.DataFrame], dict[str, str], list]:
    """构造含「日内漂移 + 隔夜跳空 + 每月次日一字涨停」的合成面板。

    - open 与 close 系统性不同：R1（收盘成交）与 R2（次日开盘）必然不同价；
    - 每只标的在每个月末次日的开盘价设为前收 ×1.10（ETF 涨停）：全约束档
      （R3/R4）买单被拦截，无约束档（R0–R2）照常成交。
    """
    calendar = [d.date() for d in pd.bdate_range('2023-01-02', periods=DAYS)]
    month_end: dict[tuple[int, int], int] = {}
    for i, day in enumerate(calendar):
        month_end[(day.year, day.month)] = i

    panel: dict[str, pl.DataFrame] = {}
    for k, code in enumerate(CODES):
        base = 13.37 + k * 7.0
        open_arr = np.empty(DAYS)
        open_arr[0] = base
        for i in range(1, DAYS):
            # 隔夜跳空 0.1%，日内再涨 0.2%：close ≠ open 恒定存在
            open_arr[i] = (open_arr[i - 1] * 1.002) * 1.001
        close_arr = open_arr * 1.002
        if k == 0:
            # 只让第一只标的每月次日一字涨停：全约束档只拦该标的的买单，
            # 其余标的照常成交，避免整档空仓把成本口径打成 None
            for i in month_end.values():
                if i + 1 < DAYS:
                    # 用引擎同一口径算涨停价（前收先取整到分再乘幅度），否则
                    # 一个最小价位差会让「一字板」恰好判成可成交
                    limit_up = ExecutionRules().resolve_limit_price(
                        round(float(close_arr[i]), 2), 0.10, 'buy')
                    open_arr[i + 1] = limit_up
                    close_arr[i + 1] = limit_up
        high = np.maximum(open_arr, close_arr)
        low = np.minimum(open_arr, close_arr)
        panel[code] = pl.DataFrame({
            'date': pl.Series(calendar, dtype=pl.Date),
            'open': open_arr, 'high': high, 'low': low, 'close': close_arr,
            'volume': np.full(DAYS, 1_000_000.0),
        })
    period = {'start': calendar[0].isoformat(), 'end': calendar[-1].isoformat(),
              'warmup_start': calendar[0].isoformat()}
    return panel, period, calendar


@pytest.fixture(scope='module')
def ladder_payload():
    panel, period, _ = _synthetic_panel()
    return el.run_ladder(codes=CODES, period=period, data=panel, capital=1e6)


def test_every_rung_consumes_its_execution_config(ladder_payload):
    meta = ladder_payload['meta']
    for rung in el.RUNGS:
        cfg = el.ladder_execution_config(rung)
        assert meta[rung]['timing'] == cfg['timing'], rung
        assert meta[rung]['constraints'] == cfg['constraints'], rung
        assert meta[rung]['lot_size'] == (100 if cfg['constraints'] == 'full' else 1)


def test_r1_and_r2_are_not_the_same_spec(ladder_payload):
    m, meta = ladder_payload['metrics'], ladder_payload['meta']
    # 成本配置一致（只有成交时点不同），这正是 §9.4② 的可分解要求
    assert meta['R1']['cost'] == meta['R2']['cost']
    assert meta['R1']['timing'] == 'close'
    assert meta['R2']['timing'] == 't1_open'
    # 成交价口径不同 → 年化必须不同，禁止再出现「逐字同 spec」的构造性通过
    assert m['R1']['annual'] != m['R2']['annual']


def test_close_rungs_untouched_by_limit_and_lot_rules(ladder_payload):
    m, meta = ladder_payload['metrics'], ladder_payload['meta']
    # 无约束档：一字涨停日照常成交，持仓股数不受整手取整
    for rung in ('R0', 'R1', 'R2'):
        assert meta[rung]['lot_violations'] > 0, rung
        assert meta[rung]['expired_not_tradable'] == 0, rung
    # 全约束档：涨停买单作废，且股数全部落在整手
    assert meta['R3']['expired_not_tradable'] > 0
    assert meta['R3']['lot_violations'] == 0
    assert m['R3']['trades'] < m['R2']['trades']


def test_costs_still_monotone_with_wired_config(ladder_payload):
    m = ladder_payload['metrics']
    assert m['R0']['cost_bps'] == 0.0
    assert m['R1']['cost_bps'] > 0
    assert m['R3']['cost_bps'] > m['R1']['cost_bps']


def test_failed_fill_ratio_counts_not_tradable_expiries(ladder_payload):
    """涨跌停/停牌作废也是成交失败，必须进失败率分子与分母。

    修复前 ``run_ladder`` 只把 ``blocked_orders`` 当失败，而本面板的失败
    全部记在 ``expired_orders(reason='not_tradable')``，于是 R3/R4 失败率恒
    为 0、验收项「R4 成交失败率 <5%」永远通过。
    """
    m, meta = ladder_payload['metrics'], ladder_payload['meta']
    for rung in ('R3', 'R4'):
        failed = meta[rung]['expired_not_tradable'] + meta[rung]['blocked_orders']
        assert failed > 0, rung
        expected = round(failed / (m[rung]['trades'] + failed), 6)
        assert m[rung]['blocked_order_ratio'] == expected, rung
        assert m[rung]['blocked_order_ratio'] > 0.05, rung
    for rung in ('R0', 'R1', 'R2'):
        assert m[rung]['blocked_order_ratio'] == 0.0, rung


def test_acceptance_fail_rate_uses_real_failed_fill_ratio(ladder_payload):
    """验收的失败率判据必须读真实失败率，而不是恒 0 的 blocked 计数。"""
    checks = el.verify_acceptance(ladder_payload['metrics'])
    chk = next(c for c in checks if '失败率' in c['case'])
    assert chk['got'] is not None and chk['got'] > 0.05, chk
    assert chk['pass'] is False, chk
