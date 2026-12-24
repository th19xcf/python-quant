"""客观行情标签工具（``tools/market_regime.py``）的口径单元测试。"""

from __future__ import annotations

from tools.market_regime import (
    UNCLASSIFIED,
    label_regimes,
    parse_daily,
    realized_volatility,
    summarize,
)


def _bench(returns: list[float | None], start: str = '2020') -> dict:
    """按顺序造基准逐期收益（``None`` 表示该期缺失）。"""
    return {'periods': [
        {'date': f'{start}-{1 + index // 28:02d}-{1 + index % 28:02d}',
         'return': value}
        for index, value in enumerate(returns)
    ]}


def _daily(returns: list[list[float]], start: str = '2020') -> dict:
    """与 ``_bench`` 同序的每期日收益。"""
    return {'periods': [
        {'date': f'{start}-{1 + index // 28:02d}-{1 + index % 28:02d}',
         'daily_returns': values}
        for index, values in enumerate(returns)
    ]}


def _low_vol() -> list[float]:
    return [0.001, -0.001, 0.001, -0.001]


def _high_vol() -> list[float]:
    return [0.05, -0.05, 0.05, -0.05]


def test_no_lookahead_later_periods_do_not_change_early_labels():
    """前段低波 + 末段高波：末段取值不得影响早期两列标签。"""
    periods = 30
    daily = [_low_vol() if index < 15 else _high_vol() for index in range(periods)]
    returns = [0.01 if index < 15 else 0.02 for index in range(periods)]
    full = label_regimes(_bench(returns), daily_doc=_daily(daily), min_periods=5)
    prefix = label_regimes(_bench(returns[:20]), daily_doc=_daily(daily[:20]),
                           min_periods=5)
    for field in ('regime_attrib', 'regime_lag1'):
        assert [row[field] for row in full[:20]] == [
            row[field] for row in prefix]
    # 前 20 期的阈值与标签一并固定，不含后期高波样本
    assert [row['vol_median'] for row in full[:20]] == [
        row['vol_median'] for row in prefix]
    assert [row['vol_median_lag1'] for row in full[:20]] == [
        row['vol_median_lag1'] for row in prefix]
    assert full[-1]['vol'] == 'high'  # 末段高波自身可判为高波动


def test_lag1_ignores_current_period_values():
    """``regime_lag1`` 只用 t−1：篡改 t 期取值，t 期标签不变、t+1 期才变。"""
    returns = [0.01] * 7 + [0.005] + [0.012] * 7
    tampered = list(returns)
    tampered[7] = 0.05
    daily = [_low_vol()] * len(returns)
    base = label_regimes(_bench(returns), daily_doc=_daily(daily), min_periods=2)
    after = label_regimes(_bench(tampered), daily_doc=_daily(daily),
                          min_periods=2)
    assert after[7]['regime_lag1'] == base[7]['regime_lag1']  # t 期不受自身取值影响
    assert base[7]['regime_attrib'] == 'down_high'
    assert after[7]['regime_attrib'] == 'up_high'  # 归因列用了 t 期自身取值
    assert base[8]['regime_lag1'] != after[8]['regime_lag1']


def test_attrib_uses_current_value_but_not_future():
    """``regime_attrib`` 在 t 期取值被篡改时 t 期标签变，t+1 及以后不变。"""
    returns = [0.01] * 12 + [0.005] + [0.012] * 5
    tampered = list(returns)
    tampered[12] = 0.05
    daily = [_low_vol()] * len(returns)
    base = label_regimes(_bench(returns), daily_doc=_daily(daily), min_periods=2)
    after = label_regimes(_bench(tampered), daily_doc=_daily(daily),
                          min_periods=2)
    assert base[12]['regime_attrib'] == 'down_high'
    assert after[12]['regime_attrib'] == 'up_high'
    assert [row['regime_attrib'] for row in after[13:]] == [
        row['regime_attrib'] for row in base[13:]]


def test_boundary_equals_median_counts_as_high():
    """恰好等于中位数归入上半侧（``>=``）：趋势 up、波动 high。"""
    rows = label_regimes(_bench([0.01, 0.03, 0.02]), min_periods=2)
    assert rows[2]['trend_median'] == 0.02
    assert rows[2]['trend'] == 'up'

    same = [_low_vol()] * 3
    vol_rows = label_regimes(_bench([0.01, 0.02, 0.03]),
                             daily_doc=_daily(same), min_periods=2)
    base = realized_volatility(_low_vol())
    assert vol_rows[2]['vol_median'] == base
    assert vol_rows[2]['vol'] == 'high'


def test_missing_period_is_unclassified_and_excluded_from_history():
    """缺失期记 unclassified，且不进入后续扩张窗口样本。"""
    rows = label_regimes(_bench([0.01, None, 0.02, 0.03]), min_periods=2)
    assert rows[1]['regime_attrib'] == UNCLASSIFIED
    assert rows[1]['period_return'] is None
    assert rows[3]['trend'] is not None
    assert rows[3]['trend_median'] == 0.015  # 仅 0.01 与 0.02

    # 缺日收益：波动维度未分类，趋势维度仍可出标签
    daily = _daily([_low_vol(), _low_vol(), _low_vol(), []])
    vol_rows = label_regimes(_bench([0.01, 0.02, 0.03, 0.04]),
                             daily_doc=daily, min_periods=2)
    assert vol_rows[3]['vol'] is None
    assert vol_rows[3]['trend'] == 'up'
    assert vol_rows[3]['regime_attrib'] == UNCLASSIFIED


def test_no_seed_first_n_periods_are_na():
    """``use_seed=False``（``--no-seed``）：前 N=min_periods 期记 NA。"""
    returns = [0.01 + 0.001 * index for index in range(15)]
    daily = [_low_vol()] * len(returns)
    rows = label_regimes(_bench(returns), daily_doc=_daily(daily),
                         min_periods=12, use_seed=False)
    assert [row['regime_attrib'] for row in rows[:12]] == [UNCLASSIFIED] * 12
    assert [row['regime_lag1'] for row in rows[:13]] == [UNCLASSIFIED] * 13
    assert rows[12]['regime_attrib'] != UNCLASSIFIED


def test_seed_pool_makes_first_judge_period_classified():
    """前置底池：第一个判决期即有阈值，不再记 NA。"""
    seed_returns = [0.01] * 13
    judge_returns = [0.02, -0.02, 0.03, 0.01, 0.02]
    bench = {
        'periods': (
            [{'date': f'2009-01-{index + 1:02d}', 'return': value}
             for index, value in enumerate(seed_returns)]
            + [{'date': f'2010-01-{index + 1:02d}', 'return': value}
               for index, value in enumerate(judge_returns)]),
    }
    daily = {'periods': (
        [{'date': f'2009-01-{index + 1:02d}', 'daily_returns': _low_vol()}
         for index in range(13)]
        + [{'date': f'2010-01-{index + 1:02d}', 'daily_returns': _low_vol()}
           for index in range(5)])}
    rows = label_regimes(bench, daily_doc=daily, judge_start='2010-01-01',
                         seed_start='2009-01-01')
    assert len(rows) == 5  # 底池期不输出
    assert rows[0]['date'] == '2010-01-01'
    assert rows[0]['regime_attrib'] != UNCLASSIFIED
    assert rows[0]['regime_lag1'] != UNCLASSIFIED
    # 同一输入关掉底池：首期回到 NA
    no_seed = label_regimes(bench, daily_doc=daily, judge_start='2010-01-01',
                            use_seed=False)
    assert no_seed[0]['regime_attrib'] == UNCLASSIFIED


def test_descriptive_columns_do_not_drive_label():
    """大小盘价差与横截面分化度只作描述列，不改变标签。"""
    bench = _bench([0.01, 0.02, 0.03])
    index985 = {'periods': [
        {'date': item['date'], 'return': 0.0} for item in bench['periods']]}
    dispersion = {'periods': [
        {'date': item['date'], 'dispersion': 0.01} for item in bench['periods']]}
    plain = label_regimes(bench, min_periods=2)
    enriched = label_regimes(bench, min_periods=2, dispersion_doc=dispersion,
                             index985_doc=index985)
    assert [row['regime_attrib'] for row in plain] == [
        row['regime_attrib'] for row in enriched]
    assert enriched[2]['size_spread'] == 0.03
    assert enriched[2]['dispersion'] == 0.01
    assert plain[2]['size_spread'] is None


def test_flat_daily_series_is_binned_by_rebalance_dates():
    """逐日形状的日收益按调仓日前向区间分箱。"""
    flat = [{'date': '2020-01-02', 'return': 0.01},
            {'date': '2020-01-06', 'return': -0.01},
            {'date': '2020-01-11', 'return': 0.90},   # 落在调仓日，不前移
            {'date': '2020-01-15', 'return': 0.02}]
    binned = parse_daily(flat, ['2020-01-01', '2020-01-11', '2020-01-21'])
    # 区间为 (t_i, t_{i+1}]：调仓日当天的收益归上一期
    assert binned['2020-01-01'] == [0.01, -0.01, 0.90]
    assert binned['2020-01-11'] == [0.02]
    assert binned['2020-01-21'] == []


def test_summary_counts_and_dates():
    """每类行数与日期清单（两列各自可统计）。"""
    rows = label_regimes(_bench([0.01, 0.02, 0.03]),
                         daily_doc=_daily([_low_vol()] * 3), min_periods=2)
    summary = summarize(rows)
    assert summary['periods'] == 3
    assert summary['classes'][UNCLASSIFIED]['count'] == 2
    assert summary['classes']['up_high']['count'] == 1
    assert summary['classes']['up_high']['dates'] == [rows[2]['date']]
    total = sum(item['count'] for item in summary['classes'].values())
    assert total == 3
    lag = summarize(rows, 'regime_lag1')
    assert lag['field'] == 'regime_lag1'
    assert sum(item['count'] for item in lag['classes'].values()) == 3
