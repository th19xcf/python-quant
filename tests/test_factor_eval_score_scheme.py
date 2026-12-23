"""``evaluate_score_scheme`` 入口与校验的回归用例（F7 第一半）。

覆盖：
1. 30 只票 × 20 日的构造面板，手算 TopN（15 只）与 top decile（3 只）的
   逐期净值、年化、最大回撤、Sharpe、换手、成本后超额，与函数输出对拍
   误差 < 1e-12；
2. ``n_trials=2`` 的 ``excess_dsr`` 可直接用同一函数复算；
3. 缺列 / 日期不齐 / top_n 超可选标的数 / weights_meta 缺 sha256 四类校验
   必须抛点名错误。
"""

from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import polars as pl
import pytest

from src.backtest.performance.benchmark_eval import deflated_sharpe_ratio
from src.quant.factor_lib.evaluate import evaluate_score_scheme

N_CODES = 30
N_DAYS = 20
HORIZON = 5
TOP_N = 15
COSTS = (16.5, 25.0)
WEIGHTS = {'version': 'w_v1', 'sha256': 'deadbeef' * 8}
REBALANCE_INDEX = (0, 5, 10)


def _days() -> list[date]:
    return [date(2024, 1, 2) + timedelta(days=i) for i in range(N_DAYS)]


def _codes() -> list[str]:
    """代码序号越大分数越高；收益常数随序号单调递增。"""
    return [f'{i:06d}.SZ' for i in range(1, N_CODES + 1)]


def _open_price(code_index: int, day_index: int) -> float:
    """确定性行情：趋势 + 逐日交替扰动，保证逐期收益不同（DSR 方差非 0）。"""
    trend = (1.0 + 0.0005 * code_index) ** day_index
    wave = 1.0 + 0.01 * (-1.0) ** day_index + 0.001 * day_index
    return 10.0 * trend * wave


def _panel() -> tuple[pl.DataFrame, pl.DataFrame]:
    days, codes = _days(), _codes()
    prices = [
        {'date': day, 'ts_code': code, 'open': _open_price(index, t)}
        for index, code in enumerate(codes, start=1)
        for t, day in enumerate(days)
    ]
    scores = [
        {'date': day, 'ts_code': code, 'score': float(index)}
        for index, code in enumerate(codes, start=1)
        for day in days
    ]
    return pl.DataFrame(scores), pl.DataFrame(prices)


def _line_metrics(size: int) -> dict[str, object]:
    """手算一条线的逐期毛收益、换手与基准（与实现完全独立的写法）。"""
    days, codes = _days(), _codes()
    members = codes[-size:]  # 分数 = 序号，降序即代码列表末尾
    gross = [
        float(np.mean([
            _open_price(int(code[:6]), p + HORIZON + 1)
            / _open_price(int(code[:6]), p + 1) - 1.0
            for code in members]))
        for p in REBALANCE_INDEX
    ]
    benchmark = [
        float(np.mean([
            _open_price(index, p + HORIZON + 1) / _open_price(index, p + 1) - 1.0
            for index in range(1, N_CODES + 1)]))
        for p in REBALANCE_INDEX
    ]
    return {'gross': gross, 'benchmark': benchmark, 'days': days}


def _annualize(cum: float, n_periods: int) -> float:
    years = n_periods * HORIZON / 252.0
    return float((1.0 + cum) ** (1.0 / years) - 1.0)


def test_metrics_match_hand_calc() -> None:
    scores, prices = _panel()
    out = evaluate_score_scheme(
        scores, prices, top_n=TOP_N, horizon=HORIZON, cost_bps=COSTS,
        weights_meta=WEIGHTS, n_trials=2)

    assert out['weights_version'] == WEIGHTS['version']
    assert out['weights_sha256'] == WEIGHTS['sha256']
    assert out['n_trials'] == 2
    assert out['n_periods'] == len(REBALANCE_INDEX)
    assert out['rebalance_dates'] == [str(_days()[p]) for p in REBALANCE_INDEX]

    for line, size in (('top_n', TOP_N), ('top_decile', 3)):
        expected = _line_metrics(size)
        result = out['lines'][line]
        assert result['avg_holdings'] == pytest.approx(size, abs=1e-12)
        # 持仓逐期不变：首期 100% 建仓，其后 0
        assert result['turnover_series'] == pytest.approx([1.0, 0.0, 0.0], abs=1e-12)
        assert result['turnover'] == pytest.approx(1.0 / 3.0, abs=1e-12)
        # 分数与收益同向单调：Q1 最低、Q5 最高 → Spearman = 1
        assert result['monotonicity'] == pytest.approx(1.0, abs=1e-12)
        bench_cum = float(np.prod([1.0 + r for r in expected['benchmark']]) - 1.0)
        bench_annual = _annualize(bench_cum, len(expected['benchmark']))
        for tier, bps in zip(result['costs'], COSTS, strict=True):
            net = [g - bps / 1e4 * t
                   for g, t in zip(expected['gross'], [1.0, 0.0, 0.0], strict=True)]
            cum = float(np.prod([1.0 + r for r in net]) - 1.0)
            equity = np.concatenate(([1.0], np.cumprod([1.0 + r for r in net])))
            mdd = float(-(equity / np.maximum.accumulate(equity) - 1.0).min())
            sharpe = float(np.mean(net) / np.std(net, ddof=1)
                           * np.sqrt(252.0 / HORIZON))
            excess = [n - b for n, b in zip(net, expected['benchmark'], strict=True)]
            assert tier['cost_bps'] == pytest.approx(bps, abs=1e-12)
            assert tier['net_cum'] == pytest.approx(cum, abs=1e-12, rel=0)
            assert tier['annual_return'] == pytest.approx(
                _annualize(cum, len(net)), abs=1e-12, rel=0)
            assert tier['max_drawdown'] == pytest.approx(mdd, abs=1e-12)
            assert tier['sharpe'] == pytest.approx(sharpe, abs=1e-12)
            assert tier['excess_annual'] == pytest.approx(
                _annualize(cum, len(net)) - bench_annual, abs=1e-12)
            assert tier['excess_dsr'] == pytest.approx(
                deflated_sharpe_ratio(excess, n_trials=2), abs=1e-12)


def test_missing_score_column_raises() -> None:
    scores, prices = _panel()
    with pytest.raises(ValueError, match='score'):
        evaluate_score_scheme(scores.drop('score'), prices, weights_meta=WEIGHTS)


def test_score_date_missing_from_prices_raises() -> None:
    scores, prices = _panel()
    extra = pl.DataFrame([{
        'date': date(2024, 6, 3), 'ts_code': _codes()[0], 'score': 1.0}])
    with pytest.raises(ValueError, match='日期与行情不齐'):
        evaluate_score_scheme(
            pl.concat([scores, extra]), prices, weights_meta=WEIGHTS)


def test_top_n_exceeds_available_raises() -> None:
    scores, prices = _panel()
    with pytest.raises(ValueError, match='top_n'):
        evaluate_score_scheme(
            scores, prices, top_n=N_CODES + 1, horizon=HORIZON,
            weights_meta=WEIGHTS)


def test_weights_meta_requires_version_and_sha256() -> None:
    scores, prices = _panel()
    with pytest.raises(ValueError, match='sha256'):
        evaluate_score_scheme(scores, prices, weights_meta={'version': 'w_v1'})
