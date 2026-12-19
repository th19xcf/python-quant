"""``simulate_fixed_hold`` 停牌估值与 ST 限额口径的回归用例（P0-1）。

覆盖两类历史缺陷（见 ``docs/回测剩余工作_2026-12-19.md`` P0-1）：

1. 停牌/退市当日无行情时旧实现按买入价 ``pos['price']`` 估值：停牌期收益与
   波动被记成 0、期末亏损不确认 → Sharpe 与回撤系统性偏乐观。现口径改为
   按最后有效收盘价（首日为买入成交价）估值，并每日披露 ``suspended_mark``。
2. ``is_st=None`` 旧实现按主板 10% 判：未知不等于非 ST，真实 5% 限制的 ST
   股开盘 +6% 已封涨停却判为可买。现口径未知按 ST 保守档（5%）处理，已知
   ``False`` 才走板块常规幅度；20% 板块的 ST 与普通股同幅，不受影响。
"""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from src.advice.factor_eval import SimConfig, simulate_fixed_hold

D0, D1, D2, D3 = (date(2024, 1, day) for day in (2, 3, 4, 5))


def _row(day: date, code: str, open_price: float, close: float | None, *,
         score: float = 1.0, volume: float = 1_000_000.0,
         raw_open: float | None = None,
         raw_close: float | None = None) -> dict:
    return {
        'date': day, 'ts_code': code,
        'open': open_price, 'close': close,
        'raw_open': open_price if raw_open is None else raw_open,
        'raw_close': close if raw_close is None else raw_close,
        'volume': volume, '__score': score,
    }


def _suspension_frame() -> pl.DataFrame:
    """d0 打分 → d1 买入(开10/收9) → d2 停牌无行情 → d3 复牌但无有效价。

    ``600002.SH`` 只用于维持 d2 的交易日历（它停牌时整行缺失，日期不会进
    面板）；分数低于 600000.SH，不会被买入。
    """
    return pl.DataFrame([
        _row(D0, '600000.SH', 10.0, 10.0),
        _row(D0, '600002.SH', 5.0, 5.0, score=0.1),
        _row(D1, '600000.SH', 10.0, 9.0),
        _row(D1, '600002.SH', 5.0, 5.0, score=0.1),
        # d2 600000.SH 停牌整行缺失，只剩另一只标的
        _row(D2, '600002.SH', 5.0, 5.0, score=0.1),
        # d3 复牌但收盘价缺失、成交量为 0：无有效价，沿用上一有效值
        _row(D3, '600000.SH', 10.0, None, volume=0.0),
        _row(D3, '600002.SH', 5.0, 5.0, score=0.1),
    ])


def _gap_frame() -> pl.DataFrame:
    """d1 开盘相对 d0 原始收盘 +6%：主板 5% 档已封涨停、10% 档仍可买。"""
    return pl.DataFrame([
        _row(D0, '600000.SH', 10.0, 10.0),
        _row(D1, '600000.SH', 10.6, 10.6),
    ])


def _config() -> SimConfig:
    return SimConfig(top_k=1, hold_days=20, cash_buffer=0.05)


def test_suspension_marks_at_last_valid_close_not_buy_price() -> None:
    """停牌段按最后有效收盘价（9.0）估值；买入价 10.0 充数属旧口径。"""
    curve, stats = simulate_fixed_hold(
        _suspension_frame(), _config(), st_status={'600000.SH': False})

    assert stats['trades'] == 1
    assert curve['suspended_mark'].to_list() == [False, True, True]
    assert curve['stale_positions'].to_list() == [0, 1, 1]
    assert stats['suspended_mark_days'] == 2
    assert stats['stale_mark_position_days'] == 2

    equity = curve['equity'].to_list()
    # d1 买入 95000 股、收盘 9：停牌两日沿用 9，净值完全冻结
    assert equity[1] == pytest.approx(equity[0])
    assert equity[2] == pytest.approx(equity[0])
    # 期末仍停牌：披露占净值比 = 95000×9 / final；不是用买入价 10 的市值
    assert stats['end_suspended_positions'] == 1
    assert stats['end_suspended_weight'] == pytest.approx(95000.0 * 9.0 / equity[2])
    # 旧口径（按买入价 10 计价）会把净值抬高 95000，即收益偏乐观
    old_style_final = equity[2] + 95000.0 * (10.0 - 9.0)
    assert old_style_final - equity[2] == pytest.approx(95000.0)


def test_st_unknown_blocks_five_percent_limit_up_buy() -> None:
    """is_st=None 按 ST 保守档：主板 +6% 开盘视为封涨停，不成交。"""
    curve, stats = simulate_fixed_hold(_gap_frame(), _config())

    assert stats['trades'] == 0
    assert stats['skipped'] >= 1
    assert stats['st_unknown_orders'] >= 1
    assert stats['st_unknown_assumption'] == 'assume_st'
    assert curve['equity'].to_list() == pytest.approx([1_000_000.0])


def test_known_non_st_keeps_ten_percent_limit() -> None:
    """显式传入非 ST（静态三态或区间表）恢复板块常规 10%，+6% 可成交。"""
    for st_status in (
        {'600000.SH': False},
        {'600000.SH': [{'start_date': '2024-01-01', 'end_date': '2024-12-31',
                        'is_st': False}]},
    ):
        _, stats = simulate_fixed_hold(_gap_frame(), _config(), st_status=st_status)
        assert stats['trades'] == 1, st_status
        assert stats['st_unknown_orders'] == 0, st_status


def test_known_st_still_blocks() -> None:
    """显式 ST 与未知同样按 5% 拦截，且不计入未知次数。"""
    _, stats = simulate_fixed_hold(
        _gap_frame(), _config(), st_status={'600000.SH': True})
    assert stats['trades'] == 0
    assert stats['st_unknown_orders'] == 0


def test_st_unknown_does_not_narrow_twenty_percent_board() -> None:
    """创业板 ST 与普通股同为 20%：未知保守档不能把 20% 板块压到 5%。"""
    frame = pl.DataFrame([
        _row(D0, '300001.SZ', 10.0, 10.0),
        _row(D1, '300001.SZ', 10.6, 10.6),
    ])
    _, stats = simulate_fixed_hold(frame, _config())

    assert stats['trades'] == 1
    assert stats['st_unknown_orders'] >= 1
