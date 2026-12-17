"""因子库回归测试：量纲口径、T+1 收益、分层评估、冗余聚类与窗口算子。"""

from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import polars as pl

from src.quant.factor_lib import data, evaluate, ops, redundancy, report
from src.quant.factor_lib.factors import load_all
from src.quant.factor_lib.registry import FactorSpec, all_specs, computable_specs


def _dates(start: date, rows: int) -> list[date]:
    return [start + timedelta(days=index) for index in range(rows)]


def _panel(stocks: int = 6, rows: int = 240) -> pl.DataFrame:
    """构造满足因子库列契约的合成面板（后复权价 = 原始价，量纲一致）。"""
    dates = _dates(date(2021, 1, 4), rows)
    rng = np.random.default_rng(20261103)
    frames = []
    for code in range(stocks):
        drift = 0.001 * (code + 1)
        noise = rng.normal(0.0, 0.01, rows)
        close = 10.0 * np.cumprod(1.0 + drift + noise)
        volume = np.full(rows, 1000.0)
        frames.append(pl.DataFrame({
            'date': dates,
            'ts_code': f'{code:06d}.SZ',
            'open': close,
            'high': close,
            'low': close,
            'close': close,
            'raw_open': close,
            'raw_close': close,
            'volume': volume,
            'amount': close * volume * 100.0,
            'hfq_factor': np.full(rows, 1.0),
            'next_tradable': np.full(rows, True),
        }))
    return pl.concat(frames).sort(['ts_code', 'date'])


def test_dimension_check_passes_on_consistent_units():
    panel = _panel()
    result = data.dimension_check(panel)
    assert result['passed'] is True
    assert abs(float(result['median']) - 1.0) < 0.01


def test_dimension_check_flags_volume_unit_change():
    panel = _panel().with_columns((pl.col('volume') * 100.0).alias('volume'))
    result = data.dimension_check(panel)
    assert result['passed'] is False
    assert float(result['median']) < 0.02


def test_forward_returns_starts_at_t_plus_one():
    panel = pl.DataFrame({
        'date': _dates(date(2024, 1, 2), 8),
        'ts_code': ['A'] * 8,
        'open': [10.0 + index for index in range(8)],
    })
    fwd = evaluate.forward_returns(panel, 2)
    # 持有 2 日：t+1 开盘买、t+3 开盘卖 → 13 / 11 - 1
    first = fwd.sort('date').row(0, named=True)['fwd']
    assert first is not None
    assert abs(first - (13.0 / 11.0 - 1.0)) < 1e-12


def test_staged_cross_section_rank_has_no_silent_null():
    panel = _panel(stocks=3, rows=30)
    staged = ops.stage(
        panel, _sig=ops.ts_mean(pl.col('close'), 5),
    )
    staged = ops.stage(staged, _rank=ops.rank_cs(pl.col('_sig')))
    out = ops.out(staged, pl.col('_rank'))
    # 前 4 行因窗口不足为 null，其余必须有值（否则是 polars 窗口嵌套静默 null）
    assert out.null_count() <= 4 * 3
    assert out.drop_nulls().len() > 60


def test_evaluate_factor_recovers_monotonic_signal():
    panel = _panel(stocks=6, rows=240)
    fwd = evaluate.forward_returns(panel, 2)
    values = panel.join(fwd, on=['date', 'ts_code'], how='left')
    spec = FactorSpec(
        name='sig', category='test', expression='fwd', dependencies='',
        direction='+', source='test', status='verified', lookback=3,
    )
    config = evaluate.EvalConfig(horizon=2, n_groups=3, min_names=6, min_periods=6)
    dates = evaluate.rebalance_dates(panel, 2)
    result = evaluate.evaluate_factor(
        values.with_columns(pl.col('fwd').alias('sig')), fwd, spec, config, dates,
        (0.0005, 0.001),
    )
    assert 'error' not in result
    assert float(result['mean_ic']) > 0.9
    assert float(result['q5_minus_q1']) > 0
    assert float(result['monotonicity']) >= 0.9


def test_clustering_keeps_highest_icir_per_cluster():
    corr = pd.DataFrame(
        [[1.0, 0.9, 0.0], [0.9, 1.0, 0.0], [0.0, 0.0, 1.0]],
        index=['high', 'low', 'solo'], columns=['high', 'low', 'solo'],
    )
    metrics = pl.DataFrame({
        'factor': ['high', 'low', 'solo'],
        'icir': [1.0, 0.5, 0.2],
    })
    clusters = redundancy.build_clusters(corr, metrics)
    assert len(clusters.kept) == 2
    assert 'high' in clusters.kept and 'solo' in clusters.kept
    assert 'low' in clusters.dropped


def test_rolling_argmax_matches_manual_windows():
    values = pl.Series([3.0, 1.0, 4.0, 1.0, 5.0, 9.0, 2.0, 6.0])
    result = ops.rolling_argmax(values, 3)
    # 索引自窗口最老一天起算：满窗后 [3,1,4]→2、[1,4,1]→1、[4,1,5]→2、
    # [1,5,9]→2、[5,9,2]→1、[9,2,6]→0
    assert result.to_list() == [None, None, 2.0, 1.0, 2.0, 2.0, 1.0, 0.0]


def test_rolling_argmin_ties_use_earliest_position():
    values = pl.Series([2.0, 1.0, 1.0, 3.0, 0.0])
    result = ops.rolling_argmin(values, 3)
    # 并列最小值取窗口内最早出现的位置：[1,1,3]→0
    assert result.to_list() == [None, None, 1.0, 0.0, 2.0]


def test_rolling_argmax_returns_null_on_nan_or_short_window():
    assert ops.rolling_argmax(pl.Series([1.0, 2.0, float('nan'), 3.0]), 3).to_list() == [
        None, None, None, None
    ]
    assert ops.rolling_argmax(pl.Series([1.0, 2.0]), 3).to_list() == [None, None]
    assert ops.rolling_argmin(pl.Series([1.0, None, 3.0]), 2).to_list() == [
        None, None, None
    ]


def test_ts_argmax_does_not_leak_across_groups():
    panel = pl.DataFrame({
        'ts_code': ['A'] * 4 + ['B'] * 4,
        'x': [1.0, 3.0, 2.0, 5.0, 10.0, 20.0, 15.0, 30.0],
    })
    out = ops.ts_argmax(panel, pl.col('x'), 2, name='am')
    # 若跨组滑窗，B 首行会借用 A 的末值而不是 null
    assert out['am'].to_list() == [None, 1.0, 0.0, 1.0, None, 1.0, 0.0, 1.0]


def test_rolling_slope_matches_numpy_polyfit():
    rng = np.random.default_rng(3)
    arr = rng.normal(size=50)
    frame = pl.DataFrame({'ts_code': ['A'] * 50, 'x': arr})
    got = frame.select(ops.rolling_slope(pl.col('x'), 4).alias('s'))['s'].to_numpy()
    expected = np.full(arr.size, np.nan)
    for index in range(3, arr.size):
        expected[index] = np.polyfit(np.arange(4.0), arr[index - 3:index + 1], 1)[0]
    assert np.allclose(got[3:], expected[3:], atol=1e-10)
    assert np.isnan(got[:3]).all()


def test_rolling_slope_flat_and_short_windows_are_zero_or_null():
    flat = pl.DataFrame({'ts_code': ['A'] * 5, 'x': [2.0] * 5})
    assert flat.select(ops.rolling_slope(pl.col('x'), 3).alias('s'))['s'].to_list() == [
        None, None, 0.0, 0.0, 0.0
    ]
    short = pl.DataFrame({'ts_code': ['A'] * 2, 'x': [1.0, 3.0]})
    assert short.select(ops.rolling_slope(pl.col('x'), 3).alias('s'))['s'].to_list() == [
        None, None
    ]


def test_registry_marks_unavailable_factors():
    load_all()
    specs = all_specs()
    assert len(specs) >= 150
    assert len(computable_specs()) >= 150
    unavailable = [spec for spec in specs if spec.status == 'unavailable']
    assert unavailable  # 市值/账面/行业数据缺失的因子必须显式登记为不可用


def test_headline_is_plain_conclusion_first():
    spec = FactorSpec(
        name='a101_042', category='alpha101', expression='x', dependencies='',
        direction='+', source='test', status='verified',
    )
    row = {'icir_annual': 1.6, 't_stat': 3.5, 'monotonicity': 0.9}
    text = report.build_headline([(spec, row)])
    assert not text.startswith(('a101', 'gtja', 'qlib', 'ff_', 'IC'))
    assert '赚钱' in text
    assert '噪音' in text


# ---------------------------------------------------------------------------
# G-112：非交易日 bar 的读取侧过滤（默认关；开启时按裁定表 keep 行白名单保留真实成交）
#
# 白名单行数不写死：一律从 ``nontrading_bars_verdict.csv`` 实读后比对，
# 并校验「keep + drop = 全表行数」的守恒关系。改判（如 1991-09-29 由
# drop 改判 keep）只需改裁定表，不必再来改这两个数字。
# ---------------------------------------------------------------------------
_EVIDENCE = (
    Path(__file__).resolve().parents[1]
    / 'docs' / 'evidence' / 'g112_nontrading_bars' / 'nontrading_bars_verdict.csv'
)


def _weekend_frame() -> tuple[pl.DataFrame, list[date]]:
    """含周末行的小面板：2021-01-04（周一）..2021-01-10（周日），共 7 行。"""
    dates = _dates(date(2021, 1, 4), 7)
    frame = pl.DataFrame({
        'date': dates,
        'ts_code': ['000001.SZ'] * 7,
        'close': [10.0 + index for index in range(7)],
        'volume': [1000.0] * 7,
    })
    return frame, [day for day in dates if day.weekday() < 5]


def _verdict_rows() -> tuple[pl.DataFrame, pl.DataFrame]:
    """读逐行裁定表，返回（全部行, keep 行）。"""
    table = pl.read_csv(_EVIDENCE, try_parse_dates=True)
    return table, table.filter(pl.col('verdict') == 'keep')


def _weekday_calendar(start: date, end: date) -> list[date]:
    """构造工作日日历（等价于权威日历在这些年份的取值：全历史周末 bar = 0）。"""
    days: list[date] = []
    day = start
    while day <= end:
        if day.weekday() < 5:
            days.append(day)
        day += timedelta(days=1)
    return days


def _frame_from_verdict(table: pl.DataFrame) -> pl.DataFrame:
    return table.select([
        pl.col('ts_code'),
        pl.col('date'),
        pl.col('volume').cast(pl.Float64).alias('close'),
        pl.col('volume').cast(pl.Float64),
    ])


class _StubStore:
    """只为 `_trading_dates(store.root)` 提供 root 的最小桩。"""

    root = Path('unused')


def test_panel_request_calendar_filter_defaults_off():
    """默认关 = 回到 2026-11-12 之前的「照抄行情行」口径，不改变既有回测值。"""
    request = data.PanelRequest()
    assert request.calendar_filter is False
    assert request.calendar_filter_mode == 'whitelist'


def test_calendar_filter_switch_off_keeps_every_row_bitwise():
    """开关关闭：不取日历、不过滤，逐值与原帧完全一致（等价于方案 A）。"""
    frame, _trading = _weekend_frame()
    request = data.PanelRequest(calendar_filter=False)
    # 关闭时不得触碰日历文件（store=None 也不应报错）
    assert data.resolve_trading_dates(request, None) is None  # type: ignore[arg-type]
    out = data.filter_to_calendar(frame, None)
    assert out.equals(frame)
    assert out['close'].to_list() == frame['close'].to_list()


def test_calendar_filter_whitelist_keeps_every_keep_row():
    """开启 + 白名单：裁定表 keep 行逐值保留，drop 行全部剔除（逐行核对）。

    行数一律从裁定表实读：``keep + drop == 全表行数`` 是守恒关系，改判只改 CSV。
    """
    table, keep = _verdict_rows()
    drop = table.filter(pl.col('verdict') == 'drop')
    assert keep.height + drop.height == table.height
    assert 0 < keep.height < table.height

    frame = _frame_from_verdict(table)
    out = data.filter_to_calendar(
        frame, _weekday_calendar(date(1991, 1, 1), date(1993, 12, 31)), mode='whitelist',
    )

    keep_keys = set(map(tuple, keep.select(['ts_code', 'date']).rows()))
    drop_keys = set(map(tuple, drop.select(['ts_code', 'date']).rows()))
    out_keys = set(map(tuple, out.select(['ts_code', 'date']).rows()))
    assert out.height == keep.height
    assert out_keys == keep_keys
    assert set(map(tuple, frame.select(['ts_code', 'date']).rows())) - out_keys == drop_keys
    # 逐值核对：保留下来的行与原帧同键同行完全一致
    assert out.sort(['ts_code', 'date']).equals(
        frame.join(keep.select(['ts_code', 'date']), on=['ts_code', 'date'], how='semi')
        .sort(['ts_code', 'date'])
    )


def test_calendar_filter_all_mode_drops_every_row():
    """全剔除模式：全表行数全部丢弃（会把 keep 行真实成交一起丢掉）。"""
    table, keep = _verdict_rows()
    frame = _frame_from_verdict(table)
    out = data.filter_to_calendar(
        frame, _weekday_calendar(date(1991, 1, 1), date(1993, 12, 31)), mode='all',
    )
    assert 0 < keep.height < table.height  # 白名单本身不因模式变化
    assert out.height == 0


def test_whitelist_enumerates_only_proven_rows():
    """白名单按「标的 + 日期」精确枚举：与裁定表 keep 行集合完全一致。"""
    pairs = data.nontrading_bar_whitelist()
    table, keep = _verdict_rows()
    assert pairs is not None
    keep_keys = set(map(tuple, keep.select(['ts_code', 'date']).rows()))
    assert set(pairs) == keep_keys
    assert all(code.endswith('.SZ') for code, _day in pairs)
    # 白名单允许周六与周日：是否准入只看裁定表 verdict，不按星期几推断
    assert {day.weekday() for _code, day in pairs} <= {5, 6}
    assert ('000001.SZ', date(1991, 4, 6)) in pairs
    assert ('000009.SZ', date(1992, 2, 1)) in pairs
    # G3：1993 年周六，来源残留待核，必须排除
    assert ('000012.SZ', date(1993, 6, 5)) not in pairs
    # 1991-09-29 与 1992-02-02 等周日已按 C / B 级证据由 drop 改判 keep，须在白名单内
    assert ('000001.SZ', date(1991, 9, 29)) in pairs
    assert ('000001.SZ', date(1992, 2, 2)) in pairs
    # 守恒：裁定表 drop 行一个都不得进白名单（行数不写死，随裁定表变动）
    drop_keys = set(map(tuple, table.filter(pl.col('verdict') == 'drop')
                        .select(['ts_code', 'date']).rows()))
    assert drop_keys and not (drop_keys & set(pairs))


def test_whitelist_unavailable_falls_back_to_no_filter(monkeypatch, tmp_path):
    """白名单读不到：不抛错、不过滤（宁可不过滤也不误删真实成交行）。"""
    monkeypatch.setattr(data, 'NONTRADING_WHITELIST_PATH', tmp_path / 'missing.csv')
    data.nontrading_bar_whitelist.cache_clear()
    try:
        assert data.nontrading_bar_whitelist() is None
        table, _keep = _verdict_rows()
        frame = _frame_from_verdict(table)
        out = data.filter_to_calendar(
            frame, _weekday_calendar(date(1991, 1, 1), date(1993, 12, 31)),
        )
        assert out.height == frame.height
    finally:
        data.nontrading_bar_whitelist.cache_clear()


def test_vwap_is_missing_when_volume_is_zero():
    """amount>0 但 volume=0 的 bar：vwap 记缺失，不能出现 inf/NaN。"""
    frame = pl.DataFrame({
        'date': [date(2024, 1, 2), date(2024, 1, 3), date(2024, 1, 4)],
        'ts_code': ['000001.SZ'] * 3,
        'amount': [5.0e6, 1.0e6, 0.0],
        'volume': [1000.0, 0.0, 0.0],
        'hfq_factor': [2.0, 1.0, 1.0],
    })

    out = data.add_vwap(frame)

    values = out['vwap'].to_list()
    assert values[0] == 5.0e6 / (1000.0 * 100.0) * 2.0
    # 零成交量：明确缺省（None），既不是 inf 也不是 0
    assert values[1] is None
    assert values[2] is None
    assert out['tradable_bar'].to_list() == [True, False, False]
    # 全列只允许「有限值或缺失」
    assert out['vwap'].is_finite().fill_null(True).all()


def test_vwap_keeps_previous_values_for_tradable_bars():
    """有成交量的 bar 逐值不变：本次修复只影响 volume<=0 的占位 bar。"""
    frame = pl.DataFrame({
        'date': [date(2024, 1, 2), date(2024, 1, 3)],
        'ts_code': ['000001.SZ'] * 2,
        'amount': [1.2e6, 3.6e6],
        'volume': [100.0, 300.0],
        'hfq_factor': [1.0, 1.0],
    })

    out = data.add_vwap(frame)

    assert out['vwap'].to_list() == [120.0, 120.0]


def test_calendar_filter_drops_unknown_weekend_rows():
    """开启 + 白名单：不在白名单的周末行（如 2021 年）照常剔除。"""
    frame, trading = _weekend_frame()
    out = data.filter_to_calendar(frame, trading)
    assert out.height == len(trading) == 5
    dropped = sorted(set(frame['date'].to_list()) - set(out['date'].to_list()))
    assert dropped == [date(2021, 1, 9), date(2021, 1, 10)]
    assert out['close'].to_list() == [
        frame.filter(pl.col('date') == day)['close'].item() for day in trading
    ]


def test_calendar_filter_falls_back_when_calendar_raises(monkeypatch):
    """日历取不到：不抛错、不过滤，面板不被清空。"""
    frame, _trading = _weekend_frame()

    def _boom(_root):  # noqa: ANN001
        raise RuntimeError('calendar missing')

    monkeypatch.setattr(data, 'get_calendar', _boom)
    request = data.PanelRequest(calendar_filter=True)
    dates = data.resolve_trading_dates(request, _StubStore())  # type: ignore[arg-type]
    assert dates is None
    assert data.filter_to_calendar(frame, dates).equals(frame)


def test_calendar_filter_falls_back_when_calendar_empty(monkeypatch):
    """日历为空：同上，宁可不过滤也不静默清空面板。"""
    frame, _trading = _weekend_frame()
    monkeypatch.setattr(data, 'get_calendar', lambda _root: SimpleNamespace(dates=[]))
    request = data.PanelRequest(calendar_filter=True)
    dates = data.resolve_trading_dates(request, _StubStore())  # type: ignore[arg-type]
    assert dates is None
    assert data.filter_to_calendar(frame, dates).height == frame.height


def test_suspension_aware_returns_skip_gap_and_placeholder():
    """跨停牌（缺行或占位 bar）不得压成单日收益：一律记缺失，不填 0。"""
    days = _dates(date(2024, 1, 2), 8)
    # A 全程成交；B 在 3~5 缺行、7 为占位 bar（volume=0），复牌/占位当日收益应为空
    a = [{'date': d, 'ts_code': 'A', 'close': 10.0 + i, 'volume': 1000.0}
         for i, d in enumerate(days)]
    b_days = [days[0], days[1], days[2], days[6], days[7]]
    b_vol = [1000.0, 1000.0, 1000.0, 1000.0, 0.0]
    b = [{'date': d, 'ts_code': 'B', 'close': 20.0 + i, 'volume': v}
         for i, (d, v) in enumerate(zip(b_days, b_vol, strict=True))]
    out = data.add_suspension_aware_returns(pl.DataFrame([*a, *b]))

    def ret_of(code: str, day: date) -> float | None:
        row = out.filter((pl.col('ts_code') == code) & (pl.col('date') == day))
        return row['ret'].to_list()[0]

    # A 每个交易日相邻：首日缺失、其余为单日收益
    assert ret_of('A', days[0]) is None
    assert abs(ret_of('A', days[1]) - (11.0 / 10.0 - 1.0)) < 1e-12
    # B 复牌日（跨 3 个缺行交易日）不按 bar 下标算多日收益
    assert ret_of('B', days[6]) is None
    # B 占位 bar 当日（volume=0）收益缺失，且不能是 0
    assert ret_of('B', days[7]) is None
    # B 连续成交的两天仍正常计算
    assert abs(ret_of('B', days[2]) - (22.0 / 21.0 - 1.0)) < 1e-12
