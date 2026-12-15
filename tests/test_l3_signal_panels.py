"""L3 信号的面板实现测试：turnover_20、ep、ep_neutral、buy_hold、momentum_20、
v_ivol_60。

合成面板走离线；真实列存用例标 ``requires_data``，由 conftest 在无数据环境跳过。
"""

from __future__ import annotations

import math
from datetime import date, timedelta

import polars as pl
import pytest

from tools import l3_ep_panel as ep
from tools import l3_factor_panel as panel
from tools import l3_formula_registry as registry
from tools import l3_ivol_panel as ivol

FLOAT_SHARE = 1_000_000_000
VOLUME = 1_000_000


def _days(count: int, start: str = '2020-01-01') -> list[date]:
    day = date.fromisoformat(start)
    out: list[date] = []
    while len(out) < count:
        if day.weekday() < 5:
            out.append(day)
        day += timedelta(days=1)
    return out


def _spec(formula_id: str) -> dict:
    entry = registry.entries()[(formula_id, 1)]
    return {'signal_definition': {
        'input_fields': list(entry['input_fields']),
        'lookback': entry['lookback'],
        'lag': 1,
        'transform_params': {
            'formula_id': formula_id, 'formula_version': 1,
            'formula_digest': entry['formula_digest'],
            'formula_canonicalizer_version': 'L3-FORMULA-CANON-v1',
            'formula_digest_algorithm': 'sha256',
            'formula_registry_version': 'L3-FORMULA-REG-v1',
        },
    }}


def test_turnover_20_frozen_formula():
    frame = pl.DataFrame({'date': _days(25), 'volume': [float(VOLUME)] * 25,
                          'float_share': [FLOAT_SHARE] * 25})
    values = panel.attach_panel({'000001.SZ': frame}, panel.PANEL_TURNOVER)[
        '000001.SZ'][panel.FACTOR_FIELD].to_list()
    expected = VOLUME * panel.VOLUME_TO_SHARES / FLOAT_SHARE
    assert values[:19] == [None] * 19
    assert all(value == pytest.approx(expected) for value in values[19:])


def test_ep_panel_pit_formula():
    income = pl.DataFrame({
        'ts_code': ['000001.SZ'], 'end_date': [date(2019, 12, 31)],
        'ann_date': [date(2020, 3, 20)], 'parent_net_profit': [100.0]})
    valuation = pl.DataFrame({
        'ts_code': ['000001.SZ'] * 2,
        'trade_date': [date(2020, 3, 19), date(2020, 3, 20)],
        'total_mv': [1000.0, 2000.0]})
    frames = {'000001.SZ': pl.DataFrame({
        'date': [date(2020, 3, 19), date(2020, 3, 20)], 'close': [10.0, 10.0]})}
    out = ep.attach_ep(ep.attach_inputs(
        frames, income_view=ep.ttm_view(income), valuation=valuation))['000001.SZ']
    # 公告日之前不可见；公告日当天 TTM=100、ep=100/2000
    assert out[ep.EP_FIELD].to_list() == [None, pytest.approx(0.05)]


def test_momentum_20_is_close_ratio_over_20_days():
    frame = pl.DataFrame({'date': _days(21),
                          'close': [float(index + 1) for index in range(21)]})
    values = panel.attach_panel({'000001.SZ': frame}, panel.PANEL_MOMENTUM_20)[
        '000001.SZ'][panel.MOMENTUM_FIELD].to_list()
    assert values[:20] == [None] * 20
    assert values[20] == pytest.approx(21.0 / 1.0 - 1.0)


def test_buy_hold_panel_is_constant_one():
    frame = pl.DataFrame({'date': _days(3), 'close': [10.0, 11.0, 12.0]})
    values = panel.attach_panel({'000001.SZ': frame}, panel.PANEL_BUY_HOLD)[
        '000001.SZ'][panel.BUY_HOLD_FIELD].to_list()
    assert values == [1.0, 1.0, 1.0]


def test_momentum_requires_sorted_dates_and_close():
    frame = pl.DataFrame({'date': list(reversed(_days(21))),
                          'close': [1.0] * 21})
    with pytest.raises(panel.FactorPanelError, match='未按升序'):
        panel.add_momentum_20(frame, '000001.SZ')
    with pytest.raises(panel.FactorPanelError, match='缺动量输入列'):
        panel.add_momentum_20(frame.drop('close'), '000001.SZ')


@pytest.mark.parametrize('formula_id', ['turnover_20', 'ep', 'buy_hold',
                                        'momentum_20', 'ep_neutral',
                                        'v_ivol_60'])
def test_panel_kind_reads_formula_identity(formula_id):
    assert panel.panel_kind(_spec(formula_id)) == formula_id


def test_panel_kind_falls_back_to_input_fields():
    spec = {'signal_definition': {
        'input_fields': ['amount', 'close', 'float_share', 'volume'],
        'transform_params': {'formula_digest': 'a' * 64}}}
    assert panel.panel_kind(spec) == panel.PANEL_TURNOVER
    assert panel.panel_kind({'signal_definition': {
        'input_fields': ['industry', 'parent_net_profit', 'total_mv'],
        'transform_params': {}}}) == panel.PANEL_EP_NEUTRAL
    assert panel.panel_kind({'signal_definition': {
        'input_fields': ['close', 'mkt_ret'],
        'transform_params': {}}}) == panel.PANEL_V_IVOL_60
    assert panel.panel_kind({}) is None


def test_attach_panel_rejects_unknown_kind():
    with pytest.raises(panel.FactorPanelError, match='未登记的面板类型'):
        panel.attach_panel({}, 'no_such_panel')


@pytest.mark.requires_data
def test_load_float_share_from_real_store():
    frame = panel.load_float_share()
    assert {'ts_code', 'effective_date', 'float_share'} <= set(frame.columns)
    assert frame.height > 0


@pytest.mark.requires_data
def test_load_income_from_real_store():
    frame = ep.load_income()
    assert {'ts_code', 'end_date', 'ann_date', 'parent_net_profit'} <= set(frame.columns)
    assert frame.height > 0


# ---------------------------------------------------------------------------
# ep_neutral：EP 经行业 + 市值中性化（新 spec_hash / 新血脉，不改既有 ep）
# ---------------------------------------------------------------------------
NEUTRAL_CODES = ['600000.SH', '600001.SH', '600002.SH',
                 '000001.SZ', '000002.SZ', '000003.SZ']
NEUTRAL_INDUSTRY = {'600000.SH': 'A', '600001.SH': 'A', '600002.SH': 'A',
                    '000001.SZ': 'B', '000002.SZ': 'B', '000003.SZ': 'B'}


def _neutral_frames(ep_values: list[float],
                    log_mv: list[float]) -> dict[str, pl.DataFrame]:
    days = _days(2)
    return {code: pl.DataFrame({
        'date': days,
        'ep': [ep_values[index]] * 2,
        'total_mv': [math.exp(log_mv[index])] * 2,
    }) for index, code in enumerate(NEUTRAL_CODES)}


def _neutral_industry(codes: list[str] | None = None) -> pl.DataFrame:
    selected = list(codes or NEUTRAL_CODES)
    return pl.DataFrame({
        'ts_code': selected,
        'industry': [NEUTRAL_INDUSTRY[code] for code in selected],
        'in_date': [date(1990, 1, 1)] * len(selected),
        'out_date': [date(9999, 12, 31)] * len(selected),
    })


def test_ep_neutral_residual_is_orthogonal_to_industry_and_size():
    log_mv = [23.0, 24.0, 25.0, 23.5, 24.5, 25.5]
    ep_values = [0.02 + 0.5 * value for value in log_mv]
    frames = _neutral_frames(ep_values, log_mv)
    out = ep.neutralize_ep(frames, industry=_neutral_industry(),
                           min_cross_section=6)
    row = [out[code]['ep_neutral'][0] for code in NEUTRAL_CODES]
    assert all(value is not None for value in row)
    # 含截距与行业哑变量 → 全样本与行业内残差和均为 0
    assert sum(row) == pytest.approx(0.0, abs=1e-12)
    assert sum(row[:3]) == pytest.approx(0.0, abs=1e-12)
    assert sum(row[3:]) == pytest.approx(0.0, abs=1e-12)
    # 与 log(total_mv) 正交
    assert sum(value * size for value, size in zip(
        row, log_mv, strict=True)) == pytest.approx(0.0, abs=1e-9)
    # ep 原列与其它列不动
    assert out['600000.SH']['ep'].to_list() == [ep_values[0]] * 2
    assert out['600000.SH']['total_mv'].to_list() == frames['600000.SH'][
        'total_mv'].to_list()


def test_ep_neutral_below_threshold_and_missing_industry_are_null():
    log_mv = [23.0, 24.0, 25.0, 23.5, 24.5, 25.5]
    ep_values = [0.02 + 0.5 * value for value in log_mv]
    frames = _neutral_frames(ep_values, log_mv)
    below = ep.neutralize_ep(frames, industry=_neutral_industry(),
                             min_cross_section=7)
    assert all(below[code]['ep_neutral'][0] is None for code in NEUTRAL_CODES)
    covered = NEUTRAL_CODES[:3]
    partial = ep.neutralize_ep(frames, industry=_neutral_industry(covered),
                               min_cross_section=3)
    assert all(partial[code]['ep_neutral'][0] is not None for code in covered)
    assert all(partial[code]['ep_neutral'][0] is None
               for code in NEUTRAL_CODES[3:])


def test_ep_neutral_requires_ep_column():
    frame = pl.DataFrame({'date': _days(2), 'total_mv': [1e9, 1e9]})
    with pytest.raises(ep.EpPanelError, match='须先 attach_ep'):
        ep.neutralize_ep({'600000.SH': frame}, industry=_neutral_industry(),
                         min_cross_section=2)


def test_attach_industry_is_pit_asof_and_keeps_missing_as_null():
    days = _days(3)
    frames = {'600000.SH': pl.DataFrame({
        'date': days, 'close': [1.0, 2.0, 3.0]})}
    history = pl.DataFrame({
        'ts_code': ['600000.SH'],
        'industry': ['A'],
        'in_date': [date(2020, 1, 1)],
        'out_date': [days[0]],
    })
    out = ep.attach_industry(frames, industry=history)
    assert out['600000.SH']['industry'].to_list() == ['A', None, None]
    assert out['600000.SH']['close'].to_list() == [1.0, 2.0, 3.0]


# ---------------------------------------------------------------------------
# v_ivol_60：CAPM 残差波动（低波/彩票族），与既有研究候选逐值对拍
# ---------------------------------------------------------------------------
def _price_path(count: int, start: float = 20.0) -> list[float]:
    prices = [start]
    for index in range(1, count):
        prices.append(prices[-1] * (1.0 + 0.01 * math.sin(index * 1.7)))
    return prices


def _market(count: int) -> tuple[list[date], pl.DataFrame]:
    days = _days(count)
    return days, pl.DataFrame({
        'date': days,
        'mkt_ret': [0.004 * math.sin(index * 0.9) for index in range(count)],
    })


def test_v_ivol_60_matches_research_candidate():
    from src.alpha.factors import research_candidates as candidates

    days, market = _market(90)
    close = _price_path(90)
    frame = pl.DataFrame({'date': days, 'close': close})
    values = ivol.add_v_ivol_60(frame, '000001.SZ', market=market)[
        ivol.FACTOR_FIELD].to_list()
    assert values[:41] == [None] * 41
    assert values[41] is not None
    baseline = pl.DataFrame({
        'date': days, 'ts_code': ['000001.SZ'] * 90,
        'open': close, 'high': close, 'low': close, 'close': close,
        'pre_close': [close[0]] + close[:-1],
        'volume': [1.0] * 90, 'amount': [1.0] * 90,
    })
    reference = candidates.compute_price_candidates(baseline, market).sort(
        'date')[ivol.FACTOR_FIELD].to_list()
    for ours, expected in zip(values, reference, strict=True):
        if expected is None:
            assert ours is None
        else:
            assert ours == pytest.approx(expected, rel=1e-9, abs=1e-12)


def test_v_ivol_60_requires_sorted_dates_and_close():
    _, market = _market(5)
    reversed_frame = pl.DataFrame({
        'date': list(reversed(_days(5))), 'close': [1.0] * 5})
    with pytest.raises(ivol.IvolPanelError, match='未按升序'):
        ivol.add_v_ivol_60(reversed_frame, '000001.SZ', market=market)
    with pytest.raises(ivol.IvolPanelError, match='缺 ivol 输入列'):
        ivol.add_v_ivol_60(reversed_frame.drop('close'), '000001.SZ', market=market)


@pytest.mark.requires_data
def test_load_industry_from_real_store():
    frame = ep.load_industry()
    assert set(ep.INDUSTRY_COLUMNS) <= set(frame.columns)
    assert frame.height > 0


@pytest.mark.requires_data
def test_load_market_returns_from_real_store():
    frame = ivol.load_market_returns()
    assert frame.columns == ['date', ivol.MARKET_RETURN_FIELD]
    assert frame.height > 0


@pytest.mark.requires_data
def test_attach_panel_ep_neutral_reads_real_industry_table():
    days = _days(2)
    frames = {code: pl.DataFrame({
        'date': days,
        ep.TTM_FIELD: [1e8, 1e8],
        ep.MV_FIELD: [1e9, 1e9],
    }) for code in NEUTRAL_CODES}
    out = panel.attach_panel(frames, panel.PANEL_EP_NEUTRAL)
    assert ep.EP_NEUTRAL_FIELD in out[NEUTRAL_CODES[0]].columns
