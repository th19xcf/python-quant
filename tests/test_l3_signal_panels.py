"""四条 L3 信号的面板实现测试：turnover_20、ep、buy_hold、momentum_20。

合成面板走离线；真实列存用例标 ``requires_data``，由 conftest 在无数据环境跳过。
"""

from __future__ import annotations

from datetime import date, timedelta

import polars as pl
import pytest

from tools import l3_ep_panel as ep
from tools import l3_factor_panel as panel
from tools import l3_formula_registry as registry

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


@pytest.mark.parametrize('formula_id', ['turnover_20', 'ep',
                                        'buy_hold', 'momentum_20'])
def test_panel_kind_reads_formula_identity(formula_id):
    assert panel.panel_kind(_spec(formula_id)) == formula_id


def test_panel_kind_falls_back_to_input_fields():
    spec = {'signal_definition': {
        'input_fields': ['amount', 'close', 'float_share', 'volume'],
        'transform_params': {'formula_digest': 'a' * 64}}}
    assert panel.panel_kind(spec) == panel.PANEL_TURNOVER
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
