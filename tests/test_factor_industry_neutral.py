"""行业中性接表测试：``ops.ind_neutral`` 与 ``industry.attach_industry`` 的冻结口径。"""

from datetime import date

import polars as pl

from src.quant.factor_lib import ops
from src.quant.factor_lib.industry import attach_industry


def test_ind_neutral_by_industry_demeans_within_industry():
    panel = pl.DataFrame({
        'date': [date(2020, 1, 2)] * 6,
        'ts_code': ['a', 'b', 'c', 'd', 'e', 'f'],
        'ind_code': ['X', 'X', 'X', 'Y', 'Y', None],
        'x': [1.0, 2.0, 6.0, 10.0, 20.0, 99.0],
    })
    out = panel.select(
        ops.ind_neutral(pl.col('x'), by='ind_code').alias('out'))['out'].to_list()
    assert out[:3] == [-2.0, -1.0, 3.0]
    assert out[3:5] == [-5.0, 5.0]
    assert out[5] is None


def test_ind_neutral_without_by_keeps_market_demean():
    panel = pl.DataFrame({
        'date': [date(2020, 1, 2)] * 4,
        'ts_code': ['a', 'b', 'c', 'd'],
        'x': [1.0, 2.0, 3.0, 6.0],
    })
    out = panel.select(ops.ind_neutral(pl.col('x')).alias('out'))['out'].to_list()
    assert out == [-2.0, -1.0, 0.0, 3.0]


def test_attach_industry_interval_asof_keeps_row_order():
    industry = pl.DataFrame({
        'ts_code': ['a', 'a', 'b'],
        'in_date': [date(2020, 1, 1), date(2020, 6, 1), date(2020, 1, 1)],
        'out_date': [date(2020, 5, 31), None, date(2020, 3, 31)],
        'industry_l1': ['X', 'Y', 'Z'],
    })
    panel = pl.DataFrame({
        'ts_code': ['b', 'a', 'a', 'a', 'b'],
        'date': [date(2020, 2, 1), date(2020, 2, 1), date(2020, 6, 15),
                 date(2019, 12, 31), date(2020, 4, 1)],
        'close': [1.0] * 5,
    })
    out = attach_industry(panel, industry)
    assert out['ind_code'].to_list() == ['Z', 'X', 'Y', None, None]
    assert out['ts_code'].to_list() == panel['ts_code'].to_list()
