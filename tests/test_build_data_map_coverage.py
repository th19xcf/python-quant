"""数据地图覆盖度自检：磁盘 0 张 parquet 时必须判未达标，不能按 100% 判达标。"""

from __future__ import annotations

from datetime import date

import polars as pl

from tools import build_data_map as bdm


def test_zero_parquet_is_not_fully_covered() -> None:
    md = bdm._render_md([], {}, 0, 0, 'fingerprint')
    assert '0.0%' in md
    assert '未达标' in md
    assert '100.0%' not in md


def test_measure_reads_footer_once_with_same_values(tmp_path) -> None:
    """``_measure`` 一次页脚解析同时供行数与日期起止，取值与逐次打开页脚一致。"""
    for index, day in enumerate((date(2026, 1, 5), date(2026, 1, 6))):
        pl.DataFrame({
            'ts_code': ['000001.SZ', '600000.SH'],
            'date': pl.Series([day, day], dtype=pl.Date),
        }).write_parquet(tmp_path / f'part_{index}.parquet')
    files = sorted(tmp_path.glob('*.parquet'))
    unit = bdm.TableUnit(name='demo', path='demo', files=files, date_col='date')
    bdm._measure(unit)
    assert unit.rows == 4
    assert unit.date_min == '2026-01-05'
    assert unit.date_max == '2026-01-06'

